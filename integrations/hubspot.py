"""
HubSpot API Integration
Writes sbc_* custom properties back to a HubSpot contact.
Uses HubSpot Private App token (HUBSPOT_ACCESS_TOKEN env var).
"""

import os
import logging
from datetime import datetime, timezone, timedelta
from typing import Any

import httpx

logger = logging.getLogger(__name__)

HUBSPOT_BASE = "https://api.hubapi.com"
ACCESS_TOKEN = os.environ.get("HUBSPOT_ACCESS_TOKEN", "")

# HubSpot call disposition UUIDs → readable labels
# (defined here — single source of truth for both webhook handler and call poller)
HS_DISPOSITION_MAP: dict[str, str] = {
    "f240bbac-87c9-4f6e-bf70-924b57d47db7": "Kontakt aufgenommen",
    "b2cf5968-551e-4856-9783-52b3da59a7d0": "Voicemail hinterlassen",
    "a4c4c377-d246-4b32-a13b-75a56a4cd0ff": "Live-Nachricht hinterlassen",
    "73a0d17f-1163-4015-bdd5-ec830791da20": "Keine Antwort",
    "9d9162e7-6cf3-4944-bf63-4dff82258764": "Besetzt",
    "17b47fee-58de-441e-a44c-c6300d46f273": "Falsche Nummer",
}

# Dynamic disposition map — GET /calling/v1/dispositions merged over the static
# map above, cached 6h. Lets a NEW disposition created in the HubSpot UI (e.g.
# "Nicht interessiert" — no create API, POST is 405) flow into outcome handling
# without a code change: its GUID resolves to its label at runtime.
_DISPOSITION_CACHE: dict[str, str] = {}
_DISPOSITION_CACHE_AT: float = 0.0
_DISPOSITION_CACHE_TTL = 6 * 3600.0


async def get_disposition_map(*, timeout: float = 15.0) -> dict[str, str]:
    """Return GUID -> label for all call dispositions (static + live, cached)."""
    global _DISPOSITION_CACHE, _DISPOSITION_CACHE_AT
    import time as _time

    if _DISPOSITION_CACHE and _time.monotonic() - _DISPOSITION_CACHE_AT < _DISPOSITION_CACHE_TTL:
        return _DISPOSITION_CACHE
    merged = dict(HS_DISPOSITION_MAP)
    if ACCESS_TOKEN:
        try:
            async with httpx.AsyncClient(timeout=timeout) as client:
                r = await client.get(
                    f"{HUBSPOT_BASE}/calling/v1/dispositions", headers=_headers(),
                )
            if r.status_code == 200:
                for d in r.json():
                    if d.get("id") and d.get("label") and not d.get("deleted"):
                        merged[d["id"]] = d["label"]
        except httpx.HTTPError as exc:
            logger.warning("get_disposition_map: live fetch failed (%s) — static fallback", exc)
    _DISPOSITION_CACHE = merged
    _DISPOSITION_CACHE_AT = _time.monotonic()
    return merged

# Dispositions where a human actually picked up — these count as "Meetings".
# Everything else (Keine Antwort, Voicemail, Besetzt, Falsche Nummer) = Anschlag.
CONNECTED_DISPOSITIONS: frozenset[str] = frozenset({
    "f240bbac-87c9-4f6e-bf70-924b57d47db7",  # Kontakt aufgenommen
    "a4c4c377-d246-4b32-a13b-75a56a4cd0ff",  # Live-Nachricht hinterlassen
})


def _headers() -> dict[str, str]:
    return {
        "Authorization": f"Bearer {ACCESS_TOKEN}",
        "Content-Type": "application/json",
    }


def _contact_url(contact_id: str) -> str:
    return f"{HUBSPOT_BASE}/crm/v3/objects/contacts/{contact_id}"


def _is_email(value: str) -> bool:
    return "@" in value and "." in value


async def _resolve_hubspot_id(email: str, client: httpx.AsyncClient) -> str | None:
    """Look up a HubSpot contact ID by email address."""
    response = await client.post(
        f"{HUBSPOT_BASE}/crm/v3/objects/contacts/search",
        headers=_headers(),
        json={
            "filterGroups": [{
                "filters": [{
                    "propertyName": "email",
                    "operator": "EQ",
                    "value": email,
                }]
            }],
            "limit": 1,
        },
    )
    if response.status_code != 200:
        logger.warning("HubSpot search failed: %s %s", response.status_code, response.text)
        return None
    results = response.json().get("results", [])
    if not results:
        logger.info("No HubSpot contact found for email=%s", email)
        return None
    return results[0]["id"]


async def _create_contact(
    lead_data: dict[str, Any],
    properties: dict[str, Any],
    client: httpx.AsyncClient,
) -> str:
    """
    Create a new HubSpot contact for a CIO-only lead.
    Includes basic identity fields + all score properties + funnel source.
    Returns the new HubSpot record ID.
    """
    create_props = {
        "email":              lead_data.get("email", ""),
        "firstname":          lead_data.get("firstname", ""),
        "lastname":           lead_data.get("lastname", ""),
        "phone":              lead_data.get("phone", ""),
        "lead_funnel_source": lead_data.get("funnel_source", ""),
        **properties,
    }
    # Strip empty strings so HubSpot doesn't store blank values
    create_props = {k: v for k, v in create_props.items() if v not in (None, "")}

    response = await client.post(
        f"{HUBSPOT_BASE}/crm/v3/objects/contacts",
        headers=_headers(),
        json={"properties": create_props},
    )
    if response.status_code not in (200, 201):
        logger.error("HubSpot CREATE failed: %s %s", response.status_code, response.text)
        response.raise_for_status()

    hs_id = str(response.json()["id"])
    logger.info(
        "HubSpot created new contact %s (hs_id=%s) tier=%s",
        lead_data.get("email"), hs_id, properties.get("lead_tier"),
    )
    return hs_id


async def upsert_contact_score(
    contact_id: str,
    payload: dict[str, Any],
    *,
    lead_data: dict[str, Any] | None = None,
    timeout: float = 10.0,
) -> dict[str, Any]:
    """
    Write lead_* score properties onto a HubSpot contact.
    - If contact_id is an email and found: PATCH existing contact.
    - If not found: CREATE new contact (requires lead_data with email/phone/name).
    Returns the HubSpot API response body.
    """
    if not ACCESS_TOKEN:
        raise EnvironmentError("HUBSPOT_ACCESS_TOKEN is not set")

    # Remove None values — HubSpot ignores nulls, but keep payload clean
    properties = {k: v for k, v in payload.items() if v is not None}

    async with httpx.AsyncClient(timeout=timeout) as client:
        hs_id = contact_id

        if _is_email(contact_id):
            resolved = await _resolve_hubspot_id(contact_id, client)
            if not resolved:
                # Contact exists in CIO but not HubSpot — create it
                if not lead_data:
                    raise ValueError(f"Contact not in HubSpot and no lead_data to create: {contact_id}")
                hs_id = await _create_contact(lead_data, properties, client)
                return {}   # Already wrote all props during create — nothing more to PATCH
            hs_id = resolved

        response = await client.patch(
            _contact_url(hs_id),
            headers=_headers(),
            json={"properties": properties},
        )

    if response.status_code not in (200, 204):
        logger.error(
            "HubSpot PATCH failed for contact %s (hs_id=%s): %s %s",
            contact_id, hs_id, response.status_code, response.text,
        )
        response.raise_for_status()

    logger.info("HubSpot updated contact %s (hs_id=%s) → tier=%s", contact_id, hs_id, payload.get("lead_tier"))
    return response.json() if response.content else {}


async def get_call_stats(*, timeout: float = 10.0) -> tuple[int, int, int]:
    """
    Return total call counts for the last 7 / 30 / 365 days (week, month, year).
    Runs 3 HubSpot CRM search queries in parallel.
    """
    if not ACCESS_TOKEN:
        return (0, 0, 0)

    now_ms = int(datetime.now(tz=timezone.utc).timestamp() * 1000)
    day_ms = 86_400_000  # milliseconds per day

    def _call_filter(days: int) -> dict:
        return {
            "filterGroups": [{
                "filters": [{
                    "propertyName": "hs_createdate",
                    "operator": "GTE",
                    "value": str(now_ms - days * day_ms),
                }]
            }],
            "properties": ["hs_createdate"],
            "limit": 1,
        }

    async with httpx.AsyncClient(timeout=timeout) as client:
        import asyncio
        responses = await asyncio.gather(
            client.post(f"{HUBSPOT_BASE}/crm/v3/objects/calls/search", headers=_headers(), json=_call_filter(7)),
            client.post(f"{HUBSPOT_BASE}/crm/v3/objects/calls/search", headers=_headers(), json=_call_filter(30)),
            client.post(f"{HUBSPOT_BASE}/crm/v3/objects/calls/search", headers=_headers(), json=_call_filter(365)),
            return_exceptions=True,
        )

    def _parse(r: Any) -> int:
        if isinstance(r, Exception):
            return 0
        try:
            return r.json().get("total", 0)
        except Exception:
            return 0

    return (_parse(responses[0]), _parse(responses[1]), _parse(responses[2]))


async def get_daily_call_stats(*, timeout: float = 15.0) -> tuple[int, int, int, int]:
    """
    Return today's call activity: (outbound_total, outbound_connected, inbound_connected, inbound_duration_sec).

    - outbound_total:     ALL COMPLETED outbound calls today (= Anschläge, from server-side total)
    - outbound_connected: subset where disposition in CONNECTED_DISPOSITIONS (= outbound Meetings)
    - inbound_connected:  COMPLETED inbound calls with connected disposition (= inbound Meetings)
    - inbound_duration_sec: total talk-time for inbound connected calls

    "Today" = since midnight UTC. Post-processes disposition in Python — avoids extra API queries.
    Accurate for up to 200 calls per direction per day (sufficient for this team size).
    """
    if not ACCESS_TOKEN:
        return (0, 0, 0, 0)

    import asyncio

    today = datetime.now(tz=timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    today_ms = int(today.timestamp() * 1000)

    def _daily_filter(direction: str) -> dict:
        return {
            "filterGroups": [{"filters": [
                {"propertyName": "hs_call_direction", "operator": "EQ",  "value": direction},
                {"propertyName": "hs_call_status",    "operator": "EQ",  "value": "COMPLETED"},
                {"propertyName": "hs_createdate",     "operator": "GTE", "value": str(today_ms)},
            ]}],
            # Fetch disposition + duration for all calls so we can post-process in Python
            "properties": ["hs_call_disposition", "hs_call_duration"],
            "limit": 200,
        }

    async with httpx.AsyncClient(timeout=timeout) as client:
        outbound_r, inbound_r = await asyncio.gather(
            client.post(f"{HUBSPOT_BASE}/crm/v3/objects/calls/search", headers=_headers(), json=_daily_filter("OUTBOUND")),
            client.post(f"{HUBSPOT_BASE}/crm/v3/objects/calls/search", headers=_headers(), json=_daily_filter("INBOUND")),
            return_exceptions=True,
        )

    outbound_total = outbound_connected = inbound_connected = inbound_duration_sec = 0

    if not isinstance(outbound_r, Exception) and outbound_r.status_code == 200:
        data = outbound_r.json()
        outbound_total = data.get("total", 0)  # server-side count — accurate even if >200
        for call in data.get("results", []):
            if call.get("properties", {}).get("hs_call_disposition") in CONNECTED_DISPOSITIONS:
                outbound_connected += 1
    elif isinstance(outbound_r, Exception):
        logger.warning("get_daily_call_stats outbound query failed: %s", outbound_r)

    if not isinstance(inbound_r, Exception) and inbound_r.status_code == 200:
        for call in inbound_r.json().get("results", []):
            props = call.get("properties", {})
            if props.get("hs_call_disposition") in CONNECTED_DISPOSITIONS:
                inbound_connected += 1
                dur = props.get("hs_call_duration")
                if dur:
                    try:
                        inbound_duration_sec += int(dur) // 1000
                    except (ValueError, TypeError):
                        pass
    elif isinstance(inbound_r, Exception):
        logger.warning("get_daily_call_stats inbound query failed: %s", inbound_r)

    logger.debug(
        "get_daily_call_stats: outbound_total=%d outbound_connected=%d inbound_connected=%d inbound_dur=%ds",
        outbound_total, outbound_connected, inbound_connected, inbound_duration_sec,
    )
    return (outbound_total, outbound_connected, inbound_connected, inbound_duration_sec)


async def get_latest_call_for_contact(
    contact_id: str,
    *,
    max_age_minutes: int = 60,
    timeout: float = 10.0,
) -> dict[str, Any] | None:
    """
    Fetch the most recently created call associated with a HubSpot contact.
    Returns call properties dict or None if no recent call found.

    max_age_minutes: only return calls created within this window (avoids
    processing stale calls when a workflow fires due to an email/meeting).
    """
    if not ACCESS_TOKEN:
        return None

    async with httpx.AsyncClient(timeout=timeout) as client:
        # Step 1: Get call associations for this contact
        assoc_resp = await client.get(
            f"{HUBSPOT_BASE}/crm/v3/objects/contacts/{contact_id}/associations/calls",
            headers=_headers(),
        )
        if assoc_resp.status_code != 200:
            logger.warning("associations fetch failed for contact %s: %s", contact_id, assoc_resp.status_code)
            return None

        call_ids = [r["id"] for r in assoc_resp.json().get("results", [])]
        if not call_ids:
            return None

        # Sort descending by ID (higher ID = more recently created)
        latest_call_id = sorted(call_ids, key=int, reverse=True)[0]

        # Step 2: Fetch call object with properties
        call_resp = await client.get(
            f"{HUBSPOT_BASE}/crm/v3/objects/calls/{latest_call_id}",
            headers=_headers(),
            params={
                "properties": (
                    "hs_call_direction,hs_call_disposition,hs_call_duration,"
                    "hs_call_status,hs_createdate,hs_timestamp"
                )
            },
        )
        if call_resp.status_code != 200:
            logger.warning("call fetch failed for id=%s: %s", latest_call_id, call_resp.status_code)
            return None

    props = call_resp.json().get("properties", {})

    # Guard: skip if call is older than max_age_minutes
    created_str = props.get("hs_createdate") or props.get("hs_timestamp")
    if created_str:
        try:
            created_dt = datetime.fromisoformat(created_str.replace("Z", "+00:00"))
            if datetime.now(tz=timezone.utc) - created_dt > timedelta(minutes=max_age_minutes):
                logger.info("Latest call for contact %s is older than %dm — skipping", contact_id, max_age_minutes)
                return None
        except (ValueError, TypeError):
            pass  # if we can't parse, proceed anyway

    logger.info("Fetched latest call id=%s for contact %s", latest_call_id, contact_id)
    return props


async def write_call_outcome(
    contact_id: str,
    outcome: str,
    *,
    timeout: float = 10.0,
) -> None:
    """
    Write call outcome + timestamp back to HubSpot contact after each call.
    Properties: lead_last_call_date, lead_last_call_outcome.
    """
    if not ACCESS_TOKEN or not contact_id:
        return

    now_iso = datetime.now(tz=timezone.utc).isoformat()

    async with httpx.AsyncClient(timeout=timeout) as client:
        hs_id = contact_id
        if _is_email(contact_id):
            resolved = await _resolve_hubspot_id(contact_id, client)
            if not resolved:
                logger.warning("write_call_outcome: contact not found: %s", contact_id)
                return
            hs_id = resolved

        response = await client.patch(
            _contact_url(hs_id),
            headers=_headers(),
            json={"properties": {
                "lead_last_call_date":    now_iso,
                "lead_last_call_outcome": outcome,
            }},
        )

    if response.status_code not in (200, 204):
        logger.error("write_call_outcome PATCH failed for %s: %s %s", hs_id, response.status_code, response.text)
    else:
        logger.info("Call outcome written: hs_id=%s outcome=%s", hs_id, outcome)


async def get_prioritized_contacts(
    limit: int = 200,
    *,
    timeout: float = 30.0,
) -> list[dict[str, Any]]:
    """
    Return contacts sorted for outbound calling:
      1. Hot  (lead_tier=1_hot)  — not called in last 24h
      2. Warm (lead_tier=2_warm) — not called in last 48h
      3. Cold (lead_tier=3_cold) — not called in last 7d
    Only includes contacts with a phone number.
    Contacts never called are always included (no lead_last_call_date).

    HARD EXCLUSIONS (verified leak 07.07): this feeds the /dialer/export.csv
    Kevin actually dials from — it must honour the same lifecycle rules as the
    queue. Leads that are paused (reached -> 90d), removed, phone-DNC, booked,
    or not-interested are filtered out post-fetch (HubSpot filter groups can't
    express 'missing OR expired' compactly).
    """
    if not ACCESS_TOKEN:
        return []

    import asyncio

    now_dt = datetime.now(tz=timezone.utc)
    now_ms = int(now_dt.timestamp() * 1000)
    # Cap concurrent HubSpot search calls across the 3 tier fetches. They run via
    # asyncio.gather and each paginates many pages; unbounded, they breach HubSpot's
    # SECONDLY search limit -> 429 -> silent truncation (audit 18.07: 1010/454/344
    # rows on identical calls). The per-page retry below is the correctness net;
    # this semaphore just keeps the burst down so retries stay rare.
    sem = asyncio.Semaphore(2)
    props = [
        "firstname", "lastname", "email", "phone",
        "lead_tier", "lead_combined_score", "lead_interest_category",
        "lead_last_call_date", "lead_last_call_outcome",
        "lead_pause_until", "lead_dialer_removed", "lead_phone_dnc",
        "lead_call_booked", "lead_not_interested",
        # PostHog intent sync (posthog-CC, contract 20.07): which product Kevin
        # pitches. DISPLAY/ROUTING ONLY — never a score signal. The property does
        # not exist in HubSpot yet; HubSpot's search silently ignores unknown
        # property names (verified 20.07), so this stays inert until the sync
        # creates and fills it.
        "intent_funnel",
        # Behaviour signals for Kevin's call prep (24.07) — DISPLAY ONLY, same
        # contract: score/sort influence waits for the 17.08 re-calibration
        # (feature/posthog-signal-points, flag off). Sparse fields are fine —
        # they fill as the daily sync runs.
        "engagement_level", "payment_page_visited", "workshop_registered",
        "masterclass_watched_percent", "survey_objection_last",
        "offer_dwell_minutes",
    ]

    def _hard_excluded(c: dict) -> bool:
        p = c.get("properties", {})
        for flag in ("lead_dialer_removed", "lead_phone_dnc", "lead_call_booked", "lead_not_interested"):
            if str(p.get(flag) or "").lower() in ("true", "1", "yes"):
                return True
        pause_raw = (p.get("lead_pause_until") or "").strip()
        if pause_raw:
            try:
                if now_dt < datetime.fromisoformat(pause_raw.replace("Z", "+00:00")):
                    return True
            except (ValueError, AttributeError):
                pass
        return False

    def _score(c: dict) -> float:
        try:
            return float(c.get("properties", {}).get("lead_combined_score") or 0)
        except (ValueError, TypeError):
            return 0.0

    async def _fetch_tier(tier: str, cooldown_ms: int) -> list[dict]:
        cutoff_ms = now_ms - cooldown_ms
        body = {
            # OR: (called before cutoff) OR (never called)
            "filterGroups": [
                {
                    "filters": [
                        {"propertyName": "lead_tier",           "operator": "EQ",               "value": tier},
                        {"propertyName": "phone",               "operator": "HAS_PROPERTY"},
                        {"propertyName": "lead_last_call_date", "operator": "LT",               "value": str(cutoff_ms)},
                    ]
                },
                {
                    "filters": [
                        {"propertyName": "lead_tier",           "operator": "EQ",               "value": tier},
                        {"propertyName": "phone",               "operator": "HAS_PROPERTY"},
                        {"propertyName": "lead_last_call_date", "operator": "NOT_HAS_PROPERTY"},
                    ]
                },
            ],
            "properties": props,
            "limit": 100,
            # Paginate by a STABLE UNIQUE key. HubSpot's `after` cursor terminates
            # early when sorted by a low-cardinality property — lead_combined_score
            # has huge ties (most cold leads score ~0), which silently capped the
            # CSV at ~1 page/tier (audit 09.07: 223 rows vs ~2200 callable, cold
            # 40 of 991 never-called). hs_object_id gives reliable full-pool
            # pagination; we re-sort by score in Python below.
            "sorts": [{"propertyName": "hs_object_id", "direction": "ASCENDING"}],
        }

        kept: list[dict] = []
        filtered_total = 0
        after: str | None = None
        MAX_PAGES = 60  # safety: 6000 contacts/tier
        async with httpx.AsyncClient(timeout=timeout) as client:
            for _ in range(MAX_PAGES):
                if after:
                    body["after"] = after
                # Retry throttled/transient pages — a 429 mid-pagination must NOT
                # silently truncate Kevin's list. Only a hard non-retryable error
                # (or exhausted retries) breaks the loop.
                r = None
                for attempt in range(8):
                    async with sem:
                        r = await client.post(
                            f"{HUBSPOT_BASE}/crm/v3/objects/contacts/search",
                            headers=_headers(),
                            json=body,
                        )
                    if r.status_code == 200:
                        break
                    if r.status_code in (429, 502, 503, 504):
                        wait = float(r.headers.get("Retry-After", 0) or 0) or min(2 ** attempt * 0.5, 10)
                        logger.warning(
                            "get_prioritized_contacts tier=%s: %s throttled — retry %d in %.1fs",
                            tier, r.status_code, attempt + 1, wait,
                        )
                        await asyncio.sleep(wait)
                        continue
                    break  # non-retryable (4xx other than 429)
                if r is None or r.status_code != 200:
                    logger.error(
                        "get_prioritized_contacts tier=%s: page fetch failed after retries "
                        "(%s) — list may be truncated",
                        tier, getattr(r, "status_code", "?"),
                    )
                    break
                data = r.json()
                results = data.get("results", [])
                page_kept = [c for c in results if not _hard_excluded(c)]
                filtered_total += len(results) - len(page_kept)
                kept.extend(page_kept)
                after = data.get("paging", {}).get("next", {}).get("after")
                if not after:
                    break

        if filtered_total:
            logger.info(
                "get_prioritized_contacts tier=%s: filtered %d paused/removed/DNC/booked",
                tier, filtered_total,
            )
        # Restore priority order within the tier (score DESC), then cap.
        kept.sort(key=_score, reverse=True)
        kept = kept[:limit]
        for c in kept:
            c["_tier"] = tier
        return kept

    h, w, c = await asyncio.gather(
        _fetch_tier("1_hot",  24 * 3_600_000),    # Hot:  24h cooldown
        _fetch_tier("2_warm", 48 * 3_600_000),    # Warm: 48h cooldown
        _fetch_tier("3_cold",  7 * 86_400_000),   # Cold:  7d cooldown
        return_exceptions=True,
    )

    def _safe(r: Any) -> list:
        return r if isinstance(r, list) else []

    return [*_safe(h), *_safe(w), *_safe(c)]


class ExcludedPhonesUnavailable(RuntimeError):
    """The number-level block list could not be read completely from HubSpot.

    Raised instead of returning a partial set: a partial block list silently
    lets blocked numbers through to Kevin (REVIEW 07.12. M5).
    """


def _phone_record_excluded(props: dict[str, Any], now: datetime) -> bool:
    """True when a contact record blocks its phone number: removed, DNC or active pause."""
    if (
        str(props.get("lead_dialer_removed") or "").lower() == "true"
        or str(props.get("lead_phone_dnc") or "").lower() == "true"
    ):
        return True
    pause_raw = (props.get("lead_pause_until") or "").strip()
    if pause_raw:
        try:
            return now < datetime.fromisoformat(pause_raw.replace("Z", "+00:00"))
        except (ValueError, AttributeError):
            return False
    return False


async def is_phone_blocked(phone: str, *, timeout: float = 10.0) -> bool | None:
    """NUMBER-level block check for a single phone, right before a dialer push.

    Looks up every contact carrying the number and returns True if ANY of them
    is removed, phone-DNC or inside an active pause. Returns False when no
    contact blocks it (including a brand-new number), and None when HubSpot
    could not be read — callers must treat None as blocked (fail closed).

    HubSpot tokenizes phone values at spaces, so a suffix search on the raw
    `phone` field misses formatted numbers ("+41 79 123 45 67": 1 of 20 found,
    measured 07.12.2026). The match therefore runs on HubSpot's digit-only
    `hs_searchable_calculated_*` fields (20 of 20; 149 of 150 formatted blocked
    contacts incl. raw fallback) with every plausible national form of the
    number, plus a raw-field suffix search for records without a calculated value.
    """
    if not ACCESS_TOKEN:
        return False
    import re as _re

    digits = _re.sub(r"\D", "", phone or "")
    if not digits:
        return False
    # Calculated fields hold the number without country code ("791234567") or,
    # for "0041 …" input, with it ("41791234567"). Strip 1-3 country-code digits.
    candidates = sorted({digits} | {digits[k:] for k in (1, 2, 3) if len(digits) - k >= 6})
    token = "*" + (digits[-9:] if len(digits) >= 9 else digits)
    props_wanted = [
        "phone", "mobilephone", "hs_searchable_calculated_phone_number",
        "hs_searchable_calculated_mobile_number", "lead_pause_until", "lead_dialer_removed", "lead_phone_dnc",
    ]
    body = {
        "filterGroups": [
            {"filters": [{"propertyName": "hs_searchable_calculated_phone_number", "operator": "IN", "values": candidates}]},
            {"filters": [{"propertyName": "hs_searchable_calculated_mobile_number", "operator": "IN", "values": candidates}]},
            {"filters": [{"propertyName": "phone", "operator": "CONTAINS_TOKEN", "value": token}]},
            {"filters": [{"propertyName": "mobilephone", "operator": "CONTAINS_TOKEN", "value": token}]},
        ],
        "properties": props_wanted,
        "limit": 100,
    }
    try:
        async with httpx.AsyncClient(timeout=timeout) as client:
            r = await client.post(
                f"{HUBSPOT_BASE}/crm/v3/objects/contacts/search", headers=_headers(), json=body,
            )
    except httpx.HTTPError as e:
        logger.warning("is_phone_blocked: HubSpot search error for ...%s: %s", digits[-4:], e)
        return None
    if r.status_code != 200:
        logger.warning("is_phone_blocked: HubSpot search %s for ...%s", r.status_code, digits[-4:])
        return None
    now = datetime.now(tz=timezone.utc)
    suffix = digits[-9:] if len(digits) >= 9 else digits
    for c in r.json().get("results", []):
        p = c.get("properties", {}) or {}
        # Wildcards / candidates can over-match; confirm the record really carries the number.
        carries = any(
            _re.sub(r"\D", "", p.get(f) or "").endswith(suffix) for f in ("phone", "mobilephone")
        ) or any(
            (p.get(f) or "") in candidates
            for f in ("hs_searchable_calculated_phone_number", "hs_searchable_calculated_mobile_number")
        )
        if carries and _phone_record_excluded(p, now):
            return True
    return False


async def fetch_excluded_phone_digits(*, timeout: float = 30.0) -> set[str]:
    """
    Digit-strings (full + last-9 suffix) of every phone whose contact is paused,
    dialer-removed, or phone-DNC.

    NUMBER-level exclusion for the dialer CSV: duplicate contacts can share one
    number in different formats (verified leak 07.07 — one contact paused, its
    duplicate not, so the number re-entered Kevin's CSV). A pause on ANY contact
    must block the NUMBER, not just that contact record.

    Raises ExcludedPhonesUnavailable when a page cannot be read after one retry:
    a partial set would silently let blocked numbers through.
    """
    if not ACCESS_TOKEN:
        return set()
    import asyncio
    import re as _re

    now = datetime.now(tz=timezone.utc)
    digits: set[str] = set()
    # No phone HAS_PROPERTY pre-filter: the excluded contact may carry the
    # number in `mobilephone` only (verified leak 09.07 — 2 paused contacts'
    # numbers re-entered the CSV via a duplicate whose `phone` field matched).
    # Both fields are read client-side below.
    filter_groups = [
        [{"propertyName": "lead_pause_until", "operator": "HAS_PROPERTY"}],
        [{"propertyName": "lead_dialer_removed", "operator": "EQ", "value": "true"}],
        [{"propertyName": "lead_phone_dnc", "operator": "EQ", "value": "true"}],
    ]
    async with httpx.AsyncClient(timeout=timeout) as client:
        after: str | None = None
        while True:
            body: dict[str, Any] = {
                "filterGroups": [{"filters": f} for f in filter_groups],
                "properties": ["phone", "mobilephone", "lead_pause_until", "lead_dialer_removed", "lead_phone_dnc"],
                "limit": 100,
            }
            if after:
                body["after"] = after
            r = None
            last_error = "?"
            for attempt in range(2):
                try:
                    r = await client.post(
                        f"{HUBSPOT_BASE}/crm/v3/objects/contacts/search", headers=_headers(), json=body,
                    )
                except httpx.HTTPError as e:
                    # Timeouts / dropped connections count as a failed page, same as non-200.
                    r = None
                    last_error = type(e).__name__
                    logger.warning(
                        "fetch_excluded_phone_digits: page failed (%s, attempt %d)", last_error, attempt + 1,
                    )
                else:
                    if r.status_code == 200:
                        break
                    last_error = str(r.status_code)
                    logger.warning(
                        "fetch_excluded_phone_digits: page failed (%s, attempt %d): %s",
                        r.status_code, attempt + 1, r.text[:150],
                    )
                await asyncio.sleep(2)
            if r is None or r.status_code != 200:
                raise ExcludedPhonesUnavailable(
                    f"HubSpot search failed ({last_error}) after "
                    f"{len(digits)} digits — block list incomplete"
                )
            j = r.json()
            for c in j.get("results", []):
                p = c.get("properties", {})
                if _phone_record_excluded(p, now):
                    for field in ("phone", "mobilephone"):
                        d = _re.sub(r"\D", "", p.get(field) or "")
                        if d:
                            digits.add(d)
                            if len(d) >= 9:
                                digits.add(d[-9:])
            after = j.get("paging", {}).get("next", {}).get("after")
            if not after:
                break
    return digits


async def poll_completed_calls(
    since_minutes: int = 10,
    *,
    timeout: float = 20.0,
) -> list[dict[str, Any]]:
    """
    Query HubSpot for completed calls created in the last `since_minutes` minutes.

    Returns a list of dicts with contact + call properties — same shape as
    HubSpotCallPayload so call_poller.py can reuse the exact same processing logic.

    Replaces the HubSpot Workflow → "Webhook senden" action (Operations Hub Pro
    required) with a free polling approach via APScheduler.
    """
    if not ACCESS_TOKEN:
        return []

    cutoff_ms = int(
        (datetime.now(tz=timezone.utc).timestamp() - since_minutes * 60) * 1000
    )

    search_body = {
        "filterGroups": [{
            "filters": [
                {"propertyName": "hs_call_status",  "operator": "EQ",  "value": "COMPLETED"},
                {"propertyName": "hs_createdate",   "operator": "GTE", "value": str(cutoff_ms)},
            ]
        }],
        "properties": [
            "hs_call_direction", "hs_call_disposition",
            "hs_call_duration", "hs_timestamp", "hs_createdate",
        ],
        "sorts": [{"propertyName": "hs_createdate", "direction": "DESCENDING"}],
        "limit": 50,
    }

    async with httpx.AsyncClient(timeout=timeout) as client:
        calls_resp = await client.post(
            f"{HUBSPOT_BASE}/crm/v3/objects/calls/search",
            headers=_headers(),
            json=search_body,
        )
        if calls_resp.status_code != 200:
            logger.warning(
                "poll_completed_calls: search failed %s %s",
                calls_resp.status_code, calls_resp.text,
            )
            return []

        calls = calls_resp.json().get("results", [])
        if not calls:
            logger.debug("poll_completed_calls: 0 completed calls in last %dm", since_minutes)
            return []

        import asyncio

        async def _enrich_call(call: dict) -> dict | None:
            """Attach associated contact_id + name to a call object."""
            call_id = call["id"]

            # Get associated contact
            assoc = await client.get(
                f"{HUBSPOT_BASE}/crm/v3/objects/calls/{call_id}/associations/contacts",
                headers=_headers(),
            )
            if assoc.status_code != 200 or not assoc.json().get("results"):
                logger.debug("poll_completed_calls: no contact for call %s", call_id)
                return None

            contact_id = assoc.json()["results"][0]["id"]

            # Get contact name + phone
            firstname, lastname, phone = "", "", ""
            c_resp = await client.get(
                f"{HUBSPOT_BASE}/crm/v3/objects/contacts/{contact_id}",
                headers=_headers(),
                params={"properties": "firstname,lastname,phone"},
            )
            if c_resp.status_code == 200:
                p = c_resp.json().get("properties", {})
                firstname = p.get("firstname", "") or ""
                lastname  = p.get("lastname",  "") or ""
                phone     = p.get("phone",     "") or ""

            props = call.get("properties", {})
            return {
                "call_id":            call_id,
                "contact_id":         contact_id,
                "contact_firstname":  firstname,
                "contact_lastname":   lastname,
                "contact_phone":      phone,
                "hs_call_direction":  props.get("hs_call_direction",  "OUTBOUND"),
                "hs_call_disposition": props.get("hs_call_disposition", ""),
                "hs_call_duration":   int(props.get("hs_call_duration") or 0),
                "hs_timestamp":       props.get("hs_timestamp") or props.get("hs_createdate") or "",
            }

        enriched = await asyncio.gather(
            *[_enrich_call(c) for c in calls],
            return_exceptions=True,
        )

    results = [r for r in enriched if isinstance(r, dict)]
    logger.info("poll_completed_calls: %d/%d calls enriched with contact", len(results), len(calls))
    return results


async def get_contact_events(contact_id: str) -> list[dict[str, Any]]:
    """
    Fetch the latest known sbc_* scores from HubSpot for a contact.
    Useful for batch re-scoring without re-fetching all events.
    """
    properties = [
        "lead_engagement_score", "lead_combined_score",
        "lead_tier", "lead_interest_category", "lead_score_updated_at",
    ]
    params = "&".join(f"properties={p}" for p in properties)

    async with httpx.AsyncClient(timeout=10.0) as client:
        response = await client.get(
            f"{_contact_url(contact_id)}?{params}",
            headers=_headers(),
        )
    response.raise_for_status()
    return response.json().get("properties", {})


async def remove_from_lists(
    contact_id: str,
    *,
    list_ids: list[int] | None = None,
    timeout: float = 10.0,
) -> bool:
    """
    Remove a contact from all known HubSpot scoring lists (triggered on unsubscribe).

    Attempts removal from each scoring list via HubSpot Lists API v3.
    404 (contact not in that list) is treated as success — not an error.
    Returns True if no unexpected errors occurred.

    Accepts either a numeric HubSpot ID or email — resolves email automatically.

    Args:
        list_ids: Override which list IDs to clear. When omitted, falls back to the
                  hardcoded default set (stays in sync with batch/scorer.py LISTS).
                  Pass `[v["hubspot_list_id"] for v in LISTS.values()]` from scorer.py
                  to keep it fully dynamic without circular imports.
    """
    if not ACCESS_TOKEN or not contact_id:
        logger.warning("remove_from_lists: missing token or contact_id")
        return False

    # Fallback: hardcoded IDs matching batch/scorer.py LISTS dict.
    # Override via list_ids parameter to stay in sync automatically.
    _SCORING_LIST_IDS = list_ids or [352, 362, 363, 364, 365, 366, 367, 368, 369, 370]

    removed_count = 0
    error_count = 0

    try:
        async with httpx.AsyncClient(timeout=timeout) as client:
            # Resolve email → numeric HubSpot ID (Lists API requires numeric IDs)
            hs_id = contact_id
            if _is_email(contact_id):
                resolved = await _resolve_hubspot_id(contact_id, client)
                if not resolved:
                    logger.warning("remove_from_lists: contact not found in HubSpot: %s", contact_id)
                    return False
                hs_id = resolved

            for list_id in _SCORING_LIST_IDS:
                try:
                    resp = await client.put(
                        f"{HUBSPOT_BASE}/crm/v3/lists/{list_id}/memberships/remove",
                        headers=_headers(),
                        json={"recordIds": [hs_id]},
                    )
                    if resp.status_code in (200, 204):
                        removed_count += 1
                        logger.debug("remove_from_lists: removed %s from list %s", hs_id, list_id)
                    elif resp.status_code == 404:
                        pass  # Contact not in this list — expected
                    else:
                        error_count += 1
                        logger.warning(
                            "remove_from_lists: list %s returned %s for %s",
                            list_id, resp.status_code, hs_id,
                        )
                except Exception as e:
                    error_count += 1
                    logger.warning("remove_from_lists: error for list %s, contact %s: %s", list_id, hs_id, e)

        logger.info(
            "remove_from_lists: %s removed from %d lists (errors: %d)",
            contact_id, removed_count, error_count,
        )
        return error_count == 0

    except Exception as e:
        logger.error("remove_from_lists: exception for %s: %s", contact_id, e)
        return False


async def batch_add_to_list(
    list_id: int,
    contact_ids: list[str],
    *,
    chunk_size: int = 100,
    timeout: float = 15.0,
) -> int:
    """
    Add a batch of HubSpot contact IDs to a static list via Lists API v3.

    Chunks large lists to stay within API limits.
    Returns number of contacts successfully added.
    """
    if not ACCESS_TOKEN or not contact_ids or not list_id:
        return 0

    added = 0
    url = f"{HUBSPOT_BASE}/crm/v3/lists/{list_id}/memberships/add"

    async with httpx.AsyncClient(timeout=timeout) as client:
        for i in range(0, len(contact_ids), chunk_size):
            chunk = contact_ids[i:i + chunk_size]
            try:
                # HubSpot Lists v3 memberships/add expects a BARE JSON array of
                # record IDs (["123","456"]), NOT an object — wrapping it caused a
                # 400 "Cannot deserialize ArrayList from Object" (pre-existing bug).
                resp = await client.put(
                    url,
                    headers=_headers(),
                    json=chunk,
                )
                if resp.status_code in (200, 204):
                    added += len(chunk)
                    logger.debug("batch_add_to_list: +%d to list %s", len(chunk), list_id)
                else:
                    logger.warning(
                        "batch_add_to_list: list %s chunk %d returned %s: %s",
                        list_id, i // chunk_size, resp.status_code, resp.text[:200],
                    )
            except Exception as e:
                logger.warning("batch_add_to_list: list %s chunk %d error: %s", list_id, i // chunk_size, e)

    logger.info("batch_add_to_list: %d/%d contacts added to list %s", added, len(contact_ids), list_id)
    return added


async def find_contact_by_zoom_meeting(zoom_meeting_id: str) -> str | None:
    """
    Find a HubSpot contact associated with a Zoom meeting.

    HubSpot Meetings store the Zoom join URL in hs_meeting_external_url.
    We search for a meeting containing the Zoom meeting ID, then return
    the associated contact ID.

    Returns contact_id string or None if not found.
    """
    if not ACCESS_TOKEN or not zoom_meeting_id:
        return None

    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            # Search HubSpot meetings where external URL contains the Zoom meeting ID
            r = await client.post(
                f"{HUBSPOT_BASE}/crm/v3/objects/meetings/search",
                headers=_headers(),
                json={
                    "filterGroups": [{
                        "filters": [{
                            "propertyName": "hs_meeting_external_url",
                            "operator": "CONTAINS_TOKEN",
                            "value": zoom_meeting_id,
                        }]
                    }],
                    "properties": ["hs_meeting_external_url", "hs_timestamp"],
                    "limit": 1,
                },
            )

            if r.status_code != 200:
                logger.warning(
                    "find_contact_by_zoom_meeting: search failed %s: %s",
                    r.status_code, r.text[:200],
                )
                return None

            results = r.json().get("results", [])
            if not results:
                logger.info(
                    "find_contact_by_zoom_meeting: no meeting found for zoom_id=%s",
                    zoom_meeting_id,
                )
                return None

            meeting_id = results[0]["id"]

            # Get contact association for this meeting
            assoc = await client.get(
                f"{HUBSPOT_BASE}/crm/v3/objects/meetings/{meeting_id}/associations/contacts",
                headers=_headers(),
            )

            if assoc.status_code != 200:
                logger.warning(
                    "find_contact_by_zoom_meeting: association fetch failed for meeting %s",
                    meeting_id,
                )
                return None

            contacts = assoc.json().get("results", [])
            if not contacts:
                logger.info(
                    "find_contact_by_zoom_meeting: meeting %s has no associated contacts",
                    meeting_id,
                )
                return None

            contact_id = contacts[0]["id"]
            logger.info(
                "find_contact_by_zoom_meeting: zoom_id=%s → meeting=%s → contact=%s",
                zoom_meeting_id, meeting_id, contact_id,
            )
            return contact_id

    except Exception as e:
        logger.error("find_contact_by_zoom_meeting: exception: %s", e)
        return None


async def add_note(
    contact_id: str,
    body: str,
    *,
    timestamp: datetime | None = None,
    timeout: float = 15.0,
) -> str | None:
    """
    Add a Note engagement to a HubSpot contact.

    Returns the created note ID or None on failure.
    Used for Call AI summaries from Zoom recordings.
    """
    if not ACCESS_TOKEN or not contact_id or not body:
        logger.warning("add_note: missing token, contact_id, or body")
        return None

    ts = timestamp or datetime.now(timezone.utc)
    ts_ms = int(ts.timestamp() * 1000)

    try:
        async with httpx.AsyncClient(timeout=timeout) as client:
            # Create the note
            r = await client.post(
                f"{HUBSPOT_BASE}/crm/v3/objects/notes",
                headers=_headers(),
                json={
                    "properties": {
                        "hs_note_body": body,
                        "hs_timestamp": str(ts_ms),
                    }
                },
            )

            if r.status_code not in (200, 201):
                logger.error(
                    "add_note: create failed %s: %s",
                    r.status_code, r.text[:300],
                )
                return None

            note_id = r.json()["id"]

            # Associate note with contact
            assoc = await client.put(
                f"{HUBSPOT_BASE}/crm/v3/objects/notes/{note_id}"
                f"/associations/contacts/{contact_id}/202",
                headers=_headers(),
            )

            if assoc.status_code not in (200, 201):
                logger.warning(
                    "add_note: association failed for note %s → contact %s: %s",
                    note_id, contact_id, assoc.status_code,
                )

            logger.info("add_note: created note %s for contact %s", note_id, contact_id)
            return note_id

    except Exception as e:
        logger.error("add_note: exception for contact %s: %s", contact_id, e)
        return None


async def has_upcoming_hubspot_meeting(
    contact_id: str,
    *,
    lookahead_days: int = 14,
    timeout: float = 15.0,
) -> bool:
    """
    Check if a HubSpot contact has an upcoming meeting (next N days).

    Searches meetings associated with the contact where hs_meeting_start_time
    is in the future (up to lookahead_days ahead). Used to exclude booked leads
    from Aircall calling lists — if they already have a meeting with Kevin,
    there's no need to cold-call them.

    Returns True if at least one upcoming meeting exists.
    """
    if not ACCESS_TOKEN or not contact_id:
        return False

    try:
        async with httpx.AsyncClient(timeout=timeout) as client:
            # Get meetings associated with this contact
            assoc_resp = await client.get(
                f"{HUBSPOT_BASE}/crm/v3/objects/contacts/{contact_id}"
                "/associations/meetings",
                headers=_headers(),
            )

            if assoc_resp.status_code != 200:
                logger.debug(
                    "has_upcoming_hubspot_meeting: assoc fetch failed for %s: %s",
                    contact_id, assoc_resp.status_code,
                )
                return False

            meeting_assocs = assoc_resp.json().get("results", [])
            if not meeting_assocs:
                return False

            now = datetime.now(timezone.utc)
            cutoff = now + timedelta(days=lookahead_days)

            # Check each associated meeting for upcoming start time
            for assoc in meeting_assocs:
                meeting_id = assoc.get("id")
                if not meeting_id:
                    continue

                m_resp = await client.get(
                    f"{HUBSPOT_BASE}/crm/v3/objects/meetings/{meeting_id}",
                    headers=_headers(),
                    params={"properties": "hs_meeting_start_time,hs_meeting_outcome"},
                )
                if m_resp.status_code != 200:
                    continue

                props = m_resp.json().get("properties", {})
                start_raw = props.get("hs_meeting_start_time")
                outcome = (props.get("hs_meeting_outcome") or "").lower()

                # Skip cancelled meetings
                if outcome in ("cancelled", "canceled", "no_show"):
                    continue

                if not start_raw:
                    continue

                try:
                    start_dt = datetime.fromisoformat(
                        start_raw.replace("Z", "+00:00")
                    )
                    if now <= start_dt <= cutoff:
                        logger.info(
                            "has_upcoming_hubspot_meeting: contact %s has meeting %s at %s",
                            contact_id, meeting_id, start_raw,
                        )
                        return True
                except (ValueError, AttributeError):
                    continue

            return False

    except Exception as e:
        logger.warning(
            "has_upcoming_hubspot_meeting: exception for %s: %s", contact_id, e,
        )
        return False


async def get_contact_properties(
    contact_id: str,
    properties: list[str],
    *,
    timeout: float = 10.0,
) -> dict[str, str]:
    """Fetch specific properties for a HubSpot contact. Returns {prop: value}."""
    if not ACCESS_TOKEN:
        return {}
    props_csv = ",".join(properties)
    async with httpx.AsyncClient(timeout=timeout) as client:
        resp = await client.get(
            f"{HUBSPOT_BASE}/crm/v3/objects/contacts/{contact_id}",
            headers=_headers(),
            params={"properties": props_csv},
        )
    if resp.status_code != 200:
        return {}
    return resp.json().get("properties", {})


async def update_contact_properties(
    contact_id: str,
    properties: dict[str, str],
    *,
    timeout: float = 10.0,
) -> bool:
    """Update specific properties on a HubSpot contact. Returns True on success."""
    if not ACCESS_TOKEN:
        return False
    async with httpx.AsyncClient(timeout=timeout) as client:
        resp = await client.patch(
            f"{HUBSPOT_BASE}/crm/v3/objects/contacts/{contact_id}",
            headers=_headers(),
            json={"properties": properties},
        )
    return resp.status_code in (200, 204)


async def get_contact_id(
    *,
    email: str | None = None,
    phone: str | None = None,
    timeout: float = 10.0,
) -> str | None:
    """Resolve a HubSpot contact id by email (preferred) or phone.

    Returns the numeric contact id string, or None if the contact is not in
    HubSpot. Used by the dialer suppression gate to look up a lead's stored
    lifecycle state before a webhook pushes them to the Power Dialer.
    """
    if not ACCESS_TOKEN:
        return None
    if email and _is_email(email):
        async with httpx.AsyncClient(timeout=timeout) as client:
            cid = await _resolve_hubspot_id(email, client)
            if cid:
                return cid
    if phone:
        return await find_contact_by_phone(phone, timeout=timeout)
    return None


async def find_contact_by_phone(phone: str, *, timeout: float = 10.0) -> str | None:
    """
    Search HubSpot contacts by phone number. Returns HubSpot contact ID or None.
    Normalizes phone for search (strips leading + and spaces).
    """
    if not ACCESS_TOKEN or not phone:
        return None
    async with httpx.AsyncClient(timeout=timeout) as client:
        resp = await client.post(
            f"{HUBSPOT_BASE}/crm/v3/objects/contacts/search",
            headers=_headers(),
            json={
                "filterGroups": [
                    {"filters": [{"propertyName": "phone", "operator": "EQ", "value": phone}]}
                ],
                "properties": ["hs_object_id", "email", "phone"],
                "limit": 1,
            },
        )
    if resp.status_code != 200:
        logger.warning("HubSpot phone search failed (%s): %s", resp.status_code, resp.text[:200])
        return None
    results = resp.json().get("results", [])
    if not results:
        return None
    return results[0]["id"]
