"""
Aircall Power Dialer Integration
Pushes scored leads into Kevin's Power Dialer campaign as two virtual lists:

  🔥 Fresh — brand-new opt-in (< 24h), ANY score → call immediately
  🟡 Warm  — Hot + Warm tier (score ≥ 40) → follow-up queue

Cold + Disqualified leads stay in CIO nurturing only — no Aircall push.
Both lists feed the same Power Dialer queue.  Kevin sees the score card
in the contact's 'information' field during the call.

NOTE: Aircall API does NOT support tags on contacts (only on calls).
All routing info (score, tier, funnel, hook) lives in the 'information' field.

Flow:
  1. Create/update Aircall contact with score card in 'information' field
  2. Push phone number into the Closer's Dialer Campaign

Docs: https://developer.aircall.io/api-references/
"""

import asyncio
import base64
import os
import logging
import re
from datetime import datetime, timezone
from typing import Any

import httpx

logger = logging.getLogger(__name__)


class AircallAuthError(Exception):
    """Aircall rejected the credentials (401/403 = invalid API key per its docs).

    Distinct from other HTTP errors because it holds for every request, not one
    lead: the batch stops pushing on the first one instead of walking the queue.
    """

# Retry config for Aircall 429 rate limits (60 req/min)
_MAX_RETRIES = 3
_RETRY_BASE_DELAY = 2.0  # seconds, doubles each retry

AIRCALL_API_ID       = os.environ.get("AIRCALL_API_ID", "")
AIRCALL_API_TOKEN    = os.environ.get("AIRCALL_API_TOKEN", "")
AIRCALL_BASE         = "https://api.aircall.io/v1"
# User V1 endpoints (list/retrieve/create/update a user) are removed on 30.09.2026.
# Dialer campaign, contacts and notes stay on v1 — Aircall publishes no v2 for them.
AIRCALL_BASE_V2      = "https://api.aircall.io/v2"
AIRCALL_CLOSER_USER_ID = os.environ.get("AIRCALL_CLOSER_USER_ID", "")

# Fresh window unified with the scorer (scoring FRESH_WINDOW = 7 days). Aircall's
# own _is_fresh is only a fallback for when the scorer's is_fresh flag isn't passed.
FRESH_WINDOW_HOURS = 7 * 24
# Tiers that qualify for the Aircall Power Dialer (Hot + Warm = "Warm" list)
DIALABLE_TIERS: frozenset[str] = frozenset({"1_hot", "2_warm"})

# Minimum digits after the country code prefix "+" to be a valid number
_PHONE_MIN_DIGITS = 7

# remove_many_from_power_dialer returns this instead of a count when the queue
# could not be read at all. A real count is never negative, so callers and the
# batch report can tell "removed nothing" from "could not look".
QUEUE_UNREADABLE = -1


def _clean_e164(phone: str) -> str:
    """Return a strict E.164 number ('+' followed by 7-15 digits) or '' if it
    cannot be cleaned.

    Strips spaces, dashes, parentheses and stray non-digit characters (e.g.
    data-entry notes like 'FN'); converts a leading '00' international prefix
    to '+'. Aircall rejects malformed numbers, so we always send the cleaned
    form — never the raw value.

    Accepts: +41791234567, "+1 (800) 555-1234", "0041791234567", "+49 176 4794427FN"
    Rejects: "+", "", "abc", "123456" (no + prefix), "+41" (too short)
    """
    if not phone:
        return ""
    p = phone.strip()
    if p.startswith("00"):
        p = "+" + p[2:]
    if not p.startswith("+"):
        return ""
    digits = re.sub(r"\D", "", p)
    if not (_PHONE_MIN_DIGITS <= len(digits) <= 15):  # E.164 max is 15 digits
        return ""
    return "+" + digits


def _validate_phone(phone: str) -> bool:
    """True if `phone` can be cleaned to a valid E.164 number (see _clean_e164)."""
    return bool(_clean_e164(phone))


def _is_fresh(created_at: datetime | None) -> bool:
    """True if lead opted in within the last 24 hours."""
    if not created_at:
        return False
    age_hours = (datetime.now(timezone.utc) - created_at).total_seconds() / 3600
    return age_hours < FRESH_WINDOW_HOURS


def _should_dial(
    score: float,
    created_at: datetime | None = None,
    lead_tier: str = "",
    is_fresh: bool = False,
) -> bool:
    """Decide if lead qualifies for the Power Dialer.

    Booked: has meeting with Kevin                     → never dial.
    Fresh list: scorer marked fresh OR opted in <24h   → always dial.
    Warm list:  tier is 1_hot or 2_warm                → dial.
    Cold/Disqualified: CIO nurturing only              → skip.
    Below score 30: not worth calling                  → skip.
    """
    # Booked or disqualified leads must NEVER be dialled — checked FIRST so a
    # freshness signal can never override a hard exclusion. (The full DNC/pause
    # gating lives in dialer_gate + the batch path; this is defense-in-depth.)
    if lead_tier in ("0_booked", "4_disqualified"):
        return False
    # Accept scorer's freshness signal OR Aircall's own check (both 7-day window)
    if is_fresh or _is_fresh(created_at):
        return True
    # Score < 30 never goes to Aircall
    if score < 30:
        return False
    return lead_tier in DIALABLE_TIERS


def _classify_list(created_at: datetime | None) -> str:
    """Return which virtual list this lead belongs to: 'fresh' or 'warm'."""
    return "fresh" if _is_fresh(created_at) else "warm"


# NOTE: Aircall API does NOT support tags on contacts (only on calls).
# All routing info (score, tier, funnel, hook) is written to the 'information' field
# which Kevin sees during calls in the Power Dialer.


def _headers() -> dict[str, str]:
    credentials = base64.b64encode(
        f"{AIRCALL_API_ID}:{AIRCALL_API_TOKEN}".encode()
    ).decode()
    return {
        "Accept":        "application/json",
        "Content-Type":  "application/json",
        "Authorization": f"Basic {credentials}",
    }


async def _aircall_request(
    client: httpx.AsyncClient,
    method: str,
    url: str,
    **kwargs: Any,
) -> httpx.Response:
    """Make an Aircall API request with retry on 429 (rate limit)."""
    for attempt in range(_MAX_RETRIES + 1):
        response = await getattr(client, method)(url, headers=_headers(), **kwargs)
        if response.status_code != 429 or attempt == _MAX_RETRIES:
            return response
        # Exponential backoff: 2s, 4s, 8s
        delay = _RETRY_BASE_DELAY * (2 ** attempt)
        logger.warning(
            "Aircall 429 rate limit — retry %d/%d in %.0fs",
            attempt + 1, _MAX_RETRIES, delay,
        )
        await asyncio.sleep(delay)
    return response  # unreachable but keeps type checker happy


def _build_call_info(
    score: float,
    lead_tier: str,
    interest_category: str | None,
    created_at: datetime | None,
    existing_notes: str = "",
) -> str:
    """Build the Aircall contact 'information' field shown during calls.

    Prepends a one-line summary so Kevin immediately sees context:
      🔥 HOT | Score: 75 | Hypnose | Fresh (<24h)
      ─────────────────────────────
      [existing HubSpot notes]
    """
    _TIER_EMOJI = {"0_booked": "📅 BOOKED", "1_hot": "🔥 HOT", "2_warm": "🟡 WARM", "3_cold": "❄️ COLD", "4_disqualified": "🚫 DQ"}
    _INTEREST_LABEL = {"hypnose": "Hypnose", "meditation": "Meditation", "lifecoach": "Life Coaching"}

    tier_label = _TIER_EMOJI.get(lead_tier, lead_tier.upper())
    interest_label = _INTEREST_LABEL.get(interest_category or "", interest_category or "")
    fresh_label = " | 🆕 Fresh (<7d)" if _is_fresh(created_at) else ""

    parts = [f"{tier_label} | Score: {int(score)}"]
    if interest_label:
        parts.append(interest_label)
    header = " | ".join(parts) + fresh_label

    separator = "\n─────────────────────────\n"
    if existing_notes:
        return f"{header}{separator}{existing_notes}"
    return header


def dialer_push_enabled() -> bool:
    """Auto-push into Kevin's Power Dialer. OFF unless AIRCALL_DIALER_PUSH_ENABLED is on.

    Sandro 15.12.2026: "schalte den power dialer aus ... das automatische
    reinladen der leads bei kevin in aircall". Kevin dialled 0 numbers from the
    last four campaigns (30.11.-14.12.). Removal from the dialer stays active.
    Read at call time so a Railway variable switches it back on without a deploy.
    """
    return os.environ.get("AIRCALL_DIALER_PUSH_ENABLED", "").strip().lower() in ("1", "true", "on", "yes")


async def add_to_power_dialer(
    lead: dict[str, Any],
    *,
    score: float = 0,
    created_at: datetime | None = None,
    is_fresh: bool = False,
    interest_category: str | None = None,
    lead_tier: str = "",
    list_key: str = "",
    excluded_digits: set[str] | None = None,
    timeout: float = 10.0,
) -> dict[str, Any] | None:
    """
    Push a lead into the Closer's Aircall Power Dialer campaign.

    list_key: key from LISTS dict (e.g. 'hc-fresh', 'eignungscheck').
              Used as primary tag on the Aircall contact so Kevin can
              filter by list in the Power Dialer.
    excluded_digits: number-level block list from fetch_excluded_phone_digits
              (batch passes it once per run). When None, the number is checked
              live against HubSpot right before the push.

    lead must contain: phone, firstname, lastname, email
    Returns None if not qualified (cold/disqualified and not fresh) or if the
    number is blocked (paused / removed / DNC on ANY contact carrying it), or
    the block state could not be read (fail closed).
    While dialer_push_enabled() is False the contact and its card are still
    written, but the number is not loaded into the dialer and None is returned.
    """
    if not AIRCALL_API_ID or not AIRCALL_API_TOKEN:
        raise EnvironmentError("AIRCALL_API_ID and AIRCALL_API_TOKEN must be set")
    if not AIRCALL_CLOSER_USER_ID:
        raise EnvironmentError("AIRCALL_CLOSER_USER_ID must be set")

    if not _should_dial(score, created_at, lead_tier, is_fresh=is_fresh):
        logger.debug(
            "Aircall: score %.0f too low, not fresh (is_fresh=%s) — skipping %s",
            score, is_fresh, lead.get("email"),
        )
        return None

    phone = _clean_e164(lead.get("phone", ""))
    if not phone:
        logger.warning(
            "Aircall: invalid/uncleanable phone '%s' for %s — skipping push to avoid 400",
            lead.get("phone"), lead.get("email"),
        )
        return None
    # Use the cleaned E.164 number everywhere downstream (contact upsert + dialer push),
    # never the raw value — Aircall rejects malformed numbers (e.g. '+41', '...FN').
    lead = {**lead, "phone": phone}

    # Number-level block check at the single push choke point (REVIEW 07.12. H2):
    # every path into the dialer (batch, realtime/WhatsApp webhooks, CIO custom
    # batch, /score) passes here. A pause / removal / DNC on ANY contact that
    # carries this number keeps it out — the CSV already filters per number,
    # the push did not (15 of 141 numbers in campaign 8332768 were blocked).
    if excluded_digits is not None:
        digits = re.sub(r"\D", "", phone)
        blocked: bool | None = digits in excluded_digits or digits[-9:] in excluded_digits
    else:
        from integrations.hubspot import is_phone_blocked
        blocked = await is_phone_blocked(phone)
    if blocked is None:
        logger.warning(
            "Aircall: block state unreadable for %s — not pushing (fail closed)", lead.get("email"),
        )
        return None
    if blocked:
        logger.info(
            "Aircall: number of %s is blocked (paused/removed/DNC) — not pushing", lead.get("email"),
        )
        return None

    # Use pre-built card from scorer if provided (V1: includes Kauf, Naechstes Produkt, Hook).
    # Fall back to _build_call_info header if no card was passed.
    existing_notes = lead.get("notes", "")
    if existing_notes and all(
        kw in existing_notes for kw in ("Hook:", "Ziel:")
    ):
        # Card built by _build_aircall_card() in scorer.py (has Hook + Ziel) — use as-is.
        # Old WhatsApp bot cards have "Score:" but NOT "Hook:"/"Ziel:" → they get overwritten.
        call_info = existing_notes
    else:
        call_info = _build_call_info(
            score=score,
            lead_tier=lead_tier,
            interest_category=interest_category,
            created_at=created_at,
            existing_notes=existing_notes,
        )
    lead_with_info = {**lead, "notes": call_info}

    # Use shared client for both calls (connection reuse + retry on 429)
    # NOTE: Aircall API does NOT support tags on contacts — only on calls.
    # All routing info (score, tier, funnel) lives in the 'information' field.
    async with httpx.AsyncClient(timeout=timeout) as client:
        try:
            # Step 1: Create/update contact with call info in information field
            contact_id = await _upsert_contact(client, lead_with_info)

            # Step 2: Write scorer card as a NOTE on the contact
            # Notes appear directly in the Aircall UI panel (visible during calls)
            # The information field is hidden in Power Dialer view
            if contact_id and call_info:
                await _write_contact_note(client, contact_id, call_info, lead.get("email", ""))

            # Step 3: Push phone number into Closer's dialer campaign — only when
            # the auto-push switch is on (off since 15.12.2026, Sandro).
            if not dialer_push_enabled():
                logger.debug("Aircall: dialer auto-push is off — card written, not loading %s", lead.get("email"))
                return None
            return await _push_to_dialer_campaign(client, lead)
        except httpx.HTTPStatusError as e:
            if e.response is not None and e.response.status_code in (401, 403):
                raise AircallAuthError(str(e)) from e
            raise


async def _upsert_contact(
    client: httpx.AsyncClient,
    lead: dict[str, Any],
) -> str:
    """Create or update an Aircall contact. Returns the Aircall contact ID.

    Search-first approach: looks up the contact by phone/email before creating.
    If found → PUT (update info). If not found → POST (create new).

    NOTE: Aircall API does NOT support tags on contacts (only on calls).
    All routing info lives in the 'information' field (score, tier, funnel, hook).
    """
    phone = lead.get("phone", "")
    email = lead.get("email", "")
    if not phone:
        raise ValueError(f"No phone number for lead {email}")

    # Step 1: Search for existing contact by phone or email
    existing_id: str | None = None
    for query in (phone, email):
        if not query:
            continue
        try:
            search_resp = await _aircall_request(
                client, "get",
                f"{AIRCALL_BASE}/contacts/search",
                params={"phone_number": query} if query == phone else {"email": query},
            )
            if search_resp.status_code == 200:
                contacts = search_resp.json().get("contacts", [])
                if contacts:
                    existing_id = str(contacts[0].get("id", ""))
                    break
        except Exception:
            pass  # Search failure is non-fatal — fall through to POST

    payload: dict[str, Any] = {
        "first_name":    lead.get("firstname", ""),
        "last_name":     lead.get("lastname", ""),
        "information":   lead.get("notes", ""),
    }

    if existing_id:
        # Step 2a: PUT existing contact (update info)
        response = await _aircall_request(
            client, "put", f"{AIRCALL_BASE}/contacts/{existing_id}",
            json=payload,
        )
        if response.status_code in (200, 201):
            logger.info("Aircall: updated contact %s → id=%s", email, existing_id)
            return existing_id
        else:
            logger.warning(
                "Aircall: PUT failed for %s (id=%s): %s — falling through to POST",
                email, existing_id, response.status_code,
            )

    # Step 2b: POST new contact (no existing found, or PATCH failed)
    payload["phone_numbers"] = [{"label": "mobile", "value": phone}]
    payload["emails"] = [{"label": "work", "value": email}]

    response = await _aircall_request(
        client, "post", f"{AIRCALL_BASE}/contacts", json=payload,
    )

    if response.status_code not in (200, 201):
        logger.error(
            "Aircall: contact create failed for %s: %s %s",
            email, response.status_code, response.text,
        )
        response.raise_for_status()

    contact_id = str(response.json().get("contact", {}).get("id", ""))
    logger.info("Aircall: created contact %s → id=%s", email, contact_id)

    return contact_id


async def _write_contact_note(
    client: httpx.AsyncClient,
    contact_id: str,
    content: str,
    email: str = "",
) -> None:
    """
    Write a note on an Aircall contact. Notes appear directly in Kevin's
    call panel — unlike the 'information' field which is hidden in Power Dialer.

    Aircall API: POST /v1/contacts/{id}/notes
    Docs: https://developer.aircall.io/api-references/#create-a-note

    The note is prefixed with a timestamp marker so the batch scorer can
    detect and replace stale notes on subsequent runs.
    """
    # Marker to identify scorer-generated notes (for dedup on re-runs)
    marker = "── Lead Score Card ──"
    timestamped = f"{marker}\n{content}"

    try:
        # First: check existing notes and remove old scorer note if present
        notes_resp = await _aircall_request(
            client, "get", f"{AIRCALL_BASE}/contacts/{contact_id}/notes",
        )
        if notes_resp.status_code == 200:
            existing_notes = notes_resp.json().get("notes", [])
            for note in existing_notes:
                if marker in (note.get("content") or ""):
                    note_id = note.get("id")
                    if note_id:
                        await _aircall_request(
                            client, "delete",
                            f"{AIRCALL_BASE}/contacts/{contact_id}/notes/{note_id}",
                        )
                        logger.debug("Aircall: deleted old scorer note %s for %s", note_id, email)

        # Create fresh note with current card
        resp = await _aircall_request(
            client, "post",
            f"{AIRCALL_BASE}/contacts/{contact_id}/notes",
            json={"content": timestamped},
        )

        if resp.status_code in (200, 201):
            logger.info("Aircall: wrote scorer note for %s (contact %s)", email, contact_id)
        else:
            logger.warning(
                "Aircall: note write failed for %s: %s %s",
                email, resp.status_code, resp.text,
            )
    except Exception as e:
        # Note write is best-effort — don't fail the entire push
        logger.warning("Aircall: note write error for %s: %s", email, e)


async def _push_to_dialer_campaign(
    client: httpx.AsyncClient,
    lead: dict[str, Any],
) -> dict[str, Any]:
    """Push a phone number into the Closer's Dialer Campaign."""
    phone = lead.get("phone", "")

    response = await _aircall_request(
        client, "post",
        f"{AIRCALL_BASE}/users/{AIRCALL_CLOSER_USER_ID}/dialer_campaign/phone_numbers",
        json={"phone_numbers": [phone]},
    )

    # 404 = "User has no active campaign" (Aircall docs). Adding needs one, so
    # create it with this number. Seen 02.10.2026: Kevin had none after 68 days
    # of a dead key, every push would have failed with the new key too.
    if response.status_code == 404:
        logger.warning("Aircall: user %s has no active dialer campaign — creating it", AIRCALL_CLOSER_USER_ID)
        response = await _aircall_request(
            client, "post",
            f"{AIRCALL_BASE}/users/{AIRCALL_CLOSER_USER_ID}/dialer_campaign",
            json={"phone_numbers": [phone]},
        )

    # Aircall answers 200/201 or 204 (accepted, no body) — all are success.
    if response.status_code not in (200, 201, 204):
        # 422 with "already imported" is OK — number already in campaign
        if response.status_code == 422 and "already imported" in response.text:
            logger.info("Aircall: %s already in dialer campaign — skipping", lead.get("email"))
            return {"status": "already_imported", "phone": phone}

        logger.error(
            "Aircall: dialer campaign push failed for %s: %s %s",
            lead.get("email"), response.status_code, response.text,
        )
        response.raise_for_status()

    logger.info("Aircall: pushed %s to Closer's dialer campaign (user %s)", lead.get("email"), AIRCALL_CLOSER_USER_ID)
    return {"status": "added", "phone": phone}


async def _get_dialer_queue(client: httpx.AsyncClient) -> list[dict[str, Any]] | None:
    """Fetch all numbers currently in the Closer's dialer campaign.

    Returns a list of {"id": int, "number": str(digits, no '+'), "called": bool}.
    The v1 endpoint returns every number on a single page under the 'numbers'
    key (verified 2026-06-30 against Kevin's live Classic campaign).

    Returns None when the queue could NOT be read (any non-200). That is a
    different fact from an empty queue and must stay distinguishable: this used
    to return [], so callers concluded "the number is not queued" from a request
    that never saw the queue. With the key dead since 18.07.2026 every call 403s,
    and four weeks of runs reported a working removal path on that basis.

    404 is the one non-200 that IS a measured answer: Aircall defines it as
    "User has no active campaign", so there is no queue and nothing in it.
    """
    resp = await _aircall_request(
        client, "get",
        f"{AIRCALL_BASE}/users/{AIRCALL_CLOSER_USER_ID}/dialer_campaign/phone_numbers",
        params={"per_page": 50},
    )
    if resp.status_code == 404:
        logger.info("Aircall: user %s has no active dialer campaign — queue empty", AIRCALL_CLOSER_USER_ID)
        return []
    if resp.status_code != 200:
        logger.warning("Aircall: dialer queue fetch failed: %s %s", resp.status_code, resp.text[:200])
        return None
    body = resp.json()
    return body.get("numbers") or body.get("phone_numbers") or []


def _find_number_id(queue: list[dict[str, Any]], phone: str) -> int | None:
    """Resolve a phone number to its dialer-queue entry id.

    Matches on the full digit string first. Falls back to the last 9 digits
    ONLY when exactly one queue entry matches — an ambiguous match (two numbers
    sharing the same 9-digit suffix, e.g. across countries) is refused so we
    never remove the wrong person from Kevin's queue.
    """
    d = re.sub(r"\D", "", phone or "")
    if not d:
        return None
    full = [n for n in queue if re.sub(r"\D", "", n.get("number", "")) == d]
    if len(full) == 1:
        return full[0].get("id")
    if full:
        logger.warning("Aircall: %s matches %d queue entries by full digits — skipping remove (ambiguous)", phone, len(full))
        return None
    if len(d) >= 9:
        suffix = d[-9:]
        last9 = [n for n in queue if re.sub(r"\D", "", n.get("number", "")).endswith(suffix)]
        if len(last9) == 1:
            return last9[0].get("id")
        if last9:
            logger.warning("Aircall: %s ambiguous last-9 match (%d entries) — skipping remove", phone, len(last9))
    return None


async def remove_from_power_dialer(
    phone: str,
    *,
    timeout: float = 10.0,
) -> bool:
    """
    Remove a phone number from the Closer's Aircall Power Dialer campaign.
    Called when a lead unsubscribes or is marked as "do not contact".

    The v1 API removes by the per-number id (DELETE .../phone_numbers/{id}),
    NOT by phone string — so we fetch the queue, resolve the id, then delete.
    A 404/empty match means the number is not in the queue → returns False
    (nothing removed). We no longer treat a missing number as success, which
    previously masked the fact that removal never actually worked.
    """
    if not AIRCALL_API_ID or not AIRCALL_API_TOKEN or not AIRCALL_CLOSER_USER_ID:
        logger.warning("Aircall: credentials missing — cannot remove from Power Dialer")
        return False

    if not phone:
        logger.warning("Aircall: no phone number provided for removal")
        return False

    try:
        async with httpx.AsyncClient(timeout=timeout) as client:
            queue = await _get_dialer_queue(client)
            if queue is None:
                logger.error(
                    "Aircall: queue unreadable — cannot remove %s. The number may still "
                    "be callable in Kevin's dialer.",
                    phone,
                )
                return False
            number_id = _find_number_id(queue, phone)
            if number_id is None:
                logger.info("Aircall: %s not in Power Dialer queue — nothing to remove", phone)
                return False
            response = await _aircall_request(
                client, "delete",
                f"{AIRCALL_BASE}/users/{AIRCALL_CLOSER_USER_ID}/dialer_campaign/phone_numbers/{number_id}",
            )

        if response.status_code in (200, 204):
            logger.info("Aircall: removed %s (id=%s) from Power Dialer (user %s)", phone, number_id, AIRCALL_CLOSER_USER_ID)
            return True
        logger.error(
            "Aircall: failed to remove %s (id=%s) from Power Dialer: %s %s",
            phone, number_id, response.status_code, response.text,
        )
        return False

    except Exception as e:
        logger.error("Aircall: exception while removing %s from Power Dialer: %s", phone, e)
        return False


async def remove_many_from_power_dialer(
    phones: set[str],
    *,
    timeout: float = 30.0,
) -> int:
    """
    Remove multiple phones from the Closer's dialer queue, fetching the queue
    ONCE (no N×GET). Used by the batch to actively pull hard-excluded leads
    (paused / removed / booked / DNC) out of Kevin's dialer instead of only
    declining to re-add them.

    Guardrail: refuses to run if the target set exceeds half the queue (and at
    least 20) — a mass-removal of that size signals a logic bug, not real
    exclusions, so we abort and alert rather than wipe Kevin's queue.

    Returns the count actually removed (confirmed 200/204), or QUEUE_UNREADABLE
    when the queue could not be read — the batch must not print that as "0
    removed", which reads like a clean run with nothing to do.
    """
    if not (AIRCALL_API_ID and AIRCALL_API_TOKEN and AIRCALL_CLOSER_USER_ID) or not phones:
        return 0

    removed = 0
    try:
        async with httpx.AsyncClient(timeout=timeout) as client:
            queue = await _get_dialer_queue(client)
            if queue is None:
                logger.error(
                    "Aircall: queue unreadable — %d hard-excluded number(s) could NOT be "
                    "removed and may still be callable in Kevin's dialer.",
                    len(phones),
                )
                return QUEUE_UNREADABLE
            if not queue:
                return 0
            # Resolve queue matches FIRST, then guardrail on the ACTUAL match
            # count. The excluded set legitimately contains every paused/DNC
            # lead in HubSpot (hundreds, most not in the queue at all) — sizing
            # the guardrail on the raw set made it fire every run and killed
            # batch removal entirely (seen live 03.07: 484 targets vs 385 queue).
            matches: dict[int, str] = {}
            for phone in phones:
                number_id = _find_number_id(queue, phone)
                if number_id is not None:
                    matches[number_id] = phone
            if len(matches) > max(20, len(queue) // 2):
                logger.error(
                    "Aircall: remove_many REFUSING — %d queue matches vs queue %d (>50%%). "
                    "Aborting to avoid mass-removal; investigate the exclusion logic.",
                    len(matches), len(queue),
                )
                return 0
            for number_id, phone in matches.items():
                resp = await _aircall_request(
                    client, "delete",
                    f"{AIRCALL_BASE}/users/{AIRCALL_CLOSER_USER_ID}/dialer_campaign/phone_numbers/{number_id}",
                )
                if resp.status_code in (200, 204):
                    removed += 1
                    logger.info("Aircall: batch-removed %s (id=%s) from Power Dialer", phone, number_id)
                else:
                    logger.warning(
                        "Aircall: batch-remove failed %s (id=%s): %s %s",
                        phone, number_id, resp.status_code, resp.text[:150],
                    )
    except Exception as e:
        logger.error("Aircall: remove_many exception: %s", e)

    logger.info("Aircall: remove_many removed %d/%d hard-excluded numbers", removed, len(phones))
    return removed


async def log_call_outcome(
    phone: str,
    outcome: str,
    contact_name: str = "",
    *,
    timeout: float = 10.0,
) -> None:
    """
    Append the call outcome to an Aircall contact's information field.

    Looks up the contact by phone number (Aircall search API), then prepends
    a timestamped outcome line so Kevin sees the latest result at the top.
    Silently skips when the contact is not in Aircall (e.g. lead not yet in
    the power dialer) or when credentials are missing.
    """
    if not AIRCALL_API_ID or not AIRCALL_API_TOKEN or not phone:
        return

    async with httpx.AsyncClient(timeout=timeout) as client:
        # Step 1: Find the Aircall contact by phone number
        search_resp = await _aircall_request(
            client, "get", f"{AIRCALL_BASE}/contacts",
            params={"phone_number": phone, "order": "desc", "order_by": "created_at", "per_page": 1},
        )

        if search_resp.status_code != 200:
            logger.warning(
                "Aircall: contact search failed for phone %s: %s — %s",
                phone, search_resp.status_code, search_resp.text[:200],
            )
            return

        contacts = search_resp.json().get("contacts", [])
        if not contacts:
            logger.debug("Aircall: phone %s not in Aircall — skipping outcome log", phone)
            return

        aircall_id    = contacts[0].get("id")
        existing_info = contacts[0].get("information", "") or ""

        # Step 2: Prepend outcome entry so newest result is at the top
        ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
        new_entry    = f"[{ts}] {outcome}"
        updated_info = f"{new_entry}\n{existing_info}".strip()

        # Step 3: PATCH contact with updated information field
        update_resp = await _aircall_request(
            client, "put", f"{AIRCALL_BASE}/contacts/{aircall_id}",
            json={"information": updated_info},
        )

    if update_resp.status_code not in (200, 201):
        logger.warning(
            "Aircall: outcome log failed for %s (id=%s): %s %s",
            phone, aircall_id, update_resp.status_code, update_resp.text,
        )
    else:
        logger.info(
            "Aircall: outcome logged for %s (id=%s) → %s",
            contact_name or phone, aircall_id, outcome,
        )
