"""
Slack Alert Integration
Posts Hot Lead notifications, decay alerts, and batch health reports
to Slack channels via Incoming Webhooks.
"""

import os
import logging
from dataclasses import dataclass, field
from typing import Any

import httpx

# Sentinel for "the dialer queue could not be read" — defined next to the code
# that produces it so there is one definition, not two that can drift apart.
from integrations.aircall import QUEUE_UNREADABLE

logger = logging.getLogger(__name__)

SLACK_WEBHOOK_URL       = os.environ.get("SLACK_WEBHOOK_URL", "")
SLACK_CALLS_WEBHOOK_URL = os.environ.get("SLACK_CALLS_WEBHOOK_URL", "")
# Falls back to hot-lead webhook if no dedicated channel is configured
SLACK_DECAY_WEBHOOK_URL = os.environ.get("SLACK_DECAY_WEBHOOK_URL", "") or SLACK_WEBHOOK_URL
# HubSpot portal ID — required to build direct contact deep-links
HUBSPOT_PORTAL_ID       = os.environ.get("HUBSPOT_PORTAL_ID", "")

# Tier rank for comparing decay direction — higher number = worse tier
TIER_ORDER: dict[str, int] = {
    "1_hot":          1,
    "2_warm":         2,
    "3_cold":         3,
    "4_disqualified": 4,
}

TIER_EMOJI = {
    "1_hot":          "🔥",
    "2_warm":         "🟡",
    "3_cold":         "🔵",
    "4_disqualified": "⛔",
}

CATEGORY_LABEL = {
    "hypnose":   "Hypnosecoach-Ausbildung",
    "lifecoach": "Lifecoach-Ausbildung",
    "meditation": "Meditationscoach-Ausbildung",
}


def _build_hot_lead_message(
    lead: dict[str, Any],
    combined_score: float,
    lead_tier: str,
    interest_category: str | None,
) -> dict[str, Any]:
    name = f"{lead.get('firstname', '')} {lead.get('lastname', '')}".strip() or "Unbekannt"
    email = lead.get("email", "–")
    phone = lead.get("phone", "–")
    emoji = TIER_EMOJI.get(lead_tier, "❓")
    tier_label = {"1_hot": "Hot", "2_warm": "Warm", "3_cold": "Cold", "4_disqualified": "Disqualifiziert"}.get(lead_tier, lead_tier)
    category = CATEGORY_LABEL.get(interest_category or "", interest_category or "Unbekannt")
    engagement = lead.get("engagement_score", 0)
    wa_contribution = max(0, int(combined_score) - int(engagement))
    contact_id = lead.get("contact_id", "")
    funnel_source = lead.get("funnel_source", "")
    is_fresh = lead.get("is_fresh", False)
    fresh_badge = " ⚡ FRISCH" if is_fresh else ""

    # Score breakdown line
    score_breakdown = f"Engagement: {engagement} | WA-Bonus: +{wa_contribution}"

    blocks: list[dict] = [
        {
            "type": "header",
            "text": {"type": "plain_text", "text": f"{emoji} {tier_label} Lead: {name}{fresh_badge}"},
        },
        {
            "type": "section",
            "fields": [
                {"type": "mrkdwn", "text": f"*Score:*\n{combined_score:.0f} Punkte"},
                {"type": "mrkdwn", "text": f"*Interesse:*\n{category}"},
                {"type": "mrkdwn", "text": f"*Quelle:*\n{funnel_source or 'organisch/CIO'}"},
            ],
        },
        {
            "type": "section",
            "fields": [
                {"type": "mrkdwn", "text": f"*E-Mail:*\n{email}"},
                {"type": "mrkdwn", "text": f"*Telefon:*\n{phone}"},
            ],
        },
        {
            "type": "context",
            "elements": [{"type": "mrkdwn", "text": f"📊 Score-Breakdown: {score_breakdown}"}],
        },
        {
            "type": "section",
            "text": {
                "type": "mrkdwn",
                "text": "➡️ *Speed-to-Lead:* Lead wurde automatisch in den Aircall Power Dialer eingetragen.",
            },
        },
    ]

    # HubSpot deep-link button
    if contact_id and HUBSPOT_PORTAL_ID:
        blocks.append({
            "type": "actions",
            "elements": [{
                "type": "button",
                "text": {"type": "plain_text", "text": "📋 In HubSpot öffnen"},
                "url": f"https://app.hubspot.com/contacts/{HUBSPOT_PORTAL_ID}/contact/{contact_id}",
                "action_id": "open_hubspot_hot_lead",
            }],
        })

    blocks.append({"type": "divider"})
    return {"blocks": blocks}



def _build_decay_message(
    name: str,
    email: str,
    old_tier: str,
    new_tier: str,
    old_score: float,
    new_score: float,
    interest_category: str | None,
) -> dict[str, Any]:
    old_emoji = TIER_EMOJI.get(old_tier, "❓")
    new_emoji = TIER_EMOJI.get(new_tier, "❓")
    old_label = {"1_hot": "Hot", "2_warm": "Warm", "3_cold": "Cold", "4_disqualified": "Disqualifiziert"}.get(old_tier, old_tier)
    new_label = {"1_hot": "Hot", "2_warm": "Warm", "3_cold": "Cold", "4_disqualified": "Disqualifiziert"}.get(new_tier, new_tier)
    category  = CATEGORY_LABEL.get(interest_category or "", interest_category or "Unbekannt")

    return {
        "blocks": [
            {
                "type": "header",
                "text": {"type": "plain_text", "text": f"📉 Score Decay: {name}"},
            },
            {
                "type": "section",
                "fields": [
                    {"type": "mrkdwn", "text": f"*Tier:*\n{old_emoji} {old_label} → {new_emoji} {new_label}"},
                    {"type": "mrkdwn", "text": f"*Score:*\n{old_score:.0f} → {new_score:.0f}"},
                    {"type": "mrkdwn", "text": f"*Interesse:*\n{category}"},
                    {"type": "mrkdwn", "text": f"*E-Mail:*\n{email}"},
                ],
            },
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": (
                        "⏳ *Frische-Fenster abgelaufen.* Lead ist nicht mehr frisch — Score unverändert, aber Tier-Downgrade wegen abgelaufenem Fresh-Bonus."
                        if abs(new_score - old_score) < 1
                        else "⚠️ *Score-Rückgang durch Inaktivität.* Lead hat sich länger nicht mehr gemeldet — Re-Aktivierungskampagne prüfen oder aus der Calling-Queue entfernen."
                    ),
                },
            },
            {"type": "divider"},
        ]
    }


async def send_decay_alert(
    name: str,
    email: str,
    old_tier: str,
    new_tier: str,
    old_score: float,
    new_score: float,
    interest_category: str | None = None,
    *,
    timeout: float = 5.0,
) -> None:
    """
    Post a tier-decay notification to Slack.
    Fires when the batch scorer detects a contact has dropped a tier due to inactivity.
    Uses SLACK_DECAY_WEBHOOK_URL (falls back to SLACK_WEBHOOK_URL if not set).
    """
    if not SLACK_DECAY_WEBHOOK_URL:
        logger.warning("SLACK_DECAY_WEBHOOK_URL not set — skipping decay alert")
        return

    message = _build_decay_message(name, email, old_tier, new_tier, old_score, new_score, interest_category)

    async with httpx.AsyncClient(timeout=timeout) as client:
        response = await client.post(SLACK_DECAY_WEBHOOK_URL, json=message)

    if response.status_code != 200:
        logger.error("Slack decay alert failed: %s %s", response.status_code, response.text)
    else:
        logger.info(
            "Slack decay alert sent for %s: %s → %s (%.0f → %.0f)",
            email, old_tier, new_tier, old_score, new_score,
        )


async def send_hot_lead_alert(
    lead: dict[str, Any],
    combined_score: float,
    lead_tier: str,
    interest_category: str | None,
    *,
    timeout: float = 5.0,
) -> None:
    """
    Post a formatted Hot Lead alert to Slack.
    Silently skips if SLACK_WEBHOOK_URL is not configured.
    """
    if not SLACK_WEBHOOK_URL:
        logger.warning("SLACK_WEBHOOK_URL not set — skipping Slack alert")
        return

    message = _build_hot_lead_message(lead, combined_score, lead_tier, interest_category)

    async with httpx.AsyncClient(timeout=timeout) as client:
        response = await client.post(SLACK_WEBHOOK_URL, json=message)

    if response.status_code != 200:
        logger.error("Slack alert failed: %s %s", response.status_code, response.text)
    else:
        logger.info("Slack Hot Lead alert sent for %s (score=%.0f)", lead.get("email"), combined_score)


# ---------------------------------------------------------------------------
# Batch health report
# ---------------------------------------------------------------------------

@dataclass
class BatchRunStats:
    """Metrics collected during run_batch_scoring() — passed to send_batch_report()."""
    leads_fetched: int = 0
    leads_processed: int = 0
    hs_updates_ok: int = 0
    hs_chunk_errors: int = 0          # HubSpot batch chunks that returned non-2xx
    hs_error_samples: list[str] = field(default_factory=list)   # first 2 error msgs
    aircall_pushed: int = 0
    aircall_rejected: int = 0
    aircall_push_disabled: bool = False  # AIRCALL_DIALER_PUSH_ENABLED off: cards written, dialer not loaded
    aircall_push_off_skipped: int = 0    # queued leads not loaded because the switch is off
    aircall_queued: int = 0           # leads queued for the Aircall push this run
    aircall_push_error_sample: str | None = None  # first push failure reason (e.g. 404)
    aircall_push_errors: int = 0      # leads whose Aircall write raised this run
    aircall_auth_failed: bool = False  # Aircall rejected the key (401/403)
    aircall_removed: int = 0          # hard-excluded leads pulled from the live dialer queue this run
    aircall_window_skipped: int = 0   # queued leads not pushed because outside the 9-20 call window
    aircall_auth_skipped: int = 0     # leads not tried because Aircall rejected the key (401/403)
    aircall_blocked_skipped: int = 0  # queued leads not pushed: number paused/removed/DNC on some contact
    aircall_blocklist_unreadable: int = 0  # queued leads not pushed: block state unreadable (fail closed)
    notes_written: int = 0
    # Post-batch verification: actual dialer count from Aircall API
    # -1 = not checked, 0+ = real count. Gap detected when pushed>0 but count==0.
    dialer_verified_count: int = -1
    skipped_cold: int = 0
    skipped_dnc: int = 0
    phone_invalid: int = 0            # leads with an unfixable phone number this run
    scoring_errors: int = 0           # leads that threw during scoring (silently skipped — H4)
    decay_count: int = 0              # tier downgrades this run (summary only, no individual alerts)
    active_unscored_added: int = 0    # recently-active unscored contacts merged into the batch (flag ON)
    active_unscored_shadow: int = 0   # ...that WOULD be merged if SCORE_ACTIVE_UNSCORED were ON (flag OFF)
    duration_seconds: float = 0.0
    fatal_error: str | None = None    # set if batch crashed before completing


def _build_batch_report_message(stats: BatchRunStats) -> dict[str, Any]:
    """Build a Slack Block Kit message for the batch run health report."""
    # "Down" only when leads were actually eligible for pushing. The 08:00
    # batch runs before the 9-20 call window, so every queued lead is window-
    # skipped by design — that must not fire a false AIRCALL DOWN alarm.
    aircall_attempted = (
        stats.aircall_queued - stats.aircall_window_skipped
        - stats.aircall_blocked_skipped - stats.aircall_blocklist_unreadable
    )
    # A deliberate switch-off (15.12.2026) is not an outage, but a real Aircall
    # failure still is: cards are written even while the switch is off. Single
    # errors (one 429 after all retries) are normal at ~950 writes per run, so
    # only a rejected key or a mass failure (>= 3 and >= 20 %) counts then.
    card_writes_failing = (
        stats.aircall_auth_failed or stats.aircall_auth_skipped > 0
        or (stats.aircall_push_errors >= 3
            and stats.aircall_push_errors * 5 >= aircall_attempted)
    )
    aircall_down = (
        aircall_attempted > 0 and stats.aircall_pushed == 0
        and (not stats.aircall_push_disabled or card_writes_failing)
    )

    # SCORING DEAD: the run produced no scored contact at all. Own criterion on
    # purpose — during the 18.-26.07 outage the batch died in Step 1 and reported
    # "0 leads, 0 hs_ok, 0 chunk_errors", which read like a quiet run. The pool is
    # always >10k contacts, so zero processed is never legitimate.
    scoring_dead = stats.leads_processed == 0 or stats.hs_updates_ok == 0

    # QUEUE UNREADABLE: removal could not even be attempted, so hard-excluded
    # leads (paused / booked / DNC) stay callable in Kevin's dialer. Own criterion
    # because it can happen on a run where every push succeeded — and because "0
    # removed" is what it printed before, which is what a clean run looks like.
    queue_unreadable = stats.aircall_removed == QUEUE_UNREADABLE

    ok = (
        stats.fatal_error is None
        and stats.hs_chunk_errors == 0
        and not aircall_down
        and stats.scoring_errors == 0
        and not scoring_dead
        and not queue_unreadable
    )
    status_emoji = "✅" if ok else ("💥" if (stats.fatal_error or scoring_dead) else "⚠️")
    status_text = "OK" if ok else ("FATAL" if (stats.fatal_error or scoring_dead) else "ERRORS")

    mins, secs = divmod(int(stats.duration_seconds), 60)
    duration_str = f"{mins}m {secs}s" if mins else f"{secs}s"

    header = f"{status_emoji} Batch Run — {status_text} ({duration_str})"

    # Aircall dialer verification status
    if stats.dialer_verified_count >= 0:
        dialer_str = f"{stats.dialer_verified_count} im Dialer (verifiziert)"
    else:
        dialer_str = "nicht verifiziert"

    removed_str = "Queue nicht lesbar" if queue_unreadable else f"{stats.aircall_removed} removed"

    lines = [
        f"*Leads:* {stats.leads_fetched} fetched → {stats.leads_processed} processed",
        f"*HubSpot:* {stats.hs_updates_ok} updated",
        f"*Aircall:* {stats.aircall_pushed} pushed, {stats.aircall_rejected} rejected, {removed_str} → {dialer_str}"
        + (f" ({stats.aircall_window_skipped} außerhalb Call-Window)" if stats.aircall_window_skipped else "")
        + (f" ({stats.aircall_blocked_skipped} gesperrt)" if stats.aircall_blocked_skipped else "")
        + (f" · Push aus (Schalter AIRCALL_DIALER_PUSH_ENABLED), {stats.aircall_push_off_skipped} Karten ohne Dialer"
           + (f" ({stats.aircall_push_errors} Kartenfehler)" if stats.aircall_push_errors else "")
           if stats.aircall_push_disabled else "")
        + (f" ({stats.aircall_blocklist_unreadable} nicht gepusht: Sperrliste nicht lesbar)"
           if stats.aircall_blocklist_unreadable else ""),
        f"*Skipped:* {stats.skipped_cold} cold, {stats.skipped_dnc} DNC",
        f"*Decays:* {stats.decay_count} Tier-Downgrades",
    ]

    # Coverage-gap fix status (only shown when it has something to report)
    if stats.active_unscored_added:
        lines.append(f"*Coverage:* +{stats.active_unscored_added} aktive unscored Kontakte gescort")
    elif stats.active_unscored_shadow:
        lines.append(f"*Coverage (Shadow):* {stats.active_unscored_shadow} aktive unscored Kontakte — würden gescort (Flag aus)")

    # Total-failure alert: queue had leads but NONE were pushed (e.g. dialer
    # campaign 404). The gap alert below only fires when pushed>0, so without
    # this a complete push failure stays SILENT (2026-06 Kevin incident).
    if aircall_down:
        # No cause is named here on purpose. The old text asserted "Dialer-Kampagne
        # fehlt/404" without measuring it; when the real cause turned out to be a
        # 403 on the credentials (18.07.2026), the wrong label made the alarm look
        # like a known-noise repeat and it was dismissed for four weeks. The error
        # sample below is measured — the diagnosis belongs there, not in the headline.
        msg = (
            f":rotating_light: *AIRCALL DOWN* — {stats.aircall_queued} Leads in Queue, "
            "aber 0 gepusht! Kevins Dialer wird nicht mehr befüllt. Ursache siehe Fehlermeldung."
        )
        if stats.aircall_push_error_sample:
            msg += f" `{stats.aircall_push_error_sample[:200]}`"
        if stats.aircall_auth_skipped:
            msg += (
                f" Aircall lehnt den API-Schlüssel ab, Push nach dem ersten Lead abgebrochen "
                f"({stats.aircall_auth_skipped} nicht versucht)."
            )
        lines.append(msg)

    if queue_unreadable:
        lines.append(
            ":rotating_light: *DIALER-QUEUE NICHT LESBAR* — hart ausgeschlossene Leads "
            "(pausiert/gebucht/DNC) konnten NICHT aus Kevins Dialer entfernt werden und "
            "bleiben dort anrufbar. Aircall-Zugang prüfen."
        )

    # Gap alert: we pushed leads but dialer is empty — silent failure
    if stats.aircall_pushed > 0 and stats.dialer_verified_count == 0:
        lines.append(
            ":rotating_light: *AIRCALL GAP DETECTED* — pushed >0 leads aber Dialer leer! "
            "Leads gehen verloren. Check: Aircall Kampagne, Credentials, Phone-Format."
        )

    if stats.hs_chunk_errors:
        lines.append(
            f":rotating_light: *{stats.hs_chunk_errors} HubSpot chunk error(s)*"
        )
        for sample in stats.hs_error_samples[:2]:
            # Truncate long error bodies — just show the key message
            truncated = sample[:200] + "…" if len(sample) > 200 else sample
            lines.append(f"  › `{truncated}`")

    if stats.phone_invalid:
        lines.append(
            f":telephone_receiver: *{stats.phone_invalid} ungültige Nummer(n)* — manuell prüfen"
        )

    if stats.scoring_errors:
        lines.append(
            f":rotating_light: *{stats.scoring_errors} Lead(s) beim Scoring gecrasht* — "
            "still übersprungen (nicht gescort/gepusht/entfernt), Logs prüfen"
        )

    if scoring_dead:
        lines.append(
            ":skull: *SCORING TOT* — 0 Kontakte gescort. Der Lead-Pool ist immer "
            ">10k, also ist das NIE normal. Läuft das seit mehreren Runs, veraltet "
            "Kevins Priorisierung still (Ausfall 18.-26.07: 8 Tage unbemerkt)."
        )

    if stats.fatal_error:
        lines.append(f":skull: *Fatal:* `{stats.fatal_error[:300]}`")

    body = "\n".join(lines)

    # @channel on a dead run: the 18.-26.07 outage DID post ~24 FATAL reports
    # that nobody acted on. A silent card in a busy channel is not an alarm —
    # the mention forces a push notification.
    if scoring_dead or stats.fatal_error:
        body = "<!channel>\n" + body

    # Top-level `text` is what Slack shows in push notifications and channel
    # previews. Block-Kit-only messages preview as blank, so the alarm was
    # invisible on mobile — that is part of why the outage ran for 8 days.
    return {
        "text": header,
        "blocks": [
            {
                "type": "header",
                "text": {"type": "plain_text", "text": header, "emoji": True},
            },
            {
                "type": "section",
                "text": {"type": "mrkdwn", "text": body},
            },
        ],
    }


async def send_batch_report(
    stats: BatchRunStats,
    *,
    timeout: float = 5.0,
) -> None:
    """
    Post a batch-run health report to Slack after every run_batch_scoring() call.

    Uses SLACK_WEBHOOK_URL. Silently skips if not configured.
    Always fires — both on success and on error — so missing reports are
    themselves a signal that something is wrong.
    """
    if not SLACK_WEBHOOK_URL:
        logger.debug("SLACK_WEBHOOK_URL not set — skipping batch report")
        return

    message = _build_batch_report_message(stats)
    try:
        async with httpx.AsyncClient(timeout=timeout) as client:
            response = await client.post(SLACK_WEBHOOK_URL, json=message)
        if response.status_code != 200:
            logger.error("Slack batch report failed: %s %s", response.status_code, response.text)
        else:
            logger.info(
                "Slack batch report sent: %d leads, %d hs_ok, %d chunk_errors, %d aircall",
                stats.leads_fetched, stats.hs_updates_ok, stats.hs_chunk_errors, stats.aircall_pushed,
            )
    except Exception as exc:
        # Never let Slack reporting crash the batch
        logger.warning("Slack batch report exception (non-fatal): %s", exc)
