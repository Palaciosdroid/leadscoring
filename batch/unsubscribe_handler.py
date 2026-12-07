"""
Unsubscribe Handler — keeps contacts who unsubscribed out of Kevin's dialer.

When a contact unsubscribes (Customer.io reporting webhook):
1. Set `lead_dialer_removed=true` on the HubSpot contact. This is the durable
   block: the batch (_is_paused_or_removed), the dialer CSV, the excluded-number
   set and the webhook gate (dialer_suppressed) all read it, and intent
   reactivation never lifts it.
2. Try to remove the contact from the HubSpot scoring lists (only works for
   MANUAL lists; the tier lists 352/365-370 are DYNAMIC and ignore it).
3. Remove the number from the Aircall Power Dialer queue, if the payload has one.

Why step 1 is needed: the batch's own `unsubscribed` check reads
`email_unsubscribed` events from Supabase touchpoints, which no mapper
produces, and the gate only reads `hs_email_optout`, which Customer.io
unsubscribes never set. Without the flag the next batch re-adds the number.
"""

import logging
from typing import Any

from integrations.aircall import remove_from_power_dialer
from integrations.hubspot import get_contact_id, remove_from_lists, update_contact_properties
from batch.scorer import LISTS

logger = logging.getLogger(__name__)


def _lookup_keys(contact_id: str, email: str, phone: str) -> tuple[str, str]:
    """Email and phone to resolve the HubSpot contact by.

    A numeric contact_id is never used as a HubSpot id: in the Customer.io
    webhook it falls back to data.customer_id / identifiers.id, which are
    Customer.io identifiers and may be purely numeric. Patching that id would
    flag an unrelated HubSpot contact.
    """
    lookup_email = email or (str(contact_id) if "@" in str(contact_id or "") else "")
    return lookup_email, phone or ""


async def handle_unsubscribe(
    contact_id: str,
    email: str,
    phone: str = "",
) -> dict[str, Any]:
    """
    Handle a contact unsubscribe event:
    1. Mark the HubSpot contact as removed from the dialer (durable block)
    2. Remove from HubSpot lists
    3. Remove from Aircall Power Dialer

    Returns status dict with results.
    """
    logger.info("unsubscribe_handler: processing unsubscribe for %s", email)

    results = {
        "email": email,
        "contact_id": contact_id,
        "dialer_removed_flag": False,
        "removed_from_lists": False,
        "removed_from_aircall": False,
        # True when a HubSpot contact exists but the durable block could not be
        # written (or step 1 raised). The webhook answers non-2xx then, so
        # Customer.io retries the event (up to 7 days) instead of dropping it.
        "flag_failed": False,
        "errors": [],
    }

    # Step 1: Durable dialer block on the HubSpot contact
    try:
        lookup_email, lookup_phone = _lookup_keys(contact_id, email, phone)
        if not lookup_email and not lookup_phone:
            logger.warning(
                "unsubscribe_handler: no email or phone for contact_id=%s — dialer flag not set", contact_id,
            )
            results["errors"].append("HubSpot flag: no email or phone to resolve the contact")
            hs_id = None
        else:
            hs_id = await get_contact_id(email=lookup_email or None, phone=lookup_phone or None)
        if hs_id:
            flagged = await update_contact_properties(hs_id, {"lead_dialer_removed": "true"})
            results["dialer_removed_flag"] = flagged
            if flagged:
                logger.info("unsubscribe_handler: set lead_dialer_removed on %s (%s)", hs_id, email)
            else:
                results["flag_failed"] = True
                logger.warning("unsubscribe_handler: could not set lead_dialer_removed on %s (%s)", hs_id, email)
        else:
            logger.info("unsubscribe_handler: %s not in HubSpot — no dialer flag needed", email)
    except Exception as e:
        logger.error("unsubscribe_handler: dialer flag failed for %s: %s", email, e)
        results["errors"].append(f"HubSpot flag: {str(e)}")
        results["flag_failed"] = True

    # Step 2: Remove from HubSpot lists
    try:
        scoring_list_ids = [v["hubspot_list_id"] for v in LISTS.values()]
        removed = await remove_from_lists(contact_id, list_ids=scoring_list_ids)
        results["removed_from_lists"] = removed
        if removed:
            logger.info("unsubscribe_handler: removed %s from HubSpot lists", email)
        else:
            logger.warning("unsubscribe_handler: failed to remove %s from HubSpot lists", email)
    except Exception as e:
        logger.error("unsubscribe_handler: HubSpot removal failed for %s: %s", email, e)
        results["errors"].append(f"HubSpot: {str(e)}")

    # Step 3: Remove from Aircall Power Dialer (only if phone available)
    if phone:
        try:
            removed = await remove_from_power_dialer(phone)
            results["removed_from_aircall"] = removed
            if removed:
                logger.info("unsubscribe_handler: removed %s from Aircall Power Dialer", phone)
            else:
                logger.warning("unsubscribe_handler: failed to remove %s from Aircall", phone)
        except Exception as e:
            logger.error("unsubscribe_handler: Aircall removal failed for %s: %s", phone, e)
            results["errors"].append(f"Aircall: {str(e)}")
    else:
        logger.debug("unsubscribe_handler: no phone number for %s — skipping Aircall removal", email)

    logger.info(
        "unsubscribe_handler: completed for %s (flag=%s, lists=%s, aircall=%s, errors=%d)",
        email,
        results["dialer_removed_flag"],
        results["removed_from_lists"],
        results["removed_from_aircall"],
        len(results["errors"]),
    )

    return results
