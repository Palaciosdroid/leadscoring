"""A Customer.io unsubscribe must durably block the contact from Kevin's dialer.

handle_unsubscribe sets lead_dialer_removed=true on the HubSpot contact; the
webhook gate and the batch exclusion both honour that flag.
"""

from datetime import datetime, timezone
from unittest.mock import AsyncMock, patch

import pytest

from batch.unsubscribe_handler import handle_unsubscribe
from batch.dialer_gate import dialer_suppressed
from batch.scorer import _is_paused_or_removed

H = "batch.unsubscribe_handler."


@pytest.mark.asyncio
@patch(H + "remove_from_power_dialer", new_callable=AsyncMock, return_value=True)
@patch(H + "remove_from_lists", new_callable=AsyncMock, return_value=True)
@patch(H + "update_contact_properties", new_callable=AsyncMock, return_value=True)
@patch(H + "get_contact_id", new_callable=AsyncMock, return_value="123")
async def test_email_contact_gets_flag(get_id, update, lists, aircall):
    res = await handle_unsubscribe(contact_id="a@b.ch", email="a@b.ch", phone="+41791234567")
    get_id.assert_awaited_once_with(email="a@b.ch", phone="+41791234567")
    update.assert_awaited_once_with("123", {"lead_dialer_removed": "true"})
    assert res["dialer_removed_flag"] is True
    assert res["removed_from_lists"] is True
    assert res["removed_from_aircall"] is True
    assert res["errors"] == []


@pytest.mark.asyncio
@patch(H + "remove_from_power_dialer", new_callable=AsyncMock, return_value=True)
@patch(H + "remove_from_lists", new_callable=AsyncMock, return_value=True)
@patch(H + "update_contact_properties", new_callable=AsyncMock, return_value=True)
@patch(H + "get_contact_id", new_callable=AsyncMock)
async def test_numeric_cio_id_without_email_or_phone_sets_no_flag(get_id, update, *_):
    # contact_id may be a numeric Customer.io identifier, never a HubSpot id.
    res = await handle_unsubscribe(contact_id="987", email="")
    get_id.assert_not_awaited()
    update.assert_not_awaited()
    assert res["dialer_removed_flag"] is False
    assert any("no email or phone" in e for e in res["errors"])


@pytest.mark.asyncio
@patch(H + "remove_from_power_dialer", new_callable=AsyncMock, return_value=True)
@patch(H + "remove_from_lists", new_callable=AsyncMock, return_value=True)
@patch(H + "update_contact_properties", new_callable=AsyncMock, return_value=True)
@patch(H + "get_contact_id", new_callable=AsyncMock, return_value="555")
async def test_numeric_cio_id_with_email_resolves_by_email(get_id, update, *_):
    res = await handle_unsubscribe(contact_id="987", email="a@b.ch")
    get_id.assert_awaited_once_with(email="a@b.ch", phone=None)
    update.assert_awaited_once_with("555", {"lead_dialer_removed": "true"})
    assert res["dialer_removed_flag"] is True


@pytest.mark.asyncio
@patch(H + "remove_from_power_dialer", new_callable=AsyncMock, return_value=True)
@patch(H + "remove_from_lists", new_callable=AsyncMock, return_value=True)
@patch(H + "update_contact_properties", new_callable=AsyncMock)
@patch(H + "get_contact_id", new_callable=AsyncMock, return_value=None)
async def test_unknown_contact_is_not_an_error(get_id, update, lists, aircall):
    res = await handle_unsubscribe(contact_id="new@b.ch", email="new@b.ch", phone="+41790000000")
    update.assert_not_awaited()
    assert res["dialer_removed_flag"] is False
    assert res["errors"] == []
    lists.assert_awaited_once()
    aircall.assert_awaited_once()


@pytest.mark.asyncio
@patch(H + "remove_from_power_dialer", new_callable=AsyncMock, return_value=True)
@patch(H + "remove_from_lists", new_callable=AsyncMock, return_value=True)
@patch(H + "update_contact_properties", new_callable=AsyncMock, side_effect=RuntimeError("hubspot down"))
@patch(H + "get_contact_id", new_callable=AsyncMock, return_value="123")
async def test_flag_failure_does_not_stop_other_steps(get_id, update, lists, aircall):
    res = await handle_unsubscribe(contact_id="a@b.ch", email="a@b.ch", phone="+41791234567")
    assert res["dialer_removed_flag"] is False
    assert any("HubSpot flag" in e for e in res["errors"])
    lists.assert_awaited_once()
    aircall.assert_awaited_once()


@pytest.mark.asyncio
@patch(H + "remove_from_power_dialer", new_callable=AsyncMock)
@patch(H + "remove_from_lists", new_callable=AsyncMock, return_value=True)
@patch(H + "update_contact_properties", new_callable=AsyncMock, return_value=False)
@patch(H + "get_contact_id", new_callable=AsyncMock, return_value="123")
async def test_failed_patch_reported_and_no_phone_skips_aircall(get_id, update, lists, aircall):
    res = await handle_unsubscribe(contact_id="a@b.ch", email="a@b.ch")
    assert res["dialer_removed_flag"] is False
    aircall.assert_not_awaited()


# The flag the handler writes is the one every dialer path already blocks on.

@pytest.mark.asyncio
@patch("batch.dialer_gate.get_contact_id", new_callable=AsyncMock, return_value="123")
@patch("batch.dialer_gate.has_upcoming_hubspot_meeting", new_callable=AsyncMock, return_value=False)
@patch("batch.dialer_gate.get_contact_properties", new_callable=AsyncMock, return_value={"lead_dialer_removed": "true"})
async def test_gate_blocks_flagged_contact(*_):
    suppressed, reason = await dialer_suppressed(email="a@b.ch", phone="+41791234567")
    assert suppressed is True
    assert reason == "paused_or_removed"


def test_batch_excludes_flagged_contact_even_with_high_intent():
    now = datetime.now(timezone.utc)
    events = [{"event_type": "checkout_view", "timestamp": now.isoformat()}]
    assert _is_paused_or_removed({"lead_dialer_removed": "true"}, now, events) is True
