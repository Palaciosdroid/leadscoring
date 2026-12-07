"""Blocks must hold (REVIEW 07.12.2026 H1, H2, M5).

H1  The call poller must never reset lead_dialer_removed / lead_pause_until when
    HubSpot could not be read (get_contact_properties returns {} on non-200).
H2  Every push into Kevin's Aircall Power Dialer checks the NUMBER against the
    block list (paused / removed / DNC on ANY contact carrying it), fail closed.
M5  Booking removes the number from the dialer; the CSV refuses to export on a
    partial block list; a failed unsubscribe flag answers non-2xx so
    Customer.io retries.
"""
import os
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from batch.call_poller import record_call_outcome, run_call_polling, _processed_call_ids
from integrations.aircall import add_to_power_dialer
from integrations import hubspot as hs

pytestmark = pytest.mark.real_block_list   # this module patches the block list itself

NOW = datetime(2026, 12, 7, 12, 0, tzinfo=timezone.utc)
LEAD = {"phone": "+41791234567", "firstname": "Ina", "lastname": "Muster", "email": "ina@example.com"}


# ── H1: call poller ──────────────────────────────────────────────────────────

@pytest.mark.asyncio
@patch("batch.call_poller.remove_from_power_dialer", new_callable=AsyncMock)
@patch("batch.call_poller.update_contact_properties", new_callable=AsyncMock, return_value=True)
@patch("batch.call_poller.get_contact_properties", new_callable=AsyncMock, return_value={})
async def test_unreadable_props_write_nothing(mock_get, mock_update, mock_remove):
    """{} (HubSpot 429/5xx) must not be read as a clean state and written back."""
    written = await record_call_outcome("123", "Keine Antwort", NOW, phone="+41791234567")
    assert written is False
    mock_update.assert_not_awaited()          # removed=true / pause survive
    mock_remove.assert_not_awaited()


@pytest.mark.asyncio
@patch("batch.call_poller.remove_from_power_dialer", new_callable=AsyncMock, return_value=True)
@patch("batch.call_poller.update_contact_properties", new_callable=AsyncMock, return_value=True)
@patch("batch.call_poller.get_contact_properties", new_callable=AsyncMock, return_value={
    "hs_object_id": "123", "lead_no_answer_streak": "0", "lead_no_answer_cycles": "0",
    "lead_pause_until": "", "lead_dialer_removed": "true",
})
async def test_removed_flag_survives_a_call(mock_get, mock_update, mock_remove):
    """A readable removed=true contact keeps removed=true after any outcome."""
    written = await record_call_outcome("123", "Keine Antwort", NOW)
    assert written is True
    assert mock_update.call_args[0][1]["lead_dialer_removed"] == "true"


@pytest.mark.asyncio
async def test_failed_lifecycle_anschlag_is_retried_next_poll():
    _processed_call_ids.clear()
    call = {"call_id": "c-1", "contact_id": "123", "hs_call_disposition": "no-answer-id",
            "contact_phone": "+41791234567"}
    with patch("batch.call_poller.poll_completed_calls", new_callable=AsyncMock, return_value=[call]), \
         patch("integrations.hubspot.get_disposition_map", new_callable=AsyncMock, return_value={}), \
         patch("batch.call_poller.record_call_outcome", new_callable=AsyncMock, return_value=False):
        await run_call_polling()
    assert "c-1" not in _processed_call_ids     # stays open for the overlapping next window

    with patch("batch.call_poller.poll_completed_calls", new_callable=AsyncMock, return_value=[call]), \
         patch("integrations.hubspot.get_disposition_map", new_callable=AsyncMock, return_value={}), \
         patch("batch.call_poller.record_call_outcome", new_callable=AsyncMock, return_value=True):
        await run_call_polling()
    assert "c-1" in _processed_call_ids
    _processed_call_ids.clear()


# ── H2: push choke point ─────────────────────────────────────────────────────

def _aircall_env(fn):
    for target, value in (
        ("integrations.aircall.AIRCALL_API_ID", "test-id"),
        ("integrations.aircall.AIRCALL_API_TOKEN", "test-token"),
        ("integrations.aircall.AIRCALL_CLOSER_USER_ID", "12345"),
    ):
        fn = patch(target, value)(fn)
    return fn


@pytest.mark.asyncio
@_aircall_env
@patch("integrations.aircall._push_to_dialer_campaign", new_callable=AsyncMock, return_value={"status": "added"})
@patch("integrations.aircall._upsert_contact", new_callable=AsyncMock, return_value="c-1")
@patch("integrations.aircall._write_contact_note", new_callable=AsyncMock)
async def test_blocked_number_in_list_is_not_pushed(mock_note, mock_upsert, mock_push):
    result = await add_to_power_dialer(LEAD, score=80, lead_tier="1_hot",
                                       excluded_digits={"791234567"})
    assert result is None
    mock_upsert.assert_not_awaited()
    mock_push.assert_not_awaited()


@pytest.mark.asyncio
@_aircall_env
@patch("integrations.aircall._push_to_dialer_campaign", new_callable=AsyncMock, return_value={"status": "added"})
@patch("integrations.aircall._upsert_contact", new_callable=AsyncMock, return_value="c-1")
@patch("integrations.aircall._write_contact_note", new_callable=AsyncMock)
async def test_clean_number_in_list_is_pushed(mock_note, mock_upsert, mock_push):
    result = await add_to_power_dialer(LEAD, score=80, lead_tier="1_hot",
                                       excluded_digits={"799999999"})
    assert result == {"status": "added"}
    mock_push.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("live_state,pushed", [(True, False), (None, False), (False, True)])
@_aircall_env
@patch("integrations.aircall._push_to_dialer_campaign", new_callable=AsyncMock, return_value={"status": "added"})
@patch("integrations.aircall._upsert_contact", new_callable=AsyncMock, return_value="c-1")
@patch("integrations.aircall._write_contact_note", new_callable=AsyncMock)
async def test_live_check_without_list_fails_closed(mock_note, mock_upsert, mock_push, live_state, pushed):
    """Webhook paths pass no list: the number is checked live; unreadable = blocked."""
    with patch("integrations.hubspot.is_phone_blocked", new_callable=AsyncMock, return_value=live_state):
        result = await add_to_power_dialer(LEAD, score=80, lead_tier="1_hot")
    assert (result is not None) is pushed
    assert mock_push.await_count == (1 if pushed else 0)


def _resp(status, payload=None):
    r = MagicMock()
    r.status_code = status
    r.json.return_value = payload or {}
    r.text = ""
    return r


class _Client:
    """Minimal httpx.AsyncClient stand-in returning queued responses."""

    def __init__(self, responses):
        self._responses = list(responses)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False

    async def post(self, *a, **kw):
        return self._responses.pop(0)


@pytest.mark.asyncio
async def test_is_phone_blocked_duplicate_with_pause():
    future = (datetime.now(timezone.utc) + timedelta(days=30)).isoformat()
    payload = {"results": [
        {"properties": {"phone": "+41 79 123 45 67", "lead_pause_until": ""}},              # clean
        {"properties": {"mobilephone": "0041791234567", "lead_pause_until": future}},       # paused duplicate
    ]}
    with patch.object(hs, "ACCESS_TOKEN", "t"), \
         patch("integrations.hubspot.httpx.AsyncClient", return_value=_Client([_resp(200, payload)])):
        assert await hs.is_phone_blocked("+41791234567") is True


@pytest.mark.asyncio
async def test_is_phone_blocked_ignores_overmatch_and_new_numbers():
    future = (datetime.now(timezone.utc) + timedelta(days=30)).isoformat()
    payload = {"results": [{"properties": {"phone": "+41790000000", "lead_dialer_removed": "true",
                                           "lead_pause_until": future}}]}
    with patch.object(hs, "ACCESS_TOKEN", "t"), \
         patch("integrations.hubspot.httpx.AsyncClient", return_value=_Client([_resp(200, payload)])):
        assert await hs.is_phone_blocked("+41791234567") is False
    with patch.object(hs, "ACCESS_TOKEN", "t"), \
         patch("integrations.hubspot.httpx.AsyncClient", return_value=_Client([_resp(200, {"results": []})])):
        assert await hs.is_phone_blocked("+41791234567") is False


@pytest.mark.asyncio
async def test_is_phone_blocked_unreadable_is_none():
    with patch.object(hs, "ACCESS_TOKEN", "t"), \
         patch("integrations.hubspot.httpx.AsyncClient", return_value=_Client([_resp(429)])):
        assert await hs.is_phone_blocked("+41791234567") is None


@pytest.mark.asyncio
async def test_excluded_list_raises_on_persistent_failure():
    with patch.object(hs, "ACCESS_TOKEN", "t"), \
         patch("asyncio.sleep", new_callable=AsyncMock), \
         patch("integrations.hubspot.httpx.AsyncClient", return_value=_Client([_resp(429), _resp(429)])):
        with pytest.raises(hs.ExcludedPhonesUnavailable):
            await hs.fetch_excluded_phone_digits()


@pytest.mark.asyncio
async def test_excluded_list_retries_once():
    future = (datetime.now(timezone.utc) + timedelta(days=30)).isoformat()
    payload = {"results": [{"properties": {"phone": "+41791234567", "lead_pause_until": future}}]}
    with patch.object(hs, "ACCESS_TOKEN", "t"), \
         patch("asyncio.sleep", new_callable=AsyncMock), \
         patch("integrations.hubspot.httpx.AsyncClient", return_value=_Client([_resp(429), _resp(200, payload)])):
        digits = await hs.fetch_excluded_phone_digits()
    assert "791234567" in digits


@pytest.mark.asyncio
async def test_batch_push_skips_blocked_number_and_counts_it():
    from batch.scorer import _push_aircall_queue
    from integrations.slack import BatchRunStats

    stats = BatchRunStats()
    queue = [{"phone": "+41791234567", "firstname": "A", "lastname": "B", "email": "a@x.ch",
              "aircall_card": "", "score": 80, "funnel": "hypnose", "lead_tier": "1_hot",
              "list_key": "hc-warm", "tier_label": "Hot"}]
    with patch("integrations.hubspot.fetch_excluded_phone_digits", new_callable=AsyncMock,
               return_value={"791234567"}), \
         patch("batch.scorer.is_within_call_window", return_value=True), \
         patch("integrations.aircall.add_to_power_dialer", new_callable=AsyncMock) as mock_add:
        pushed = await _push_aircall_queue(queue, NOW, stats)
    assert pushed == 0
    assert stats.aircall_blocked_skipped == 1
    mock_add.assert_not_awaited()


QUEUE_ITEM = {"phone": "+41791234567", "firstname": "A", "lastname": "B", "email": "a@x.ch",
              "aircall_card": "", "score": 80, "funnel": "hypnose", "lead_tier": "1_hot",
              "list_key": "hc-warm", "tier_label": "Hot"}


@pytest.mark.asyncio
@pytest.mark.parametrize("live_state,blocked,unreadable,added", [
    (None, 0, 1, False),    # block state unreadable -> fail closed, own counter (review B3)
    (True, 1, 0, False),    # blocked live -> blocked counter
    (False, 0, 0, True),    # clean -> pushed, no second live lookup inside the push
])
async def test_batch_push_live_check_when_list_unreadable(live_state, blocked, unreadable, added):
    from batch.scorer import _push_aircall_queue
    from integrations.slack import BatchRunStats

    stats = BatchRunStats()
    with patch("integrations.hubspot.fetch_excluded_phone_digits", new_callable=AsyncMock,
               side_effect=hs.ExcludedPhonesUnavailable("x")), \
         patch("integrations.hubspot.is_phone_blocked", new_callable=AsyncMock, return_value=live_state), \
         patch("batch.scorer.is_within_call_window", return_value=True), \
         patch("integrations.aircall.add_to_power_dialer", new_callable=AsyncMock,
               return_value={"status": "added"}) as mock_add:
        await _push_aircall_queue([dict(QUEUE_ITEM)], NOW, stats)
    assert stats.aircall_blocked_skipped == blocked
    assert stats.aircall_blocklist_unreadable == unreadable
    assert stats.aircall_rejected == 0                       # never "rejected" for a block
    assert (mock_add.await_count == 1) is added
    if added:
        assert mock_add.call_args.kwargs["excluded_digits"] == set()


def test_unreadable_block_list_does_not_raise_aircall_down():
    from integrations.slack import BatchRunStats, _build_batch_report_message

    stats = BatchRunStats(aircall_queued=5, aircall_pushed=0, aircall_blocklist_unreadable=5)
    body = _build_batch_report_message(stats)["blocks"][1]["text"]["text"]
    assert "AIRCALL DOWN" not in body
    assert "Sperrliste nicht lesbar" in body


@pytest.mark.asyncio
async def test_is_phone_blocked_matches_formatted_number_via_calculated_field():
    """Review B1: HubSpot tokenizes '+41 79 123 45 67'; the calculated digit field must carry the match."""
    future = (datetime.now(timezone.utc) + timedelta(days=30)).isoformat()
    payload = {"results": [{"properties": {
        "phone": "+41 79 123 45 67 fn",                        # raw: spaces + note, no plain suffix match
        "hs_searchable_calculated_phone_number": "791234567",  # HubSpot's digit-only national form
        "lead_pause_until": future}}]}
    client = _Client([_resp(200, payload)])
    sent = {}

    async def _post(*a, **kw):
        sent.update(kw.get("json") or {})
        return _resp(200, payload)

    client.post = _post
    with patch.object(hs, "ACCESS_TOKEN", "t"), \
         patch("integrations.hubspot.httpx.AsyncClient", return_value=client):
        assert await hs.is_phone_blocked("+41791234567") is True
    calc = [g["filters"][0] for g in sent["filterGroups"]
            if g["filters"][0]["propertyName"].startswith("hs_searchable_calculated")]
    assert len(calc) == 2 and all(f["operator"] == "IN" for f in calc)
    assert "791234567" in calc[0]["values"] and "41791234567" in calc[0]["values"]


@pytest.mark.asyncio
async def test_excluded_list_network_error_becomes_unavailable():
    """Review B2: a timeout must not escape raw (would abort the whole batch push / CSV 500)."""
    import httpx

    class _Boom(_Client):
        async def post(self, *a, **kw):
            raise httpx.ConnectTimeout("timeout")

    with patch.object(hs, "ACCESS_TOKEN", "t"), \
         patch("asyncio.sleep", new_callable=AsyncMock), \
         patch("integrations.hubspot.httpx.AsyncClient", return_value=_Boom([])):
        with pytest.raises(hs.ExcludedPhonesUnavailable):
            await hs.fetch_excluded_phone_digits()


# ── M5: endpoints ────────────────────────────────────────────────────────────

@pytest.fixture
def client():
    with patch.dict(os.environ, {
        "HUBSPOT_ACCESS_TOKEN": "test",
        "SUPABASE_URL": "http://localhost",
        "SUPABASE_SERVICE_KEY": "test",
        "AIRCALL_API_ID": "test",
        "AIRCALL_API_TOKEN": "test",
    }):
        import main as main_module
        from fastapi.testclient import TestClient
        with patch.object(main_module, "WEBHOOK_SECRET", ""), \
             patch.object(main_module, "DIALER_EXPORT_KEY", "k"), \
             patch.object(main_module, "DEBUG_API_KEY", "k"):
            yield TestClient(main_module.app, raise_server_exceptions=False)


def test_csv_refuses_partial_block_list(client):
    with patch("main.get_prioritized_contacts", new_callable=AsyncMock, return_value=[]), \
         patch("main.fetch_excluded_phone_digits", new_callable=AsyncMock,
               side_effect=hs.ExcludedPhonesUnavailable("429")):
        resp = client.get("/dialer/export.csv?key=k")
    assert resp.status_code == 503


UNSUB = {"metric": "unsubscribed", "object_type": "customer",
         "data": {"customer_id": "abc", "identifiers": {"email": "ina@example.com"}}}


def test_unsubscribe_flag_failure_asks_customerio_to_retry(client):
    with patch("main.handle_unsubscribe", new_callable=AsyncMock,
               return_value={"flag_failed": True, "dialer_removed_flag": False, "errors": []}):
        resp = client.post("/webhook/customerio", json=UNSUB)
    assert resp.status_code == 503


def test_unsubscribe_success_is_200(client):
    with patch("main.handle_unsubscribe", new_callable=AsyncMock,
               return_value={"flag_failed": False, "dialer_removed_flag": True, "errors": []}):
        resp = client.post("/webhook/customerio", json=UNSUB)
    assert resp.status_code == 200


def test_booking_removes_number_from_dialer(client):
    with patch("main.find_contact_by_phone", new_callable=AsyncMock, return_value="123"), \
         patch("main.update_contact_properties", new_callable=AsyncMock, return_value=True), \
         patch("main.remove_from_power_dialer", new_callable=AsyncMock, return_value=True) as mock_rm:
        resp = client.post("/webhook/booking-confirmed", json={"phone": "+41791234567"},
                           headers={"X-Api-Key": "k"})
    assert resp.status_code == 200
    assert resp.json()["dialer_removed"] is True
    mock_rm.assert_awaited_once_with("+41791234567")


@pytest.mark.asyncio
async def test_handler_marks_flag_failed_when_hubspot_write_fails():
    from batch import unsubscribe_handler as uh
    with patch.object(uh, "get_contact_id", new_callable=AsyncMock, return_value="123"), \
         patch.object(uh, "update_contact_properties", new_callable=AsyncMock, return_value=False), \
         patch.object(uh, "remove_from_lists", new_callable=AsyncMock, return_value=True), \
         patch.object(uh, "remove_from_power_dialer", new_callable=AsyncMock, return_value=True):
        res = await uh.handle_unsubscribe(contact_id="abc", email="ina@example.com")
    assert res["flag_failed"] is True


@pytest.mark.asyncio
async def test_handler_not_in_hubspot_is_not_a_failure():
    from batch import unsubscribe_handler as uh
    with patch.object(uh, "get_contact_id", new_callable=AsyncMock, return_value=None), \
         patch.object(uh, "remove_from_lists", new_callable=AsyncMock, return_value=True):
        res = await uh.handle_unsubscribe(contact_id="abc", email="ina@example.com")
    assert res["flag_failed"] is False
