"""Power Dialer auto-push is switched off by default (Sandro 15.12.2026).

Every path into Kevin's dialer (batch, realtime/WhatsApp webhooks, CIO, /score)
goes through add_to_power_dialer. With the switch off the Aircall contact and
the score card are still written (Kevin dials from the CSV and needs the card);
only the number is not loaded into the dialer queue. The batch report must not
read that as AIRCALL DOWN. Removing numbers from the dialer is not affected.
"""
from unittest.mock import AsyncMock, patch

import pytest

import integrations.aircall as aircall
from integrations.slack import BatchRunStats, _build_batch_report_message

LEAD = {"phone": "+41791234567", "firstname": "Test", "lastname": "Lead", "email": "t@example.com"}


@pytest.fixture
def creds(monkeypatch):
    monkeypatch.setattr(aircall, "AIRCALL_API_ID", "id")
    monkeypatch.setattr(aircall, "AIRCALL_API_TOKEN", "tok")
    monkeypatch.setattr(aircall, "AIRCALL_CLOSER_USER_ID", "1492144")


@pytest.mark.dialer_push_default
@pytest.mark.asyncio
async def test_off_by_default_writes_card_but_does_not_load_dialer(monkeypatch, creds):
    monkeypatch.delenv("AIRCALL_DIALER_PUSH_ENABLED", raising=False)
    with patch.object(aircall, "_push_to_dialer_campaign", new_callable=AsyncMock) as push, \
         patch.object(aircall, "_upsert_contact", new_callable=AsyncMock, return_value="c1") as upsert, \
         patch.object(aircall, "_write_contact_note", new_callable=AsyncMock):
        result = await aircall.add_to_power_dialer(LEAD, score=95, lead_tier="1_hot")
    assert result is None
    upsert.assert_awaited_once()
    push.assert_not_called()


@pytest.mark.asyncio
async def test_on_loads_dialer(creds):
    # conftest switches it on for tests without the dialer_push_default marker
    with patch.object(aircall, "_push_to_dialer_campaign", new_callable=AsyncMock, return_value={"ok": 1}) as push, \
         patch.object(aircall, "_upsert_contact", new_callable=AsyncMock, return_value="c1"), \
         patch.object(aircall, "_write_contact_note", new_callable=AsyncMock):
        assert await aircall.add_to_power_dialer(LEAD, score=95, lead_tier="1_hot") == {"ok": 1}
    push.assert_awaited_once()


@pytest.mark.dialer_push_default
@pytest.mark.asyncio
async def test_batch_counts_switch_off_not_rejected(monkeypatch, creds):
    monkeypatch.delenv("AIRCALL_DIALER_PUSH_ENABLED", raising=False)
    from batch.scorer import _push_aircall_queue
    queue = [{"phone": f"+4179123{i:04d}", "firstname": "A", "lastname": "B", "email": f"l{i}@sbc-test.dev",
              "aircall_card": "", "score": 90, "is_fresh": False, "funnel": None, "lead_tier": "1_hot",
              "list_key": "hot", "tier_label": "HOT"} for i in range(3)]
    stats = BatchRunStats(aircall_queued=3)
    with patch("batch.scorer.is_within_call_window", return_value=True), \
         patch.object(aircall, "_push_to_dialer_campaign", new_callable=AsyncMock) as push, \
         patch.object(aircall, "_upsert_contact", new_callable=AsyncMock, return_value="c1"), \
         patch.object(aircall, "_write_contact_note", new_callable=AsyncMock):
        pushed = await _push_aircall_queue(queue, None, stats)
    assert pushed == 0
    push.assert_not_called()
    assert stats.aircall_push_disabled is True
    assert stats.aircall_rejected == 0
    assert stats.aircall_push_off_skipped == 3


@pytest.mark.dialer_push_default
def test_report_switch_off_is_no_aircall_down():
    stats = BatchRunStats(leads_fetched=100, leads_processed=100, hs_updates_ok=100,
                          aircall_queued=50, aircall_pushed=0,
                          aircall_push_disabled=True, aircall_push_off_skipped=50)
    msg = _build_batch_report_message(stats)
    body = msg["blocks"][1]["text"]["text"]
    assert "AIRCALL DOWN" not in body
    assert "Push aus" in body
    assert "✅" in msg["blocks"][0]["text"]["text"]


@pytest.mark.dialer_push_default
def test_report_switch_off_with_real_aircall_error_still_alarms():
    # Dead key while the switch is off: cards fail, that must stay loud (18.07. pattern).
    stats = BatchRunStats(leads_fetched=100, leads_processed=100, hs_updates_ok=100,
                          aircall_queued=50, aircall_pushed=0, aircall_push_disabled=True,
                          aircall_push_error_sample="403 Forbidden /v1/contacts", aircall_auth_skipped=49)
    body = _build_batch_report_message(stats)["blocks"][1]["text"]["text"]
    assert "AIRCALL DOWN" in body
    assert "403" in body


@pytest.mark.dialer_push_default
@pytest.mark.parametrize("value", ["0", "false", "", "off", "nein"])
def test_only_explicit_on_enables(monkeypatch, value):
    monkeypatch.setenv("AIRCALL_DIALER_PUSH_ENABLED", value)
    assert aircall.dialer_push_enabled() is False


@pytest.mark.dialer_push_default
@pytest.mark.parametrize("value", ["1", "true", "on", "TRUE", "yes", " 1 "])
def test_explicit_on_enables(monkeypatch, value):
    monkeypatch.setenv("AIRCALL_DIALER_PUSH_ENABLED", value)
    assert aircall.dialer_push_enabled() is True


def _off_stats(**kw):
    return BatchRunStats(leads_processed=100, hs_updates_ok=100, aircall_queued=950,
                         aircall_push_disabled=True, **kw)


def test_report_switch_off_single_429_is_no_aircall_down():
    body = _build_batch_report_message(_off_stats(
        aircall_push_off_skipped=949, aircall_push_errors=1,
        aircall_push_error_sample="429 Too Many Requests /v1/contacts"))["blocks"][1]["text"]["text"]
    assert "AIRCALL DOWN" not in body
    assert "1 Kartenfehler" in body


def test_report_switch_off_rejected_key_on_last_lead_still_alarms():
    body = _build_batch_report_message(_off_stats(
        aircall_push_off_skipped=949, aircall_auth_failed=True,
        aircall_push_error_sample="403 Forbidden /v1/contacts"))["blocks"][1]["text"]["text"]
    assert "AIRCALL DOWN" in body


def test_report_switch_off_mass_failure_still_alarms():
    body = _build_batch_report_message(_off_stats(
        aircall_push_errors=950, aircall_push_error_sample="503 /v1/contacts"))["blocks"][1]["text"]["text"]
    assert "AIRCALL DOWN" in body
