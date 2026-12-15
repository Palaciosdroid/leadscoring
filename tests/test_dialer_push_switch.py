"""Power Dialer auto-push is switched off by default (Sandro 15.12.2026).

Every path into Kevin's dialer (batch, realtime/WhatsApp webhooks, CIO, /score)
goes through add_to_power_dialer, so the switch sits there. Removing numbers
from the dialer is not affected.
"""
from unittest.mock import AsyncMock, patch

import pytest

import integrations.aircall as aircall

LEAD = {"phone": "+41791234567", "firstname": "Test", "lastname": "Lead", "email": "t@example.com"}


@pytest.mark.dialer_push_default
@pytest.mark.asyncio
async def test_push_is_off_by_default(monkeypatch):
    monkeypatch.delenv("AIRCALL_DIALER_PUSH_ENABLED", raising=False)
    with patch.object(aircall, "_push_to_dialer_campaign", new_callable=AsyncMock) as push, \
         patch.object(aircall, "_upsert_contact", new_callable=AsyncMock) as upsert:
        result = await aircall.add_to_power_dialer(LEAD, score=95, lead_tier="hot")
    assert result is None
    push.assert_not_called()
    upsert.assert_not_called()


@pytest.mark.dialer_push_default
@pytest.mark.asyncio
async def test_push_off_needs_no_credentials(monkeypatch):
    monkeypatch.delenv("AIRCALL_DIALER_PUSH_ENABLED", raising=False)
    monkeypatch.setattr(aircall, "AIRCALL_API_ID", "")
    monkeypatch.setattr(aircall, "AIRCALL_API_TOKEN", "")
    assert await aircall.add_to_power_dialer(LEAD, score=95, lead_tier="hot") is None


@pytest.mark.dialer_push_default
@pytest.mark.parametrize("value", ["0", "false", "", "off"])
def test_only_explicit_on_enables(monkeypatch, value):
    monkeypatch.setenv("AIRCALL_DIALER_PUSH_ENABLED", value)
    assert aircall.dialer_push_enabled() is False


@pytest.mark.dialer_push_default
@pytest.mark.parametrize("value", ["1", "true", "on", "TRUE"])
def test_explicit_on_enables(monkeypatch, value):
    monkeypatch.setenv("AIRCALL_DIALER_PUSH_ENABLED", value)
    assert aircall.dialer_push_enabled() is True
