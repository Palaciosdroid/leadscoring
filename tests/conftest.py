"""Shared test setup.

Every push into the Aircall Power Dialer now checks the phone number against
HubSpot's block list (REVIEW 07.12.2026 H2). Without a stub, any test that
pushes a lead would call the real HubSpot API whenever HUBSPOT_ACCESS_TOKEN is
set in the environment. By default the block list is empty and every number is
clean; tests that exercise the real block-list functions opt out with
``@pytest.mark.real_block_list`` (or a module-level ``pytestmark``).
"""
from unittest.mock import AsyncMock, patch

import pytest


def pytest_configure(config):
    config.addinivalue_line(
        "markers", "real_block_list: use the real HubSpot block-list functions (no default stub)",
    )
    config.addinivalue_line(
        "markers", "dialer_push_default: keep the production default of AIRCALL_DIALER_PUSH_ENABLED",
    )


@pytest.fixture(autouse=True)
def _dialer_push_on(request, monkeypatch):
    # Production default is OFF (Sandro 15.12.2026). The existing push tests
    # exercise the push path itself, so they run with the switch on.
    if not request.node.get_closest_marker("dialer_push_default"):
        monkeypatch.setenv("AIRCALL_DIALER_PUSH_ENABLED", "1")
    yield


@pytest.fixture(autouse=True)
def _stub_block_list(request):
    if request.node.get_closest_marker("real_block_list"):
        yield
        return
    with patch("integrations.hubspot.is_phone_blocked", new_callable=AsyncMock, return_value=False), \
         patch("integrations.hubspot.fetch_excluded_phone_digits", new_callable=AsyncMock, return_value=set()):
        yield
