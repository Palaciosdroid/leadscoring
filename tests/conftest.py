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


@pytest.fixture(autouse=True)
def _stub_block_list(request):
    if request.node.get_closest_marker("real_block_list"):
        yield
        return
    with patch("integrations.hubspot.is_phone_blocked", new_callable=AsyncMock, return_value=False), \
         patch("integrations.hubspot.fetch_excluded_phone_digits", new_callable=AsyncMock, return_value=set()):
        yield
