from __future__ import annotations

import pytest

from ogdc_runner.service.orders import OrderId


@pytest.fixture
def mock_order_id() -> OrderId:
    test_order_id = OrderId("test-order-id")

    return test_order_id
