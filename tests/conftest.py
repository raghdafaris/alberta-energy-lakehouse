"""Shared fakes. Payload shapes follow the AESO API; the numbers are made up for tests."""

from __future__ import annotations

from typing import Any

import pytest
import requests

POOL_PRICE_PAYLOAD = {
    "timestamp": "2026-12-05 20:00:00.000+0000",
    "responseCode": "200",
    "return": {
        "Pool Price Report": [
            {
                "begin_datetime_utc": "2026-12-05 07:00",
                "begin_datetime_mpt": "2026-12-05 00:00",
                "pool_price": "41.10",
                "forecast_pool_price": "39.00",
                "rolling_30day_avg": "55.20",
            },
            {
                "begin_datetime_utc": "2026-12-05 08:00",
                "begin_datetime_mpt": "2026-12-05 01:00",
                "pool_price": "",
                "forecast_pool_price": "38.50",
                "rolling_30day_avg": "",
            },
        ]
    },
}

CSD_PAYLOAD = {
    "return": {
        "effective_datetime_utc": "2026-12-05 20:15",
        "generation_data_list": [
            {"fuel_type": "Wind", "aggregated_net_generation": 1500,
             "aggregated_maximum_capability": 5000, "aggregated_dispatched_contingency_reserve": 0},
            {"fuel_type": "Solar", "aggregated_net_generation": 300,
             "aggregated_maximum_capability": 2000, "aggregated_dispatched_contingency_reserve": 0},
        ],
        "interchange_list": [],
    }
}


class FakeResponse:
    def __init__(self, status_code: int, payload: Any = None, headers: dict | None = None):
        self.status_code = status_code
        self._payload = payload
        self.headers = headers or {}

    def json(self) -> Any:
        return self._payload


class FakeSession:
    """Returns queued responses (or raises queued exceptions) and records each call."""

    def __init__(self, responses: list[Any]):
        self.responses = list(responses)
        self.calls: list[dict[str, Any]] = []
        self.headers: dict[str, str] = {}

    def get(self, url, params=None, timeout=None):
        self.calls.append({"url": url, "params": params, "headers": dict(self.headers)})
        item = self.responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


@pytest.fixture
def no_sleep():
    waits: list[float] = []
    return waits, waits.append


@pytest.fixture
def connection_error():
    return requests.ConnectionError("boom")
