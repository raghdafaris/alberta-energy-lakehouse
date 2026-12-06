from datetime import date

import pytest

from aeso_extract.client import AesoApiError, AesoClient, extract_records
from aeso_extract.datasets import DATASETS, get_datasets
from tests.conftest import CSD_PAYLOAD, POOL_PRICE_PAYLOAD, FakeResponse, FakeSession


def make_client(session, sleep):
    return AesoClient("test-key", session=session, sleep=sleep, backoff_seconds=1)


def test_requires_api_key():
    with pytest.raises(ValueError):
        AesoClient("")


def test_sends_key_in_header_and_dates_as_params(no_sleep):
    _, sleep = no_sleep
    session = FakeSession([FakeResponse(200, POOL_PRICE_PAYLOAD)])
    records = make_client(session, sleep).fetch_records(
        DATASETS["pool_price"], date(2026, 12, 2), date(2026, 12, 5)
    )
    call = session.calls[0]
    assert call["url"].endswith("/poolprice-api/v1.1/price/poolPrice")
    assert call["params"] == {"startDate": "2026-12-02", "endDate": "2026-12-05"}
    assert call["headers"]["API-KEY"] == "test-key"
    assert "test-key" not in call["url"]
    assert len(records) == 2


def test_windowed_dataset_needs_dates(no_sleep):
    _, sleep = no_sleep
    with pytest.raises(ValueError):
        make_client(FakeSession([]), sleep).fetch_records(DATASETS["pool_price"])


def test_snapshot_dataset_sends_no_params_and_copies_parent_timestamp(no_sleep):
    _, sleep = no_sleep
    session = FakeSession([FakeResponse(200, CSD_PAYLOAD)])
    records = make_client(session, sleep).fetch_records(DATASETS["csd_generation"])
    assert session.calls[0]["params"] is None
    assert {r["effective_datetime_utc"] for r in records} == {"2026-12-05 20:15"}
    assert [r["fuel_type"] for r in records] == ["Wind", "Solar"]


def test_retries_transient_errors_with_backoff(no_sleep, connection_error):
    waits, sleep = no_sleep
    session = FakeSession(
        [connection_error, FakeResponse(503), FakeResponse(200, POOL_PRICE_PAYLOAD)]
    )
    make_client(session, sleep).get_json("poolprice-api/v1.1/price/poolPrice")
    assert len(session.calls) == 3
    assert waits == [1, 2]


def test_honours_retry_after(no_sleep):
    waits, sleep = no_sleep
    session = FakeSession([FakeResponse(429, headers={"Retry-After": "30"}), FakeResponse(200, {})])
    make_client(session, sleep).get_json("x")
    assert waits == [30]


def test_does_not_retry_client_errors(no_sleep):
    waits, sleep = no_sleep
    session = FakeSession([FakeResponse(401)])
    with pytest.raises(AesoApiError, match="401"):
        make_client(session, sleep).get_json("x")
    assert waits == []


def test_gives_up_after_max_retries(no_sleep):
    _, sleep = no_sleep
    session = FakeSession([FakeResponse(500)] * 5)
    with pytest.raises(AesoApiError):
        make_client(session, sleep).get_json("x")
    assert len(session.calls) == 5


def test_extract_records_reports_unexpected_shape():
    with pytest.raises(AesoApiError, match="Pool Price Report"):
        extract_records({"return": {}}, DATASETS["pool_price"])


def test_get_datasets_rejects_unknown_names():
    with pytest.raises(ValueError, match="nope"):
        get_datasets(["pool_price", "nope"])
