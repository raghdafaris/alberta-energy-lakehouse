import json
from datetime import date, datetime, timezone

import pytest

from aeso_extract.cli import parse_args, run
from aeso_extract.client import AesoClient
from aeso_extract.datasets import get_datasets
from aeso_extract.landing import (
    LocalWriter,
    VolumeWriter,
    build_envelope,
    landing_relpath,
    to_ndjson,
)
from tests.conftest import CSD_PAYLOAD, POOL_PRICE_PAYLOAD, FakeResponse, FakeSession

NOW = datetime(2026, 12, 5, 20, 17, 3, tzinfo=timezone.utc)
WINDOW = (date(2026, 12, 2), date(2026, 12, 5))


def test_ndjson_keeps_source_fields_and_adds_envelope():
    env = build_envelope("pool_price", "poolprice-api/v1.1/price/poolPrice", NOW, WINDOW)
    lines = to_ndjson([{"pool_price": "41.10"}, {"pool_price": ""}], env).decode().splitlines()
    rows = [json.loads(line) for line in lines]
    assert [r["pool_price"] for r in rows] == ["41.10", ""]
    assert rows[0]["_extracted_at_utc"] == "2026-12-05T20:17:03+00:00"
    assert rows[0]["_window_start"] == "2026-12-02"


def test_ndjson_of_nothing_is_empty():
    assert to_ndjson([], build_envelope("x", "y", NOW, None)) == b""


def test_envelope_requires_aware_timestamp():
    with pytest.raises(ValueError):
        build_envelope("x", "y", datetime(2026, 1, 1), None)


def test_landing_relpath_is_partitioned_and_unique_per_window():
    assert landing_relpath("pool_price", NOW, WINDOW) == (
        "pool_price/ingest_date=2026-12-05/pool_price_20261205T201703Z_20261202-20261205.json"
    )
    snapshot = landing_relpath("csd_generation", NOW, None)
    assert snapshot.endswith("csd_generation_20261205T201703Z.json")


def test_local_writer_never_overwrites(tmp_path):
    writer = LocalWriter(tmp_path)
    writer.write("a/b.json", b"1")
    with pytest.raises(FileExistsError):
        writer.write("a/b.json", b"2")


def test_volume_writer_uploads_without_overwrite():
    class FakeFiles:
        def __init__(self):
            self.calls = []

        def upload(self, path, contents, overwrite):
            self.calls.append((path, contents.read(), overwrite))

    class FakeWorkspace:
        files = FakeFiles()

    ws = FakeWorkspace()
    target = VolumeWriter("/Volumes/workspace/landing/raw/", client=ws).write("x/y.json", b"{}")
    assert target == "/Volumes/workspace/landing/raw/x/y.json"
    assert ws.files.calls == [("/Volumes/workspace/landing/raw/x/y.json", b"{}", False)]


def test_volume_writer_rejects_non_volume_paths():
    with pytest.raises(ValueError):
        VolumeWriter("/tmp/raw", client=object())


def test_run_lands_one_file_per_call(tmp_path, no_sleep):
    _, sleep = no_sleep
    session = FakeSession([FakeResponse(200, POOL_PRICE_PAYLOAD), FakeResponse(200, CSD_PAYLOAD)])
    client = AesoClient("k", session=session, sleep=sleep)
    counts = run(
        get_datasets(["pool_price", "csd_generation"]), client, LocalWriter(tmp_path), [WINDOW], NOW
    )
    assert counts == {"pool_price": 2, "csd_generation": 2}
    files = sorted(p.relative_to(tmp_path).as_posix() for p in tmp_path.rglob("*.json"))
    assert len(files) == 2
    assert files[0].startswith("csd_generation/ingest_date=2026-12-05/")


def test_run_skips_empty_responses(tmp_path, no_sleep):
    _, sleep = no_sleep
    empty = {"return": {"Pool Price Report": []}}
    client = AesoClient("k", session=FakeSession([FakeResponse(200, empty)]), sleep=sleep)
    counts = run(get_datasets(["pool_price"]), client, LocalWriter(tmp_path), [WINDOW], NOW)
    assert counts == {"pool_price": 0}
    assert not list(tmp_path.rglob("*.json"))


def test_cli_requires_start_and_end_together():
    with pytest.raises(SystemExit):
        parse_args(["--start", "2024-01-01"])


def test_cli_requires_volume_root_for_volume_dest():
    with pytest.raises(SystemExit):
        parse_args(["--dest", "volume"])


def test_cli_parses_backfill():
    args = parse_args(["--start", "2024-01-01", "--end", "2024-02-01", "--datasets", "pool_price"])
    assert args.start == date(2024, 1, 1) and args.datasets == "pool_price"
