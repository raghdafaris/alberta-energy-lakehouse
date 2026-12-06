"""Command line entry point.

Examples:
    # Scheduled run (what GitHub Actions does every hour)
    python -m aeso_extract --dest volume --volume-root /Volumes/workspace/alberta_energy_landing/raw

    # One-off backfill of two years of prices and load
    python -m aeso_extract --datasets pool_price,alberta_internal_load \
        --start 2024-01-01 --end 2025-12-31 --dest volume --volume-root /Volumes/...

    # Try it locally without Databricks
    python -m aeso_extract --dest local --out-dir ./landing
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from datetime import date, datetime, timezone

from .client import AesoClient
from .datasets import DATASETS, Dataset, get_datasets
from .landing import LocalWriter, VolumeWriter, Writer, build_envelope, landing_relpath, to_ndjson
from .windows import plan_windows, rolling_window

log = logging.getLogger("aeso_extract")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(prog="aeso_extract", description=__doc__.split("\n")[0])
    p.add_argument("--datasets", default=",".join(DATASETS), help="Comma-separated dataset names")
    p.add_argument("--lookback-days", type=int, default=3, help="Rolling window (days)")
    p.add_argument("--start", type=date.fromisoformat, help="Backfill start date (YYYY-MM-DD)")
    p.add_argument("--end", type=date.fromisoformat, help="Backfill end date (YYYY-MM-DD)")
    p.add_argument("--max-days-per-request", type=int, default=31)
    p.add_argument("--dest", choices=["local", "volume"], default="local")
    p.add_argument("--out-dir", default="landing", help="Folder for --dest local")
    p.add_argument("--volume-root", help="/Volumes/<catalog>/<schema>/<volume> for --dest volume")
    args = p.parse_args(argv)

    if (args.start is None) != (args.end is None):
        p.error("--start and --end must be given together")
    if args.dest == "volume" and not args.volume_root:
        p.error("--volume-root is required with --dest volume")
    return args


def run(
    datasets: list[Dataset],
    client: AesoClient,
    writer: Writer,
    windows: list[tuple[date, date]],
    now: datetime | None = None,
) -> dict[str, int]:
    """Extract every dataset and land one file per API call. Returns records written per dataset."""
    counts: dict[str, int] = {}
    for ds in datasets:
        counts[ds.name] = 0
        for window in windows if ds.windowed else [None]:
            extracted_at = now or datetime.now(tz=timezone.utc)
            records = client.fetch_records(ds, *(window or (None, None)))
            if not records:
                log.info("%s %s: no records, nothing landed", ds.name, window or "snapshot")
                continue
            data = to_ndjson(records, build_envelope(ds.name, ds.path, extracted_at, window))
            target = writer.write(landing_relpath(ds.name, extracted_at, window), data)
            counts[ds.name] += len(records)
            log.info("%s: landed %d records -> %s", ds.name, len(records), target)
    return counts


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args = parse_args(argv)

    if args.start:
        windows = plan_windows(args.start, args.end, args.max_days_per_request)
    else:
        windows = [rolling_window(args.lookback_days)]

    client = AesoClient(os.environ.get("AESO_API_KEY", ""))
    writer: Writer = (
        VolumeWriter(args.volume_root) if args.dest == "volume" else LocalWriter(args.out_dir)
    )
    datasets = get_datasets([d.strip() for d in args.datasets.split(",") if d.strip()])
    counts = run(datasets, client, writer, windows)
    log.info("Done: %s", counts)
    return 0


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
