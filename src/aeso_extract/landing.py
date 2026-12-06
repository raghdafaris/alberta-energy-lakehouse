"""Write raw records as newline-delimited JSON into the landing zone.

Each file holds one API call's records. Every line keeps the source fields exactly as the
API returned them and adds a few ``_``-prefixed envelope fields that bronze uses for lineage
and that silver uses to keep the latest version of each record.

Layout: ``<root>/<dataset>/ingest_date=YYYY-MM-DD/<dataset>_<UTC timestamp>_<window>.json``
Files are never overwritten, so the landing zone is an append-only history of what the API said.
"""

from __future__ import annotations

import io
import json
import logging
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Protocol

log = logging.getLogger(__name__)


def build_envelope(
    dataset: str,
    endpoint: str,
    extracted_at: datetime,
    window: tuple[date, date] | None,
) -> dict[str, Any]:
    if extracted_at.tzinfo is None:
        raise ValueError("extracted_at must be timezone-aware")
    return {
        "_dataset": dataset,
        "_source_endpoint": endpoint,
        "_extracted_at_utc": extracted_at.astimezone(timezone.utc).isoformat(),
        "_window_start": window[0].isoformat() if window else None,
        "_window_end": window[1].isoformat() if window else None,
    }


def to_ndjson(records: list[dict[str, Any]], envelope: dict[str, Any]) -> bytes:
    """One JSON object per line. Source fields win over nothing; envelope keys start with ``_``."""
    lines = [json.dumps({**envelope, **r}, ensure_ascii=False, sort_keys=True) for r in records]
    return ("\n".join(lines) + "\n").encode("utf-8") if lines else b""


def landing_relpath(dataset: str, extracted_at: datetime, window: tuple[date, date] | None) -> str:
    ts = extracted_at.astimezone(timezone.utc)
    suffix = f"_{window[0]:%Y%m%d}-{window[1]:%Y%m%d}" if window else ""
    return f"{dataset}/ingest_date={ts:%Y-%m-%d}/{dataset}_{ts:%Y%m%dT%H%M%SZ}{suffix}.json"


class Writer(Protocol):
    def write(self, relpath: str, data: bytes) -> str: ...


class LocalWriter:
    """Writes to a local folder. Handy for development without a Databricks workspace."""

    def __init__(self, root: str | Path) -> None:
        self.root = Path(root)

    def write(self, relpath: str, data: bytes) -> str:
        target = self.root / relpath
        target.parent.mkdir(parents=True, exist_ok=True)
        if target.exists():
            raise FileExistsError(f"Refusing to overwrite {target}")
        target.write_bytes(data)
        return str(target)


class VolumeWriter:
    """Uploads to a Unity Catalog volume through the Databricks Files API.

    Authentication comes from the standard Databricks environment variables
    (``DATABRICKS_HOST`` plus ``DATABRICKS_TOKEN`` or OAuth client credentials).
    """

    def __init__(self, volume_root: str, client: Any | None = None) -> None:
        if not volume_root.startswith("/Volumes/"):
            raise ValueError("volume_root must look like /Volumes/<catalog>/<schema>/<volume>")
        self.volume_root = volume_root.rstrip("/")
        if client is None:
            from databricks.sdk import WorkspaceClient  # imported lazily: optional at test time

            client = WorkspaceClient()
        self.client = client

    def write(self, relpath: str, data: bytes) -> str:
        target = f"{self.volume_root}/{relpath}"
        self.client.files.upload(target, io.BytesIO(data), overwrite=False)
        return target
