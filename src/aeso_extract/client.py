"""A small AESO API client with retries and back-off."""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from datetime import date
from typing import Any

import requests

from .datasets import BASE_URL, Dataset

log = logging.getLogger(__name__)

RETRY_STATUS = {429, 500, 502, 503, 504}


class AesoApiError(RuntimeError):
    """The API returned an error we should not retry, or retries ran out."""


class AesoClient:
    """Calls the AESO public API gateway.

    The API key travels only in the ``API-KEY`` header and is never logged.
    ``session`` and ``sleep`` can be injected so tests run without network or waiting.
    """

    def __init__(
        self,
        api_key: str,
        *,
        base_url: str = BASE_URL,
        session: requests.Session | None = None,
        timeout: float = 60.0,
        max_retries: int = 4,
        backoff_seconds: float = 2.0,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        if not api_key:
            raise ValueError("An AESO API key is required (set AESO_API_KEY).")
        self.base_url = base_url.rstrip("/")
        self.session = session or requests.Session()
        self.session.headers.update({"API-KEY": api_key, "Accept": "application/json"})
        self.timeout = timeout
        self.max_retries = max_retries
        self.backoff_seconds = backoff_seconds
        self._sleep = sleep

    def get_json(self, path: str, params: dict[str, str] | None = None) -> dict[str, Any]:
        """GET ``path`` and return the parsed JSON, retrying transient failures."""
        url = f"{self.base_url}/{path.lstrip('/')}"
        for attempt in range(self.max_retries + 1):
            try:
                resp = self.session.get(url, params=params, timeout=self.timeout)
            except (requests.ConnectionError, requests.Timeout) as exc:
                if attempt == self.max_retries:
                    raise AesoApiError(f"GET {path} failed after retries: {exc}") from exc
                self._wait(attempt, None, f"network error: {exc.__class__.__name__}")
                continue

            if resp.status_code in RETRY_STATUS and attempt < self.max_retries:
                self._wait(attempt, resp.headers.get("Retry-After"), f"HTTP {resp.status_code}")
                continue
            if resp.status_code != 200:
                raise AesoApiError(f"GET {path} returned HTTP {resp.status_code}")
            return resp.json()
        raise AesoApiError(f"GET {path} failed after retries")  # pragma: no cover

    def fetch_records(
        self, dataset: Dataset, start: date | None = None, end: date | None = None
    ) -> list[dict[str, Any]]:
        """Fetch one dataset and return its list of records, unchanged except for parent fields."""
        params = None
        if dataset.windowed:
            if start is None or end is None:
                raise ValueError(f"{dataset.name} needs a start and end date")
            params = {"startDate": start.isoformat(), "endDate": end.isoformat()}
        payload = self.get_json(dataset.path, params)
        return extract_records(payload, dataset)

    def _wait(self, attempt: int, retry_after: str | None, reason: str) -> None:
        delay = self.backoff_seconds * (2**attempt)
        if retry_after and retry_after.isdigit():
            delay = max(delay, float(retry_after))
        log.warning("Retrying in %.0fs (%s)", delay, reason)
        self._sleep(delay)


def extract_records(payload: dict[str, Any], dataset: Dataset) -> list[dict[str, Any]]:
    """Walk ``dataset.records_path`` and copy any parent fields onto each record."""
    node: Any = payload
    parent: Any = None
    for key in dataset.records_path:
        if not isinstance(node, dict) or key not in node:
            raise AesoApiError(
                f"{dataset.name}: response is missing '{key}' "
                f"(expected path {' > '.join(dataset.records_path)})"
            )
        parent, node = node, node[key]
    if not isinstance(node, list):
        raise AesoApiError(f"{dataset.name}: expected a list of records, got {type(node).__name__}")

    extra = {f: parent.get(f) for f in dataset.parent_fields} if dataset.parent_fields else {}
    return [{**extra, **record} for record in node]
