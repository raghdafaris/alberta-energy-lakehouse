"""The AESO datasets this project lands, and where each one lives in the API response."""

from __future__ import annotations

from dataclasses import dataclass, field

BASE_URL = "https://apimgw.aeso.ca/public"


@dataclass(frozen=True)
class Dataset:
    """One AESO API endpoint that becomes one bronze table.

    Attributes:
        name: Folder name in the landing volume and bronze table name.
        path: Endpoint path after ``BASE_URL``.
        records_path: Keys to follow in the JSON response to reach the list of records.
        windowed: True if the endpoint takes ``startDate`` / ``endDate`` (Mountain-time days).
        parent_fields: Fields copied from the parent object onto every record
            (used for snapshot endpoints where the timestamp sits above the list).
    """

    name: str
    path: str
    records_path: tuple[str, ...]
    windowed: bool
    parent_fields: tuple[str, ...] = field(default_factory=tuple)


DATASETS: dict[str, Dataset] = {
    # Hourly pool price (CAD/MWh), forecast price and 30-day rolling average.
    "pool_price": Dataset(
        name="pool_price",
        path="poolprice-api/v1.1/price/poolPrice",
        records_path=("return", "Pool Price Report"),
        windowed=True,
    ),
    # Hourly actual and forecast Alberta Internal Load (MW).
    "alberta_internal_load": Dataset(
        name="alberta_internal_load",
        path="actualforecast-api/v1/load/albertaInternalLoad",
        records_path=("return", "Actual Forecast Report"),
        windowed=True,
    ),
    # Current Supply & Demand: a point-in-time snapshot of generation by fuel type.
    "csd_generation": Dataset(
        name="csd_generation",
        path="currentsupplydemand-api/v2/csd/summary/current",
        records_path=("return", "generation_data_list"),
        windowed=False,
        parent_fields=("effective_datetime_utc",),
    ),
}


def get_datasets(names: list[str]) -> list[Dataset]:
    """Look up datasets by name, failing loudly on a typo."""
    unknown = [n for n in names if n not in DATASETS]
    if unknown:
        raise ValueError(f"Unknown dataset(s): {', '.join(unknown)}. Known: {', '.join(DATASETS)}")
    return [DATASETS[n] for n in names]
