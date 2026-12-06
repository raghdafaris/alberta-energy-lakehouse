"""Silver: typed, validated, one row per business key.

The extractor re-reads overlapping windows, so bronze holds several versions of the same
hour (a provisional price, then the settled one). AUTO CDC keeps the latest version per key,
ordered by extraction time. That matters because Auto Loader does not guarantee file order.

Expectations:
  * expect_or_drop: rows we cannot use at all (no timestamp) are dropped and counted.
  * expect: rows outside known market rules are kept but counted in the pipeline event log.
"""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

CATALOG = spark.conf.get("catalog")  # noqa: F821
BRONZE = spark.conf.get("bronze_schema")  # noqa: F821
SILVER = spark.conf.get("silver_schema")  # noqa: F821

SILVER_PROPS = {"quality": "silver"}
MARKET_TZ = "America/Edmonton"


def ts(col: str) -> F.Column:
    """Parse AESO timestamps ('yyyy-MM-dd HH:mm', sometimes with seconds) without failing."""
    return F.expr(f"coalesce(try_to_timestamp({col}, 'yyyy-MM-dd HH:mm'), try_to_timestamp({col}))")


def num(col: str, dtype: str = "decimal(12,2)") -> F.Column:
    """Cast a string to a number; empty strings (e.g. unsettled hours) become NULL."""
    return F.expr(f"try_cast(nullif(trim({col}), '') AS {dtype})")


def with_lineage(df: DataFrame) -> DataFrame:
    return df.withColumn("extracted_at_utc", F.to_timestamp("_extracted_at_utc")).withColumn(
        "source_file", F.col("_source_file")
    )


# ---------------------------------------------------------------- pool price (hourly)
@dp.temporary_view(name="pool_price_typed")
@dp.expect_or_drop("has_hour", "begin_datetime_utc IS NOT NULL")
@dp.expect_or_drop("has_extraction_time", "extracted_at_utc IS NOT NULL")
@dp.expect("price_within_market_limits", "pool_price IS NULL OR pool_price BETWEEN 0 AND 999.99")
def pool_price_typed():
    df = spark.readStream.table(f"{CATALOG}.{BRONZE}.pool_price")  # noqa: F821
    return with_lineage(df).select(
        ts("begin_datetime_utc").alias("begin_datetime_utc"),
        F.from_utc_timestamp(ts("begin_datetime_utc"), MARKET_TZ).alias("begin_datetime_mt"),
        num("pool_price").alias("pool_price"),
        num("forecast_pool_price").alias("forecast_pool_price"),
        num("rolling_30day_avg").alias("rolling_30day_avg"),
        "extracted_at_utc",
        "source_file",
    )


dp.create_streaming_table(
    name=f"{CATALOG}.{SILVER}.pool_price_hourly",
    comment="Latest known pool price per hour (CAD/MWh). NULL pool_price = hour not settled yet.",
    table_properties=SILVER_PROPS,
)
dp.create_auto_cdc_flow(
    target=f"{CATALOG}.{SILVER}.pool_price_hourly",
    source="pool_price_typed",
    keys=["begin_datetime_utc"],
    sequence_by="extracted_at_utc",
    stored_as_scd_type=1,
)


# ---------------------------------------------------------------- Alberta Internal Load (hourly)
@dp.temporary_view(name="alberta_internal_load_typed")
@dp.expect_or_drop("has_hour", "begin_datetime_utc IS NOT NULL")
@dp.expect_or_drop("has_extraction_time", "extracted_at_utc IS NOT NULL")
@dp.expect("load_positive", "ail_mw IS NULL OR ail_mw > 0")
@dp.expect("forecast_load_positive", "forecast_ail_mw IS NULL OR forecast_ail_mw > 0")
def alberta_internal_load_typed():
    df = spark.readStream.table(f"{CATALOG}.{BRONZE}.alberta_internal_load")  # noqa: F821
    return with_lineage(df).select(
        ts("begin_datetime_utc").alias("begin_datetime_utc"),
        F.from_utc_timestamp(ts("begin_datetime_utc"), MARKET_TZ).alias("begin_datetime_mt"),
        num("alberta_internal_load", "decimal(10,1)").alias("ail_mw"),
        num("forecast_alberta_internal_load", "decimal(10,1)").alias("forecast_ail_mw"),
        "extracted_at_utc",
        "source_file",
    )


dp.create_streaming_table(
    name=f"{CATALOG}.{SILVER}.alberta_internal_load_hourly",
    comment="Latest known actual and forecast Alberta Internal Load per hour (MW).",
    table_properties=SILVER_PROPS,
)
dp.create_auto_cdc_flow(
    target=f"{CATALOG}.{SILVER}.alberta_internal_load_hourly",
    source="alberta_internal_load_typed",
    keys=["begin_datetime_utc"],
    sequence_by="extracted_at_utc",
    stored_as_scd_type=1,
)


# ---------------------------------------------------------------- generation by fuel (snapshots)
@dp.temporary_view(name="csd_generation_typed")
@dp.expect_or_drop("has_snapshot_time", "snapshot_utc IS NOT NULL")
@dp.expect_or_drop("has_fuel_type", "fuel_type IS NOT NULL AND fuel_type <> ''")
@dp.expect("generation_within_capability", "net_generation_mw <= maximum_capability_mw")
def csd_generation_typed():
    df = spark.readStream.table(f"{CATALOG}.{BRONZE}.csd_generation")  # noqa: F821
    return with_lineage(df).select(
        ts("effective_datetime_utc").alias("snapshot_utc"),
        F.from_utc_timestamp(ts("effective_datetime_utc"), MARKET_TZ).alias("snapshot_mt"),
        F.trim("fuel_type").alias("fuel_type"),
        num("aggregated_net_generation", "decimal(10,1)").alias("net_generation_mw"),
        num("aggregated_maximum_capability", "decimal(10,1)").alias("maximum_capability_mw"),
        num("aggregated_dispatched_contingency_reserve", "decimal(10,1)").alias(
            "dispatched_contingency_reserve_mw"
        ),
        "extracted_at_utc",
        "source_file",
    )


dp.create_streaming_table(
    name=f"{CATALOG}.{SILVER}.generation_by_fuel_snapshot",
    comment="Generation and capability by fuel type, one row per AESO snapshot per fuel type.",
    table_properties=SILVER_PROPS,
)
dp.create_auto_cdc_flow(
    target=f"{CATALOG}.{SILVER}.generation_by_fuel_snapshot",
    source="csd_generation_typed",
    keys=["snapshot_utc", "fuel_type"],
    sequence_by="extracted_at_utc",
    stored_as_scd_type=1,
)
