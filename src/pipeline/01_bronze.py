"""Bronze: raw AESO records, loaded incrementally from the landing volume with Auto Loader.

Bronze keeps every line from every landed file, with all source fields as strings, plus
lineage columns. Nothing is filtered or deduplicated here, so silver can always be rebuilt.
"""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

CATALOG = spark.conf.get("catalog")  # noqa: F821  (spark is provided by the pipeline runtime)
BRONZE = spark.conf.get("bronze_schema")  # noqa: F821
LANDING = spark.conf.get("landing_path")  # noqa: F821

BRONZE_PROPS = {"quality": "bronze"}

# Explicit string schemas: the pipeline can start before the first file lands (Auto Loader
# cannot infer a schema from an empty folder), and any field the API adds later is kept
# in _rescued_data instead of being lost or breaking the stream.
ENVELOPE = "_dataset STRING, _source_endpoint STRING, _extracted_at_utc STRING, " \
    "_window_start STRING, _window_end STRING"
SCHEMAS = {
    "pool_price": f"{ENVELOPE}, begin_datetime_utc STRING, begin_datetime_mpt STRING, "
    "pool_price STRING, forecast_pool_price STRING, rolling_30day_avg STRING",
    "alberta_internal_load": f"{ENVELOPE}, begin_datetime_utc STRING, begin_datetime_mpt STRING, "
    "alberta_internal_load STRING, forecast_alberta_internal_load STRING",
    "csd_generation": f"{ENVELOPE}, effective_datetime_utc STRING, fuel_type STRING, "
    "aggregated_net_generation STRING, aggregated_maximum_capability STRING, "
    "aggregated_dispatched_contingency_reserve STRING",
}


def autoload(dataset: str) -> DataFrame:
    """Incrementally read new NDJSON files for one dataset. Every column stays a string."""
    return (
        spark.readStream.format("cloudFiles")  # noqa: F821
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .option("rescuedDataColumn", "_rescued_data")
        .schema(SCHEMAS[dataset])
        .load(f"{LANDING}/{dataset}/")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_file_modified_at", F.col("_metadata.file_modification_time"))
        .withColumn("_ingested_at", F.current_timestamp())
    )


@dp.table(
    name=f"{CATALOG}.{BRONZE}.pool_price",
    comment="Raw AESO Pool Price Report records, one row per hour per extraction.",
    table_properties=BRONZE_PROPS,
)
def bronze_pool_price():
    return autoload("pool_price")


@dp.table(
    name=f"{CATALOG}.{BRONZE}.alberta_internal_load",
    comment="Raw AESO actual/forecast Alberta Internal Load, one row per hour per extraction.",
    table_properties=BRONZE_PROPS,
)
def bronze_alberta_internal_load():
    return autoload("alberta_internal_load")


@dp.table(
    name=f"{CATALOG}.{BRONZE}.csd_generation",
    comment="Raw AESO Current Supply & Demand snapshots, one row per fuel type per snapshot.",
    table_properties=BRONZE_PROPS,
)
def bronze_csd_generation():
    return autoload("csd_generation")
