# Databricks notebook source
# MAGIC %md
# MAGIC # Create Unity Catalog objects
# MAGIC Runs as the first task of the refresh job. Idempotent: safe to run every time.
# MAGIC
# MAGIC * Schemas for bronze, silver and gold (one set per bundle target).
# MAGIC * The shared landing schema and volume, plus one folder per dataset so Auto Loader
# MAGIC   has a path to watch before the first file arrives.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")  # noqa: F821
dbutils.widgets.text("schema_prefix", "aeso_dev")  # noqa: F821
dbutils.widgets.text("landing_schema", "alberta_energy_landing")  # noqa: F821
dbutils.widgets.text("datasets", "pool_price,alberta_internal_load,csd_generation")  # noqa: F821

catalog = dbutils.widgets.get("catalog")  # noqa: F821
prefix = dbutils.widgets.get("schema_prefix")  # noqa: F821
landing_schema = dbutils.widgets.get("landing_schema")  # noqa: F821
datasets = [d.strip() for d in dbutils.widgets.get("datasets").split(",") if d.strip()]  # noqa: F821

# COMMAND ----------

layers = {
    "bronze": "Raw AESO records loaded by Auto Loader",
    "silver": "Typed, validated, deduplicated AESO data",
    "gold": "Star schema for analytics",
}
for layer, comment in layers.items():
    spark.sql(  # noqa: F821
        f"CREATE SCHEMA IF NOT EXISTS {catalog}.{prefix}_{layer} COMMENT '{comment}'"
    )

spark.sql(  # noqa: F821
    f"CREATE SCHEMA IF NOT EXISTS {catalog}.{landing_schema} "
    "COMMENT 'Landing zone for raw files from the AESO extractor'"
)
spark.sql(  # noqa: F821
    f"CREATE VOLUME IF NOT EXISTS {catalog}.{landing_schema}.raw "
    "COMMENT 'Append-only NDJSON files written by GitHub Actions'"
)

for ds in datasets:
    dbutils.fs.mkdirs(f"/Volumes/{catalog}/{landing_schema}/raw/{ds}")  # noqa: F821

print(f"Ready: {catalog}.{prefix}_bronze/silver/gold, /Volumes/{catalog}/{landing_schema}/raw")
