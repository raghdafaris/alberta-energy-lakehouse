# Alberta Energy Lakehouse on Databricks

An end-to-end lakehouse for **public Alberta electricity market data** from the AESO (Alberta Electric System Operator). It lands raw API data hourly, loads it incrementally with **Auto Loader** into **bronze / silver / gold Delta tables in Unity Catalog**, models the gold layer as a **star schema**, enforces **data-quality expectations** in a **Lakeflow declarative pipeline**, and is deployed to dev and prod with **Databricks Asset Bundles** and **GitHub Actions**.

> **Status:** running on Databricks Free Edition with real AESO data from January 2024 onward. Hourly extraction, a daily pipeline refresh and CI/CD deploys are live.

![Alberta Electricity Market dashboard](docs/dashboard.png)

**Tech stack:** Python · SQL · PySpark · Databricks (Free Edition, serverless) · Delta Lake · Unity Catalog · Auto Loader · Lakeflow Spark Declarative Pipelines · AUTO CDC · Databricks Asset Bundles · GitHub Actions · AI/BI dashboards (deployed as code)

---

## The problem

Alberta's wholesale electricity price changes every hour and can range from $0 up to the $999.99/MWh cap. The AESO publishes prices, demand (Alberta Internal Load) and generation by fuel type through a public API, but only as point-in-time JSON. Answering simple questions over time ("When do price spikes happen?", "How good is the load forecast?", "How much of our power is renewable at 6 pm in January?") needs history, cleaning and a model built for analysis.

This project builds that history and model the way a production data platform would: incremental, idempotent, tested and deployed through CI/CD.

## Architecture

```mermaid
flowchart LR
    subgraph SRC["AESO public API"]
        A1["Pool price<br/>(hourly)"]
        A2["Alberta Internal Load<br/>(actual + forecast)"]
        A3["Current Supply & Demand<br/>(generation by fuel)"]
    end

    subgraph GHA["GitHub Actions (hourly)"]
        X["aeso_extract<br/>Python, retries, rolling window"]
    end

    subgraph DBX["Databricks Free Edition · Unity Catalog"]
        V[("Landing volume<br/>raw NDJSON,<br/>append-only")]
        subgraph P["Lakeflow declarative pipeline (serverless)"]
            B["Bronze<br/>Auto Loader<br/>streaming tables"]
            S["Silver<br/>typed + expectations<br/>AUTO CDC, latest per key"]
            G["Gold<br/>star schema<br/>materialized views"]
        end
        D["AI/BI dashboard"]
    end

    A1 & A2 & A3 --> X -->|Files API| V --> B --> S --> G --> D

    J["Job: aeso_refresh<br/>daily 06:30 MT"] -.runs.-> P
    CI["GitHub Actions<br/>test → validate → deploy<br/>(Asset Bundles: dev, prod)"] -.deploys.-> P & J

    style G fill:#1F5FA8,color:#fff,stroke:#1F5FA8
```

1. **Extract (GitHub Actions, hourly).** `aeso_extract` calls three AESO endpoints and writes each response, unchanged, as newline-delimited JSON into a Unity Catalog volume. Every line gets envelope fields (`_extracted_at_utc`, `_window_start`, …) for lineage.
2. **Bronze (Auto Loader).** Streaming tables pick up only new files. Each dataset has an explicit all-string schema, so the pipeline can start before the first file lands and a change in the API can't break ingestion. Any new field the API adds is kept in a `_rescued_data` column instead of being lost.
3. **Silver (AUTO CDC + expectations).** Types are cast, timestamps converted to Alberta time, and **AUTO CDC keeps the latest version of each hour**, ordered by extraction time.
4. **Gold (star schema).** Materialized views for dimensions, facts and a daily aggregate.
5. **Orchestration.** One job creates any missing schemas and the volume, then refreshes the pipeline.
6. **Dashboard.** An AI/BI dashboard defined in `src/dashboards/aeso_market.lvdash.json` and deployed by the bundle. Each target points it at its own gold schema.
7. **CI/CD.** Pull requests run lint, unit tests and `bundle validate`. Merges to `main` deploy to **dev**, then to **prod** behind a GitHub environment approval.

## Data model (gold)

```mermaid
erDiagram
    dim_date ||--o{ fact_market_hourly : date_key
    dim_hour ||--o{ fact_market_hourly : hour_ending
    dim_date ||--o{ fact_generation_snapshot : date_key
    dim_hour ||--o{ fact_generation_snapshot : hour_ending
    dim_fuel_type ||--o{ fact_generation_snapshot : fuel_type_key
    fact_market_hourly ||--o{ agg_daily_market : "rolled up by day"

    dim_date {
        int date_key PK
        date calendar_date
        int year
        int month
        string day_name
        boolean is_weekend
        string season
    }
    dim_hour {
        int hour_ending PK
        string hour_ending_label
        string peak_period
        string daypart
    }
    dim_fuel_type {
        bigint fuel_type_key PK
        string fuel_type
        string fuel_group
        boolean is_renewable
    }
    fact_market_hourly {
        timestamp begin_datetime_utc PK
        int date_key FK
        int hour_ending FK
        decimal pool_price
        decimal forecast_pool_price
        decimal ail_mw
        decimal forecast_ail_mw
        decimal price_forecast_error
        boolean is_price_settled
    }
    fact_generation_snapshot {
        timestamp snapshot_utc PK
        bigint fuel_type_key PK
        int date_key FK
        int hour_ending FK
        decimal net_generation_mw
        decimal maximum_capability_mw
        double utilization_ratio
    }
    agg_daily_market {
        int date_key PK
        decimal avg_pool_price
        decimal on_peak_avg_price
        decimal off_peak_avg_price
        int price_spike_hours
        decimal peak_ail_mw
        decimal load_forecast_mape_pct
    }
```

| Layer | Table | Grain |
|---|---|---|
| Bronze | `pool_price`, `alberta_internal_load`, `csd_generation` | One row per record per extraction (full history of what the API said) |
| Silver | `pool_price_hourly`, `alberta_internal_load_hourly` | One row per market hour (latest version) |
| Silver | `generation_by_fuel_snapshot` | One row per snapshot per fuel type |
| Gold | `dim_date`, `dim_hour`, `dim_fuel_type` | Dimensions |
| Gold | `fact_market_hourly`, `fact_generation_snapshot` | Facts |
| Gold | `agg_daily_market` | One row per market day |

## Data quality

Expectations are declared in the pipeline code, and their results are recorded in the pipeline event log (query 6 in [`src/dashboards/market_dashboard_queries.sql`](src/dashboards/market_dashboard_queries.sql)).

| Rule | Layer | Action |
|---|---|---|
| Hour / snapshot timestamp present and parseable | Silver | Drop the row |
| Extraction timestamp present (needed to pick the latest version) | Silver | Drop the row |
| Fuel type present | Silver | Drop the row |
| Pool price between $0 and $999.99/MWh (market limits) | Silver | Keep, count violations |
| Load and forecast load > 0 MW | Silver | Keep, count violations |
| Net generation ≤ maximum capability | Silver | Keep, count violations |
| Gold keys not null | Gold | Fail the update |
| Hour ending between 1 and 24 | Gold | Keep, count violations |

## Design decisions

**Land files first instead of calling the API from Databricks.** Free Edition limits outbound internet to a set of trusted domains. Extracting in GitHub Actions and landing files in a volume avoids that. It is also the standard landing-zone pattern: the raw files are an immutable record that every layer can be rebuilt from.

**Overlapping windows plus AUTO CDC instead of a watermark.** An hour's pool price is provisional until the hour settles, and forecasts change. Each run re-reads the last 3 days, and silver keeps the latest version per hour, ordered by `_extracted_at_utc`. Runs are idempotent and self-correcting, and no state lives in the extractor. Ordering by extraction time matters because Auto Loader does not guarantee file order.

**Incremental where it pays, full recompute where it's cheap.** Bronze and silver are streaming tables, so each run processes only new files, and cost grows with new data, not history. Gold tables are materialized views over small data (about 8,800 market hours and fewer than 100,000 generation rows a year). Serverless pipelines can refresh them incrementally where possible, and a full recompute is cheap at this size.

**Bronze columns are strings.** Type inference on JSON is fragile (`"41.10"` vs `""` for unsettled hours). Casting happens once, in silver, with `try_cast`, so a bad value becomes NULL and is counted rather than failing the stream.

**UTC grain, Alberta-time attributes.** Facts are keyed on the UTC hour. Date and hour-ending keys come from America/Edmonton time. When daylight saving time ends, the repeated 1 am hour stays as two rows instead of colliding.

**Stable surrogate key for fuel type.** `xxhash64(fuel_type)` doesn't change when a new fuel type appears, unlike a row number.

**Dashboard as code.** The dashboard JSON lives in the repo and is deployed by the bundle, so it is reviewed, versioned and promoted like the pipeline. Its queries use unqualified table names, and the bundle sets the catalog and schema per target.

**Cost on Free Edition.** Extraction is about 1 minute an hour on free GitHub runners. The pipeline is triggered once a day (not continuous) on serverless compute. Dev and prod share one workspace and are separated by schemas (`aeso_dev_*` and `aeso_*`); development mode prefixes dev resource names and pauses dev schedules. The landing volume is shared, because raw data is the same for every environment.

## Repository layout

```
├── databricks.yml                 # bundle: variables, dev and prod targets
├── resources/
│   ├── aeso_pipeline.yml          # Lakeflow pipeline (serverless)
│   ├── aeso_job.yml               # job: setup task → pipeline refresh, daily schedule
│   └── aeso_dashboard.yml         # AI/BI dashboard, deployed per target
├── src/
│   ├── aeso_extract/              # Python extractor (API client, windows, landing writers, CLI)
│   ├── pipeline/
│   │   ├── 01_bronze.py           # Auto Loader streaming tables
│   │   ├── 02_silver.py           # typing, expectations, AUTO CDC
│   │   └── 03_gold.sql            # star schema materialized views
│   ├── setup/create_objects.py    # creates schemas, volume and landing folders (idempotent)
│   └── dashboards/                # dashboard definition (.lvdash.json) and ad-hoc SQL
├── tests/                         # unit tests for the extractor (no network needed)
└── .github/workflows/
    ├── ci.yml                     # lint + tests + bundle validate
    ├── deploy.yml                 # deploy to dev, then prod (approval gate)
    └── extract.yml                # hourly extraction + manual backfill
```

## How to run

**You need:** a free [Databricks Free Edition](https://www.databricks.com/learn/free-edition) workspace, a free AESO API key from the [AESO developer portal](https://developer-apim.aeso.ca/) (subscribe to the public API product), the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html) and Python 3.10+.

```bash
# 1. Install and test the extractor
pip install -e ".[dev]"
pytest -q

# 2. Try the extractor locally (writes to ./landing, no Databricks needed)
export AESO_API_KEY=...            # never commit this
python -m aeso_extract --dest local --out-dir landing

# 3. Deploy the bundle to your dev target and run it once
#    (the first run creates the schemas and the landing volume)
export DATABRICKS_HOST=https://<workspace>.cloud.databricks.com
export DATABRICKS_TOKEN=...
databricks bundle deploy -t dev
databricks bundle run aeso_refresh -t dev

# 4. Land data in the volume, then refresh again
python -m aeso_extract --dest volume --volume-root /Volumes/workspace/alberta_energy_landing/raw
python -m aeso_extract --datasets pool_price,alberta_internal_load \
    --start 2024-01-01 --end 2025-12-31 \
    --dest volume --volume-root /Volumes/workspace/alberta_energy_landing/raw   # optional backfill
databricks bundle run aeso_refresh -t dev
```

**GitHub Actions setup:** add repository secrets `AESO_API_KEY`, `DATABRICKS_HOST` and `DATABRICKS_TOKEN`, and create `dev` and `prod` environments (add yourself as a required reviewer on `prod`). GitHub pauses scheduled workflows in repositories with no activity for 60 days.

## Results

Figures from the dev target on 5 December 2026, after backfilling from 1 January 2024.

| Check | Result |
|---|---|
| Market hours in `fact_market_hourly` | 25,676 settled hours (1 Jan 2024 → 5 Dec 2026) |
| Bronze → silver → gold reconciliation | 25,679 distinct hours in bronze, silver and gold alike; 0 duplicate hour keys |
| Average pool price | $47.16/MWh |
| Price range | $0.00 to $999.99/MWh (the market floor and cap) |
| Price-spike hours (≥ $500/MWh) | 419 |
| Peak Alberta demand | 12,785 MW |
| Incremental pipeline run (new hourly files only) | about 1.5 minutes on serverless |
| Pipeline errors / warnings on the verified runs | 0 / 0 |

As a cross-check, the 2024–2025 subset (17,544 hours) gives an average of $53.24/MWh and a median of $26.74/MWh, matching an independent analysis of the same AESO data.

What the dashboard shows:
- **Price rises with demand.** The average price climbs steadily from the lower demand bands to the 12,000 MW band.
- **Evening peaks.** In every season, prices peak in the late afternoon and evening (hour ending 17–21). Winter also has a morning peak.
- **Spikes cluster.** January 2024 had the most hours at or above $500/MWh of any month in the data.
- **Seasonal demand.** Daily peak demand follows a clear winter-high, spring-low cycle.

The first deploy surfaced two real issues, both fixed and covered in the code: Auto Loader can't infer a schema from an empty landing folder (bronze now uses explicit string schemas), and AESO sends fuel types in uppercase (the fuel dimension now normalizes them).

## Data source and credits

- Data: [AESO](https://www.aeso.ca/) public API, used under the AESO API Terms of Use. No data is committed to this repository.
- Endpoint paths and response fields were cross-checked against the open-source [gridstatus](https://github.com/gridstatus/gridstatus) library's AESO client.
- The 2024–2025 price cross-check uses the figures published in [alberta-power-dashboard](https://github.com/Kingjr101/alberta-power-dashboard).
- Not affiliated with or endorsed by the AESO.

## Author

**Raghda Al-Taei**, Data Engineer, Edmonton · [LinkedIn](https://www.linkedin.com/in/raghda-merry-al-taei-030738120) · [GitHub](https://github.com/raghdafaris)
