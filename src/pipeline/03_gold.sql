-- Gold: star schema for analytics and the dashboard.
--
--   dim_date, dim_hour, dim_fuel_type
--   fact_market_hourly           grain: one row per market hour (begin_datetime_utc)
--   fact_generation_snapshot     grain: one row per AESO snapshot per fuel type
--   agg_daily_market             grain: one row per market day (built on the fact)
--
-- Market time is America/Edmonton. The grain uses the UTC hour, so the repeated hour when
-- daylight saving time ends is two distinct rows instead of a duplicate key.
-- ${catalog}, ${silver_schema} and ${gold_schema} come from the pipeline configuration.

-- ------------------------------------------------------------------ dimensions
CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.${gold_schema}.dim_date (
  CONSTRAINT valid_date_key EXPECT (date_key IS NOT NULL) ON VIOLATION FAIL UPDATE
)
COMMENT 'Calendar dimension in Alberta market time, one row per day covered by the data.'
TBLPROPERTIES ('quality' = 'gold')
AS
WITH bounds AS (
  SELECT min(to_date(begin_datetime_mt)) AS first_day,
         max(to_date(begin_datetime_mt)) AS last_day
  FROM (
    SELECT begin_datetime_mt FROM ${catalog}.${silver_schema}.pool_price_hourly
    UNION ALL
    SELECT begin_datetime_mt FROM ${catalog}.${silver_schema}.alberta_internal_load_hourly
    UNION ALL
    SELECT snapshot_mt FROM ${catalog}.${silver_schema}.generation_by_fuel_snapshot
  )
),
days AS (
  SELECT explode(sequence(first_day, last_day, INTERVAL 1 DAY)) AS calendar_date
  FROM bounds
  WHERE first_day IS NOT NULL
)
SELECT
  CAST(date_format(calendar_date, 'yyyyMMdd') AS INT) AS date_key,
  calendar_date,
  year(calendar_date)                                  AS year,
  quarter(calendar_date)                               AS quarter,
  month(calendar_date)                                 AS month,
  date_format(calendar_date, 'MMMM')                   AS month_name,
  dayofweek(calendar_date)                             AS day_of_week,   -- 1 = Sunday
  date_format(calendar_date, 'EEEE')                   AS day_name,
  dayofweek(calendar_date) IN (1, 7)                   AS is_weekend,
  CASE WHEN month(calendar_date) IN (12, 1, 2) THEN 'Winter'
       WHEN month(calendar_date) IN (3, 4, 5)  THEN 'Spring'
       WHEN month(calendar_date) IN (6, 7, 8)  THEN 'Summer'
       ELSE 'Fall' END                                 AS season
FROM days;


CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.${gold_schema}.dim_hour
COMMENT 'Hour-ending dimension (HE01 = 00:00-01:00 market time). On-peak = HE08 to HE23, AESO convention.'
TBLPROPERTIES ('quality' = 'gold')
AS
SELECT
  he                                                   AS hour_ending,
  format_string('HE%02d', he)                          AS hour_ending_label,
  he - 1                                               AS hour_start_mt,
  CASE WHEN he BETWEEN 8 AND 23 THEN 'On-peak' ELSE 'Off-peak' END AS peak_period,
  CASE WHEN he BETWEEN 1 AND 6   THEN 'Night'
       WHEN he BETWEEN 7 AND 12  THEN 'Morning'
       WHEN he BETWEEN 13 AND 18 THEN 'Afternoon'
       ELSE 'Evening' END                              AS daypart
FROM (SELECT explode(sequence(1, 24)) AS he);


CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.${gold_schema}.dim_fuel_type
COMMENT 'Fuel types reported by AESO Current Supply & Demand. Key is a stable hash of the name.'
TBLPROPERTIES ('quality' = 'gold')
AS
SELECT
  xxhash64(fuel_type)                                  AS fuel_type_key,   -- hash of the raw AESO value
  initcap(lower(fuel_type))                            AS fuel_type,       -- AESO sends UPPERCASE names
  CASE WHEN upper(fuel_type) IN ('WIND', 'SOLAR', 'HYDRO') THEN 'Renewable'
       WHEN upper(fuel_type) IN ('COGENERATION', 'COMBINED CYCLE', 'SIMPLE CYCLE', 'GAS FIRED STEAM') THEN 'Natural gas'
       WHEN upper(fuel_type) = 'ENERGY STORAGE' THEN 'Storage'
       ELSE 'Other' END                                AS fuel_group,
  upper(fuel_type) IN ('WIND', 'SOLAR', 'HYDRO')       AS is_renewable
FROM (SELECT DISTINCT fuel_type FROM ${catalog}.${silver_schema}.generation_by_fuel_snapshot);


-- ------------------------------------------------------------------ facts
CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.${gold_schema}.fact_market_hourly (
  CONSTRAINT has_hour_key EXPECT (begin_datetime_utc IS NOT NULL) ON VIOLATION FAIL UPDATE,
  CONSTRAINT valid_hour_ending EXPECT (hour_ending BETWEEN 1 AND 24)
)
COMMENT 'One row per market hour: pool price, Alberta Internal Load and their forecasts.'
TBLPROPERTIES ('quality' = 'gold')
AS
WITH hours AS (
  SELECT
    coalesce(p.begin_datetime_utc, l.begin_datetime_utc) AS begin_datetime_utc,
    coalesce(p.begin_datetime_mt,  l.begin_datetime_mt)  AS begin_datetime_mt,
    p.pool_price,
    p.forecast_pool_price,
    p.rolling_30day_avg,
    l.ail_mw,
    l.forecast_ail_mw
  FROM ${catalog}.${silver_schema}.pool_price_hourly p
  FULL OUTER JOIN ${catalog}.${silver_schema}.alberta_internal_load_hourly l
    ON p.begin_datetime_utc = l.begin_datetime_utc
)
SELECT
  CAST(date_format(begin_datetime_mt, 'yyyyMMdd') AS INT) AS date_key,
  hour(begin_datetime_mt) + 1                              AS hour_ending,
  begin_datetime_utc,
  begin_datetime_mt,
  pool_price,
  forecast_pool_price,
  rolling_30day_avg,
  pool_price - forecast_pool_price                         AS price_forecast_error,
  ail_mw,
  forecast_ail_mw,
  ail_mw - forecast_ail_mw                                 AS load_forecast_error_mw,
  pool_price IS NOT NULL                                   AS is_price_settled,
  pool_price >= 500                                        AS is_price_spike
FROM hours;


CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.${gold_schema}.fact_generation_snapshot
COMMENT 'Generation by fuel type at each AESO snapshot, with utilization of available capability.'
TBLPROPERTIES ('quality' = 'gold')
AS
SELECT
  CAST(date_format(g.snapshot_mt, 'yyyyMMdd') AS INT)      AS date_key,
  hour(g.snapshot_mt) + 1                                  AS hour_ending,
  xxhash64(g.fuel_type)                                    AS fuel_type_key,
  g.snapshot_utc,
  g.snapshot_mt,
  g.net_generation_mw,
  g.maximum_capability_mw,
  g.dispatched_contingency_reserve_mw,
  try_divide(g.net_generation_mw, g.maximum_capability_mw) AS utilization_ratio
FROM ${catalog}.${silver_schema}.generation_by_fuel_snapshot g;


-- ------------------------------------------------------------------ aggregate for the dashboard
CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.${gold_schema}.agg_daily_market
COMMENT 'Daily market summary built from fact_market_hourly (settled hours only for price metrics).'
TBLPROPERTIES ('quality' = 'gold')
AS
SELECT
  f.date_key,
  count_if(f.is_price_settled)                                             AS settled_hours,
  round(avg(f.pool_price), 2)                                              AS avg_pool_price,
  round(avg(CASE WHEN h.peak_period = 'On-peak'  THEN f.pool_price END), 2) AS on_peak_avg_price,
  round(avg(CASE WHEN h.peak_period = 'Off-peak' THEN f.pool_price END), 2) AS off_peak_avg_price,
  max(f.pool_price)                                                        AS max_pool_price,
  count_if(f.is_price_spike)                                               AS price_spike_hours,
  round(avg(f.ail_mw), 0)                                                  AS avg_ail_mw,
  max(f.ail_mw)                                                            AS peak_ail_mw,
  round(avg(abs(f.load_forecast_error_mw) / f.ail_mw) * 100, 2)            AS load_forecast_mape_pct
FROM ${catalog}.${gold_schema}.fact_market_hourly f
JOIN ${catalog}.${gold_schema}.dim_hour h ON f.hour_ending = h.hour_ending
GROUP BY f.date_key;
