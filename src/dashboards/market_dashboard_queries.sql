-- Datasets for the AI/BI dashboard "Alberta Electricity Market".
-- Build the dashboard in the Databricks UI from these queries, then bring it under the bundle:
--   databricks bundle generate dashboard --existing-id <dashboard-id> -t dev
-- Replace aeso_gold with aeso_dev_gold to point at the dev target.

-- 1. Daily price and load trend
SELECT d.calendar_date, a.avg_pool_price, a.on_peak_avg_price, a.off_peak_avg_price,
       a.avg_ail_mw, a.peak_ail_mw, a.price_spike_hours
FROM workspace.aeso_gold.agg_daily_market a
JOIN workspace.aeso_gold.dim_date d USING (date_key)
ORDER BY d.calendar_date;

-- 2. Average price by hour of day and season (heatmap)
SELECT h.hour_ending_label, d.season, round(avg(f.pool_price), 2) AS avg_pool_price
FROM workspace.aeso_gold.fact_market_hourly f
JOIN workspace.aeso_gold.dim_hour h USING (hour_ending)
JOIN workspace.aeso_gold.dim_date d USING (date_key)
WHERE f.is_price_settled
GROUP BY ALL;

-- 3. Price vs load (scatter)
SELECT f.ail_mw, f.pool_price, h.peak_period
FROM workspace.aeso_gold.fact_market_hourly f
JOIN workspace.aeso_gold.dim_hour h USING (hour_ending)
WHERE f.is_price_settled AND f.ail_mw IS NOT NULL;

-- 4. Generation mix at the latest snapshot
SELECT ft.fuel_type, ft.fuel_group, g.net_generation_mw, g.maximum_capability_mw,
       round(g.utilization_ratio * 100, 1) AS utilization_pct
FROM workspace.aeso_gold.fact_generation_snapshot g
JOIN workspace.aeso_gold.dim_fuel_type ft USING (fuel_type_key)
WHERE g.snapshot_utc = (SELECT max(snapshot_utc) FROM workspace.aeso_gold.fact_generation_snapshot);

-- 5. Renewable share of generation by day
SELECT d.calendar_date,
       round(100 * sum(CASE WHEN ft.is_renewable THEN g.net_generation_mw END)
                 / sum(g.net_generation_mw), 1) AS renewable_share_pct
FROM workspace.aeso_gold.fact_generation_snapshot g
JOIN workspace.aeso_gold.dim_fuel_type ft USING (fuel_type_key)
JOIN workspace.aeso_gold.dim_date d USING (date_key)
GROUP BY d.calendar_date
ORDER BY d.calendar_date;

-- 6. Data quality: expectation results from the pipeline event log
--    (replace <pipeline-id> with the id shown on the pipeline page)
SELECT timestamp,
       details:flow_progress.data_quality.expectations AS expectations
FROM event_log('<pipeline-id>')
WHERE event_type = 'flow_progress'
  AND details:flow_progress.data_quality.expectations IS NOT NULL
ORDER BY timestamp DESC;
