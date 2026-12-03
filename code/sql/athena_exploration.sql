-- =====================================================================================
-- AeroForge | Amazon Athena exploration & data-quality profiling (Part 3, Labs 5 and 6)
-- Glue databases:  aeroforge_raw (crawled from raw/), aeroforge_curated, aeroforge_gold
-- Before running: Athena > Settings > Query result location = s3://aeroforge-ops-<initials>-<acct>/athena-results/
-- Record "Data scanned" for queries A1 and C1. You will use it in your cost analysis.
-- =====================================================================================

-- ---------------------------------------------------------------- A. RAW zone profiling
-- A1. Volume by partition (Hive-style partitions plant=/dt= were discovered by the crawler)
SELECT plant, dt, COUNT(*) AS events
FROM aeroforge_raw.iot_telemetry
GROUP BY plant, dt
ORDER BY plant, dt
LIMIT 100;

-- A2. Partition pruning: same question for ONE day. Compare "Data scanned" with A1.
SELECT machine_id, COUNT(*) AS events
FROM aeroforge_raw.iot_telemetry
WHERE plant = 'WIC' AND dt = '2026-09-21'
GROUP BY machine_id;

-- A3. Navigate nested JSON (struct dot-notation)
SELECT machine_id, event_ts, status, metrics.vibration_mm_s, metrics.temperature, temp_unit
FROM aeroforge_raw.iot_telemetry
WHERE plant = 'WIC' AND dt = '2026-09-21' AND machine_id = 'WIC-CNC-03'
ORDER BY event_ts
LIMIT 50;

-- A4. DATA QUALITY: duplicate deliveries (same event_id more than once)
SELECT COUNT(*) AS total_rows, COUNT(DISTINCT event_id) AS distinct_events,
       COUNT(*) - COUNT(DISTINCT event_id) AS duplicate_rows
FROM aeroforge_raw.iot_telemetry;

-- A5. DATA QUALITY: unit inconsistency. Which gateway sent Fahrenheit, and when?
SELECT plant, gateway.gateway_id, gateway.firmware, temp_unit, MIN(event_ts) AS first_seen, MAX(event_ts) AS last_seen,
       COUNT(*) AS rows_
FROM aeroforge_raw.iot_telemetry
GROUP BY plant, gateway.gateway_id, gateway.firmware, temp_unit
ORDER BY plant, temp_unit;

-- A6. DATA QUALITY: late-arriving events (ingest more than 10 minutes after the event)
SELECT plant, COUNT(*) AS late_events
FROM aeroforge_raw.iot_telemetry
WHERE date_diff('second', from_iso8601_timestamp(event_ts), from_iso8601_timestamp(ingest_ts)) > 600
GROUP BY plant;

-- A7. Semi-structured API payload: UNNEST the array returned by the market-data API
SELECT d.date, d.titanium_6al4v_bar_usd_per_kg, d.aluminum_lme_usd_per_mt
FROM aeroforge_raw.commodity_prices
CROSS JOIN UNNEST(data) AS t(d)
ORDER BY d.date DESC
LIMIT 20;

-- A8. Inconsistent categorical labels in CMMS (fixed by the Glue job with initcap/regexp_replace)
SELECT failure_mode, COUNT(*) FROM aeroforge_raw.maintenance_work_orders
WHERE wo_type = 'CM' GROUP BY failure_mode ORDER BY 1;

-- A9. Finance DQ: GL lines with no cost center
SELECT plant_id, COUNT(*) AS lines
FROM aeroforge_raw.gl_actuals
WHERE cost_center IS NULL OR trim(cost_center) = ''
GROUP BY plant_id;

-- ---------------------------------------------------------------- B. CURATED zone checks (after Glue job #1)
-- B1. De-duplication and unit conversion worked?
SELECT COUNT(*) AS rows_, COUNT(DISTINCT event_id) AS distinct_events,
       SUM(CASE WHEN dq_temp_converted THEN 1 ELSE 0 END) AS converted_from_f,
       MAX(temperature_c) FILTER (WHERE asset_type = 'CMM_INSPECTION') AS max_cmm_temp_c   -- should be ~21 C, not ~70
FROM aeroforge_curated.telemetry;

-- B2. Every telemetry machine exists in the asset register (referential integrity)
SELECT t.machine_id
FROM (SELECT DISTINCT machine_id FROM aeroforge_curated.telemetry) t
LEFT JOIN aeroforge_curated.master_assets a ON a.machine_id = t.machine_id
WHERE a.machine_id IS NULL;

-- ---------------------------------------------------------------- C. GOLD zone analytics (after Glue job #2)
-- C1. Same "events per plant" question on columnar Parquet. Compare "Data scanned" with A1. Why so different?
SELECT plant_id, SUM(readings) AS events FROM aeroforge_gold.fact_machine_health_hourly GROUP BY plant_id;

-- C2. Hour-by-hour health of the machine that failed on Sep 22
SELECT event_hour, avg_vibration, max_vibration, avg_temperature_c, alarm_count
FROM aeroforge_gold.fact_machine_health_hourly
WHERE machine_id = 'WIC-CNC-03' AND event_hour BETWEEN TIMESTAMP '2026-09-14 00:00:00' AND TIMESTAMP '2026-09-23 00:00:00'
ORDER BY event_hour;

-- C3. Class balance of the ML label (needed before you train a model)
SELECT label_failure_48h, COUNT(*) AS hours FROM aeroforge_gold.ml_features GROUP BY 1;

-- C4. Join operational + external data: did hot days raise energy use? (weather from the Lambda API ingestion)
SELECT d.plant_id, d.activity_date, w.temp_max_c, ROUND(SUM(d.energy_kwh), 0) AS kwh
FROM aeroforge_gold.fact_machine_daily d
JOIN aeroforge_curated.weather_daily w ON w.plant_id = d.plant_id AND w.weather_date = d.activity_date
GROUP BY d.plant_id, d.activity_date, w.temp_max_c
ORDER BY d.plant_id, d.activity_date;

-- C5. Create a reusable VIEW for dashboards (Athena views are stored in the Glue Data Catalog)
CREATE OR REPLACE VIEW aeroforge_gold.v_plant_daily_kpis AS
SELECT plant_id, activity_date, ROUND(AVG(oee), 3) AS oee, SUM(down_minutes) AS down_minutes,
       ROUND(SUM(energy_cost_usd), 2) AS energy_cost_usd, SUM(alarm_count) AS alarms
FROM aeroforge_gold.fact_machine_daily
GROUP BY plant_id, activity_date;
