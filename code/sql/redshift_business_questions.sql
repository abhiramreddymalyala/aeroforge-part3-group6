-- =====================================================================================
-- AeroForge | Business questions for the Redshift warehouse (Part 3, Lab 7)
-- Q1-Q3 are worked examples. Write and run Q4-Q12 yourself in Redshift Query Editor v2.
-- Paste each query AND a screenshot of its result into your implementation report.
-- Every answer needs a one-sentence business interpretation ("so what?").
-- =====================================================================================

-- Q1. OEE by plant for September (worked example)
SELECT d.plant_id,
       ROUND(AVG(d.availability), 3) AS availability,
       ROUND(AVG(d.performance), 3)  AS performance,
       ROUND(AVG(d.quality_rate), 3) AS quality,
       ROUND(AVG(d.oee), 3)          AS oee
FROM aeroforge.fact_machine_daily d
WHERE d.oee IS NOT NULL
GROUP BY d.plant_id
ORDER BY oee;

-- Q2. Top 5 machines by scrap cost and share of their plant's scrap (worked example)
WITH m AS (
  SELECT plant_id, machine_id, SUM(qty_scrap) AS qty_scrap, SUM(scrap_cost_usd) AS scrap_cost_usd
  FROM aeroforge.fact_production GROUP BY plant_id, machine_id)
SELECT plant_id, machine_id, qty_scrap, ROUND(scrap_cost_usd, 0) AS scrap_cost_usd,
       ROUND(scrap_cost_usd / SUM(scrap_cost_usd) OVER (PARTITION BY plant_id), 3) AS share_of_plant
FROM m ORDER BY scrap_cost_usd DESC LIMIT 5;

-- Q3. Plant P&L vs budget for September (FY27-P03) by rollup (worked example)
SELECT plant_id, rollup, ROUND(SUM(actual_usd), 0) AS actual_usd, ROUND(SUM(budget_usd), 0) AS budget_usd,
       ROUND(SUM(variance_usd), 0) AS variance_usd
FROM aeroforge.agg_plant_pnl_monthly
WHERE fiscal_period = 'FY27-P03'
GROUP BY plant_id, rollup
ORDER BY plant_id, rollup;

-- Q4. Unplanned (CM) downtime and maintenance cost by machine
-- HINT: fact_maintenance (wo_type = 'CM') JOIN dim_machine. Rank by downtime_hours. Which failure mode cost the most?
-- TODO: your SQL here

-- Q5. Abnormal scrap days for the QRO autoclave (scrap rate > 2x its monthly average)
-- HINT: daily scrap rate = SUM(qty_scrap)/SUM(qty_completed) for machine_id = 'QRO-ACL-01'. Use a window AVG() OVER ()
--       and Redshift's QUALIFY clause (or a subquery) to keep days > 2x the monthly average.
-- TODO: your SQL here

-- Q6. Leading indicator: WIC-CNC-03 vibration vs scrap, Sep 10-23
-- HINT: fact_machine_daily LEFT JOIN fact_production on machine_id + date. Compare avg_vibration and qty_scrap by day.
--       How many days of warning did the vibration trend give before the failure? What would that have saved?
-- TODO: your SQL here

-- Q7. Purchase price variance (PPV) by material and month
-- HINT: fact_ap_invoice grouped by material_code and DATE_TRUNC('month', invoice_date). Compare avg unit price to std_price_usd.
--       Cross-check with the commodity_prices table in Athena.
-- TODO: your SQL here

-- Q8. Possible duplicate supplier invoices and dollars at risk
-- HINT: GROUP BY supplier_id, supplier_invoice_no HAVING COUNT(*) > 1. LISTAGG() shows the internal invoice IDs.
-- TODO: your SQL here

-- Q9. Cost of poor quality (scrap) as % of revenue by plant and program
-- HINT: fact_production JOIN dim_part. COPQ % = scrap_cost_usd / revenue_usd by plant and program.
-- TODO: your SQL here

-- Q10. Energy cost per good part by asset type
-- HINT: two CTEs (energy cost per machine from fact_machine_daily; good parts per machine from fact_production), then JOIN dim_machine.
-- TODO: your SQL here

-- Q11. Reconciliation: GL scrap expense (5300) vs MES scrap cost, September, by plant
-- HINT: GL account '5300' for FY27-P03 vs SUM(scrap_cost_usd) from fact_production, by plant. Explain the result.
-- TODO: your SQL here

-- Q12. Data quality: GL lines posted without a cost center
-- HINT: fact_gl WHERE dq_missing_cost_center. Who should fix these, and where in the pipeline should they be caught?
-- TODO: your SQL here
