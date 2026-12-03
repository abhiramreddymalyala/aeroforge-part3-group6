-- AeroForge Part 3, Lab 7: Q1-Q12 as run on Redshift cluster aeroforge-dw (Group 6). Q1-Q3 are the provided examples.
-- Q4 Unplanned (CM) downtime and maintenance cost by machine, then by failure mode
SELECT m.machine_id, m.asset_type, COUNT(*) AS cm_wos, ROUND(SUM(f.downtime_hours),1) AS downtime_h, ROUND(SUM(f.total_cost_usd),0) AS cost_usd
FROM aeroforge.fact_maintenance f JOIN aeroforge.dim_machine m ON m.machine_id = f.machine_id
WHERE f.wo_type = 'CM' GROUP BY 1,2 ORDER BY downtime_h DESC LIMIT 6;
SELECT failure_mode, COUNT(*) AS wos, ROUND(SUM(total_cost_usd),0) AS cost_usd
FROM aeroforge.fact_maintenance WHERE wo_type = 'CM' GROUP BY 1 ORDER BY cost_usd DESC LIMIT 4;
-- Q5 Abnormal scrap days for QRO-ACL-01 (> 2x average daily scrap rate)
WITH d AS (SELECT production_date, SUM(qty_scrap)::float / NULLIF(SUM(qty_completed),0) AS r
           FROM aeroforge.fact_production WHERE machine_id = 'QRO-ACL-01' GROUP BY 1),
     x AS (SELECT production_date, r, AVG(r) OVER () AS a FROM d)
SELECT production_date, ROUND(r,4) AS scrap_rate, ROUND(a,4) AS avg_rate FROM x WHERE r > 2*a ORDER BY 1;
-- Q6 WIC-CNC-03 vibration vs scrap, Sep 10-23
SELECT d.activity_date, ROUND(d.avg_vibration,3) AS avg_vibration, p.scrap
FROM aeroforge.fact_machine_daily d
LEFT JOIN (SELECT machine_id, production_date, SUM(qty_scrap) AS scrap FROM aeroforge.fact_production GROUP BY 1,2) p
  ON p.machine_id = d.machine_id AND p.production_date = d.activity_date
WHERE d.machine_id = 'WIC-CNC-03' AND d.activity_date BETWEEN '2026-09-10' AND '2026-09-23' ORDER BY 1;
-- Q7 Purchase price variance by material and month
SELECT material_code, DATE_TRUNC('month', invoice_date) AS month, ROUND(AVG(unit_price_usd),2) AS avg_price,
       ROUND(AVG(std_price_usd),2) AS std_price, ROUND(SUM(ppv_usd),0) AS ppv_usd
FROM aeroforge.fact_ap_invoice GROUP BY 1,2 ORDER BY ABS(SUM(ppv_usd)) DESC LIMIT 6;
-- Q8 Possible duplicate supplier invoices
SELECT supplier_id, supplier_invoice_no, COUNT(*) AS n, LISTAGG(invoice_id, ',') WITHIN GROUP (ORDER BY invoice_id) AS ids, ROUND(SUM(amount_usd),0) AS amount_usd
FROM aeroforge.fact_ap_invoice GROUP BY 1,2 HAVING COUNT(*) > 1 ORDER BY amount_usd DESC LIMIT 6;
-- Q9 Cost of poor quality % of revenue by plant and program
SELECT p.plant_id, d.program, ROUND(SUM(p.scrap_cost_usd),0) AS scrap_usd, ROUND(SUM(p.revenue_usd),0) AS revenue_usd,
       ROUND(100*SUM(p.scrap_cost_usd)/NULLIF(SUM(p.revenue_usd),0),2) AS copq_pct
FROM aeroforge.fact_production p JOIN aeroforge.dim_part d ON d.part_number = p.part_number GROUP BY 1,2 ORDER BY copq_pct DESC LIMIT 6;
-- Q10 Energy cost per good part by asset type
WITH e AS (SELECT machine_id, SUM(energy_cost_usd) AS ec FROM aeroforge.fact_machine_daily GROUP BY 1),
     g AS (SELECT machine_id, SUM(qty_good) AS gp FROM aeroforge.fact_production GROUP BY 1)
SELECT m.asset_type, ROUND(SUM(e.ec),0) AS energy_usd, SUM(g.gp) AS good_parts, ROUND(SUM(e.ec)/NULLIF(SUM(g.gp),0),3) AS usd_per_good_part
FROM e JOIN g ON g.machine_id = e.machine_id JOIN aeroforge.dim_machine m ON m.machine_id = e.machine_id GROUP BY 1 ORDER BY 4 DESC;
-- Q11 GL scrap expense (5300) vs MES scrap cost, September
WITH gl AS (SELECT plant_id, SUM(amount_usd) AS a FROM aeroforge.fact_gl WHERE gl_account = '5300' AND fiscal_period = 'FY27-P03' GROUP BY 1),
     mes AS (SELECT plant_id, SUM(scrap_cost_usd) AS b FROM aeroforge.fact_production WHERE production_date BETWEEN '2026-09-01' AND '2026-09-30' GROUP BY 1)
SELECT gl.plant_id, ROUND(a,0) AS gl_scrap, ROUND(b,0) AS mes_scrap, ROUND(a-b,0) AS diff FROM gl JOIN mes ON mes.plant_id = gl.plant_id;
-- Q12 GL lines without a cost center
SELECT plant_id, COUNT(*) AS lines, ROUND(SUM(amount_usd),0) AS amount_usd FROM aeroforge.fact_gl WHERE dq_missing_cost_center GROUP BY 1 ORDER BY 1;
