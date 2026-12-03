# AeroForge Data Dictionary

Keys in **bold** are business keys. Timestamps are UTC unless noted. Money is in the stated currency.

## 1. IoT telemetry — `raw/iot_telemetry/` (JSON Lines, gzip; one event per machine every 5 minutes)
| Field | Type | Description |
|---|---|---|
| **event_id** | string | Unique event ID from the gateway. Gateways deliver *at least once*, so duplicates exist. |
| plant_id, machine_id, asset_type | string | Where the reading came from. machine_id joins to `master/assets`. |
| event_ts | ISO-8601 string | When the sensor reading was taken. |
| ingest_ts | ISO-8601 string | When the cloud received it (late arrivals exist). |
| status | string | RUNNING, IDLE, SETUP, MAINTENANCE (planned), DOWN (unplanned), OFF_SHIFT |
| work_order_id | string | MES order running on the machine (null when not running). |
| alarm_code | string | VIB_HIGH, SPINDLE_TEMP_HIGH, COOLANT_PRESS_LOW, CURE_TEMP_DEVIATION, VESSEL_PRESS_LOW, FURNACE_OVER_TEMP, FAULT |
| metrics.spindle_speed_rpm | double | CNC / drill cells only |
| metrics.spindle_load_pct | double | CNC / drill cells only |
| metrics.vibration_mm_s | double | Velocity RMS vibration |
| metrics.temperature | double | Spindle, vessel, furnace or room temperature, in `temp_unit` |
| temp_unit | string | `C` normally. One gateway reported `F` for a period. |
| metrics.pressure_bar | double | Coolant (CNC), pneumatic (drill), vessel (autoclave) |
| metrics.power_kw | double | Instantaneous electrical demand. Energy kWh = power_kw × 5/60 |
| gateway.gateway_id, gateway.firmware | string | Edge gateway identity and firmware version |

## 2. MES production orders — `raw/mes/production_orders/`
**work_order_id**, plant_id, machine_id, part_number, program, start_ts, end_ts (UTC, `YYYY-MM-DD HH:MM:SS`), shift (A/B/C local),
qty_planned, qty_completed, qty_good, qty_scrap, qty_rework, std_cycle_time_min, operator_id (pseudonymous), order_status (COMPLETE / INTERRUPTED).

## 3. Quality inspections — `raw/quality/inspections/`
**inspection_id**, work_order_id, part_number, plant_id, cmm_machine_id, characteristic (BORE_DIA, FLATNESS, HOLE_POS, THICKNESS),
nominal, lsl, usl, measured, uom (mm), result (PASS/FAIL), defect_code, inspected_ts, inspector_id.

## 4. CMMS maintenance orders — `raw/cmms/maintenance_work_orders/` (JSON Lines)
**mwo_id**, machine_id, plant_id, wo_type (PM = preventive, CM = corrective/unplanned), priority, failure_mode (free-text label; not standardized),
opened_ts, closed_ts, downtime_hours, labor_hours, labor_rate_local, parts_cost_local, currency, technician_notes (unstructured text), status.

## 5. ERP finance
**gl_actuals:** journal_id, line_no, posting_date, fiscal_period (FY27-P01 = July 2026), company_code, plant_id, cost_center, gl_account,
amount_local, currency (USD or MXN), source_system (MES-SHIP, MES-BACKFLUSH, MES-SCRAP, MES-REWORK, CMMS, AP, AP-UTIL, FA, PAYROLL), reference, description.
Debits are positive for expenses; revenue (4000) is shown as a positive amount for simplicity.

**ap_invoices:** **invoice_id**, supplier_id, supplier_invoice_no, plant_id, po_number, material_code, quantity, uom, unit_price, amount, currency,
invoice_date, due_date, paid_date (blank = unpaid), payment_terms, cost_center, gl_account.

**budget:** fiscal_period, plant_id, cost_center, gl_account, budget_amount_usd, budget_version.
**standard_costs:** **part_number**, fiscal_year, std_material_usd, std_labor_usd, std_overhead_usd, std_total_usd.

## 6. Master data
| Table | Key | Notable fields |
|---|---|---|
| plants | plant_id | latitude/longitude (for the weather API), timezone, company_code, currency, data_residency |
| assets | machine_id | asset_type, line_id, cost_center, manufacturer, model, install_date, acquisition_cost_usd, useful_life_years, criticality (A/B/C) |
| parts | part_number | program (SKYLARK, TALON, MERIDIAN), customer, routing_asset_type, material_code, unit_price_usd, export_controlled (Y/N) |
| materials | material_code | std_price_usd per uom |
| suppliers | supplier_id | country, category, payment_terms, risk_rating |
| cost_centers | cost_center | department, plant_id, company_code, cc_type |
| gl_accounts | gl_account | account_class, rollup (Revenue, COGS, Cost of Poor Quality, Variances, Plant OpEx, SG&A) |

## 7. External APIs
| Source | How students get it | Shape |
|---|---|---|
| Open-Meteo historical weather (real, free, no key) | Lambda `aeroforge-ingest-external-api` | `{latitude, longitude, daily:{time[], temperature_2m_max[], temperature_2m_min[], precipitation_sum[]}}` + plant_id |
| Market data (mock) | file provided, or instructor-hosted URL via MARKET_DATA_URL | `{source, endpoint, data:[{date, titanium_6al4v_bar_usd_per_kg, aluminum_lme_usd_per_mt, natural_gas_henry_hub_usd_per_mmbtu}]}` |
| Treasury FX (mock) | file provided | `{source, rates:[{date, base, quote, rate}]}` |

## 8. Gold layer (produced by Glue job 2)
dim_date, dim_plant, dim_machine, dim_part, dim_cost_center, dim_gl_account, fact_production, fact_machine_daily (OEE),
fact_machine_health_hourly, fact_maintenance, fact_gl, fact_budget, fact_ap_invoice (with PPV), agg_plant_pnl_monthly, ml_features.
**OEE** = Availability (run minutes ÷ scheduled minutes) × Performance (ideal minutes ÷ run minutes, capped at 1) × Quality (good ÷ completed).
**ml_features.label_failure_48h** = 1 when a corrective (CM) maintenance order opens on that machine within the next 48 hours.
