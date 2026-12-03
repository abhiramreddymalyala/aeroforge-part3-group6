-- AeroForge | Amazon Redshift star schema (generated from SCHEMAS in aeroforge_curated_to_gold.py)
-- Column ORDER must match gold/redshift_stage CSV files. Run in Redshift Query Editor v2 as the admin user.
-- Dimensions use DISTSTYLE ALL (small, replicated to every node); facts use a DISTKEY on the most common join
-- column and a SORTKEY on the date column used for range filters. PK/FK constraints are informational in Redshift
-- (not enforced) but help the query planner and document the model.

CREATE SCHEMA IF NOT EXISTS aeroforge;

DROP TABLE IF EXISTS aeroforge.dim_date CASCADE;
CREATE TABLE aeroforge.dim_date (
    date_key                    INTEGER NOT NULL,
    calendar_date               DATE,
    day_name                    VARCHAR(256),
    week_of_year                INTEGER,
    month_num                   INTEGER,
    fiscal_period               VARCHAR(32),
    is_weekend                  BOOLEAN,
    PRIMARY KEY (date_key)
)
DISTSTYLE ALL;

DROP TABLE IF EXISTS aeroforge.dim_plant CASCADE;
CREATE TABLE aeroforge.dim_plant (
    plant_id                    VARCHAR(32) NOT NULL,
    plant_name                  VARCHAR(256),
    city                        VARCHAR(256),
    country                     VARCHAR(256),
    company_code                VARCHAR(256),
    currency                    VARCHAR(32),
    timezone                    VARCHAR(256),
    PRIMARY KEY (plant_id)
)
DISTSTYLE ALL;

DROP TABLE IF EXISTS aeroforge.dim_machine CASCADE;
CREATE TABLE aeroforge.dim_machine (
    machine_id                  VARCHAR(256) NOT NULL,
    plant_id                    VARCHAR(32),
    line_id                     VARCHAR(256),
    asset_type                  VARCHAR(256),
    cost_center                 VARCHAR(256),
    manufacturer                VARCHAR(256),
    model                       VARCHAR(256),
    criticality                 VARCHAR(32),
    install_date                DATE,
    acquisition_cost_usd        DOUBLE PRECISION,
    useful_life_years           INTEGER,
    PRIMARY KEY (machine_id)
)
DISTSTYLE ALL;

DROP TABLE IF EXISTS aeroforge.dim_part CASCADE;
CREATE TABLE aeroforge.dim_part (
    part_number                 VARCHAR(256) NOT NULL,
    part_desc                   VARCHAR(256),
    program                     VARCHAR(256),
    customer                    VARCHAR(256),
    routing_asset_type          VARCHAR(256),
    material_code               VARCHAR(256),
    export_controlled           VARCHAR(32),
    unit_price_usd              DOUBLE PRECISION,
    std_material_usd            DOUBLE PRECISION,
    std_labor_usd               DOUBLE PRECISION,
    std_overhead_usd            DOUBLE PRECISION,
    std_total_usd               DOUBLE PRECISION,
    PRIMARY KEY (part_number)
)
DISTSTYLE ALL;

DROP TABLE IF EXISTS aeroforge.dim_cost_center CASCADE;
CREATE TABLE aeroforge.dim_cost_center (
    cost_center                 VARCHAR(256) NOT NULL,
    cost_center_name            VARCHAR(256),
    department                  VARCHAR(256),
    plant_id                    VARCHAR(32),
    company_code                VARCHAR(256),
    cc_type                     VARCHAR(256),
    PRIMARY KEY (cost_center)
)
DISTSTYLE ALL;

DROP TABLE IF EXISTS aeroforge.dim_gl_account CASCADE;
CREATE TABLE aeroforge.dim_gl_account (
    gl_account                  VARCHAR(256) NOT NULL,
    gl_account_name             VARCHAR(256),
    account_class               VARCHAR(256),
    rollup                      VARCHAR(256),
    PRIMARY KEY (gl_account)
)
DISTSTYLE ALL;

DROP TABLE IF EXISTS aeroforge.fact_production CASCADE;
CREATE TABLE aeroforge.fact_production (
    work_order_id               VARCHAR(256),
    plant_id                    VARCHAR(32),
    machine_id                  VARCHAR(256),
    part_number                 VARCHAR(256),
    production_date             DATE,
    shift                       VARCHAR(32),
    start_ts                    TIMESTAMP,
    end_ts                      TIMESTAMP,
    run_minutes                 DOUBLE PRECISION,
    qty_planned                 INTEGER,
    qty_completed               INTEGER,
    qty_good                    INTEGER,
    qty_scrap                   INTEGER,
    qty_rework                  INTEGER,
    std_cycle_time_min          DOUBLE PRECISION,
    revenue_usd                 DOUBLE PRECISION,
    std_cost_usd                DOUBLE PRECISION,
    scrap_cost_usd              DOUBLE PRECISION,
    order_status                VARCHAR(256),
    FOREIGN KEY (machine_id) REFERENCES aeroforge.dim_machine(machine_id),
    FOREIGN KEY (part_number) REFERENCES aeroforge.dim_part(part_number),
    FOREIGN KEY (plant_id) REFERENCES aeroforge.dim_plant(plant_id)
)
DISTKEY (machine_id)
SORTKEY (production_date);

DROP TABLE IF EXISTS aeroforge.fact_machine_daily CASCADE;
CREATE TABLE aeroforge.fact_machine_daily (
    machine_id                  VARCHAR(256),
    plant_id                    VARCHAR(32),
    activity_date               DATE,
    scheduled_minutes           DOUBLE PRECISION,
    run_minutes                 DOUBLE PRECISION,
    down_minutes                DOUBLE PRECISION,
    maintenance_minutes         DOUBLE PRECISION,
    availability                DOUBLE PRECISION,
    performance                 DOUBLE PRECISION,
    quality_rate                DOUBLE PRECISION,
    oee                         DOUBLE PRECISION,
    energy_kwh                  DOUBLE PRECISION,
    energy_cost_usd             DOUBLE PRECISION,
    alarm_count                 INTEGER,
    avg_vibration               DOUBLE PRECISION,
    max_vibration               DOUBLE PRECISION,
    avg_temperature_c           DOUBLE PRECISION,
    max_temperature_c           DOUBLE PRECISION,
    min_pressure_bar            DOUBLE PRECISION,
    FOREIGN KEY (machine_id) REFERENCES aeroforge.dim_machine(machine_id)
)
DISTKEY (machine_id)
SORTKEY (activity_date);

DROP TABLE IF EXISTS aeroforge.fact_machine_health_hourly CASCADE;
CREATE TABLE aeroforge.fact_machine_health_hourly (
    machine_id                  VARCHAR(256),
    plant_id                    VARCHAR(32),
    asset_type                  VARCHAR(256),
    event_hour                  TIMESTAMP,
    readings                    INTEGER,
    run_readings                INTEGER,
    avg_vibration               DOUBLE PRECISION,
    max_vibration               DOUBLE PRECISION,
    avg_temperature_c           DOUBLE PRECISION,
    max_temperature_c           DOUBLE PRECISION,
    avg_pressure_bar            DOUBLE PRECISION,
    min_pressure_bar            DOUBLE PRECISION,
    avg_power_kw                DOUBLE PRECISION,
    energy_kwh                  DOUBLE PRECISION,
    alarm_count                 INTEGER
)
DISTKEY (machine_id)
SORTKEY (event_hour);

DROP TABLE IF EXISTS aeroforge.fact_maintenance CASCADE;
CREATE TABLE aeroforge.fact_maintenance (
    mwo_id                      VARCHAR(256),
    machine_id                  VARCHAR(256),
    plant_id                    VARCHAR(32),
    wo_type                     VARCHAR(32),
    priority                    VARCHAR(32),
    failure_mode                VARCHAR(256),
    opened_ts                   TIMESTAMP,
    closed_ts                   TIMESTAMP,
    downtime_hours              DOUBLE PRECISION,
    labor_hours                 DOUBLE PRECISION,
    parts_cost_usd              DOUBLE PRECISION,
    labor_cost_usd              DOUBLE PRECISION,
    total_cost_usd              DOUBLE PRECISION,
    technician_notes            VARCHAR(2048),
    FOREIGN KEY (machine_id) REFERENCES aeroforge.dim_machine(machine_id)
)
DISTKEY (machine_id)
SORTKEY (opened_ts);

DROP TABLE IF EXISTS aeroforge.fact_gl CASCADE;
CREATE TABLE aeroforge.fact_gl (
    journal_id                  VARCHAR(256),
    posting_date                DATE,
    fiscal_period               VARCHAR(32),
    company_code                VARCHAR(256),
    plant_id                    VARCHAR(32),
    cost_center                 VARCHAR(256),
    gl_account                  VARCHAR(256),
    source_system               VARCHAR(256),
    amount_usd                  DOUBLE PRECISION,
    dq_missing_cost_center      BOOLEAN,
    FOREIGN KEY (gl_account) REFERENCES aeroforge.dim_gl_account(gl_account)
)
DISTKEY (cost_center)
SORTKEY (posting_date);

DROP TABLE IF EXISTS aeroforge.fact_budget CASCADE;
CREATE TABLE aeroforge.fact_budget (
    fiscal_period               VARCHAR(32),
    plant_id                    VARCHAR(32),
    cost_center                 VARCHAR(256),
    gl_account                  VARCHAR(256),
    budget_amount_usd           DOUBLE PRECISION,
    FOREIGN KEY (gl_account) REFERENCES aeroforge.dim_gl_account(gl_account)
)
DISTKEY (cost_center)
SORTKEY (fiscal_period);

DROP TABLE IF EXISTS aeroforge.fact_ap_invoice CASCADE;
CREATE TABLE aeroforge.fact_ap_invoice (
    invoice_id                  VARCHAR(256),
    supplier_id                 VARCHAR(256),
    supplier_invoice_no         VARCHAR(256),
    plant_id                    VARCHAR(32),
    material_code               VARCHAR(256),
    invoice_date                DATE,
    due_date                    DATE,
    paid_date                   DATE,
    quantity                    DOUBLE PRECISION,
    amount_usd                  DOUBLE PRECISION,
    unit_price_usd              DOUBLE PRECISION,
    std_price_usd               DOUBLE PRECISION,
    ppv_usd                     DOUBLE PRECISION,
    dq_possible_duplicate       BOOLEAN
)
DISTKEY (supplier_id)
SORTKEY (invoice_date);

DROP TABLE IF EXISTS aeroforge.agg_plant_pnl_monthly CASCADE;
CREATE TABLE aeroforge.agg_plant_pnl_monthly (
    fiscal_period               VARCHAR(32),
    plant_id                    VARCHAR(32),
    rollup                      VARCHAR(256),
    gl_account                  VARCHAR(256),
    gl_account_name             VARCHAR(256),
    actual_usd                  DOUBLE PRECISION,
    budget_usd                  DOUBLE PRECISION,
    variance_usd                DOUBLE PRECISION,
    variance_pct                DOUBLE PRECISION
)
DISTSTYLE AUTO
SORTKEY (fiscal_period);
