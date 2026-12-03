"""
AeroForge | AWS Glue ETL job #2 : CURATED (silver) -> GOLD (dimensional model + ML features)
---------------------------------------------------------------------------
Glue version : 5.0 (Spark 3.5, Python 3)      Worker: G.1X x 2      IAM role: LabRole
Job parameters:
    --LAKE_BUCKET   aeroforge-lake-<initials>-<accountid>

Outputs
  gold/<table>/                 Parquet  -> crawled into Glue Data Catalog, queried by Athena
  gold/redshift_stage/<table>/  CSV.gz   -> loaded into Amazon Redshift with COPY (column order = DDL order)

Business logic implemented here:
  * Star schema: dim_date, dim_plant, dim_machine, dim_part, dim_cost_center, dim_gl_account
  * Facts: production (with revenue & scrap cost at standard), machine-day OEE, maintenance, GL, budget, AP (with PPV)
  * Hourly machine-health aggregates and an ML feature table with rolling 24h windows and a
    48-hour-ahead failure label (label = a corrective maintenance order opens within the next 48h)

Run locally:  LAKE_ROOT=/path/to/local/lake python aeroforge_curated_to_gold.py
"""
import os
import sys

from pyspark.sql import SparkSession, DataFrame, Window
from pyspark.sql import functions as F

try:
    from awsglue.utils import getResolvedOptions
    from awsglue.context import GlueContext
    from awsglue.job import Job
    from pyspark.context import SparkContext

    args = getResolvedOptions(sys.argv, ["JOB_NAME", "LAKE_BUCKET"])
    glue_ctx = GlueContext(SparkContext.getOrCreate())
    spark = glue_ctx.spark_session
    job = Job(glue_ctx)
    job.init(args["JOB_NAME"], args)
    ROOT = f"s3://{args['LAKE_BUCKET']}"
except ImportError:
    job = None
    spark = SparkSession.builder.master("local[*]").appName("aeroforge-curated-to-gold").getOrCreate()
    ROOT = os.environ.get("LAKE_ROOT", "./lake")

spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.sparkContext._jsc.hadoopConfiguration().set("mapreduce.fileoutputcommitter.marksuccessfuljobs", "false")
CUR, GOLD = f"{ROOT}/curated", f"{ROOT}/gold"

# ============================================================== SCHEMA (single source of truth)
# Column order here == Redshift DDL column order (see sql/redshift_ddl.sql). Do not reorder casually.
# BEGIN_SCHEMAS
SCHEMAS = {
    "dim_date": [("date_key", "int"), ("calendar_date", "date"), ("day_name", "string"), ("week_of_year", "int"),
                 ("month_num", "int"), ("fiscal_period", "string"), ("is_weekend", "boolean")],
    "dim_plant": [("plant_id", "string"), ("plant_name", "string"), ("city", "string"), ("country", "string"),
                  ("company_code", "string"), ("currency", "string"), ("timezone", "string")],
    "dim_machine": [("machine_id", "string"), ("plant_id", "string"), ("line_id", "string"), ("asset_type", "string"),
                    ("cost_center", "string"), ("manufacturer", "string"), ("model", "string"), ("criticality", "string"),
                    ("install_date", "date"), ("acquisition_cost_usd", "double"), ("useful_life_years", "int")],
    "dim_part": [("part_number", "string"), ("part_desc", "string"), ("program", "string"), ("customer", "string"),
                 ("routing_asset_type", "string"), ("material_code", "string"), ("export_controlled", "string"),
                 ("unit_price_usd", "double"), ("std_material_usd", "double"), ("std_labor_usd", "double"),
                 ("std_overhead_usd", "double"), ("std_total_usd", "double")],
    "dim_cost_center": [("cost_center", "string"), ("cost_center_name", "string"), ("department", "string"),
                        ("plant_id", "string"), ("company_code", "string"), ("cc_type", "string")],
    "dim_gl_account": [("gl_account", "string"), ("gl_account_name", "string"), ("account_class", "string"),
                       ("rollup", "string")],
    "fact_production": [("work_order_id", "string"), ("plant_id", "string"), ("machine_id", "string"),
                        ("part_number", "string"), ("production_date", "date"), ("shift", "string"),
                        ("start_ts", "timestamp"), ("end_ts", "timestamp"), ("run_minutes", "double"),
                        ("qty_planned", "int"), ("qty_completed", "int"), ("qty_good", "int"), ("qty_scrap", "int"),
                        ("qty_rework", "int"), ("std_cycle_time_min", "double"), ("revenue_usd", "double"),
                        ("std_cost_usd", "double"), ("scrap_cost_usd", "double"), ("order_status", "string")],
    "fact_machine_daily": [("machine_id", "string"), ("plant_id", "string"), ("activity_date", "date"),
                           ("scheduled_minutes", "double"), ("run_minutes", "double"), ("down_minutes", "double"),
                           ("maintenance_minutes", "double"), ("availability", "double"), ("performance", "double"),
                           ("quality_rate", "double"), ("oee", "double"), ("energy_kwh", "double"),
                           ("energy_cost_usd", "double"), ("alarm_count", "int"), ("avg_vibration", "double"),
                           ("max_vibration", "double"), ("avg_temperature_c", "double"), ("max_temperature_c", "double"),
                           ("min_pressure_bar", "double")],
    "fact_machine_health_hourly": [("machine_id", "string"), ("plant_id", "string"), ("asset_type", "string"),
                                   ("event_hour", "timestamp"), ("readings", "int"), ("run_readings", "int"),
                                   ("avg_vibration", "double"), ("max_vibration", "double"),
                                   ("avg_temperature_c", "double"), ("max_temperature_c", "double"),
                                   ("avg_pressure_bar", "double"), ("min_pressure_bar", "double"),
                                   ("avg_power_kw", "double"), ("energy_kwh", "double"), ("alarm_count", "int")],
    "ml_features": [("machine_id", "string"), ("plant_id", "string"), ("asset_type", "string"), ("criticality", "string"),
                    ("event_hour", "timestamp"), ("run_ratio_24h", "double"), ("vib_avg_24h", "double"),
                    ("vib_max_24h", "double"), ("vib_trend", "double"), ("temp_avg_24h", "double"),
                    ("temp_max_24h", "double"), ("temp_trend", "double"), ("press_min_24h", "double"),
                    ("press_trend", "double"), ("power_avg_24h", "double"), ("alarm_count_24h", "int"),
                    ("vib_ratio_baseline", "double"), ("temp_delta_baseline", "double"),
                    ("press_ratio_baseline", "double"), ("label_failure_48h", "int")],
    "fact_maintenance": [("mwo_id", "string"), ("machine_id", "string"), ("plant_id", "string"), ("wo_type", "string"),
                         ("priority", "string"), ("failure_mode", "string"), ("opened_ts", "timestamp"),
                         ("closed_ts", "timestamp"), ("downtime_hours", "double"), ("labor_hours", "double"),
                         ("parts_cost_usd", "double"), ("labor_cost_usd", "double"), ("total_cost_usd", "double"),
                         ("technician_notes", "string")],
    "fact_gl": [("journal_id", "string"), ("posting_date", "date"), ("fiscal_period", "string"), ("company_code", "string"),
                ("plant_id", "string"), ("cost_center", "string"), ("gl_account", "string"), ("source_system", "string"),
                ("amount_usd", "double"), ("dq_missing_cost_center", "boolean")],
    "fact_budget": [("fiscal_period", "string"), ("plant_id", "string"), ("cost_center", "string"),
                    ("gl_account", "string"), ("budget_amount_usd", "double")],
    "fact_ap_invoice": [("invoice_id", "string"), ("supplier_id", "string"), ("supplier_invoice_no", "string"),
                        ("plant_id", "string"), ("material_code", "string"), ("invoice_date", "date"),
                        ("due_date", "date"), ("paid_date", "date"), ("quantity", "double"), ("amount_usd", "double"),
                        ("unit_price_usd", "double"), ("std_price_usd", "double"), ("ppv_usd", "double"),
                        ("dq_possible_duplicate", "boolean")],
    "agg_plant_pnl_monthly": [("fiscal_period", "string"), ("plant_id", "string"), ("rollup", "string"),
                              ("gl_account", "string"), ("gl_account_name", "string"), ("actual_usd", "double"),
                              ("budget_usd", "double"), ("variance_usd", "double"), ("variance_pct", "double")],
}
# END_SCHEMAS
REDSHIFT_TABLES = [t for t in SCHEMAS if t != "ml_features"]


def conform(df: DataFrame, table: str) -> DataFrame:
    """Select + cast columns in the exact contract order."""
    return df.select(*[F.col(c).cast(t).alias(c) for c, t in SCHEMAS[table]])


def publish(df: DataFrame, table: str, partitions=None):
    df = conform(df, table).cache()
    w = df.write.mode("overwrite").option("compression", "snappy")
    (w.partitionBy(*partitions) if partitions else w).parquet(f"{GOLD}/{table}")
    if table in REDSHIFT_TABLES or table == "ml_features":
        (df.coalesce(1).write.mode("overwrite").option("header", True).option("compression", "gzip")
           .option("escape", '"').option("timestampFormat", "yyyy-MM-dd HH:mm:ss").option("dateFormat", "yyyy-MM-dd")
           .csv(f"{GOLD}/redshift_stage/{table}"))
    print(f"[gold] {table}: {df.count():,} rows")
    df.unpersist()


rd = lambda name: spark.read.parquet(f"{CUR}/{name}")

tele = rd("telemetry")
mes = rd("mes_production_orders")
cm = rd("maintenance_orders")
gl = rd("gl_actuals")
budget = rd("budget")
ap = rd("ap_invoices")
std = rd("standard_costs")
plants, assets, parts = rd("master_plants"), rd("master_assets"), rd("master_parts")
ccs, gla, mats = rd("master_cost_centers"), rd("master_gl_accounts"), rd("master_materials")

# ============================================================== DIMENSIONS
dates = (spark.sql("SELECT explode(sequence(to_date('2026-07-01'), to_date('2026-12-31'), interval 1 day)) AS calendar_date")
         .withColumn("date_key", F.date_format("calendar_date", "yyyyMMdd").cast("int"))
         .withColumn("day_name", F.date_format("calendar_date", "EEEE"))
         .withColumn("week_of_year", F.weekofyear("calendar_date"))
         .withColumn("month_num", F.month("calendar_date"))
         # AeroForge fiscal year starts July 1 -> July = FY27-P01
         .withColumn("fiscal_period", F.format_string("FY27-P%02d", F.col("month_num") - 6))
         .withColumn("is_weekend", F.dayofweek("calendar_date").isin(1, 7)))
publish(dates, "dim_date")
publish(plants, "dim_plant")
publish(assets, "dim_machine")
publish(parts.join(std, "part_number", "left"), "dim_part")
publish(ccs, "dim_cost_center")
publish(gla, "dim_gl_account")

# ============================================================== FACT: production
part_cost = parts.select("part_number", F.col("unit_price_usd").cast("double").alias("unit_price_usd")).join(std, "part_number")
prod = (mes.join(part_cost, "part_number", "left")
        .withColumn("revenue_usd", F.round(F.col("qty_good") * F.col("unit_price_usd"), 2))
        .withColumn("std_cost_usd", F.round(F.col("qty_completed") * F.col("std_total_usd"), 2))
        .withColumn("scrap_cost_usd", F.round(F.col("qty_scrap") * F.col("std_total_usd"), 2)))
publish(prod, "fact_production")

# ============================================================== FACT: machine health hourly
RUN = lambda c: F.when(F.col("status") == "RUNNING", F.col(c))
hourly = (tele.groupBy("machine_id", "plant_id", "asset_type", "event_hour")
          .agg(F.count("*").alias("readings"),
               F.sum(F.when(F.col("status") == "RUNNING", 1).otherwise(0)).alias("run_readings"),
               # condition metrics use RUNNING readings only, so idle/off-shift hours don't fake a "trend"
               F.round(F.avg(RUN("vibration_mm_s")), 3).alias("avg_vibration"),
               F.round(F.max(RUN("vibration_mm_s")), 3).alias("max_vibration"),
               F.round(F.avg(RUN("temperature_c")), 2).alias("avg_temperature_c"),
               F.round(F.max(RUN("temperature_c")), 2).alias("max_temperature_c"),
               F.round(F.avg(RUN("pressure_bar")), 2).alias("avg_pressure_bar"),
               F.round(F.min(RUN("pressure_bar")), 2).alias("min_pressure_bar"),
               F.round(F.avg("power_kw"), 2).alias("avg_power_kw"),
               F.round(F.sum("energy_kwh"), 3).alias("energy_kwh"),
               F.sum(F.when(F.col("alarm_code").isNotNull(), 1).otherwise(0)).alias("alarm_count")))
publish(hourly, "fact_machine_health_hourly")

# ============================================================== FACT: machine daily OEE
ELEC_RATE = F.create_map(F.lit("WIC"), F.lit(0.085), F.lit("OKC"), F.lit(0.078), F.lit("QRO"), F.lit(0.112))
tele_day = (tele.groupBy("machine_id", "plant_id", F.col("event_date").alias("activity_date"))
            .agg((F.sum(F.when(F.col("status") != "OFF_SHIFT", 5).otherwise(0))).cast("double").alias("scheduled_minutes"),
                 (F.sum(F.when(F.col("status") == "RUNNING", 5).otherwise(0))).cast("double").alias("run_minutes"),
                 (F.sum(F.when(F.col("status") == "DOWN", 5).otherwise(0))).cast("double").alias("down_minutes"),
                 (F.sum(F.when(F.col("status") == "MAINTENANCE", 5).otherwise(0))).cast("double").alias("maintenance_minutes"),
                 F.round(F.sum("energy_kwh"), 2).alias("energy_kwh"),
                 F.sum(F.when(F.col("alarm_code").isNotNull(), 1).otherwise(0)).alias("alarm_count"),
                 F.round(F.avg(F.when(F.col("status") == "RUNNING", F.col("vibration_mm_s"))), 3).alias("avg_vibration"),
                 F.round(F.max("vibration_mm_s"), 3).alias("max_vibration"),
                 F.round(F.avg(F.when(F.col("status") == "RUNNING", F.col("temperature_c"))), 2).alias("avg_temperature_c"),
                 F.round(F.max("temperature_c"), 2).alias("max_temperature_c"),
                 F.round(F.min(F.when(F.col("status") == "RUNNING", F.col("pressure_bar"))), 2).alias("min_pressure_bar")))
mes_day = (mes.groupBy("machine_id", F.col("production_date").alias("activity_date"))
           .agg(F.sum(F.col("std_cycle_time_min") * F.col("qty_completed")).alias("ideal_minutes"),
                F.sum("qty_completed").alias("qty_completed"), F.sum("qty_good").alias("qty_good")))
daily = (tele_day.join(mes_day, ["machine_id", "activity_date"], "left")
         .withColumn("availability", F.round(F.when(F.col("scheduled_minutes") > 0, F.col("run_minutes") / F.col("scheduled_minutes")), 4))
         .withColumn("performance", F.round(F.least(F.lit(1.0), F.when(F.col("run_minutes") > 0, F.col("ideal_minutes") / F.col("run_minutes"))), 4))
         .withColumn("quality_rate", F.round(F.when(F.col("qty_completed") > 0, F.col("qty_good") / F.col("qty_completed")), 4))
         .withColumn("oee", F.round(F.col("availability") * F.col("performance") * F.col("quality_rate"), 4))
         .withColumn("energy_cost_usd", F.round(F.col("energy_kwh") * ELEC_RATE[F.col("plant_id")], 2)))
publish(daily, "fact_machine_daily")

# ============================================================== ML FEATURES (rolling windows + label)
h = hourly.join(assets.select("machine_id", "criticality"), "machine_id", "left") \
          .withColumn("t", F.col("event_hour").cast("long"))
w24 = Window.partitionBy("machine_id").orderBy("t").rangeBetween(-23 * 3600, 0)
w6 = Window.partitionBy("machine_id").orderBy("t").rangeBetween(-5 * 3600, 0)
feat = (h.withColumn("run_ratio_24h", F.round(F.sum("run_readings").over(w24) / F.sum("readings").over(w24), 3))
         .withColumn("vib_avg_24h", F.round(F.avg("avg_vibration").over(w24), 3))
         .withColumn("vib_max_24h", F.round(F.max("max_vibration").over(w24), 3))
         .withColumn("vib_trend", F.round(F.avg("avg_vibration").over(w6) - F.col("vib_avg_24h"), 3))
         .withColumn("temp_avg_24h", F.round(F.avg("avg_temperature_c").over(w24), 2))
         .withColumn("temp_max_24h", F.round(F.max("max_temperature_c").over(w24), 2))
         .withColumn("temp_trend", F.round(F.avg("avg_temperature_c").over(w6) - F.col("temp_avg_24h"), 2))
         .withColumn("press_min_24h", F.round(F.min("min_pressure_bar").over(w24), 2))
         .withColumn("press_trend", F.round(F.avg("avg_pressure_bar").over(w6) - F.avg("avg_pressure_bar").over(w24), 2))
         .withColumn("power_avg_24h", F.round(F.avg("avg_power_kw").over(w24), 2))
         .withColumn("alarm_count_24h", F.sum("alarm_count").over(w24)))
# deviation from each machine's own "healthy" baseline (median of its hourly running averages).
# Ratios/deltas make a 2 mm/s mill and a 0.3 mm/s autoclave comparable for the model.
base = h.groupby("machine_id").agg(F.expr("percentile_approx(avg_vibration, 0.5)").alias("b_vib"),
                                   F.expr("percentile_approx(avg_temperature_c, 0.5)").alias("b_temp"),
                                   F.expr("percentile_approx(avg_pressure_bar, 0.5)").alias("b_press"))
feat = (feat.join(base, "machine_id", "left")
            .withColumn("vib_ratio_baseline", F.round(F.avg("avg_vibration").over(w6) / F.col("b_vib"), 3))
            .withColumn("temp_delta_baseline", F.round(F.avg("avg_temperature_c").over(w6) - F.col("b_temp"), 2))
            .withColumn("press_ratio_baseline", F.round(F.avg("avg_pressure_bar").over(w6) / F.col("b_press"), 3)))
# label: a corrective (CM) maintenance order opens within (event_hour, event_hour + 48h]
cm_open = cm.filter(F.col("wo_type") == "CM").select("machine_id", F.col("opened_ts").cast("long").alias("cm_t"))
lab = (feat.select("machine_id", "t").join(cm_open, "machine_id")
       .filter((F.col("cm_t") > F.col("t")) & (F.col("cm_t") <= F.col("t") + 48 * 3600))
       .select("machine_id", "t").distinct().withColumn("label_failure_48h", F.lit(1)))
feat = feat.join(lab, ["machine_id", "t"], "left").fillna({"label_failure_48h": 0})
# exclude hours when the machine is already down/under repair (label leakage)
down_hours = (tele.filter(F.col("status") == "DOWN").select("machine_id", "event_hour").distinct()
              .withColumn("is_down", F.lit(True)))
feat = feat.join(down_hours, ["machine_id", "event_hour"], "left").filter(F.col("is_down").isNull())
publish(feat, "ml_features")

# ============================================================== FACT: maintenance
mx = cm.withColumn("total_cost_usd", F.round(F.col("parts_cost_usd") + F.col("labor_cost_usd"), 2))
publish(mx, "fact_maintenance")

# ============================================================== FACT: GL, budget, AP + PPV
publish(gl, "fact_gl", ["fiscal_period"])
publish(budget, "fact_budget")
apx = (ap.join(mats.select("material_code", F.col("std_price_usd").cast("double")), "material_code", "left")
         .withColumn("unit_price_usd", F.round(F.col("amount_usd") / F.col("quantity"), 4))
         .withColumn("ppv_usd", F.round((F.col("unit_price_usd") - F.col("std_price_usd")) * F.col("quantity"), 2)))
publish(apx, "fact_ap_invoice")

# ============================================================== AGG: plant P&L vs budget
act = gl.groupBy("fiscal_period", "plant_id", "gl_account").agg(F.round(F.sum("amount_usd"), 2).alias("actual_usd"))
bud = budget.groupBy("fiscal_period", "plant_id", "gl_account").agg(F.round(F.sum("budget_amount_usd"), 2).alias("budget_usd"))
pnl = (act.join(bud, ["fiscal_period", "plant_id", "gl_account"], "full")
          .join(gla.select("gl_account", "gl_account_name", "rollup"), "gl_account", "left")
          .fillna({"actual_usd": 0.0, "budget_usd": 0.0})
          .withColumn("variance_usd", F.round(F.col("actual_usd") - F.col("budget_usd"), 2))
          .withColumn("variance_pct", F.round(F.when(F.col("budget_usd") != 0, F.col("variance_usd") / F.abs(F.col("budget_usd"))), 4)))
publish(pnl, "agg_plant_pnl_monthly")

if job:
    job.commit()
print("curated_to_gold complete")
