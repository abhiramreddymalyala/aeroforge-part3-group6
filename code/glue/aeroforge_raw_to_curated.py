"""
AeroForge | AWS Glue ETL job #1 : RAW (bronze) -> CURATED (silver)
---------------------------------------------------------------------------
Glue version : 5.0 (Spark 3.5, Python 3)      Worker: G.1X x 2      IAM role: LabRole
Job parameters (Glue console > Job details > Advanced > Job parameters):
    --LAKE_BUCKET   aeroforge-lake-<initials>-<accountid>     (no s3:// prefix)

What this job does (maps to AWS Academy Data Engineering Modules 6, 8, 9):
  * Flattens nested IoT JSON (historical backfill + live Kinesis Firehose stream)
  * De-duplicates events (at-least-once delivery from gateways)
  * Standardizes units (one QRO gateway sent Fahrenheit for 2 days)
  * Converts MXN amounts to USD using the daily FX feed
  * Flags data-quality issues instead of silently dropping them (dq_* columns)
  * Writes columnar, compressed, partitioned Parquet to curated/

Run locally for testing (no AWS needed):
    LAKE_ROOT=/path/to/local/lake python aeroforge_raw_to_curated.py
"""
import os
import sys

from pyspark.sql import SparkSession, DataFrame, Window
from pyspark.sql import functions as F

# ----------------------------------------------------------------------------- setup
try:  # running inside AWS Glue
    from awsglue.utils import getResolvedOptions
    from awsglue.context import GlueContext
    from awsglue.job import Job
    from pyspark.context import SparkContext

    args = getResolvedOptions(sys.argv, ["JOB_NAME", "LAKE_BUCKET"])
    sc = SparkContext.getOrCreate()
    glue_ctx = GlueContext(sc)
    spark = glue_ctx.spark_session
    job = Job(glue_ctx)
    job.init(args["JOB_NAME"], args)
    ROOT = f"s3://{args['LAKE_BUCKET']}"
except ImportError:  # local test mode
    job = None
    spark = SparkSession.builder.master("local[*]").appName("aeroforge-raw-to-curated").getOrCreate()
    ROOT = os.environ.get("LAKE_ROOT", "./lake")

spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.sparkContext._jsc.hadoopConfiguration().set("mapreduce.fileoutputcommitter.marksuccessfuljobs", "false")
RAW, CUR = f"{ROOT}/raw", f"{ROOT}/curated"


def exists(path: str) -> bool:
    """True if a path has at least one file (works for s3:// and local)."""
    try:
        jvm = spark._jvm
        p = jvm.org.apache.hadoop.fs.Path(path)
        fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
        return fs.exists(p)
    except Exception:
        return False


def write(df: DataFrame, name: str, partitions=None):
    w = df.write.mode("overwrite").option("compression", "snappy")
    if partitions:
        w = w.partitionBy(*partitions)
    w.parquet(f"{CUR}/{name}")
    print(f"[curated] {name}: {df.count():,} rows")


def read_csv(path: str) -> DataFrame:
    return (spark.read.option("header", True).option("inferSchema", False)
            .option("multiLine", True).option("escape", '"').csv(path))


# ----------------------------------------------------------------------------- FX (needed by others)
fx_raw = spark.read.option("multiLine", True).option("recursiveFileLookup", "true").json(f"{RAW}/external/fx_rates/")
fx = (fx_raw.select(F.explode("rates").alias("r"))
      .select(F.to_date("r.date").alias("fx_date"), F.col("r.rate").cast("double").alias("usd_mxn_rate"))
      .dropDuplicates(["fx_date"]))
write(fx, "fx_rates")

commodity = (spark.read.option("multiLine", True).option("recursiveFileLookup", "true").json(f"{RAW}/external/commodity_prices/")
             .select(F.explode("data").alias("d"))
             .select(F.to_date("d.date").alias("price_date"),
                     F.col("d.titanium_6al4v_bar_usd_per_kg").cast("double").alias("titanium_usd_per_kg"),
                     F.col("d.aluminum_lme_usd_per_mt").cast("double").alias("aluminum_usd_per_mt"),
                     F.col("d.natural_gas_henry_hub_usd_per_mmbtu").cast("double").alias("natgas_usd_per_mmbtu"))
             .dropDuplicates(["price_date"]))
write(commodity, "commodity_prices")


def to_usd(df: DataFrame, amount_col: str, currency_col: str, date_col: str, out_col: str) -> DataFrame:
    """Join daily FX and convert MXN -> USD (USD rows pass through)."""
    j = df.join(fx, F.col(date_col) == F.col("fx_date"), "left")
    return (j.withColumn(out_col, F.round(F.when(F.col(currency_col) == "MXN", F.col(amount_col) / F.col("usd_mxn_rate"))
                                           .otherwise(F.col(amount_col)), 2))
             .drop("fx_date", "usd_mxn_rate"))


# ----------------------------------------------------------------------------- 1. IoT telemetry
paths = [f"{RAW}/iot_telemetry/"]
if exists(f"{RAW}/iot_stream/"):
    paths.append(f"{RAW}/iot_stream/")  # live records delivered by Kinesis Data Firehose
tele_raw = spark.read.option("recursiveFileLookup", "true").json(paths)

tele = (tele_raw
        .select("event_id", "plant_id", "machine_id", "asset_type", "status", "work_order_id", "alarm_code", "temp_unit",
                F.to_timestamp("event_ts").alias("event_ts"), F.to_timestamp("ingest_ts").alias("ingest_ts"),
                F.col("metrics.spindle_speed_rpm").cast("double").alias("spindle_speed_rpm"),
                F.col("metrics.spindle_load_pct").cast("double").alias("spindle_load_pct"),
                F.col("metrics.vibration_mm_s").cast("double").alias("vibration_mm_s"),
                F.col("metrics.temperature").cast("double").alias("temperature_raw"),
                F.col("metrics.pressure_bar").cast("double").alias("pressure_bar"),
                F.col("metrics.power_kw").cast("double").alias("power_kw"),
                F.col("gateway.gateway_id").alias("gateway_id"), F.col("gateway.firmware").alias("gateway_firmware"))
        .filter(F.col("machine_id").isNotNull() & F.col("event_ts").isNotNull()))

# de-duplicate: keep the first-ingested copy of each event_id
w = Window.partitionBy("event_id").orderBy(F.col("ingest_ts").asc_nulls_last())
tele = tele.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")

tele = (tele
        # unit standardization: Fahrenheit -> Celsius
        .withColumn("temperature_c", F.round(F.when(F.col("temp_unit") == "F", (F.col("temperature_raw") - 32) * 5 / 9)
                                             .otherwise(F.col("temperature_raw")), 2))
        .withColumn("dq_temp_converted", F.col("temp_unit") == "F")
        .withColumn("dq_temp_missing", F.col("temperature_raw").isNull())
        .withColumn("ingest_lag_sec", F.col("ingest_ts").cast("long") - F.col("event_ts").cast("long"))
        .withColumn("dq_late_arrival", F.col("ingest_lag_sec") > 600)
        .withColumn("energy_kwh", F.round(F.col("power_kw") * 5 / 60, 4))  # 5-minute sampling interval
        .withColumn("event_date", F.to_date("event_ts"))
        .withColumn("event_hour", F.date_trunc("hour", "event_ts"))
        .drop("temperature_raw", "temp_unit"))
write(tele, "telemetry", ["plant_id", "event_date"])

# ----------------------------------------------------------------------------- 2. MES production orders
mes = (read_csv(f"{RAW}/mes/production_orders/")
       .withColumn("start_ts", F.to_timestamp("start_ts")).withColumn("end_ts", F.to_timestamp("end_ts"))
       .withColumn("run_minutes", F.round((F.col("end_ts").cast("long") - F.col("start_ts").cast("long")) / 60, 1)))
for c in ["qty_planned", "qty_completed", "qty_good", "qty_scrap", "qty_rework"]:
    mes = mes.withColumn(c, F.col(c).cast("int"))
mes = (mes.withColumn("std_cycle_time_min", F.col("std_cycle_time_min").cast("double"))
          .withColumn("production_date", F.to_date("start_ts"))
          .withColumn("dq_qty_mismatch", F.col("qty_good") + F.col("qty_scrap") != F.col("qty_completed")))
write(mes, "mes_production_orders", ["plant_id"])

# ----------------------------------------------------------------------------- 3. Quality inspections
q = read_csv(f"{RAW}/quality/inspections/")
for c in ["nominal", "lsl", "usl", "measured"]:
    q = q.withColumn(c, F.col(c).cast("double"))
q = (q.withColumn("inspected_ts", F.to_timestamp("inspected_ts"))
      .withColumn("deviation", F.round(F.col("measured") - F.col("nominal"), 4))
      .withColumn("is_fail", F.col("result") == "FAIL"))
write(q, "quality_inspections", ["plant_id"])

# ----------------------------------------------------------------------------- 4. CMMS maintenance orders
cm = spark.read.json(f"{RAW}/cmms/maintenance_work_orders/")
cm = (cm.withColumn("opened_ts", F.to_timestamp("opened_ts")).withColumn("closed_ts", F.to_timestamp("closed_ts"))
        # standardize inconsistent labels e.g. "spindle_bearing_failure" -> "Spindle Bearing Failure"
        .withColumn("failure_mode", F.initcap(F.regexp_replace("failure_mode", "_", " ")))
        .withColumn("opened_date", F.to_date("opened_ts"))
        .withColumn("labor_cost_local", F.round(F.col("labor_hours") * F.col("labor_rate_local"), 2)))
cm = to_usd(cm, "parts_cost_local", "currency", "opened_date", "parts_cost_usd")
cm = to_usd(cm, "labor_cost_local", "currency", "opened_date", "labor_cost_usd")
write(cm, "maintenance_orders")

# ----------------------------------------------------------------------------- 5. ERP finance
gl = read_csv(f"{RAW}/erp/gl_actuals/")
before = gl.count()
gl = gl.dropDuplicates()  # exact duplicate lines (the same journal posted twice)
print(f"[dq] gl_actuals exact duplicates removed: {before - gl.count()}")
gl = (gl.withColumn("posting_date", F.to_date("posting_date"))
        .withColumn("amount_local", F.col("amount_local").cast("double"))
        .withColumn("dq_missing_cost_center", F.col("cost_center").isNull() | (F.trim("cost_center") == ""))
        .withColumn("cost_center", F.when(F.col("dq_missing_cost_center"), F.lit("CC-UNASSIGNED")).otherwise(F.col("cost_center"))))
gl = to_usd(gl, "amount_local", "currency", "posting_date", "amount_usd")
write(gl, "gl_actuals", ["fiscal_period"])

ap = read_csv(f"{RAW}/erp/ap_invoices/")
for c in ["quantity", "unit_price", "amount"]:
    ap = ap.withColumn(c, F.col(c).cast("double"))
for c in ["invoice_date", "due_date", "paid_date"]:
    ap = ap.withColumn(c, F.to_date(c))
dup_w = Window.partitionBy("supplier_id", "supplier_invoice_no")
ap = (ap.withColumn("dq_possible_duplicate", F.count("*").over(dup_w) > 1)
        .withColumn("days_to_pay", F.datediff("paid_date", "invoice_date")))
ap = to_usd(ap, "amount", "currency", "invoice_date", "amount_usd")
write(ap, "ap_invoices")

budget = read_csv(f"{RAW}/erp/budget/").withColumn("budget_amount_usd", F.col("budget_amount_usd").cast("double"))
write(budget, "budget")
std = read_csv(f"{RAW}/erp/standard_costs/")
for c in ["std_material_usd", "std_labor_usd", "std_overhead_usd", "std_total_usd"]:
    std = std.withColumn(c, F.col(c).cast("double"))
write(std, "standard_costs")

# ----------------------------------------------------------------------------- 6. Master data
for t in ["plants", "assets", "parts", "suppliers", "cost_centers", "gl_accounts", "materials"]:
    write(read_csv(f"{RAW}/master/{t}/"), f"master_{t}")

# ----------------------------------------------------------------------------- 7. Weather (Lambda output, else fallback)
if exists(f"{RAW}/external/weather/"):
    wx = (spark.read.option("recursiveFileLookup", "true").json(f"{RAW}/external/weather/")
          .select("plant_id", F.explode(F.arrays_zip("daily.time", "daily.temperature_2m_max", "daily.temperature_2m_min",
                                                      "daily.precipitation_sum")).alias("z"))
          .select("plant_id", F.to_date("z.time").alias("weather_date"),
                  F.col("z.temperature_2m_max").alias("temp_max_c"), F.col("z.temperature_2m_min").alias("temp_min_c"),
                  F.col("z.precipitation_sum").alias("precip_mm"), F.lit("OPEN_METEO").alias("source"))
          .dropDuplicates(["plant_id", "weather_date"]))
else:
    wx = (spark.read.option("multiLine", True).json(f"{RAW}/external/weather_fallback/")
          .select(F.explode("daily").alias("d"))
          .select("d.plant_id", F.to_date("d.date").alias("weather_date"), F.col("d.temperature_2m_max").alias("temp_max_c"),
                  F.col("d.temperature_2m_min").alias("temp_min_c"), F.col("d.precipitation_sum").alias("precip_mm"),
                  F.col("d.source").alias("source")))
write(wx, "weather_daily")

if job:
    job.commit()
print("raw_to_curated complete")
