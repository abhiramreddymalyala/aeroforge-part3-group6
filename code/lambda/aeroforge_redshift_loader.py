"""
AeroForge | Lambda: aeroforge-redshift-loader
--------------------------------------------------------------------------
Runtime: Python 3.12   Role: LabRole   Timeout: 300 s   Memory: 256 MB
Invoked by: AWS Step Functions (after the curated->gold Glue job)

Reloads the Redshift star schema from s3://LAKE_BUCKET/gold/redshift_stage/<table>/ using the
Redshift Data API (no database drivers, no VPC attachment needed for the Lambda).

Environment variables
  LAKE_BUCKET          aeroforge-lake-<initials>-<accountid>
  REDSHIFT_CLUSTER_ID  aeroforge-dw                    (provisioned)   -- OR --
  REDSHIFT_WORKGROUP   aeroforge-wg                    (serverless)
  REDSHIFT_DB          dev
  REDSHIFT_DB_USER     awsuser                         (provisioned only; temporary credentials)
  REDSHIFT_SECRET_ARN  optional: Secrets Manager secret instead of DB user
  IAM_ROLE_ARN         arn:aws:iam::<account-id>:role/LabRole   (role attached to the cluster)
  AWS_REGION is provided by Lambda automatically.

Pattern: DELETE + COPY in one batch (the Data API runs a batch as a single transaction, and
TRUNCATE would auto-commit) -> idempotent full refresh.
"""
import os
import time

import boto3

rsd = boto3.client("redshift-data")

TABLES = [
    "dim_date", "dim_plant", "dim_machine", "dim_part", "dim_cost_center", "dim_gl_account",
    "fact_production", "fact_machine_daily", "fact_machine_health_hourly", "fact_maintenance",
    "fact_gl", "fact_budget", "fact_ap_invoice", "agg_plant_pnl_monthly",
]
SCHEMA = "aeroforge"


def _target():
    t = {"Database": os.environ.get("REDSHIFT_DB", "dev")}
    if os.environ.get("REDSHIFT_WORKGROUP"):
        t["WorkgroupName"] = os.environ["REDSHIFT_WORKGROUP"]
    else:
        t["ClusterIdentifier"] = os.environ["REDSHIFT_CLUSTER_ID"]
    if os.environ.get("REDSHIFT_SECRET_ARN"):
        t["SecretArn"] = os.environ["REDSHIFT_SECRET_ARN"]
    elif "ClusterIdentifier" in t:
        t["DbUser"] = os.environ.get("REDSHIFT_DB_USER", "awsuser")
    return t


def copy_sql(table: str) -> str:
    bucket, role = os.environ["LAKE_BUCKET"], os.environ["IAM_ROLE_ARN"]
    region = os.environ.get("AWS_REGION", "us-east-1")
    return (f"COPY {SCHEMA}.{table} FROM 's3://{bucket}/gold/redshift_stage/{table}/' "
            f"IAM_ROLE '{role}' FORMAT AS CSV IGNOREHEADER 1 GZIP REGION '{region}' "
            f"DATEFORMAT 'YYYY-MM-DD' TIMEFORMAT 'YYYY-MM-DD HH:MI:SS' EMPTYASNULL BLANKSASNULL;")


def run_batch(sqls, label):
    resp = rsd.batch_execute_statement(Sqls=sqls, StatementName=label, **_target())
    sid = resp["Id"]
    while True:
        d = rsd.describe_statement(Id=sid)
        if d["Status"] in ("FINISHED", "FAILED", "ABORTED"):
            break
        time.sleep(2)
    if d["Status"] != "FINISHED":
        raise RuntimeError(f"{label} failed: {d.get('Error')}")
    return d.get("Duration", 0) / 1e9


def lambda_handler(event, context):
    tables = event.get("tables", TABLES) if isinstance(event, dict) else TABLES
    results = {}
    for t in tables:
        secs = run_batch([f"DELETE FROM {SCHEMA}.{t};", copy_sql(t)], f"load_{t}")
        results[t] = round(secs, 2)
        print(f"loaded {t} in {secs:.1f}s")
    # data-quality gate: the warehouse must have rows in the core facts
    check = ("SELECT 'fact_production', COUNT(*) FROM aeroforge.fact_production UNION ALL "
             "SELECT 'fact_gl', COUNT(*) FROM aeroforge.fact_gl")
    sid = rsd.execute_statement(Sql=check, **_target())["Id"]
    while rsd.describe_statement(Id=sid)["Status"] not in ("FINISHED", "FAILED", "ABORTED"):
        time.sleep(1)
    rows = rsd.get_statement_result(Id=sid)["Records"]
    counts = {r[0]["stringValue"]: r[1]["longValue"] for r in rows}
    if min(counts.values()) == 0:
        raise RuntimeError(f"DQ gate failed, empty fact table: {counts}")
    return {"loaded": results, "row_counts": counts}
