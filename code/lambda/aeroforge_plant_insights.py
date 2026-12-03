"""
AeroForge | Lambda: aeroforge-plant-insights   ("Plant-to-P&L Daily Brief")
--------------------------------------------------------------------------
Runtime: Python 3.12   Role: LabRole   Timeout: 300 s   Memory: 256 MB
Invoked by: AWS Step Functions (last step) and/or EventBridge schedule.

Because Amazon Bedrock is not available in the AWS Academy Learner Lab, this function produces the
"AI insight" using deterministic analytics + template-based natural-language generation (NLG):
  1. Runs four Athena queries against the GOLD Glue database
  2. Applies business rules (thresholds below) and, if present, the ML risk scores from SageMaker
  3. Writes a plain-English brief to S3 (reports/) and publishes it to an SNS topic (email)
In the enterprise design (Part 1/Part 2) this step is replaced by an LLM agent grounded on the same data.

Environment variables
  GOLD_DB            aeroforge_gold
  ATHENA_WORKGROUP   primary
  ATHENA_OUTPUT      s3://aeroforge-ops-<initials>-<accountid>/athena-results/
  OPS_BUCKET         aeroforge-ops-<initials>-<accountid>
  SNS_TOPIC_ARN      arn:aws:sns:us-east-1:<account-id>:aeroforge-alerts
"""
import json
import os
import time
from datetime import datetime, timezone

import boto3

# ----------------------------------------------------------------------------- thresholds (business rules)
OEE_TARGET = 0.65            # world-class discrete manufacturing ~0.85; AeroForge FY27 goal is 0.65
VIB_TREND_ALERT = 0.40       # mm/s rise of the 6h average over the 24h average
TEMP_TREND_ALERT = 4.0       # deg C
PRESS_TREND_ALERT = -0.8     # bar
RISK_SCORE_ALERT = 0.60      # ML probability of failure within 48h (use the threshold your notebook selected)
VARIANCE_PCT_ALERT = 0.15    # 15% unfavorable vs budget

QUERIES = {
    "oee": """
        SELECT plant_id, ROUND(AVG(oee), 3) AS oee, ROUND(SUM(energy_cost_usd), 0) AS energy_cost_usd,
               SUM(down_minutes) AS down_minutes
        FROM fact_machine_daily
        WHERE activity_date = (SELECT MAX(activity_date) FROM fact_machine_daily WHERE run_minutes > 0)
          AND oee IS NOT NULL
        GROUP BY plant_id ORDER BY plant_id""",
    "risk_rules": """
        WITH latest AS (SELECT MAX(event_hour) AS h FROM ml_features)
        SELECT machine_id, plant_id, asset_type, vib_trend, temp_trend, press_trend, vib_max_24h
        FROM ml_features, latest
        WHERE event_hour = latest.h
          AND (vib_trend > {vib} OR press_trend < {press}
               OR (temp_trend > {temp} AND asset_type IN ('CNC_5AXIS_MILL', 'ROBOTIC_DRILL_CELL')))
        ORDER BY vib_trend DESC""",
    "risk_ml": """
        SELECT machine_id, plant_id, ROUND(MAX(risk_score), 3) AS risk_score
        FROM ml_predictions
        WHERE event_hour = (SELECT MAX(event_hour) FROM ml_predictions)
        GROUP BY machine_id, plant_id HAVING MAX(risk_score) >= {risk}
        ORDER BY risk_score DESC LIMIT 5""",
    "scrap": """
        SELECT machine_id, plant_id, SUM(qty_scrap) AS qty_scrap, ROUND(SUM(scrap_cost_usd), 0) AS scrap_cost_usd
        FROM fact_production
        WHERE production_date > (SELECT MAX(production_date) FROM fact_production) - INTERVAL '7' DAY
        GROUP BY machine_id, plant_id HAVING SUM(scrap_cost_usd) > 0
        ORDER BY scrap_cost_usd DESC LIMIT 3""",
    "variance": """
        SELECT fiscal_period, plant_id, gl_account_name, ROUND(actual_usd, 0) AS actual_usd,
               ROUND(budget_usd, 0) AS budget_usd, ROUND(variance_usd, 0) AS variance_usd, variance_pct
        FROM agg_plant_pnl_monthly
        WHERE fiscal_period = (SELECT MAX(fiscal_period) FROM agg_plant_pnl_monthly)
          AND rollup <> 'Revenue' AND variance_pct > {var}
        ORDER BY variance_usd DESC LIMIT 5""",
}


def run_athena(sql: str) -> list:
    athena = boto3.client("athena")
    qid = athena.start_query_execution(
        QueryString=sql, QueryExecutionContext={"Database": os.environ.get("GOLD_DB", "aeroforge_gold")},
        WorkGroup=os.environ.get("ATHENA_WORKGROUP", "primary"),
        ResultConfiguration={"OutputLocation": os.environ["ATHENA_OUTPUT"]})["QueryExecutionId"]
    while True:
        st = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]
        if st["State"] in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        time.sleep(1)
    if st["State"] != "SUCCEEDED":
        raise RuntimeError(st.get("StateChangeReason", st["State"]))
    rows = athena.get_query_results(QueryExecutionId=qid)["ResultSet"]["Rows"]
    header = [c.get("VarCharValue") for c in rows[0]["Data"]]
    return [dict(zip(header, [c.get("VarCharValue") for c in r["Data"]])) for r in rows[1:]]


def money(x) -> str:
    return f"${float(x):,.0f}"


def compose_brief(data: dict, as_of: str) -> str:
    """Template-based NLG. Pure function -> unit-testable without AWS."""
    lines = [f"AEROFORGE PLANT-TO-P&L DAILY BRIEF  (generated {as_of})", "=" * 64, ""]
    # 1. headline
    risky = data.get("risk_ml") or data.get("risk_rules") or []
    var = data.get("variance") or []
    lines.append(f"HEADLINE: {len(risky)} machine(s) at elevated failure risk; "
                 f"{len(var)} cost line(s) more than {VARIANCE_PCT_ALERT:.0%} over budget.")
    lines.append("")
    # 2. OEE
    lines.append("1) PLANT PERFORMANCE (latest production day)")
    for r in data.get("oee", []):
        oee = float(r["oee"])
        flag = "below" if oee < OEE_TARGET else "at/above"
        lines.append(f"   - {r['plant_id']}: OEE {oee:.1%} ({flag} the {OEE_TARGET:.0%} target); "
                     f"downtime {float(r['down_minutes']):,.0f} min; energy {money(r['energy_cost_usd'])}.")
    lines.append("")
    # 3. Risk
    lines.append("2) PREDICTIVE MAINTENANCE WATCHLIST")
    if not risky:
        lines.append("   - No machines exceed risk thresholds.")
    for r in risky[:5]:
        if "risk_score" in r:
            lines.append(f"   - {r['machine_id']} ({r['plant_id']}): model risk score {float(r['risk_score']):.0%} of failure "
                         f"within 48h. ACTION: schedule inspection before next shift.")
        else:
            reasons = []
            if float(r.get("vib_trend") or 0) > VIB_TREND_ALERT:
                reasons.append(f"vibration trending up {float(r['vib_trend']):+.2f} mm/s (24h max {float(r['vib_max_24h']):.2f})")
            if float(r.get("temp_trend") or 0) > TEMP_TREND_ALERT:
                reasons.append(f"temperature trending up {float(r['temp_trend']):+.1f} C")
            if r.get("press_trend") and float(r["press_trend"]) < PRESS_TREND_ALERT:
                reasons.append(f"pressure falling {float(r['press_trend']):+.2f} bar")
            lines.append(f"   - {r['machine_id']} ({r['asset_type']}, {r['plant_id']}): " + "; ".join(reasons) +
                         ". ACTION: open an inspection work order (see SOP library).")
    lines.append("")
    # 4. Quality
    lines.append("3) COST OF POOR QUALITY (last 7 days, at standard cost)")
    for r in data.get("scrap", []):
        lines.append(f"   - {r['machine_id']} ({r['plant_id']}): {r['qty_scrap']} parts scrapped = {money(r['scrap_cost_usd'])}.")
    lines.append("")
    # 5. Finance
    lines.append("4) BUDGET VARIANCE (current fiscal period, unfavorable)")
    if not var:
        lines.append("   - No cost lines exceed the variance threshold.")
    for r in var:
        lines.append(f"   - {r['plant_id']} {r['gl_account_name']}: actual {money(r['actual_usd'])} vs budget "
                     f"{money(r['budget_usd'])} ({float(r['variance_pct']):+.0%}, {money(r['variance_usd'])} over).")
    lines.append("")
    lines.append("Generated by deterministic rules + ML scores. Verify before acting. Contact: data-platform@aeroforge.example")
    return "\n".join(lines)


def lambda_handler(event, context):
    data = {}
    fmt = dict(vib=VIB_TREND_ALERT, temp=TEMP_TREND_ALERT, press=PRESS_TREND_ALERT, risk=RISK_SCORE_ALERT, var=VARIANCE_PCT_ALERT)
    for name, sql in QUERIES.items():
        try:
            data[name] = run_athena(sql.format(**fmt))
        except Exception as exc:  # e.g. ml_predictions table not created yet
            print(f"query {name} skipped: {exc}")
            data[name] = []
    as_of = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    brief = compose_brief(data, as_of)
    key = f"reports/daily_brief_{datetime.now(timezone.utc):%Y%m%dT%H%M}.txt"
    boto3.client("s3").put_object(Bucket=os.environ["OPS_BUCKET"], Key=key, Body=brief.encode("utf-8"))
    boto3.client("sns").publish(TopicArn=os.environ["SNS_TOPIC_ARN"], Subject="AeroForge Plant-to-P&L Daily Brief",
                                Message=brief)
    print(brief)
    return {"report_key": key, "counts": {k: len(v) for k, v in data.items()}}
