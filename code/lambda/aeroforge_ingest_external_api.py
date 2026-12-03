"""
AeroForge | Lambda: aeroforge-ingest-external-api
--------------------------------------------------------------------------
Runtime: Python 3.12   Role: LabRole   Timeout: 60 s   Memory: 256 MB
Trigger: Amazon EventBridge Scheduler / rule  -> cron(0 6 * * ? *)  (daily 06:00 UTC)

Environment variables
  LAKE_BUCKET        aeroforge-lake-<initials>-<accountid>        (required)
  START_DATE         2026-07-01   (optional; default = 7 days ago)
  END_DATE           2026-09-30   (optional; default = yesterday)
  MARKET_DATA_URL    optional HTTPS URL of the instructor's mock market-data API (commodity JSON)
  SNS_TOPIC_ARN      optional; publish a failure notice here

What it does (AWS Academy Data Engineering Module 6/7 - batch ingestion from an API):
  1. Calls the public Open-Meteo historical-weather API (no API key) for each AeroForge plant
  2. Lands the untouched response in the RAW zone as single-line JSON (Athena/Glue friendly)
     s3://LAKE_BUCKET/raw/external/weather/plant=<id>/weather_<id>_<start>_<end>.json
  3. Optionally pulls the mock market-data API and lands it in raw/external/commodity_prices/
Only the Python standard library + boto3 are used, so no Lambda layer is needed.
"""
import json
import os
import urllib.request
import urllib.parse
from datetime import date, timedelta, datetime, timezone

import boto3

s3 = boto3.client("s3")
sns = boto3.client("sns")

PLANTS = {
    "WIC": {"lat": 37.6872, "lon": -97.3301, "tz": "America/Chicago"},
    "OKC": {"lat": 35.4676, "lon": -97.5164, "tz": "America/Chicago"},
    "QRO": {"lat": 20.5888, "lon": -100.3899, "tz": "America/Mexico_City"},
}
ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"


def http_get_json(url: str, timeout: int = 20) -> dict:
    req = urllib.request.Request(url, headers={"User-Agent": "aeroforge-mis612-student-project"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def put_json(bucket: str, key: str, payload: dict):
    s3.put_object(Bucket=bucket, Key=key, Body=(json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8"),
                  ContentType="application/json", ServerSideEncryption="AES256")
    print(f"wrote s3://{bucket}/{key}")


def lambda_handler(event, context):
    bucket = os.environ["LAKE_BUCKET"]
    today = date.today()
    start = os.environ.get("START_DATE") or str(today - timedelta(days=7))
    end = os.environ.get("END_DATE") or str(today - timedelta(days=1))
    run_ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    written, errors = [], []

    for plant_id, p in PLANTS.items():
        params = urllib.parse.urlencode({
            "latitude": p["lat"], "longitude": p["lon"], "start_date": start, "end_date": end,
            "daily": "temperature_2m_max,temperature_2m_min,precipitation_sum", "timezone": p["tz"],
        })
        try:
            data = http_get_json(f"{ARCHIVE_URL}?{params}")
            data.update({"plant_id": plant_id, "ingested_at": run_ts, "source": "open-meteo-archive"})
            key = f"raw/external/weather/plant={plant_id}/weather_{plant_id}_{start}_{end}.json"
            put_json(bucket, key, data)
            written.append(key)
        except Exception as exc:  # keep going for the other plants
            errors.append(f"{plant_id}: {exc}")

    market_url = os.environ.get("MARKET_DATA_URL")
    if market_url:
        try:
            payload = http_get_json(market_url)
            key = f"raw/external/commodity_prices/commodity_prices_{run_ts}.json"
            put_json(bucket, key, payload)
            written.append(key)
        except Exception as exc:
            errors.append(f"market-data: {exc}")

    result = {"written": written, "errors": errors, "window": [start, end]}
    print(json.dumps(result))
    if errors and os.environ.get("SNS_TOPIC_ARN"):
        sns.publish(TopicArn=os.environ["SNS_TOPIC_ARN"], Subject="AeroForge API ingestion warning",
                    Message=json.dumps(result, indent=2))
    if not written:
        raise RuntimeError(f"No sources ingested: {errors}")
    return result
