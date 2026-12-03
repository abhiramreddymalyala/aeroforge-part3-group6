#!/usr/bin/env python3
"""
AeroForge | Plant edge-gateway simulator  ->  Amazon Kinesis Data Streams
--------------------------------------------------------------------------
Emulates one plant's OPC-UA/MQTT edge gateway publishing machine telemetry in the SAME JSON schema
as the historical backfill (raw/iot_telemetry). Runs on each EC2 instance of the Auto Scaling group
(see ec2/user_data.sh) or from AWS CloudShell for testing.

Usage
  python3 edge_gateway_simulator.py --stream aeroforge-telemetry --plant WIC --interval 5
  python3 edge_gateway_simulator.py --stream aeroforge-telemetry --plant QRO --fault QRO-CNC-02:vibration
  python3 edge_gateway_simulator.py --dry-run --count 3          # print records, no AWS calls

Partition key = machine_id  -> preserves per-machine ordering inside a shard.
Uses PutRecords batches (max 500 records/request) with retry of failed records (at-least-once).
"""
import argparse
import json
import os
import random
import socket
import sys
import time
import uuid
from datetime import datetime, timezone

LAYOUT = [("CNC-01", "CNC_5AXIS_MILL"), ("CNC-02", "CNC_5AXIS_MILL"), ("CNC-03", "CNC_5AXIS_MILL"),
          ("RDC-01", "ROBOTIC_DRILL_CELL"), ("RDC-02", "ROBOTIC_DRILL_CELL"), ("ACL-01", "AUTOCLAVE"),
          ("HTF-01", "HEAT_TREAT_FURNACE"), ("CMM-01", "CMM_INSPECTION")]

BASE = {  # running-state means/sd
    "CNC_5AXIS_MILL": dict(spindle_speed_rpm=(12000, 1200), spindle_load_pct=(55, 8), vibration_mm_s=(1.8, 0.25),
                           temperature=(38, 1.5), pressure_bar=(20, 0.8), power_kw=(22, 3)),
    "ROBOTIC_DRILL_CELL": dict(spindle_speed_rpm=(6000, 500), spindle_load_pct=(40, 6), vibration_mm_s=(1.2, 0.15),
                               temperature=(32, 1.2), pressure_bar=(6.2, 0.15), power_kw=(9, 1.2)),
    "AUTOCLAVE": dict(vibration_mm_s=(0.3, 0.04), temperature=(177, 1.5), pressure_bar=(6.5, 0.1), power_kw=(185, 12)),
    "HEAT_TREAT_FURNACE": dict(vibration_mm_s=(0.2, 0.03), temperature=(515, 3), power_kw=(250, 20)),
    "CMM_INSPECTION": dict(vibration_mm_s=(0.05, 0.01), temperature=(20, 0.3), power_kw=(2, 0.2)),
}
METRICS = ["spindle_speed_rpm", "spindle_load_pct", "vibration_mm_s", "temperature", "pressure_bar", "power_kw"]


class Machine:
    def __init__(self, plant, suffix, asset_type):
        self.id, self.plant, self.type = f"{plant}-{suffix}", plant, asset_type
        self.status, self.wo, self.left = "IDLE", None, 0
        self.fault_metric, self.fault_level = None, 0.0

    def step(self):
        if self.left <= 0:  # state machine: RUNNING jobs separated by short SETUP/IDLE gaps
            if self.status == "RUNNING":
                self.status, self.wo, self.left = random.choice(["SETUP", "IDLE"]), None, random.randint(2, 6)
            else:
                self.status, self.wo = "RUNNING", f"WO-{self.plant}-{random.randint(500000, 599999)}"
                self.left = random.randint(24, 96)
        self.left -= 1
        running = self.status == "RUNNING"
        m = {}
        for k in METRICS:
            if k not in BASE[self.type]:
                m[k] = None
                continue
            mu, sd = BASE[self.type][k]
            v = random.gauss(mu, sd) if running else (mu * 0.15 if k in ("power_kw", "temperature") else 0.0)
            m[k] = round(max(v, 0.0), 3)
        if self.fault_metric:  # slowly degrading component (for the anomaly/alert demo)
            self.fault_level = min(1.0, self.fault_level + 0.01)
            delta = {"vibration": ("vibration_mm_s", 5.0), "temperature": ("temperature", 15.0), "pressure": ("pressure_bar", -6.0)}
            key, mag = delta[self.fault_metric]
            if m.get(key) is not None:
                m[key] = round(max(0.0, m[key] + mag * self.fault_level), 3)
        alarm = None
        if (m.get("vibration_mm_s") or 0) > 4.5 and running:
            alarm = "VIB_HIGH"
        now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        return {"event_id": "evt-" + uuid.uuid4().hex[:12], "plant_id": self.plant, "machine_id": self.id,
                "asset_type": self.type, "event_ts": now, "ingest_ts": now, "status": self.status,
                "work_order_id": self.wo, "alarm_code": alarm, "metrics": m, "temp_unit": "C",
                "gateway": {"gateway_id": f"GW-{self.plant}-{socket.gethostname()[-6:]}", "firmware": "3.5.0-sim"}}


def put_batch(kinesis, stream, records, retries=3):
    entries = [{"Data": (json.dumps(r) + "\n").encode(), "PartitionKey": r["machine_id"]} for r in records]
    for attempt in range(retries):
        resp = kinesis.put_records(StreamName=stream, Records=entries)
        if resp["FailedRecordCount"] == 0:
            return len(records)
        entries = [e for e, rr in zip(entries, resp["Records"]) if "ErrorCode" in rr]  # retry only failures
        time.sleep(2 ** attempt * 0.2)
    print(f"WARNING: {len(entries)} records dropped after retries", file=sys.stderr)
    return len(records) - len(entries)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--stream", default=os.environ.get("STREAM_NAME", "aeroforge-telemetry"))
    ap.add_argument("--plant", default=os.environ.get("PLANT_ID", random.choice(["WIC", "OKC", "QRO"])))
    ap.add_argument("--interval", type=float, default=float(os.environ.get("INTERVAL_SEC", "5")),
                    help="seconds between readings (historical data used 300s; we compress time)")
    ap.add_argument("--region", default=os.environ.get("AWS_REGION", "us-east-1"))
    ap.add_argument("--fault", default=os.environ.get("FAULT", ""), help="e.g. WIC-CNC-03:vibration")
    ap.add_argument("--count", type=int, default=0, help="number of cycles (0 = forever)")
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()

    machines = [Machine(a.plant, s, t) for s, t in LAYOUT]
    if a.fault:
        mid, metric = a.fault.split(":")
        for mc in machines:
            if mc.id == mid:
                mc.fault_metric = metric
    kinesis = None
    if not a.dry_run:
        import boto3
        kinesis = boto3.client("kinesis", region_name=a.region)
    n, sent = 0, 0
    while a.count == 0 or n < a.count:
        recs = [mc.step() for mc in machines]
        if a.dry_run:
            for r in recs:
                print(json.dumps(r))
        else:
            sent += put_batch(kinesis, a.stream, recs)
            if n % 12 == 0:
                print(f"[{datetime.now():%H:%M:%S}] plant={a.plant} cycles={n} records_sent={sent}", flush=True)
        n += 1
        time.sleep(a.interval)


if __name__ == "__main__":
    main()
