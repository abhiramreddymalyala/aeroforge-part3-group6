# AeroForge Part 3: Implementation Report

**Group 6** | MIS 612, Fall 2026 | Account 4116-2471-0904, us-east-1, LabRole

All services were built in Group 6's AWS Academy Learner Lab. Evidence is the command output captured in CloudShell and the console resources listed in section 14 (each link opens in the signed-in lab).

## 1. Lab 0: Setup and cost notification
- SNS topic `aeroforge-alerts` with an email subscription (confirmed). It receives pipeline failure alerts, CloudWatch alarms and the daily brief.
- Region: the Learner Lab allows only us-east-1, so all data, compute and notifications stay in one region and avoid cross-region transfer cost.

## 2. Lab 1: Network and security foundation
| Item | Configuration |
|---|---|
| VPC `aeroforge` | 10.20.0.0/16, DNS hostnames on, internet gateway attached |
| Subnets | public-a 10.20.0.0/24 (us-east-1a), private-a 10.20.1.0/24 (1a), public-b 10.20.2.0/24 (1b), private-b 10.20.3.0/24 (1b) |
| NAT gateway | none (about $32 per month saved); private subnets reach S3 through a gateway endpoint |
| S3 gateway endpoint | attached to the main and public route tables |
| Security group `aeroforge-gateway-sg` | inbound 443 from 10.20.0.0/16 only |
| Buckets | `aeroforge-lake-am-411624710904` and `aeroforge-ops-am-411624710904`: SSE-S3, versioning, TLS-only bucket policy, lifecycle, tags |

**Shared responsibility.** AWS secures the facilities, hardware, hypervisor and managed-service software. We secure bucket policies and encryption settings, IAM usage, security group rules, data classification, the code we deploy and patching of the EC2 gateways.

**LabRole vs enterprise least privilege.** The lab forces one broad role (LabRole). The enterprise design would use separate roles: an ingest role (write-only to raw/), a Glue ETL role (read raw, write curated and gold), an Athena/analyst role (read curated and gold), a Redshift COPY role (read gold/redshift_stage only), a SageMaker role (read ml_features, write ml_predictions) and an orchestration role (start Glue, crawlers, Lambda). Each would use resource-scoped policies and permission boundaries.

## 3. Lab 2: S3 data lake (raw zone)
- Layout: `raw/{cmms,erp,external,iot_telemetry,master,mes,quality}/`, `curated/`, `gold/`, with Hive-style partitions `plant=/dt=` on telemetry.
- Lake size after load: 110 objects, 7,629,403 bytes (107 objects, 7,620,505 bytes at the first load, before the Lambda output).
- Lifecycle on raw: Standard to Standard-IA at 30 days, to Glacier Instant Retrieval at 90 days.
- Raw is immutable (versioning, no overwrite) so every downstream number can be reproduced and audited. Partitions let Athena read only the needed plants and days.
- Enterprise volume 1.5 TB per month: lifecycle moves cold data to cheaper tiers, so the long-run storage bill is lower than keeping everything in Standard.

## 4. Lab 3: API ingestion with Lambda and EventBridge
- Lambda `aeroforge-ingest-external-api` (python3.12, 256 MB, 60 s, LabRole) pulls Open-Meteo weather and writes JSON to `raw/external/weather/`.
- EventBridge rule `aeroforge-daily-api`: `cron(0 6 * * ? *)`, enabled (06:00 UTC daily).
- Lambda vs EC2: no servers to patch and pay per run. A 1-second daily job on an always-on EC2 would waste money (cost optimization, operational excellence).
- Real API keys belong in Secrets Manager, not in code or environment variables.

## 5. Lab 4: Streaming ingestion and Auto Scaling
- Kinesis `aeroforge-telemetry`, provisioned, 1 shard. Partition key `machine_id` keeps each machine's events ordered within a shard and spreads machines across shards at scale.
- Firehose `aeroforge-telemetry-to-s3`: source Kinesis, prefix `raw/iot_stream/`, error prefix `raw/iot_stream_errors/`, buffer 1 MiB / 60 s, GZIP, LabRole. Objects landed (for example `raw/iot_stream/2026/12/02/14/...gz`).
- Smoke test: simulator for plant WIC, 24 cycles at 5 s, 8 records per cycle.
- Launch template `aeroforge-gateway-lt` (Amazon Linux 2023, t3.micro, LabInstanceProfile, public IP, `aeroforge-gateway-sg`, user data with the ops bucket). ASG `aeroforge-gateway-asg`: desired 1, min 1, max 3, both public subnets, CPU target tracking 40%, warm-up 120 s, group metrics on.
- Verified with SSM (command-line equivalent of Session Manager): `aeroforge-gateway.service` active and running, simulator sending records.
- Scale-out test: `stress-ng --cpu 2` for 900 s. Scaling activity: instance launched 14:09:52 UTC and another at 14:11:51 UTC (three instances). The group scales in after the load stops.
- Fault injection for Lab 11: QRO simulator with `--fault QRO-CNC-02:vibration --interval 2 --count 300`, completed.
- At-least-once delivery: Kinesis and Firehose can deliver a record more than once, so duplicates must be removed downstream (the Glue job de-duplicates on `event_id`).
- Public subnets here because the gateways need to reach Kinesis without paying for NAT. The Part 1 design uses private subnets with VPC endpoints for production security.

## 6. Lab 5: Catalog and Athena exploration
- Databases `aeroforge_raw`, `aeroforge_curated`, `aeroforge_gold`; custom CSV classifier; crawlers split into CSV (`aeroforge-raw-crawler`, 13 leaf-folder targets) and JSON (`aeroforge-raw-json-crawler`, CombineCompatibleSchemas). 19 tables, `iot_telemetry` has 90 partitions.
- Why split: the CSV classifier misparsed JSON lines, and prefixes with one subfolder became partitions of a table named after the prefix; leaf-folder targets fixed both.

| Query | Result |
|---|---|
| A1 (no partition filter) | 6,279,053 bytes scanned |
| A2 (partition filter) | 73,376 bytes scanned (98.8% less). At $5 per TB and 1.5 TB per month, a full scan costs about $7.50 vs about $0.09 pruned |
| A4 duplicates | 207,955 rows, 207,360 distinct event IDs, 595 duplicates |
| A5 firmware | QRO gateway on firmware 3.3.9 sent Fahrenheit 2026-09-10 to 09-11 (4,620 rows) |
| A6 late-arriving events | OKC 728, QRO 706, WIC 695 |
| A8 CMMS failure modes | 11 labels with mixed naming (e.g. "Spindle Bearing Failure" vs `thermocouple_drift`) |
| A9 GL without cost center | QRO 4, WIC 5, OKC 4 lines |
| A7 commodity prices | Titanium 45.69 to 46.45 USD/kg, aluminum 2,480 to 2,490 USD/t (2026-09-28 to 09-30) |

## 7. Lab 6: Glue ETL (bronze to silver to gold)
| Job | Result | Duration | DPU-seconds |
|---|---|---|---|
| `aeroforge-raw-to-curated` (G.1X x2, Glue 5.0) | SUCCEEDED | 177 s | 354 (about 0.098 DPU-h) |
| `aeroforge-curated-to-gold` (G.1X x2, Glue 5.0) | SUCCEEDED | 126 s | 252 (about 0.07 DPU-h) |

- Job 1 transformations: remove duplicate events by `event_id`, convert Fahrenheit readings to Celsius using a DQ flag, standardize types and units, and join master data.
- Job 2: builds the star schema (dimensions and facts), hourly machine health and the ML feature table.
- Curated: 18 tables. B1: 207,672 rows equals 207,672 distinct IDs, and 4,608 rows were converted from Fahrenheit. B2: no telemetry machine is missing from the asset register.
- C1 on gold Parquet scanned 1,319 bytes vs 6,279,053 bytes for A1 on raw CSV, about 4,700 times less, because of columnar storage and pre-aggregation. Events per plant: WIC 69,312, QRO 69,120, OKC 69,240.
- Gold crawler `aeroforge-gold-crawler` excludes `redshift_stage/**`. The `ml_predictions` table is visible in Athena (17,207 rows).
- Your-turn extension (Lab 6 step 7): **not completed in this run.** The provided job already flags `dq_temp_converted`, `dq_late_arrival`, `dq_qty_mismatch`, `dq_missing_cost_center` and `dq_possible_duplicate`; the student still needs to add one flag or column of their own (for example impossible sensor values) and report how many rows it flags.

## 8. Lab 7: Redshift data warehouse
Cluster `aeroforge-dw`: ra3.large, single node, database `dev`, user `awsuser`, LabRole attached, not publicly accessible. DDL and COPY ran through the Redshift Data API. Loader Lambda `aeroforge-redshift-loader` reloaded all 15 tables (0.4 to 1.1 s each).

| Table | Rows | Table | Rows |
|---|---|---|---|
| dim_date | 184 | fact_production | 2,107 |
| dim_plant | 3 | fact_machine_daily | 736 |
| dim_machine | 24 | fact_machine_health_hourly | 17,296 |
| dim_part | 14 | fact_maintenance | 106 |
| dim_cost_center | 21 | fact_gl | 2,683 |
| dim_gl_account | 14 | fact_budget | 378 |
| agg_plant_pnl_monthly | 126 | fact_ap_invoice | 88 |

### Business questions and interpretation
- **Q1 OEE (availability / performance / quality / OEE):** WIC 0.916 / 0.800 / 0.979 / 0.717; QRO 0.917 / 0.807 / 0.983 / 0.727; OKC 0.912 / 0.830 / 0.986 / 0.745. *So what:* WIC is lowest, and speed (performance) loses more OEE than downtime in every plant.
- **Q2 top scrap machines:** QRO-ACL-01 $17,714 (36.1% of QRO scrap cost), QRO-RDC-01 $12,365 (25.2%), QRO-HTF-01 $8,317, WIC-HTF-01 $8,146 (17.9% of WIC), WIC-CNC-03 $7,967 (17.5%). *So what:* one autoclave drives over a third of QRO scrap cost.
- **Q3 September P&L vs budget:** QRO revenue $3,508,890 vs $3,641,187 budget (−$132,297); cost of poor quality QRO $74,327 vs $47,838 (+$26,488 over), OKC $38,661 vs $26,113 (+$12,548 over). *So what:* poor quality is the clearest overspend.
- **Q4 unplanned downtime:** WIC-CNC-03 30 h and $51,843; QRO-CNC-01 12 h and $7,553; QRO-ACL-01 10 h and $1,906. Costliest failure mode: Spindle Bearing Failure ($51,843). *So what:* one spindle failure is about 60% of unplanned maintenance cost shown.
- **Q5 abnormal QRO-ACL-01 scrap days:** query written with a window average and a 2x threshold (SQL in the repo file `sql/redshift_business_questions_answers.sql`). The result list was not captured in this report and should be re-run in Query Editor before submission.
- **Q6 WIC-CNC-03 leading indicator:** average vibration about 1.8 mm/s through Sep 15, 2.24 on Sep 16, 3.43 on Sep 18, 4.18 on Sep 19, 6.33 on Sep 21 and 7.10 on Sep 22 (failure day) with scrap rising from 0 to 2 per day. *So what:* the trend gave 3 to 6 days of warning; a planned bearing swap would have avoided most of the $51,843 corrective event.
- **Q7 purchase price variance:** MAT-TI64 average invoice price $45.14 vs standard $41.50 in September, PPV +$59,454 (+$14,790 in August, +$9,578 in July). *So what:* the titanium standard cost is stale; update it or hedge.
- **Q8 duplicate invoices:** supplier SUP-1001 invoice number 1001-71439 booked twice (INV-410056 and INV-410079), $148,133 at risk. *So what:* hold payment and add a duplicate check on supplier plus invoice number.
- **Q9 cost of poor quality % of revenue:** QRO Skylark 2.08%, WIC Skylark 1.57%, WIC Talon 1.36%, QRO Talon 1.18%.
- **Q10 energy cost per good part:** autoclave $6.109, CNC 5-axis mill $3.823, robotic drill cell $1.311, heat-treat furnace $1.22. *So what:* autoclave energy dominates unit cost.
- **Q11 GL vs MES scrap (September):** QRO $49,031, WIC $45,536, OKC $20,619 on both sides, difference $0. *So what:* the MES-to-GL integration reconciles.
- **Q12 GL lines without a cost center:** OKC 4 lines ($16,761), QRO 4 ($73,510), WIC 5 ($26,132). *So what:* $116,403 cannot be allocated; plant finance should fix it and the ETL should reject or flag it before posting.

### Physical design
Dimensions use DISTSTYLE ALL because they are small and joined in nearly every query, which avoids data shuffling. Facts use a DISTKEY on the most common join column and a SORTKEY on the date column to speed range filters. Use Redshift for repeated, governed BI and SQL with many joins and many users; use Athena for ad-hoc exploration of the lake.

## 9. Lab 8: Predictive maintenance in SageMaker
- Notebook instance `aeroforge-ds` (ml.t3.medium, LabRole). A lifecycle script ran the provided notebook headlessly; the executed notebook is saved at `s3://aeroforge-ops-am-411624710904/results/nb_executed.ipynb`. The instance was then stopped.
- Class balance: 16,727 negatives, 480 positives (2.79%). Time-based split: train Sep 1-19, test Sep 20-30.

| Model | Precision | Recall | F1 | PR-AUC | ROC-AUC |
|---|---|---|---|---|---|
| Rule of thumb | 0.080 | 0.184 | 0.111 | n/a | n/a |
| Random Forest at 0.5 | 0.079 | 0.924 | 0.145 | 0.184 | 0.876 |
| Isolation Forest | 0.250 | 0.249 | 0.249 | 0.142 | 0.770 |

- Business cost (missed failure $40,000, false alarm $600, machine-day level): lowest at threshold 0.60 with 11 true-positive days, 93 false-positive days and 0 missed, total $55,800 (vs $161,400 at 0.05 and $284,800 at 0.70). `RISK_SCORE_ALERT` on the insights Lambda is set to 0.60.
- Lead time before failure: OKC-ACL-01 41 h, QRO-CNC-01 48 h, WIC-CNC-03 48 h, WIC-RDC-01 40 h.
- Predictions written to `gold/ml_predictions/ml_predictions.csv` and queried in Athena (17,207 rows).

**TODO answers.**
1. *Model comparison:* a gradient-boosting model may raise PR-AUC, but with only about six failures a simpler Random Forest with a business-cost threshold is safer unless boosting clearly lowers total cost; deploy the Random Forest first and test boosting offline.
2. *Feature:* add a 72-hour vibration slope; slow bearing wear shows up as a trend, not a spike.
3. *Failure analysis:* the servo-drive (OKC-RDC-02) and encoder (QRO-RDC-02) faults had no sensor precursor. Vibration, temperature and pressure cannot predict them; add motor current, encoder error counters and CMMS history.
4. *Responsible AI:* 93 false-alarm days would erode operator trust, and a model trained on very few failures can be wrong with confidence. Use it as advice with a human decision, monitor drift, log every alert and document its limits.
5. *Enterprise MLOps:* in the enterprise design the same flow runs on SageMaker Pipelines with a model registry, scheduled retraining and drift monitoring; scoring results land in the gold zone like here.

## 10. Lab 9: Automation with Step Functions
- Lambda `aeroforge-plant-insights` (python3.12, 300 s) tested: brief saved to `reports/daily_brief_20261202T1422.txt` and sent by SNS.
- State machine `aeroforge-pipeline` (LabRole): raw to curated, curated to gold, crawlers, Redshift load, insights brief, with Retry, Catch and a NotifyFailure SNS state.
- **Execution 1: SUCCEEDED**, 14:22:57 to 14:30:55 UTC (about 8 minutes).
- **Execution 2 (Redshift paused): FAILED.** LoadRedshift failed with `ValidationException`, retried, the Catch ran NotifyFailure (SNS) and the execution ended in the Fail state at 14:40:07 UTC.
- EventBridge rule `aeroforge-nightly` `cron(30 6 * * ? *)` targets the state machine and is left disabled.
- *Parallel state:* runs the gold crawler and the Redshift load at the same time to cut total runtime. *Retry vs Catch:* Retry (on LoadRedshift and the API ingest) handles transient errors with backoff; Catch on each task routes what is left to NotifyFailure. *Idempotency:* Glue overwrites partitions, the Redshift loader truncates and reloads, and the brief writes a time-stamped file, so a re-run never double counts.

## 11. Lab 10: Monitoring, alarms and audit
- CloudWatch dashboard `AeroForge-Ops`: Kinesis IncomingRecords and IteratorAge; Firehose records and DataFreshness; Lambda errors and duration for three functions; Step Functions succeeded and failed; ASG in-service instances and EC2 CPU.
- Alarms to `aeroforge-alerts`: `aeroforge-pipeline-failed` (ExecutionsFailed >= 1 in 5 min), `aeroforge-ingest-lambda-errors` (Errors >= 1), `aeroforge-firehose-freshness` (DataFreshness > 900 s).
- Well-Architected mapping: IteratorAge and DataFreshness map to performance efficiency; Errors and ExecutionsFailed to reliability; ASG CPU and in-service count to cost optimization and performance; CloudTrail to security; dashboard and alarms to operational excellence.
- CloudTrail event history (filter StartJobRun, PauseCluster) records which identity ran each action and when; in this lab every action is by the `voclabs` federated user assuming LabRole.

## 12. Lab 11: Insights and dashboard
- The injected fault (QRO-CNC-02 vibration) feeds the Kinesis stream and, after the next pipeline run, the gold hourly health table and the risk scores. The brief's watchlist flags it because the model and the vibration-trend rule both react to rising vibration against the machine's own baseline.
- The five required visuals are specified from queries already run: (a) OEE by plant (Q1), (b) top scrap machines (Q2), (c) September P&L variance (Q3), (d) WIC-CNC-03 vibration vs failure window (Q6), (e) titanium price vs PPV (Q7). QuickSight sign-up was not used; build the visuals in Excel or Power BI from these result tables.

## 13. Lab 12: Clean-up and cost review
- Clean-up checklist: Redshift paused (delete after demo), SageMaker notebook stopped, nightly rule disabled. Auto Scaling group to 0, Kinesis stream and Firehose deletion are done after the demo screenshots.
- Budget: the Learner Lab panel showed $0.3 of $50 used when checked; billing data in the panel lags by hours. Estimated true use is a few dollars (Redshift about $0.54 per hour, SageMaker about $0.05, Glue three to four runs at about $0.10, EC2 and Kinesis cents).
- Compared with the enterprise estimate (Part 1 Scenario A expected $5,067 per month): the sandbox ran for hours not a month, with one node, no NAT, no Bedrock, no security stack and small data. The enterprise bill is driven by fixed platform lines (Redshift, network, security services) that the sandbox does not have.

## 14. Resource links (sign in to the lab first)
| Lab | Resource | Link |
|---|---|---|
| 1 | VPCs | https://us-east-1.console.aws.amazon.com/vpcconsole/home?region=us-east-1#vpcs: |
| 2 | Lake bucket | https://us-east-1.console.aws.amazon.com/s3/buckets/aeroforge-lake-am-411624710904?region=us-east-1&prefix=raw/ |
| 3 | Lambda ingest | https://us-east-1.console.aws.amazon.com/lambda/home?region=us-east-1#/functions/aeroforge-ingest-external-api |
| 3 | EventBridge rule | https://us-east-1.console.aws.amazon.com/events/home?region=us-east-1#/eventbus/default/rules/aeroforge-daily-api |
| 4 | Kinesis | https://us-east-1.console.aws.amazon.com/kinesis/home?region=us-east-1#/streams/details/aeroforge-telemetry/monitoring |
| 4 | Firehose | https://us-east-1.console.aws.amazon.com/firehose/home?region=us-east-1#/details/aeroforge-telemetry-to-s3/monitoring |
| 4 | Auto Scaling group | https://us-east-1.console.aws.amazon.com/ec2/home?region=us-east-1#AutoScalingGroupDetails:id=aeroforge-gateway-asg |
| 5 | Glue tables | https://us-east-1.console.aws.amazon.com/glue/home?region=us-east-1#/v2/data-catalog/tables?catalog=411624710904&database=aeroforge_raw |
| 5 | Athena | https://us-east-1.console.aws.amazon.com/athena/home?region=us-east-1#/query-editor |
| 6 | Glue jobs | https://us-east-1.console.aws.amazon.com/gluestudio/home?region=us-east-1#/jobs |
| 7 | Redshift | https://us-east-1.console.aws.amazon.com/redshiftv2/home?region=us-east-1#cluster-details?cluster=aeroforge-dw |
| 8 | SageMaker | https://us-east-1.console.aws.amazon.com/sagemaker/home?region=us-east-1#/notebook-instances |
| 9 | Step Functions | https://us-east-1.console.aws.amazon.com/states/home?region=us-east-1#/statemachines/view/arn:aws:states:us-east-1:411624710904:stateMachine:aeroforge-pipeline |
| 10 | Dashboard | https://us-east-1.console.aws.amazon.com/cloudwatch/home?region=us-east-1#dashboards/dashboard/AeroForge-Ops |
| 10 | Alarms | https://us-east-1.console.aws.amazon.com/cloudwatch/home?region=us-east-1#alarmsV2: |
| 10 | CloudTrail | https://us-east-1.console.aws.amazon.com/cloudtrailv2/home?region=us-east-1#/events |

## 15. Findings Log
| # | Category | Finding | Evidence | Business impact | Fix / control |
|---|---|---|---|---|---|
| 1 | Equipment | WIC-CNC-03 spindle bearing failed on Sep 22 after vibration rose from 1.8 to 7.1 mm/s | Redshift Q4, Q6 | $51,843 corrective cost, 30 h downtime | Alert on vibration trend (model gives 48 h lead); planned bearing change |
| 2 | Quality | QRO-ACL-01 causes 36.1% of QRO scrap cost | Q2 | $17,714 of $49,031 September scrap | Review cure cycle and add SPC limits on the autoclave |
| 3 | Data quality | QRO gateway firmware 3.3.9 sent temperature in Fahrenheit (Sep 10-11) | Athena A5, B1 | 4,620 raw rows would distort temperature features and false alarms | Convert in ETL (4,608 flagged), pin firmware, add unit check at ingest |
| 4 | Data quality | 595 duplicate telemetry events | Athena A4 | 0.29% inflated counts and features | De-duplicate on `event_id` in the Glue job; idempotent consumers |
| 5 | Finance | Possible duplicate supplier invoice (SUP-1001, 1001-71439) | Redshift Q8 | $148,133 at risk of double payment | Hold payment; add supplier plus invoice-number uniqueness check |
| 6 | Procurement | Titanium purchase price above standard | Q7, Athena A7 | PPV +$59,454 in September (+$14,790 Aug, +$9,578 Jul) | Update standard cost, negotiate or hedge titanium |
| 7 | Data quality | GL lines posted without a cost center | Q12, Athena A9 | $116,403 unallocated (QRO $73,510, WIC $26,132, OKC $16,761) | Mandatory cost center at posting; ETL reject or flag rule |
| 8 | Data quality | Late-arriving telemetry events | Athena A6 | 2,129 late events (OKC 728, QRO 706, WIC 695) | Watermark and late-data window in ETL; buffer at the gateway |
| 9 | Data quality | 11 inconsistent CMMS failure-mode labels | Athena A8 | Breaks failure analysis and model labels | Controlled picklist in CMMS; mapping table in ETL |
| 10 | Cost of quality | Poor quality over budget | Q3 | QRO +$26,488, OKC +$12,548 vs budget | Focus scrap reduction on QRO-ACL-01 and Skylark program |
| 11 | Finance | QRO revenue below September budget | Q3 | −$132,297 | Review plant output and pricing; track OEE performance losses |
| 12 | Energy | Autoclave energy cost per good part is highest | Q10 | $6.11 per good part vs $1.22 for furnaces | Schedule full loads; heat recovery; energy monitoring |
| 13 | Control working | MES scrap equals GL scrap expense | Q11 | $0 difference (positive control) | Keep the reconciliation as a monthly control |

## 16. AI-use statement
We used Claude (Anthropic) as a working assistant for this lab. Under Group 6's direction and in the group's signed-in Learner Lab, Claude ran the AWS CLI and console steps, executed the Athena and Redshift queries, read the results and drafted this report. Group 6 reviewed the steps and results, supplied the account sign-in, confirmed the SNS subscription and is responsible for explaining every service, query and finding. No passwords, keys or secrets are included in this report. Figures are copied from the command output captured during the build.
