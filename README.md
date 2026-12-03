# AeroForge Part 3: Plant-to-P&L sandbox (Group 6)

Working scaled-down AWS pipeline built in AWS Academy Learner Labs (us-east-1, LabRole).

## Layout
- `code/` starter-kit code used unchanged: Lambda (ingest, Redshift loader, plant insights), simulator, EC2 user data, Glue jobs, Athena and Redshift SQL, notebook, Step Functions definition.
- `sql/redshift_business_questions_answers.sql` Redshift Q4-Q12 as run.
- `docs/` data dictionary and architecture diagrams.
- `group6/` Group 6's implementation report, lab evidence and contribution statement. Each member adds their own commits.
- Notebook with outputs: copy `s3://aeroforge-ops-am-411624710904/results/nb_executed.ipynb` into the repo (CloudShell: Actions > Download file).

## How to deploy (summary)
1. Create the VPC, security group and two buckets (`code/scripts/setup_lake.sh` uploads data and code).
2. Create the Lambda for the external API and an EventBridge daily rule.
3. Create the Kinesis stream and Firehose to `raw/iot_stream/`; launch the gateway ASG from the launch template with `code/ec2/user_data.sh`.
4. Create Glue databases, CSV classifier and crawlers; run Athena queries in `code/sql/athena_exploration.sql`.
5. Create and run the two Glue jobs, then the curated and gold crawlers.
6. Create the Redshift cluster, run `redshift_ddl.sql` then `redshift_copy.sql`.
7. Run the notebook in SageMaker; create the insights Lambda and the Step Functions state machine; add the nightly rule (disabled until needed) and CloudWatch alarms.
8. Clean up: pause or delete Redshift, set the ASG to 0, delete Kinesis and Firehose, stop the notebook, disable rules.
