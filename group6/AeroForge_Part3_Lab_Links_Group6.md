# AeroForge Part 3: Lab links (Group 6)
Open these while signed in to the Group 6 Learner Lab (account 4116-2471-0904, us-east-1). Start the lab from AWS Academy first: https://awsacademy.instructure.com/courses/186583/modules/items/18437476

| Lab | What | Status | Link |
|---|---|---|---|
| 0 | SNS alert topic (email confirmed) | Built | https://us-east-1.console.aws.amazon.com/sns/v3/home?region=us-east-1#/topics |
| 0 | Pricing Calculator sandbox estimate | Built (saved, $39.68/month) | https://calculator.aws/#/estimate?id=98c32495eebd95f0c8b6f28b82d2966de697a5dc |
| 1 | VPC `aeroforge`, subnets, S3 endpoint, security group | Built | https://us-east-1.console.aws.amazon.com/vpcconsole/home?region=us-east-1#vpcs: |
| 2 | S3 lake bucket (raw/curated/gold) | Built | https://us-east-1.console.aws.amazon.com/s3/buckets/aeroforge-lake-am-411624710904?region=us-east-1&prefix=raw/ |
| 3 | Lambda `aeroforge-ingest-external-api` | Built | https://us-east-1.console.aws.amazon.com/lambda/home?region=us-east-1#/functions/aeroforge-ingest-external-api |
| 3 | EventBridge rule `aeroforge-daily-api` | Built | https://us-east-1.console.aws.amazon.com/events/home?region=us-east-1#/eventbus/default/rules/aeroforge-daily-api |
| 4 | Kinesis `aeroforge-telemetry` | Built, then deleted in Lab 12 | https://us-east-1.console.aws.amazon.com/kinesis/home?region=us-east-1#/streams/details/aeroforge-telemetry/monitoring |
| 4 | Firehose `aeroforge-telemetry-to-s3` | Built, then deleted in Lab 12 | https://us-east-1.console.aws.amazon.com/firehose/home?region=us-east-1#/details/aeroforge-telemetry-to-s3/monitoring |
| 4 | Auto Scaling group `aeroforge-gateway-asg` | Built | https://us-east-1.console.aws.amazon.com/ec2/home?region=us-east-1#AutoScalingGroupDetails:id=aeroforge-gateway-asg |
| 5 | Glue tables (`aeroforge_raw`, 19 tables) | Built | https://us-east-1.console.aws.amazon.com/glue/home?region=us-east-1#/v2/data-catalog/tables?catalog=411624710904&database=aeroforge_raw |
| 5 | Athena query editor | Built | https://us-east-1.console.aws.amazon.com/athena/home?region=us-east-1#/query-editor |
| 6 | Glue ETL jobs (both succeeded) | Built | https://us-east-1.console.aws.amazon.com/gluestudio/home?region=us-east-1#/jobs |
| 7 | Redshift cluster `aeroforge-dw` | Built | https://us-east-1.console.aws.amazon.com/redshiftv2/home?region=us-east-1#cluster-details?cluster=aeroforge-dw |
| 8 | SageMaker notebook `aeroforge-ds` | Built | https://us-east-1.console.aws.amazon.com/sagemaker/home?region=us-east-1#/notebook-instances |
| 9 | Step Functions `aeroforge-pipeline` | Built | https://us-east-1.console.aws.amazon.com/states/home?region=us-east-1#/statemachines/view/arn:aws:states:us-east-1:411624710904:stateMachine:aeroforge-pipeline |
| 10 | CloudWatch dashboard `AeroForge-Ops` | Built | https://us-east-1.console.aws.amazon.com/cloudwatch/home?region=us-east-1#dashboards/dashboard/AeroForge-Ops |
| 10 | CloudWatch alarms | Built | https://us-east-1.console.aws.amazon.com/cloudwatch/home?region=us-east-1#alarmsV2: |
| 10 | CloudTrail event history | Built | https://us-east-1.console.aws.amazon.com/cloudtrailv2/home?region=us-east-1#/events |
| 11 | Pipeline re-run after fault + brief email | Built (re-run succeeded) | open the Step Functions link above and look at the latest execution |
| 11 | 5-visual dashboard | Built as HTML file | AeroForge_Part3_Dashboard_Group6.html (open in any browser) |
| 12 | Clean-up and cost review | Done (resources stopped) | https://us-east-1.console.aws.amazon.com/billing/home#/bills (and the budget shown in the AWS Academy lab panel) |
