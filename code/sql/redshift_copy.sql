-- AeroForge | Manual load of the Redshift star schema (the Lambda aeroforge-redshift-loader automates this).
-- Replace <LAKE_BUCKET> and <ACCOUNT_ID>. The cluster must have LabRole associated (Cluster > Actions > Manage IAM roles).

COPY aeroforge.dim_date FROM 's3://<LAKE_BUCKET>/gold/redshift_stage/dim_date/'
  IAM_ROLE 'arn:aws:iam::<ACCOUNT_ID>:role/LabRole'
  FORMAT AS CSV IGNOREHEADER 1 GZIP REGION 'us-east-1'
  DATEFORMAT 'YYYY-MM-DD' TIMEFORMAT 'YYYY-MM-DD HH:MI:SS' EMPTYASNULL BLANKSASNULL;

COPY aeroforge.dim_plant FROM 's3://<LAKE_BUCKET>/gold/redshift_stage/dim_plant/'
  IAM_ROLE 'arn:aws:iam::<ACCOUNT_ID>:role/LabRole'
  FORMAT AS CSV IGNOREHEADER 1 GZIP REGION 'us-east-1'
  DATEFORMAT 'YYYY-MM-DD' TIMEFORMAT 'YYYY-MM-DD HH:MI:SS' EMPTYASNULL BLANKSASNULL;

COPY aeroforge.dim_machine FROM 's3://<LAKE_BUCKET>/gold/redshift_stage/dim_machine/'
  IAM_ROLE 'arn:aws:iam::<ACCOUNT_ID>:role/LabRole'
  FORMAT AS CSV IGNOREHEADER 1 GZIP REGION 'us-east-1'
  DATEFORMAT 'YYYY-MM-DD' TIMEFORMAT 'YYYY-MM-DD HH:MI:SS' EMPTYASNULL BLANKSASNULL;

COPY aeroforge.dim_part FROM 's3://<LAKE_BUCKET>/gold/redshift_stage/dim_part/'
  IAM_ROLE 'arn:aws:iam::<ACCOUNT_ID>:role/LabRole'
  FORMAT AS CSV IGNOREHEADER 1 GZIP REGION 'us-east-1'
  DATEFORMAT 'YYYY-MM-DD' TIMEFORMAT 'YYYY-MM-DD HH:MI:SS' EMPTYASNULL BLANKSASNULL;

COPY aeroforge.dim_cost_center FROM 's3://<LAKE_BUCKET>/gold/redshift_stage/dim_cost_center/'
  IAM_ROLE 'arn:aws:iam::<ACCOUNT_ID>:role/LabRole'
  FORMAT AS CSV IGNOREHEADER 1 GZIP REGION 'us-east-1'
  DATEFORMAT 'YYYY-MM-DD' TIMEFORMAT 'YYYY-MM-DD HH:MI:SS' EMPTYASNULL BLANKSASNULL;

COPY aeroforge.dim_gl_account FROM 's3://<LAKE_BUCKET>/gold/redshift_stage/dim_gl_account/'
  IAM_ROLE 'arn:aws:iam::<ACCOUNT_ID>:role/LabRole'
  FORMAT AS CSV IGNOREHEADER 1 GZIP REGION 'us-east-1'
  DATEFORMAT 'YYYY-MM-DD' TIMEFORMAT 'YYYY-MM-DD HH:MI:SS' EMPTYASNULL BLANKSASNULL;

COPY aeroforge.fact_production FROM 's3://<LAKE_BUCKET>/gold/redshift_stage/fact_production/'
  IAM_ROLE 'arn:aws:iam::<ACCOUNT_ID>:role/LabRole'
  FORMAT AS CSV IGNOREHEADER 1 GZIP REGION 'us-east-1'
  DATEFORMAT 'YYYY-MM-DD' TIMEFORMAT 'YYYY-MM-DD HH:MI:SS' EMPTYASNULL BLANKSASNULL;

COPY aeroforge.fact_machine_daily FROM 's3://<LAKE_BUCKET>/gold/redshift_stage/fact_machine_daily/'
  IAM_ROLE 'arn:aws:iam::<ACCOUNT_ID>:role/LabRole'
  FORMAT AS CSV IGNOREHEADER 1 GZIP REGION 'us-east-1'
  DATEFORMAT 'YYYY-MM-DD' TIMEFORMAT 'YYYY-MM-DD HH:MI:SS' EMPTYASNULL BLANKSASNULL;

COPY aeroforge.fact_machine_health_hourly FROM 's3://<LAKE_BUCKET>/gold/redshift_stage/fact_machine_health_hourly/'
  IAM_ROLE 'arn:aws:iam::<ACCOUNT_ID>:role/LabRole'
  FORMAT AS CSV IGNOREHEADER 1 GZIP REGION 'us-east-1'
  DATEFORMAT 'YYYY-MM-DD' TIMEFORMAT 'YYYY-MM-DD HH:MI:SS' EMPTYASNULL BLANKSASNULL;

COPY aeroforge.fact_maintenance FROM 's3://<LAKE_BUCKET>/gold/redshift_stage/fact_maintenance/'
  IAM_ROLE 'arn:aws:iam::<ACCOUNT_ID>:role/LabRole'
  FORMAT AS CSV IGNOREHEADER 1 GZIP REGION 'us-east-1'
  DATEFORMAT 'YYYY-MM-DD' TIMEFORMAT 'YYYY-MM-DD HH:MI:SS' EMPTYASNULL BLANKSASNULL;

COPY aeroforge.fact_gl FROM 's3://<LAKE_BUCKET>/gold/redshift_stage/fact_gl/'
  IAM_ROLE 'arn:aws:iam::<ACCOUNT_ID>:role/LabRole'
  FORMAT AS CSV IGNOREHEADER 1 GZIP REGION 'us-east-1'
  DATEFORMAT 'YYYY-MM-DD' TIMEFORMAT 'YYYY-MM-DD HH:MI:SS' EMPTYASNULL BLANKSASNULL;

COPY aeroforge.fact_budget FROM 's3://<LAKE_BUCKET>/gold/redshift_stage/fact_budget/'
  IAM_ROLE 'arn:aws:iam::<ACCOUNT_ID>:role/LabRole'
  FORMAT AS CSV IGNOREHEADER 1 GZIP REGION 'us-east-1'
  DATEFORMAT 'YYYY-MM-DD' TIMEFORMAT 'YYYY-MM-DD HH:MI:SS' EMPTYASNULL BLANKSASNULL;

COPY aeroforge.fact_ap_invoice FROM 's3://<LAKE_BUCKET>/gold/redshift_stage/fact_ap_invoice/'
  IAM_ROLE 'arn:aws:iam::<ACCOUNT_ID>:role/LabRole'
  FORMAT AS CSV IGNOREHEADER 1 GZIP REGION 'us-east-1'
  DATEFORMAT 'YYYY-MM-DD' TIMEFORMAT 'YYYY-MM-DD HH:MI:SS' EMPTYASNULL BLANKSASNULL;

COPY aeroforge.agg_plant_pnl_monthly FROM 's3://<LAKE_BUCKET>/gold/redshift_stage/agg_plant_pnl_monthly/'
  IAM_ROLE 'arn:aws:iam::<ACCOUNT_ID>:role/LabRole'
  FORMAT AS CSV IGNOREHEADER 1 GZIP REGION 'us-east-1'
  DATEFORMAT 'YYYY-MM-DD' TIMEFORMAT 'YYYY-MM-DD HH:MI:SS' EMPTYASNULL BLANKSASNULL;

-- Verify
SELECT 'fact_production' t, COUNT(*) FROM aeroforge.fact_production UNION ALL
SELECT 'fact_machine_daily', COUNT(*) FROM aeroforge.fact_machine_daily UNION ALL
SELECT 'fact_gl', COUNT(*) FROM aeroforge.fact_gl;
-- Troubleshooting a failed COPY:
SELECT start_time, file_name, line_number, column_name, error_message FROM sys_load_error_detail ORDER BY start_time DESC LIMIT 20;