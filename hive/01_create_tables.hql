-- Création de la base dédiée et des tables externes Hive (raw, reference, processed, audit)
-- Variables attendues via beeline --hivevar : USER_HDFS, HIVE_DB

CREATE DATABASE IF NOT EXISTS ${hivevar:HIVE_DB}
LOCATION '/user/${hivevar:USER_HDFS}/hive/${hivevar:HIVE_DB}.db';

USE ${hivevar:HIVE_DB};

-- ============================================================================
-- 1. Zone RAW (CSV bruts partitionnés par year/month/day)
-- ============================================================================

CREATE EXTERNAL TABLE IF NOT EXISTS raw_application_logs (
  event_id STRING,
  event_ts STRING,
  event_date STRING,
  event_hour INT,
  app_id STRING,
  team_id STRING,
  service_name STRING,
  environment STRING,
  region STRING,
  endpoint STRING,
  event_type STRING,
  severity STRING,
  status_code INT,
  response_time_ms INT,
  bytes_in BIGINT,
  bytes_out BIGINT,
  request_id STRING,
  trace_id STRING,
  session_id STRING,
  user_type STRING,
  channel STRING,
  dependency STRING,
  deployment_id STRING,
  build_version STRING,
  host STRING,
  pod_name STRING,
  retry_count INT,
  error_code STRING,
  is_sla_breach BOOLEAN,
  message STRING
)
PARTITIONED BY (year STRING, month STRING, day STRING)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/user/${hivevar:USER_HDFS}/datalake/raw/application_logs'
TBLPROPERTIES ('skip.header.line.count'='1');

MSCK REPAIR TABLE raw_application_logs;

-- ============================================================================
-- 2. Zone REFERENCE (6 référentiels CSV)
-- ============================================================================

CREATE EXTERNAL TABLE IF NOT EXISTS ref_applications (
  app_id STRING,
  app_name STRING,
  team_id STRING,
  criticality STRING,
  runtime STRING,
  tier STRING,
  primary_region STRING
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/user/${hivevar:USER_HDFS}/datalake/reference/applications'
TBLPROPERTIES ('skip.header.line.count'='1');

CREATE EXTERNAL TABLE IF NOT EXISTS ref_teams (
  team_id STRING,
  team_name STRING,
  domain STRING,
  location STRING
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/user/${hivevar:USER_HDFS}/datalake/reference/teams'
TBLPROPERTIES ('skip.header.line.count'='1');

CREATE EXTERNAL TABLE IF NOT EXISTS ref_team_budgets (
  team_id STRING,
  budget_year INT,
  currency STRING,
  annual_budget BIGINT,
  cloud_budget BIGINT,
  run_budget BIGINT,
  compliance_budget BIGINT,
  run_budget_ratio DOUBLE,
  budget_domain STRING
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/user/${hivevar:USER_HDFS}/datalake/reference/team_budgets'
TBLPROPERTIES ('skip.header.line.count'='1');

CREATE EXTERNAL TABLE IF NOT EXISTS ref_services (
  service_name STRING,
  app_id STRING,
  endpoint STRING,
  audience STRING,
  criticality STRING
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/user/${hivevar:USER_HDFS}/datalake/reference/services'
TBLPROPERTIES ('skip.header.line.count'='1');

CREATE EXTERNAL TABLE IF NOT EXISTS ref_sla_contracts (
  app_id STRING,
  sla_ms INT,
  availability_target DOUBLE,
  rto_minutes INT,
  rpo_minutes INT
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/user/${hivevar:USER_HDFS}/datalake/reference/sla_contracts'
TBLPROPERTIES ('skip.header.line.count'='1');

CREATE EXTERNAL TABLE IF NOT EXISTS ref_deployments (
  deployment_id STRING,
  app_id STRING,
  build_version STRING,
  deployed_at STRING,
  strategy STRING
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/user/${hivevar:USER_HDFS}/datalake/reference/deployments'
TBLPROPERTIES ('skip.header.line.count'='1');

-- ============================================================================
-- 3. Zone PROCESSED (Parquet produit par Spark)
-- ============================================================================

CREATE EXTERNAL TABLE IF NOT EXISTS processed_enriched_events (
  event_id STRING,
  event_hour INT,
  team_id STRING,
  service_name STRING,
  environment STRING,
  region STRING,
  endpoint STRING,
  event_type STRING,
  severity STRING,
  status_code INT,
  response_time_ms INT,
  bytes_in BIGINT,
  bytes_out BIGINT,
  request_id STRING,
  trace_id STRING,
  session_id STRING,
  user_type STRING,
  channel STRING,
  dependency STRING,
  deployment_id STRING,
  build_version STRING,
  host STRING,
  pod_name STRING,
  retry_count INT,
  error_code STRING,
  is_sla_breach BOOLEAN,
  message STRING,
  source_file STRING,
  event_timestamp TIMESTAMP,
  is_error BOOLEAN,
  is_warning BOOLEAN,
  is_server_error BOOLEAN,
  app_name STRING,
  app_criticality STRING,
  tier STRING,
  team_name STRING,
  team_domain STRING,
  audience STRING,
  service_criticality STRING,
  sla_ms INT,
  availability_target DOUBLE,
  rto_minutes INT,
  deployment_strategy STRING,
  deployed_at TIMESTAMP,
  sla_breached BOOLEAN,
  deployment_after_event BOOLEAN
)
PARTITIONED BY (event_date STRING, app_id STRING)
STORED AS PARQUET
LOCATION '/user/${hivevar:USER_HDFS}/datalake/processed/enriched_events';

MSCK REPAIR TABLE processed_enriched_events;

CREATE EXTERNAL TABLE IF NOT EXISTS processed_incidents (
  app_id STRING,
  app_name STRING,
  app_criticality STRING,
  team_id STRING,
  rto_minutes INT,
  start_ts TIMESTAMP,
  end_ts TIMESTAMP,
  degraded_hours BIGINT,
  event_count BIGINT,
  error_count BIGINT,
  peak_error_rate DOUBLE,
  incident_id STRING,
  duration_minutes BIGINT,
  rto_exceeded BOOLEAN,
  incident_severity STRING,
  evidence_path STRING,
  last_deployment_id STRING,
  last_deployed_at TIMESTAMP,
  change_related BOOLEAN
)
PARTITIONED BY (event_date STRING)
STORED AS PARQUET
LOCATION '/user/${hivevar:USER_HDFS}/datalake/processed/incidents';

MSCK REPAIR TABLE processed_incidents;

CREATE EXTERNAL TABLE IF NOT EXISTS processed_daily_app_metrics (
  app_id STRING,
  environment STRING,
  app_name STRING,
  app_criticality STRING,
  team_id STRING,
  sla_ms INT,
  availability_target DOUBLE,
  event_count BIGINT,
  error_count BIGINT,
  warning_count BIGINT,
  server_error_count BIGINT,
  sla_breach_count BIGINT,
  avg_response_time_ms DOUBLE,
  p95_response_time_ms INT,
  max_response_time_ms INT,
  retry_count BIGINT,
  error_rate DOUBLE,
  sla_breach_rate DOUBLE,
  availability_pct DOUBLE,
  availability_target_met BOOLEAN
)
PARTITIONED BY (event_date STRING)
STORED AS PARQUET
LOCATION '/user/${hivevar:USER_HDFS}/datalake/processed/daily_app_metrics';

MSCK REPAIR TABLE processed_daily_app_metrics;

CREATE EXTERNAL TABLE IF NOT EXISTS processed_daily_team_metrics (
  team_id STRING,
  team_name STRING,
  team_domain STRING,
  event_count BIGINT,
  application_count BIGINT,
  error_count BIGINT,
  sla_breach_count BIGINT,
  avg_response_time_ms DOUBLE,
  error_rate DOUBLE,
  sla_breach_rate DOUBLE,
  budget_year INT,
  currency STRING,
  run_budget BIGINT,
  run_budget_ratio DOUBLE,
  daily_run_budget DOUBLE,
  run_cost_per_1k_events DOUBLE
)
PARTITIONED BY (event_date STRING)
STORED AS PARQUET
LOCATION '/user/${hivevar:USER_HDFS}/datalake/processed/daily_team_metrics';

MSCK REPAIR TABLE processed_daily_team_metrics;

-- ============================================================================
-- 4. Zone AUDIT (rejets et résumés d'exécution Spark)
-- ============================================================================

CREATE EXTERNAL TABLE IF NOT EXISTS audit_rejected_events (
  event_id STRING,
  event_ts STRING,
  app_id STRING,
  team_id STRING,
  status_code INT,
  response_time_ms INT,
  source_file STRING,
  rejection_reason STRING
)
PARTITIONED BY (source_date STRING)
STORED AS PARQUET
LOCATION '/user/${hivevar:USER_HDFS}/datalake/audit/spark/rejected_events';

MSCK REPAIR TABLE audit_rejected_events;

CREATE EXTERNAL TABLE IF NOT EXISTS audit_run_summary (
  application_id STRING,
  status STRING,
  error_message STRING,
  run_date STRING,
  started_at STRING,
  ended_at STRING,
  duration_s DOUBLE,
  parameters STRING,
  rows_read BIGINT,
  rows_valid BIGINT,
  rows_rejected BIGINT,
  rejected_by_reason STRING,
  sla_flag_mismatches BIGINT,
  events_before_deployment BIGINT,
  incident_count BIGINT,
  major_incident_count BIGINT,
  outputs STRING
)
STORED AS PARQUET
LOCATION '/user/${hivevar:USER_HDFS}/datalake/audit/spark/run_summary';

-- Vérification des tables et partitions découvertes
SHOW TABLES;
SHOW PARTITIONS processed_daily_app_metrics;
