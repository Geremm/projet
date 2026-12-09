CREATE EXTERNAL TABLE IF NOT EXISTS raw_data (
  -- Définir les colonnes selon les données dans raw/
  column1 STRING,
  column2 INT
  -- ...ajouter d'autres colonnes...
)
STORED AS PARQUET
LOCATION '/user/${USER}/datalake/raw';

CREATE EXTERNAL TABLE IF NOT EXISTS reference_data (
  -- Définir les colonnes selon les données dans reference/
  column1 STRING,
  column2 STRING
  -- ...ajouter d'autres colonnes...
)
STORED AS PARQUET
LOCATION '/user/${USER}/datalake/reference';

CREATE EXTERNAL TABLE IF NOT EXISTS processed_data (
  -- Définir les colonnes selon les données dans processed/
  column1 STRING,
  column2 DOUBLE
  -- ...ajouter d'autres colonnes...
)
STORED AS PARQUET
LOCATION '/user/${USER}/datalake/processed';

CREATE EXTERNAL TABLE IF NOT EXISTS audit_data (
  -- Définir les colonnes pour les logs d'audit
  event_time TIMESTAMP,
  event_type STRING,
  details STRING
  -- ...ajouter d'autres colonnes...
)
STORED AS PARQUET
LOCATION '/user/${USER}/datalake/audit';

-- Réparer les partitions pour toutes les tables
MSCK REPAIR TABLE raw_data;
MSCK REPAIR TABLE reference_data;
MSCK REPAIR TABLE processed_data;
MSCK REPAIR TABLE audit_data;
