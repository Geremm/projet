#!/usr/bin/env bash
set -euo pipefail

# Crée les tables HBase, exporte les données ciblées depuis Spark, charge via ImportTsv,
# puis exécute les requêtes de démonstration.
# Usage : ./scripts/04_run_hbase.sh [docker|cluster]

MODE="${1:-docker}"
USER_NAME="${USER:-$(whoami)}"
HBASE_NS="${HBASE_NS:-dora_${USER_NAME//./_}}"
BASE_PATH="${BASE_PATH:-/user/${USER_NAME}/datalake}"
STAGING="${BASE_PATH}/audit/hbase_staging"
PROJECT_ROOT="$(cd "$(dirname "$0")/.." && pwd)"

echo "HBase | namespace=${HBASE_NS} | mode=${MODE} | base=${BASE_PATH}"

echo "1/4 - Création du namespace et des tables HBase..."
sed "s/{{NAMESPACE}}/${HBASE_NS}/g" "${PROJECT_ROOT}/hbase/01_create_tables.hbase" | hbase shell

echo "2/4 - Export TSV léger depuis les sorties Spark Parquet..."
MASTER="${SPARK_MASTER:-yarn}"
if [ "${MODE}" = "cluster" ] && [[ "${MASTER}" != local* ]]; then
  spark-submit \
    --master "${MASTER}" \
    --deploy-mode cluster \
    --queue "${SPARK_QUEUE:-students}" \
    --conf spark.dynamicAllocation.enabled=false \
    --conf spark.executor.instances=1 \
    --conf spark.executor.cores=2 \
    "${PROJECT_ROOT}/spark/jobs/export_hbase_tsv.py" \
    --base-path "${BASE_PATH}"
else
  spark-submit \
    --master "${SPARK_MASTER:-local[*]}" \
    --deploy-mode client \
    "${PROJECT_ROOT}/spark/jobs/export_hbase_tsv.py" \
    --base-path "${BASE_PATH}"
fi

echo "3/4 - Chargement dans HBase via ImportTsv..."
hbase org.apache.hadoop.hbase.mapreduce.ImportTsv \
  -Dimporttsv.columns=HBASE_ROW_KEY,identity:incident_id,identity:app_id,identity:app_name,identity:team_id,identity:app_criticality,metrics:start_ts,metrics:end_ts,metrics:duration_minutes,metrics:peak_error_rate,metrics:rto_exceeded,state:status,state:incident_severity,state:change_related,links:evidence_path,links:last_deployment_id,audit:last_update_reason \
  "${HBASE_NS}:incidents" \
  "${STAGING}/incidents_tsv"

hbase org.apache.hadoop.hbase.mapreduce.ImportTsv \
  -Dimporttsv.columns=HBASE_ROW_KEY,status:event_date,status:error_rate,status:sla_breach_rate,status:availability_pct,status:availability_target_met,status:p95_response_time_ms,contract:app_name,contract:app_criticality,contract:team_id,contract:sla_ms,contract:availability_target \
  "${HBASE_NS}:app_latest_status" \
  "${STAGING}/app_latest_status_tsv"

echo "4/4 - Requêtes de démonstration HBase..."
sed "s/{{NAMESPACE}}/${HBASE_NS}/g" "${PROJECT_ROOT}/hbase/02_demo_queries.hbase" | hbase shell

echo "HBase initialisé, chargé et vérifié avec succès."
