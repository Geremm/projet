#!/usr/bin/env bash
set -euo pipefail

# Lance le job Spark DORA avec spark-submit.
#
# Usage : ./scripts/02_run_spark.sh [docker|cluster] [DATE_DEBUT] [DATE_FIN]
#   ./scripts/02_run_spark.sh docker                          # tout l'historique
#   ./scripts/02_run_spark.sh docker 2026-01-15 2026-01-15    # une seule journée
#
# Variables optionnelles : BASE_PATH, SPARK_MASTER (ex. local[*] pour un test rapide),
# OUTPUT_FORMAT, INCIDENT_THRESHOLD.

MODE="${1:-docker}"
START_DATE="${2:-}"
END_DATE="${3:-}"

USER_NAME="${USER:-$(whoami)}"
BASE_PATH="${BASE_PATH:-/user/${USER_NAME}/datalake}"
PROJECT_ROOT="$(cd "$(dirname "$0")/.." && pwd)"

MASTER="${SPARK_MASTER:-yarn}"
case "${MODE}" in
  docker)
    DEPLOY_MODE="${SPARK_DEPLOY_MODE:-client}"
    RESOURCES=(--conf spark.sql.shuffle.partitions=8)
    ;;
  cluster)
    DEPLOY_MODE="${SPARK_DEPLOY_MODE:-cluster}"
    RESOURCES=(
      --queue "${SPARK_QUEUE:-students}"
      --conf spark.dynamicAllocation.enabled=false
      --conf spark.executor.instances="${SPARK_EXECUTOR_INSTANCES:-2}"
      --conf spark.executor.cores="${SPARK_EXECUTOR_CORES:-2}"
      --conf spark.executor.memory="${SPARK_EXECUTOR_MEMORY:-2g}"
      --conf spark.sql.shuffle.partitions=48
    )
    ;;
  *)
    echo "Erreur : mode '${MODE}' inconnu (attendu : docker ou cluster)." >&2
    exit 1
    ;;
esac

if [[ "${MASTER}" == local* ]]; then
  DEPLOY_MODE="client"
fi

# Archive du package Python envoyée aux executors avec --py-files
rm -f "${PROJECT_ROOT}/dora_pipeline.zip"
cd "${PROJECT_ROOT}/spark/src"
python3 -m zipfile -c "${PROJECT_ROOT}/dora_pipeline.zip" dora_pipeline
cd "${PROJECT_ROOT}"

JOB_ARGS=(
  --base-path "${BASE_PATH}"
  --output-format "${OUTPUT_FORMAT:-parquet}"
  --incident-error-threshold "${INCIDENT_THRESHOLD:-0.25}"
)
if [ -n "${START_DATE}" ]; then JOB_ARGS+=(--start-date "${START_DATE}"); fi
if [ -n "${END_DATE}" ]; then JOB_ARGS+=(--end-date "${END_DATE}"); fi

echo "Mode ${MODE} (${MASTER} / ${DEPLOY_MODE}) | Data Lake ${BASE_PATH} | période ${START_DATE:-début} -> ${END_DATE:-fin}"

spark-submit \
  --master "${MASTER}" \
  --deploy-mode "${DEPLOY_MODE}" \
  "${RESOURCES[@]}" \
  --py-files dora_pipeline.zip \
  spark/jobs/dora_job.py \
  "${JOB_ARGS[@]}"

echo "Sorties produites :"
hdfs dfs -ls "${BASE_PATH}/processed" "${BASE_PATH}/audit/spark"
echo "Nombre de fichiers par sortie :"
hdfs dfs -count "${BASE_PATH}/processed/"* "${BASE_PATH}/audit/spark/"*
