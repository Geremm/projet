#!/usr/bin/env bash
set -euo pipefail

# Lance le job Spark DORA avec spark-submit.
#
# Usage : ./scripts/02_run_spark.sh [docker|cluster] [DATE_DEBUT] [DATE_FIN]
#   ./scripts/02_run_spark.sh docker                          # tout l'historique
#   ./scripts/02_run_spark.sh docker 2026-01-15 2026-01-15    # une seule journée
#   ./scripts/02_run_spark.sh cluster 2026-02-01 2026-02-28   # un mois sur le cluster
#
# Variables optionnelles : BASE_PATH, SPARK_MASTER (ex. local[*] pour un test rapide),
# OUTPUT_FORMAT, INCIDENT_THRESHOLD.

MODE="${1:-docker}"
START_DATE="${2:-}"
END_DATE="${3:-}"

USER_NAME="${USER:-$(whoami)}"
BASE_PATH="${BASE_PATH:-/user/${USER_NAME}/datalake}"
PROJECT_ROOT="$(cd "$(dirname "$0")/.." && pwd)"

# Dans les deux cas le job tourne sur YARN en mode client :
# le driver reste sur la machine de lancement, le résumé s'affiche dans le terminal.
# - docker  : un seul nœud, ~10 000 événements/jour -> peu de ressources, 8 partitions de shuffle ;
# - cluster : ~50 000 événements/jour -> plus d'executors et de partitions.
# (Spark utilise 200 partitions de shuffle par défaut : beaucoup de tâches vides à ce volume.)
case "${MODE}" in
  docker)
    RESOURCES=(--conf spark.sql.shuffle.partitions=8)
    ;;
  cluster)
    RESOURCES=(
      --num-executors 4
      --executor-memory 2g
      --executor-cores 2
      --conf spark.sql.shuffle.partitions=48
    )
    ;;
  *)
    echo "Erreur : mode '${MODE}' inconnu (attendu : docker ou cluster)." >&2
    exit 1
    ;;
esac

# Archive du package Python envoyée aux executors avec --py-files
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

echo "Mode ${MODE} | Data Lake ${BASE_PATH} | période ${START_DATE:-début} -> ${END_DATE:-fin}"

spark-submit \
  --master "${SPARK_MASTER:-yarn}" \
  --deploy-mode client \
  "${RESOURCES[@]}" \
  --py-files dora_pipeline.zip \
  spark/jobs/dora_job.py \
  "${JOB_ARGS[@]}"

echo "Sorties produites :"
hdfs dfs -ls "${BASE_PATH}/processed" "${BASE_PATH}/audit/spark"
echo "Nombre de fichiers par sortie :"
hdfs dfs -count "${BASE_PATH}/processed/"* "${BASE_PATH}/audit/spark/"*
