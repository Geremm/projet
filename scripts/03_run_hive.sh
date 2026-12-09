#!/usr/bin/env bash
set -euo pipefail

# Exécute la création des tables externes Hive puis les requêtes analytiques via beeline.
# Usage : ./scripts/03_run_hive.sh [HIVE_JDBC_HOST]

HIVE_HOST="${1:-localhost}"
USER_NAME="${USER:-$(whoami)}"
HIVE_DB="${HIVE_DB:-dora_${USER_NAME//./_}}"
PROJECT_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
HIVE_DIR="${PROJECT_ROOT}/hive"

echo "Hive | base=${HIVE_DB} | user=${USER_NAME} | host=${HIVE_HOST}"

echo "1/2 - Création des tables externes et réparation des partitions..."
beeline -u "jdbc:hive2://${HIVE_HOST}:10000/default;auth=noSasl" -n "${USER_NAME}" \
  --hivevar USER_HDFS="${USER_NAME}" \
  --hivevar HIVE_DB="${HIVE_DB}" \
  -f "${HIVE_DIR}/01_create_tables.hql"

echo "2/2 - Exécution des requêtes analytiques et des EXPLAIN..."
beeline -u "jdbc:hive2://${HIVE_HOST}:10000/${HIVE_DB};auth=noSasl" -n "${USER_NAME}" \
  --hivevar HIVE_DB="${HIVE_DB}" \
  -f "${HIVE_DIR}/02_analytics.hql"

echo "Scripts Hive exécutés avec succès."
