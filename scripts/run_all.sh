#!/usr/bin/env bash
set -euo pipefail

# Lance l'ensemble de la chaîne DORA : HDFS -> Spark -> Hive -> HBase.
#
# Usage :
#   ./scripts/run_all.sh [docker|cluster] [CHEMIN_DATALAKE] [DATE_DEBUT] [DATE_FIN]
# Exemples :
#   ./scripts/run_all.sh docker ./datalake
#   ./scripts/run_all.sh docker ./datalake 2026-01-15 2026-01-15
#   ./scripts/run_all.sh cluster /chemin/vers/datalake

MODE="${1:-docker}"
DATALAKE_SRC="${2:-./datalake}"
START_DATE="${3:-}"
END_DATE="${4:-}"

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"

echo "=== [1/4] Initialisation HDFS ==="
"${SCRIPT_DIR}/01_init_hdfs.sh" "${DATALAKE_SRC}"

echo "=== [2/4] Pipeline Spark (${MODE}) ==="
"${SCRIPT_DIR}/02_run_spark.sh" "${MODE}" "${START_DATE}" "${END_DATE}"

echo "=== [3/4] Tables externes et analyses Hive ==="
"${SCRIPT_DIR}/03_run_hive.sh"

echo "=== [4/4] Tables, chargement ImportTsv et démo HBase ==="
"${SCRIPT_DIR}/04_run_hbase.sh" "${MODE}"

echo "=== Chaîne DORA complète exécutée avec succès ==="
