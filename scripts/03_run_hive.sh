#!/usr/bin/env bash
set -euo pipefail

# Usage: ./scripts/03_run_hive.sh

HIVE_SCRIPTS_DIR="./hive"

echo "Création des tables Hive..."
hive -f "${HIVE_SCRIPTS_DIR}/01_create_tables.hql"

echo "Exécution des requêtes analytiques..."
hive -f "${HIVE_SCRIPTS_DIR}/02_analytics.hql"

echo "Scripts Hive exécutés avec succès."
