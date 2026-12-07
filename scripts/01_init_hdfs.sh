#!/usr/bin/env bash
set -euo pipefail

# Usage: ./scripts/01_init_hdfs.sh [CHEMIN_LOCAL_DATALAKE]
DATALAKE_SRC="${1:-./datalake}"
USER_NAME="${USER:-$(whoami)}"
HDFS_BASE="/user/${USER_NAME}/datalake"

if [ ! -d "${DATALAKE_SRC}/raw" ] || [ ! -d "${DATALAKE_SRC}/reference" ]; then
  echo "Erreur : le dossier '${DATALAKE_SRC}' doit contenir 'raw/' et 'reference/'." >&2
  exit 1
fi

echo "Initialisation HDFS dans ${HDFS_BASE} depuis ${DATALAKE_SRC}..."

hdfs dfs -mkdir -p "${HDFS_BASE}/raw"
hdfs dfs -mkdir -p "${HDFS_BASE}/reference"
hdfs dfs -mkdir -p "${HDFS_BASE}/processed"
hdfs dfs -mkdir -p "${HDFS_BASE}/audit/spark"
hdfs dfs -mkdir -p "${HDFS_BASE}/audit/hive"

hdfs dfs -put -f "${DATALAKE_SRC}/raw/"* "${HDFS_BASE}/raw/"
hdfs dfs -put -f "${DATALAKE_SRC}/reference/"* "${HDFS_BASE}/reference/"

echo "Arborescence HDFS créée :"
hdfs dfs -ls "${HDFS_BASE}"
