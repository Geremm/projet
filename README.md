# Projet DORA — Industrialisation Data Lake (HDFS, Spark, Hive, HBase)

Lien Github : https://github.com/Geremm/projet

Chaîne Big Data complète et reproductible (Docker `tp-hadoop` et Cluster Hadoop) pour l'ingestion, le contrôle qualité, l'enrichissement, la détection d'incidents DORA, l'analyse SQL Hive et l'indexation rapide HBase.

## Structure du dépôt

```text
projet/
├── docs/
│   ├── architecture.md              # Architecture, schémas et justifications techniques
│   ├── results.md                   # Résultats réels (Docker vs Cluster), volumétrie, Hive, HBase et analyse
├── scripts/
│   ├── 01_init_hdfs.sh              # Chargement de raw/ et reference/ dans /user/$USER/datalake
│   ├── 02_run_spark.sh              # Packaging + spark-submit du pipeline Spark (docker ou cluster)
│   ├── 03_run_hive.sh               # Création des tables externes + analyses HiveQL via beeline
│   ├── 04_run_hbase.sh              # Création des tables HBase + export TSV + ImportTsv + démo
│   └── run_all.sh                   # Exécution complète (01 -> 02 -> 03 -> 04)
├── spark/
│   ├── jobs/
│   │   ├── dora_job.py              # Pipeline principal Spark
│   │   └── export_hbase_tsv.py      # Export TSV ciblé (incidents + derniers statuts) pour HBase
│   └── src/dora_pipeline/           # schemas.py, io.py, quality.py, transforms.py, metrics.py, audit.py
├── hive/
│   ├── 01_create_tables.hql         # Base dédiée + 13 tables externes + MSCK REPAIR TABLE
│   └── 02_analytics.hql             # Requêtes analytiques DORA + EXPLAIN filtré vs non filtré
└── hbase/
    ├── 01_create_tables.hbase       # Namespace dédié + tables incidents (5 régions) et app_latest_status
    └── 02_demo_queries.hbase        # Requêtes de démonstration (get, scan borné, PrefixFilter, VERSIONS)
```

## Exécution

Placez le répertoire `datalake/` fourni par l'enseignant à la racine du projet (`projet/datalake/`).  
*(Si `datalake/` est ailleurs, il suffit de passer son chemin en 2e argument.)*

### 1. En environnement Docker (`tp-hadoop`)

Dans le conteneur avec l'utilisateur `hadoop`, depuis la racine du projet :
```bash
export USER=$(whoami)
chmod +x scripts/*.sh
./scripts/run_all.sh docker
```

*(Pour tester une seule journée rapidement : `./scripts/run_all.sh docker ./datalake 2026-01-15 2026-01-15`.)*

### 2. Sur le Cluster Hadoop du cours

Depuis le gateway SSH, à la racine du projet :
```bash
source /etc/profile.d/hadoop.sh
source /etc/profile.d/spark.sh
source /etc/profile.d/hive.sh
source /etc/profile.d/hbase.sh
chmod +x scripts/*.sh
./scripts/run_all.sh cluster
```

### 3. Exécution étape par étape

```bash
./scripts/01_init_hdfs.sh                   # lit ./datalake par défaut
./scripts/02_run_spark.sh docker            # ou: ./scripts/02_run_spark.sh cluster
./scripts/03_run_hive.sh
./scripts/04_run_hbase.sh docker            # ou: ./scripts/04_run_hbase.sh cluster
```

Voir [`docs/architecture.md`](docs/architecture.md) pour la conception détaillée, [`docs/results.md`](docs/results.md) pour les résultats d'exécution réels (Docker vs Cluster)
