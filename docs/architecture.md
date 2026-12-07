# Architecture et choix techniques

## 1. Organisation du Data Lake HDFS

| Zone | Rôle | Format | Immuabilité |
|---|---|---|---|
| `raw/` | Logs applicatifs bruts partitionnés par `year=YYYY/month=MM/day=DD` | CSV | Oui (jamais modifiée par Spark) |
| `reference/` | 6 référentiels (`applications`, `teams`, `team_budgets`, `services`, `sla_contracts`, `deployments`) | CSV | Oui |
| `processed/` | Données nettoyées, enrichies et indicateurs calculés par Spark | Parquet | Non (réécriture idempotente) |
| `audit/` | Lignes rejetées, contrôles qualité et résumés d'exécution Spark/Hive | Parquet / CSV | Historisée |

## 2. Schémas explicites (`schemas.py` & `io.py`)

- **Pas d'`inferSchema`** : la lecture utilise des `StructType` explicites (`LOG_SCHEMA` + les 6 schémas de référentiels). Cela évite une double lecture des fichiers CSV, garantit la stabilité des types et permet de détecter proprement les valeurs mal typées (`null`).
- **I/O centralisées** : `read_csv` et `write_dataset` uniformisent la lecture CSV et l'écriture en format colonne (`parquet` par défaut, compatible `orc`) avec support de `partitionBy`.

## 3. Qualité des données et gestion des rejets (`quality.py`)

Plutôt que de supprimer silencieusement les lignes invalides, la fonction `split_valid_and_rejected` sépare les données en deux flux :
- **Flux valide** : dirigé vers `processed/`.
- **Flux rejeté** : dirigé vers `audit/spark/` avec une colonne explicite `rejection_reason` :
  - `missing_event_id` : identifiant d'événement absent ;
  - `duplicate_event_id` : doublon détecté sur `event_id` (seule la première occurrence est conservée) ;
  - `invalid_event_ts` : horodatage impossible à parser en `timestamp` ;
  - `missing_app_id`, `missing_status_code`, `missing_response_time_ms` : champs obligatoires manquants ;
  - `invalid_status_code` : code HTTP hors de la plage valide `[100, 599]` ;
  - `negative_response_time_ms` : temps de réponse négatif incohérent ;
  - `unknown_app_id` : `app_id` absent du référentiel `applications.csv`.
