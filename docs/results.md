# Résultats d'exécution et analyse — Projet DORA

Ce document rassemble les résultats réels obtenus lors de l'exécution complète du pipeline (`scripts/run_all.sh`) sur Docker (`tp-hadoop`) et sur le cluster Hadoop/YARN (`m2-hadoop-gateway`), ainsi que leur analyse métier et technique.

---

## 1. Résumé d'exécution du pipeline Spark

Exécution de référence sur l'ensemble de l'historique (90 jours, du `2025-12-01` au `2026-02-28`) :

| Indicateur | Docker YARN (1 nœud) | Cluster YARN (`queue=students`) |
|---|---|---|
| `application_id` | `application_1796845063984_0001` | `application_1796666278043_0046` |
| Profil ressources | `--deploy-mode client`, `shuffle.partitions=8` | `--deploy-mode cluster`, `2` executors × `2` cores × `2g`, `shuffle.partitions=48` |
| Statut | `SUCCESS` | `SUCCESS` |
| Durée totale | `679,8 s` (~11 min 20 s) | **`151,7 s`** (~2 min 32 s — **×4,5 plus rapide**) |
| Lignes lues (`raw`) | `900 000` | `900 000` |
| Lignes valides | `900 000` (100 %) | `900 000` (100 %) |
| Lignes rejetées (`audit`) | `0` | `0` |
| Incohérences flag SLA (`sla_flag_mismatches`) | `0` | `0` |
| Anomalies `deployed_at > event_timestamp` | `428 554` (47,6 %) | `428 554` (47,6 %) |
| Incidents DORA détectés | `155` (`114` minor, `41` significant, `0` major) | `155` (`114` minor, `41` significant, `0` major) |

---

## 2. Volumétrie HDFS et contrôle du nombre de fichiers

Vérification par `hdfs dfs -count` après le job Spark :

| Sortie HDFS | Dossiers | Fichiers | Taille totale | Lignes | Commentaire |
|---|---:|---:|---:|---:|---|
| `processed/enriched_events` | 1 171 | 1 080 | 91,63 Mo | 900 000 | 1 fichier Parquet par partition `(event_date, app_id)` (90 × 12) |
| `processed/daily_app_metrics` | 91 | 90 | 726 Ko | 2 160 | 1 fichier Parquet par jour (`coalesce(1)`) |
| `processed/daily_team_metrics` | 91 | 90 | 475 Ko | 540 | 1 fichier Parquet par jour (`coalesce(1)`) |
| `processed/incidents` | 75 | 74 | 457 Ko | 155 | 1 fichier Parquet par jour avec incident |
| `audit/spark/run_summary` | 1 | 2 | 8 Ko | 1 | Historique d'audit en mode `append` |
| `audit/spark/rejected_events` | 1 | 0 | 0 o | 0 | Aucun rejet sur ce jeu de données |

**Gain du format Parquet :**
- Données brutes CSV (`raw/application_logs`) : **~376,80 Mo** (estimé par Hive `EXPLAIN`).
- Données enrichies Parquet (`processed/enriched_events`, pourtant avec **+18 colonnes** issues des 6 référentiels) : **91,63 Mo**.
- Soit une réduction de volume d'un facteur **~4,1×** tout en permettant le *column pruning* et le *predicate pushdown*.

---

## 3. Résultats analytiques Hive (`dora_hadoop` / `dora_ruis_geremy`)

Les **13 tables externes** (`raw_application_logs`, 6 `ref_*`, 4 `processed_*`, 2 `audit_*`) ont été créées et les **90 partitions** (`2025-12-01` → `2026-02-28`) découvertes via `MSCK REPAIR TABLE`.

### 3.1 Volume journalier (extrait des derniers jours)

Le volume est parfaitement stable à **10 000 événements/jour** sur les 90 jours, avec entre **747 et 842 erreurs/jour** (~7,5 % à 8,4 %).

### 3.2 Applications les plus en erreur (production)

| `app_id` | Application | Criticité | Événements | Erreurs | Taux d'erreur (%) |
|---|---|---|---:|---:|---:|
| `ticketing-api` | Ticketing API | `medium` | 56 270 | 4 724 | **8,40 %** |
| `payment-api` | Payment API | `critical` | 55 985 | 4 636 | **8,28 %** |
| `datalake-ingest` | Datalake Ingest | `high` | 56 169 | 4 537 | **8,08 %** |
| `billing-worker` | Billing Worker | `high` | 55 890 | 4 515 | **8,08 %** |
| `risk-engine` | Risk Engine | `critical` | 56 561 | 4 537 | **8,02 %** |
| `fraud-detector` | Fraud Detector | `high` | 56 744 | 4 539 | **8,00 %** |
| `auth-service` | Auth Service | `critical` | 56 012 | 4 440 | **7,93 %** |
| `notification-api` | Notification API | `medium` | 56 289 | 4 459 | **7,92 %** |
| `crm-sync` | CRM Sync | `low` | 56 393 | 4 394 | **7,79 %** |
| `metrics-api` | Metrics API | `medium` | 56 109 | 4 350 | **7,75 %** |
| `identity-portal` | Identity Portal | `medium` | 56 314 | 4 323 | **7,68 %** |
| `mobile-backend` | Mobile Backend | `high` | 56 365 | 4 259 | **7,56 %** |

### 3.3 Dépassements SLA et disponibilité observée vs cible (production)

| `app_id` | Dépassements SLA | Taux SLA breach (%) | Disponibilité observée (%) | Cible contractuelle (%) | Écart |
|---|---:|---:|---:|---:|---:|
| `mobile-backend` | 17 001 | 30,16 % | 92,44 % | 99,0 % | -6,56 pts |
| `datalake-ingest` | 16 928 | 30,14 % | 91,92 % | 99,0 % | -7,08 pts |
| `ticketing-api` | 16 901 | 30,04 % | 91,60 % | 99,0 % | -7,40 pts |
| `risk-engine` | 16 969 | 30,00 % | 91,97 % | 99,5 % | -7,53 pts |
| `crm-sync` | 16 858 | 29,89 % | 92,22 % | 99,0 % | -6,78 pts |
| `metrics-api` | 16 719 | 29,80 % | 92,24 % | 99,0 % | -6,76 pts |
| `auth-service` | 16 602 | 29,64 % | 92,07 % | 99,5 % | -7,43 pts |
| `billing-worker` | 16 555 | 29,62 % | 91,92 % | 99,0 % | -7,08 pts |
| `payment-api` | 16 549 | 29,56 % | 91,72 % | 99,5 % | -7,78 pts |
| `fraud-detector` | 16 738 | 29,50 % | 92,00 % | 99,0 % | -7,00 pts |
| `identity-portal` | 16 518 | 29,33 % | 92,32 % | 99,0 % | -6,68 pts |
| `notification-api` | 16 403 | 29,14 % | 92,09 % | 99,0 % | -6,91 pts |

### 3.4 Indicateurs par équipe et budget de run

| `team_id` | Équipe | Domaine | Événements | Erreurs | SLA breaches | Budget run annuel (€) | Coût moyen / 1k events (€) |
|---|---|---|---:|---:|---:|---:|---:|
| `team_payments` | Payments | finance | 148 797 | 12 205 | 44 146 | 420 000 | 696,30 |
| `team_risk` | Risk | risk | 150 929 | 12 098 | 44 991 | 520 000 | 850,00 |
| `team_support` | Support | operations | 150 559 | 12 096 | 44 773 | 180 000 | 294,93 |
| `team_data` | Data Platform | platform | 149 953 | 11 861 | 44 777 | 610 000 | 1 003,54 |
| `team_mobile` | Mobile | digital | 150 401 | 11 772 | 44 469 | 300 000 | 492,16 |
| `team_identity` | Identity | security | 149 361 | 11 587 | 43 993 | 360 000 | 594,62 |

### 3.5 Bilan des incidents DORA

| Sévérité | Nombre d'incidents | RTO dépassé | Liés à un déploiement (`< 24h`) |
|---|---:|---:|---:|
| `minor` | 114 | 0 | 10 |
| `significant` | 41 | 4 | 4 |
| `major` | 0 | 0 | 0 |
| **Total** | **155** | **4** | **14** |

### 3.6 Preuve du *Partition Pruning* (`EXPLAIN` Hive)

Comparaison des statistiques du `TableScan` sur `raw_application_logs` :

| Requête | Filtre de partition | Lignes estimées scannées | Volume estimé scanné | Ratio |
|---|---|---:|---:|---:|
| **Requête A** (filtrée) | `year='2026' AND month='01' AND day='15'` | `12 114` | `4,19 Mo` (`4 188 944 o`) | **1×** |
| **Requête B** (globale) | *Aucun* | `1 089 781` | `376,80 Mo` (`376 798 880 o`) | **90×** |

Le partitionnement `(year, month, day)` divise bien par **90** le volume lu par Hive lorsqu'une requête cible une journée précise.

---

## 4. Couche opérationnelle HBase (`dora_projet_ruis_geremy` sur cluster)

### 4.1 Chargement distribué (`ImportTsv` sur YARN)

| Table HBase | Job YARN `ImportTsv` | Lignes chargées | `Bad Lines` | Durée |
|---|---|---:|---:|---:|
| `dora_projet_ruis_geremy:incidents` | `application_1796666278043_0063` | `155` | `0` | ~20 s |
| `dora_projet_ruis_geremy:app_latest_status` | `application_1796666278043_0064` | `12` | `0` | ~16 s |

*(Export TSV ciblé produit par [export_hbase_tsv.py](../spark/jobs/export_hbase_tsv.py) : uniquement les 155 incidents et 12 statuts d'applications, jamais les 900 000 logs bruts.)*

### 4.2 Répartition des 5 régions (`list_regions`)

Le pré-découpage (`SPLITS => ['billing-worker#', 'fraud-detector#', 'notification-api#', 'risk-engine#']`) a équilibré la table `incidents` sur **les 5 RegionServers distincts** du cluster :

| RegionServer | `START_KEY` | `END_KEY` | Requêtes (`REQ`) |
|---|---|---|---:|
| `10.42.0.25:16020` | *(début)* | `billing-worker#` | 5 |
| `10.42.0.24:16020` | `billing-worker#` | `fraud-detector#` | 43 |
| `10.42.0.23:16020` | `fraud-detector#` | `notification-api#` | 94 |
| `10.42.0.21:16020` | `notification-api#` | `risk-engine#` | 25 |
| `10.42.0.22:16020` | `risk-engine#` | *(fin)* | 35 |

### 4.3 Temps de réponse et fonctionnalités validées ([02_demo_queries.hbase](../hbase/02_demo_queries.hbase))

| Opération | Résultat observé | Latence |
|---|---|---:|
| `count 'incidents'` / `count 'app_latest_status'` | `155` lignes / `12` lignes | `0,88 s` / `0,024 s` |
| `get` direct (`payment-api`) | `availability_pct=92.02` vs `target=99.5`, `p95=738 ms` vs `sla_ms=250` | **`0,094 s`** |
| `get` ciblé sur famille `status` (`datalake-ingest`) | `availability_pct=91.47`, `p95=1684 ms`, `error_rate=0.0853` | **`0,034 s`** |
| `scan` borné (`datalake-ingest#2026-01-` → `2026-02-`) | `8` incidents + liens `links:evidence_path` vers HDFS Parquet | **`0,082 s`** |
| `PrefixFilter('payment-api#')` (`LIMIT => 5`) | `5` incidents `significant` avec `evidence_path` et `last_deployment_id` | **`0,210 s`** |
| Versionnement `VERSIONS => 5` (`INC-DEMO-0001`) | 3 versions conservées nativement : `RESOLVED` → `INVESTIGATING` → `OPEN` | **`0,012 s`** |

---

## 5. Analyse critique et pistes d'amélioration

1. **Conformité DORA — Constat métier** :
   - Aucune des 12 applications n'atteint sa cible de disponibilité en production (91,6–92,4 % observés vs 99,0–99,5 % contractuels), et le taux de dépassement SLA avoisine 30 %.
   - Les 3 applications `critical` (`payment-api`, `risk-engine`, `auth-service`) affichent respectivement 8,28 %, 8,02 % et 7,93 % d'erreurs : elles doivent être traitées en priorité.
   - `4` incidents `significant` ont dépassé leur RTO contractuel et `14` incidents (9 %) sont survenus dans les 24h suivant un déploiement (`change_related = true`).
2. **Qualité des données source** :
   - 0 rejet technique sur les 900 000 lignes (schéma propre), mais **428 554 événements** portent un `deployment_id` dont `deployed_at > event_timestamp`. Ce signal est conservé en colonne booléenne (`deployment_after_event`) et exclu de la corrélation `change_related` pour éviter les faux positifs.
3. **Limites et évolutions possibles** :
   - **Moteur Hive** : sur le cluster et Docker, Hive tourne en mode `mr` (MapReduce, déprécié), ce qui explique les ~45 s par requête SQL. Passer à **Tez** ou interroger les tables Parquet via **Spark SQL / Trino** réduirait la latence à quelques secondes.
   - **Ingestion incrémentale** : le pipeline supporte déjà `--start-date` et `--end-date` avec `partitionOverwriteMode=dynamic` pour ne retraiter que la journée J-1 en production sans réécrire les 90 jours.
   - **Orchestration** : en production, `scripts/run_all.sh` serait remplacé par un DAG **Apache Airflow** gérant les reprises sur erreur, les alertes et le SLA de traitement.
