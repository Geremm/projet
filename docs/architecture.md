# Architecture et choix techniques

## 1. Organisation du Data Lake HDFS

| Zone | Rôle | Format | Immuabilité |
| --- | --- | --- | --- |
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

## 4. Préparation des données (`transforms.py`)

Le job Spark suit les mêmes étapes que le projet exemple du TP 05 :

```text
logs bruts (CSV)
   │  1. enrich_logs        : ajoute des colonnes calculées
   │  2. join_referentials  : ajoute les infos des 6 référentiels
   │  3. contrôle qualité   : sépare les lignes valides et rejetées (quality.py)
   ├──> lignes rejetées  -> audit/spark/rejected_events
   └──> lignes valides   -> événements enrichis, incidents, indicateurs
```

**Étape 1, colonnes calculées.** On convertit `event_ts` en vraie date-heure (`event_timestamp`) et on en déduit `event_date`, qui sert à ranger les fichiers. On ajoute aussi des indicateurs simples : `is_error` (sévérité ERROR), `is_warning` (sévérité WARN) et `is_server_error` (code HTTP 5xx).

**Étape 2, jointures avec les référentiels.**

| Référentiel | Relié par | Ce qu'on récupère |
| --- | --- | --- |
| `applications` | `app_id` | nom et criticité de l'application |
| `teams` | `team_id` | nom et domaine de l'équipe |
| `services` | `app_id` + `service_name` | audience et criticité du service |
| `sla_contracts` | `app_id` | temps de réponse maximal (`sla_ms`), disponibilité cible, RTO |
| `deployments` | `deployment_id` | stratégie et date du déploiement |
| `team_budgets` | `team_id` | budget, utilisé seulement pour les indicateurs d'équipe (§5) |

- **Pourquoi des jointures « broadcast » ?** Les référentiels sont minuscules (quelques dizaines de lignes). Spark en envoie une copie à chaque machine, ce qui évite de redistribuer les 900 000 logs sur le réseau.
- **Pourquoi des jointures « left » ?** Si une application est inconnue, la ligne n'est pas perdue en silence : son nom reste vide et `quality.py` la rejette avec le motif `unknown_app_id`.

**Deux contrôles en plus.** Ils ne rejettent rien, ils comptent les anomalies dans l'audit :

- **Dépassement SLA recalculé** : un dépassement, c'est un temps de réponse supérieur au `sla_ms` du contrat. On le recalcule (`sla_breached`) puis on le compare au champ `is_sla_breach` fourni dans les logs. Sur ce jeu, il n'y a aucun écart.
- **Déploiement postérieur à l'événement** : **428 554 événements sur 900 000** font référence à un déploiement daté *après* eux, ce qui est impossible. Les rejeter supprimerait la moitié des données : on les garde, mais l'anomalie est signalée (`deployment_after_event`) et comptée.

## 5. Indicateurs (`metrics.py`)

Deux tables, calculées pour chaque jour :

| Table | Une ligne par… | Contenu |
| --- | --- | --- |
| `daily_app_metrics` | jour, application, environnement | nombre d'événements et d'erreurs, taux d'erreur, dépassements SLA, temps de réponse (moyen, p95, max), disponibilité observée comparée à la cible du contrat |
| `daily_team_metrics` | jour, équipe | les mêmes indicateurs pour toute l'équipe, plus le budget et un coût pour 1 000 événements |

- **Pourquoi séparer prod et préprod ?** La disponibilité promise dans le contrat concerne la prod. Une erreur en préprod n'a pas le même poids.
- **Qu'est-ce que le p95 ?** C'est le temps de réponse sous lequel passent 95 % des requêtes. Il est plus représentatif que la moyenne, qu'une poignée de requêtes très lentes suffit à fausser.
- **Disponibilité observée** = part des requêtes sans erreur 5xx (en %, comme la cible du contrat).
- **Budgets** : le référentiel ne contient que l'année 2026. On applique donc le budget 2026 aussi aux données de décembre 2025, plutôt que de laisser un coût vide.

## 6. Détection des incidents (contexte DORA)

Le règlement DORA demande de **détecter, classer et documenter** les incidents informatiques. Or une erreur isolée n'est pas un incident ; une dégradation qui dure en est un. On regroupe donc les erreurs en **épisodes**.

**La méthode, en 4 étapes :**

1. Pour chaque application en prod, on calcule le taux d'erreurs 5xx **heure par heure**.
2. Une heure est **dégradée** si ce taux atteint 25 %, soit environ 3 fois le taux normal de 8 %. Le seuil se règle avec `--incident-error-threshold`.
3. Plusieurs heures dégradées **à la suite** forment **un seul incident**, avec un début, une fin et une durée.
4. On compare la durée au **RTO** (le temps maximal de rétablissement prévu au contrat, ici 60 minutes), puis on classe l'incident :

| Gravité | Règle |
| --- | --- |
| `major` | RTO dépassé **et** application critique |
| `significant` | RTO dépassé **ou** application critique |
| `minor` | les autres cas |

On note aussi le **dernier déploiement** de l'application avant l'incident. Si ce déploiement date de moins de 24 h, l'incident est marqué `change_related` : il est peut-être dû à une mise en production.

**Pour la personne 3 (HBase)** : chaque incident a un identifiant fixe, `INC-<application>-<date et heure de début>`. Relancer le job redonne le même identifiant. Un champ `evidence_path` donne aussi le dossier HDFS qui contient les événements détaillés : HBase garde l'incident sans recopier toutes les preuves.

**Limites à connaître :**

- On travaille à l'heure près : un incident dure 60, 120… minutes. Avec un RTO de 60 minutes, un incident dépasse le RTO dès qu'il couvre 2 heures.
- Si un incident chevauche le début ou la fin de la période traitée, il est coupé en deux.
- Les données sont **artificielles** : environ 8 % d'erreurs partout, sans vraie panne. Les incidents détectés sont donc des variations dues au hasard. Exemple : `datalake-ingest` présente des épisodes de 2 h avec des chiffres strictement identiques sur plusieurs jours (2 décembre, 2 et 12 janvier, 2 février). C'est un défaut du générateur de données, pas une vraie panne. La méthode resterait valable sur des données réelles.

## 7. Stockage des résultats

**Où sont les résultats :**

| Dossier HDFS | Contenu | Rangé par |
| --- | --- | --- |
| `processed/enriched_events/` | les événements valides enrichis | date, puis application |
| `processed/incidents/` | les incidents | date de début |
| `processed/daily_app_metrics/` | indicateurs par application | date |
| `processed/daily_team_metrics/` | indicateurs par équipe | date |
| `audit/spark/rejected_events/` | les lignes rejetées et leur motif | date du fichier brut d'origine |
| `audit/spark/run_summary/` | une ligne par exécution du job | (pas de rangement) |

**Pourquoi Parquet ?**

- C'est un format **en colonnes** : une requête qui n'utilise que 3 colonnes ne lit que ces 3 colonnes.
- Il est **compressé**, et les types sont stockés dans le fichier : Hive n'a pas à relire et convertir du texte.
- ORC est possible (`--output-format orc`), mais le TP 06 signale que le Hive de l'image Docker lit mal l'ORC écrit par Spark.

**Pourquoi ranger par date (et par application) ?** Chaque valeur crée un sous-dossier, par exemple `event_date=2026-01-15/app_id=payment-api/`. Quand une requête Hive filtre sur un jour ou une application, elle ne lit que les dossiers concernés au lieu de tout parcourir.

- Les événements sont rangés par date **puis** par application, comme au TP 05. Cela donne 90 jours × 12 applications = 1 080 fichiers d'environ 100 Ko : c'est raisonnable ici. Sur plusieurs années, on ne garderait que la date.
- Les petites tables (indicateurs, incidents) sont rangées par date uniquement. Ajouter l'application créerait des fichiers d'une seule ligne.
- Les rejets sont rangés par la date du fichier brut d'origine. Elle est toujours connue, même quand la date d'une ligne est illisible.
- Côté Hive (personne 3), les partitions se déclarent en `STRING`, puis on lance `MSCK REPAIR TABLE`.

**Éviter les petits fichiers.** Sur HDFS, beaucoup de petits fichiers ralentissent tout : chaque fichier coûte de la mémoire au NameNode et une tâche Spark à la lecture.

- Avant chaque écriture, on regroupe les données par dossier de destination (`repartition`). Résultat : **un seul fichier par dossier**.
- On réduit aussi le nombre de partitions internes de Spark : 8 en Docker et 48 sur le cluster, au lieu de 200 par défaut, qui créerait surtout des tâches vides à ce volume.
- En fin d'exécution, le script affiche le nombre de fichiers produits (`hdfs dfs -count`).

## 8. Lancement et audit

**Lancer le job :**

```bash
./scripts/02_run_spark.sh docker                          # toutes les données
./scripts/02_run_spark.sh docker 2026-01-15 2026-01-15    # une seule journée
./scripts/02_run_spark.sh cluster 2026-02-01 2026-02-28   # un mois, sur le cluster
```

Le script prépare le code Python pour Spark (un zip passé à `--py-files`), puis lance le job sur YARN. Quand on donne des dates, Spark ne lit que les dossiers `raw/` de cette période.

**Relancer sans tout casser.** Si on relance le job sur une période, seuls les jours de cette période sont remplacés ; les autres restent intacts. Par exemple, si des logs du 15 janvier arrivent en retard, on relance uniquement le 15 janvier. La zone `raw/` n'est jamais modifiée.

**Le résumé d'exécution.** Chaque lancement, même raté, ajoute une ligne dans `audit/spark/run_summary`. Elle contient :

- **l'identifiant YARN** du lancement, pour retrouver ses logs (`yarn logs -applicationId …`) ;
- **le statut** (`SUCCESS` ou `FAILED`) et, en cas d'échec, l'erreur ;
- **les dates** : début, fin, durée et date de traitement, à ne pas confondre avec la date des événements traités ;
- **les paramètres** utilisés : période, format, seuil d'incident ;
- **le bilan qualité** : lignes lues, valides, rejetées, et nombre de rejets par motif ;
- **les anomalies** du §4 et le nombre d'incidents ;
- **la liste des dossiers écrits**, avec leur nombre de lignes.

Chaque ligne traitée ou rejetée garde aussi le nom de son fichier brut d'origine (`source_file`). On peut donc remonter de n'importe quel résultat jusqu'à la donnée source.

**Valeurs attendues** sur les données Docker complètes. Elles ont été calculées à part, directement sur les CSV, pour vérifier que le job donne le bon résultat :

| Compteur | Valeur attendue |
| --- | --- |
| Lignes lues / valides | 900 000 / 900 000 |
| Lignes rejetées | 0 (les données fournies sont propres) |
| Écarts sur le dépassement SLA | 0   |
| Événements antérieurs à leur déploiement | 428 554 |
| Incidents | 155 : 114 `minor`, 41 `significant`, 0 `major` |
| … dont RTO dépassé / liés à un déploiement | 4 / 14 |
| Lignes des indicateurs application / équipe | 2 160 / 540 |
| Fichiers d'événements enrichis | 1 080 |

## 9. Exposition SQL Hive (`hive/`)

La couche Hive expose l'ensemble du Data Lake en SQL **uniquement via des tables externes (`CREATE EXTERNAL TABLE`)** dans une base dédiée (`dora_<user>`, jamais dans `default`). Supprimer une table Hive ne supprime donc jamais les fichiers HDFS sous-jacents.

| Zone | Tables Hive créées | Format | Partitionnement |
| --- | --- | --- | --- |
| `raw/` | `raw_application_logs` | CSV (`TEXTFILE`, `skip.header.line.count=1`) | `year`, `month`, `day` |
| `reference/` | `ref_applications`, `ref_teams`, `ref_team_budgets`, `ref_services`, `ref_sla_contracts`, `ref_deployments` | CSV (`TEXTFILE`, `skip.header.line.count=1`) | Aucun |
| `processed/` | `processed_enriched_events` | Parquet | `event_date`, `app_id` |
| `processed/` | `processed_incidents`, `processed_daily_app_metrics`, `processed_daily_team_metrics` | Parquet | `event_date` |
| `audit/spark/` | `audit_rejected_events`, `audit_run_summary` | Parquet | `source_date` (rejets) / aucun (summary) |

- **Correspondance HDFS ↔ Metastore** : `MSCK REPAIR TABLE` enregistre automatiquement dans le metastore toutes les partitions écrites par Spark, vérifiées ensuite avec `SHOW PARTITIONS`.
- **Requêtes analytiques (`hive/02_analytics.hql`)** : couvrent le volume d'événements par jour, le top des applications en erreur en production, les dépassements SLA et la disponibilité observée vs cible, les indicateurs et budgets par équipe, ainsi que le bilan des incidents DORA et du `audit_run_summary`.
- **Partition pruning (`EXPLAIN`)** : la comparaison `EXPLAIN` entre une requête filtrée sur `year='2026' AND month='01' AND day='15'` et la même requête sans filtre montre que le filtre de partition est poussé directement au niveau du `TableScan`, évitant de scanner tout l'historique.

## 10. Indexation rapide HBase (`hbase/`)

Conformément aux bonnes pratiques Big Data, **HBase ne duplique pas les 900 000 événements bruts** (qui restent dans HDFS et sont analysés par Spark/Hive). Il sert uniquement de **couche d'accès rapide par clé (< 10 ms)** pour deux cas d'usage opérationnels DORA :

| Table HBase | Cas d'accès | RowKey | Familles de colonnes | Pré-découpage (`SPLITS`) |
| --- | --- | --- | --- | --- |
| `dora_<user>:incidents` | Rechercher un incident ou scanner les incidents d'une application sur une période | `app_id#event_date#incident_id` | `identity` (1v), `metrics` (1v), `state` (5v), `links` (1v), `audit` (5v) | 5 régions (`billing-worker#`, `fraud-detector#`, `notification-api#`, `risk-engine#`) |
| `dora_<user>:app_latest_status` | Consulter instantanément le dernier état de prod d'une application | `app_id` | `status` (5v), `contract` (1v) | 1 région (12 lignes) |

- **Liens vers HDFS** : chaque incident dans HBase stocke `links:evidence_path` qui pointe directement vers le dossier Parquet correspondant dans `processed/enriched_events/event_date=.../app_id=...` (pas de duplication de preuves).
- **Versionnement** : `VERSIONS => 5` sur `state` et `audit` permet de suivre automatiquement le cycle de vie d'un incident (`OPEN` → `INVESTIGATING` → `RESOLVED`), et sur `app_latest_status:status` de garder l'historique des 5 derniers états connus.
- **Chargement automatisé** : `spark/jobs/export_hbase_tsv.py` extrait uniquement les incidents et les derniers statuts depuis Parquet vers un staging TSV léger, puis `scripts/04_run_hbase.sh` les charge dans HBase via **`ImportTsv`** (job MapReduce distribué sur YARN).
- **Limites du modèle HBase** :
  - Rechercher un incident par `incident_id` seul (sans connaître `app_id`) ou filtrer par `incident_severity` impose un scan complet ou la création d'une table d'index secondaire.
  - HBase n'est pas adapté aux agrégations analytiques multi-mois (rôle de Hive/Spark).
  - En Docker local (un seul RegionServer), les 5 régions pré-splittées cohabitent sur la même machine ; sur le cluster multi-nœuds, elles se répartissent sur plusieurs RegionServers.
