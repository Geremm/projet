"""Job Spark DORA : lecture -> enrichissement -> qualité -> incidents -> indicateurs -> audit.

Entrées  : <base>/raw/application_logs (CSV, year=/month=/day=) et <base>/reference/*
Sorties  : <base>/processed/{enriched_events, incidents, daily_app_metrics, daily_team_metrics}
           <base>/audit/spark/{rejected_events, run_summary}

La zone raw n'est jamais modifiée. Relancer le job sur une période ne réécrit
que les partitions de cette période (overwrite dynamique).

Exemple (traitement d'une journée) :
    spark-submit --py-files dora_pipeline.zip spark/jobs/dora_job.py \
        --base-path /user/$USER/datalake --start-date 2026-01-15 --end-date 2026-01-15
"""
import argparse
import json
import sys
from datetime import date
from pathlib import Path

# Permet aussi de lancer le job sans --py-files : on ajoute spark/src au chemin Python.
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from pyspark.sql import DataFrame, SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from dora_pipeline import schemas  # noqa: E402
from dora_pipeline.audit import RunAudit  # noqa: E402
from dora_pipeline.io import read_csv, write_dataset  # noqa: E402
from dora_pipeline.metrics import build_daily_app_metrics, build_daily_team_metrics  # noqa: E402
from dora_pipeline.quality import split_valid_and_rejected  # noqa: E402
from dora_pipeline.transforms import build_incidents, enrich_logs, join_referentials  # noqa: E402

REFERENCES = {
    "applications": schemas.APPLICATIONS_SCHEMA,
    "teams": schemas.TEAMS_SCHEMA,
    "team_budgets": schemas.TEAM_BUDGETS_SCHEMA,
    "services": schemas.SERVICES_SCHEMA,
    "sla_contracts": schemas.SLA_CONTRACTS_SCHEMA,
    "deployments": schemas.DEPLOYMENTS_SCHEMA,
}


def parse_args():
    parser = argparse.ArgumentParser(description="Pipeline Spark DORA")
    parser.add_argument("--base-path", required=True, help="Racine du Data Lake, ex. /user/hadoop/datalake")
    parser.add_argument("--start-date", type=date.fromisoformat, default=None,
                        help="Premier jour traité (YYYY-MM-DD), par défaut tout l'historique")
    parser.add_argument("--end-date", type=date.fromisoformat, default=None,
                        help="Dernier jour traité (inclus)")
    parser.add_argument("--output-format", choices=["parquet", "orc"], default="parquet")
    parser.add_argument("--incident-error-threshold", type=float, default=0.25,
                        help="Taux d'erreurs 5xx horaire à partir duquel une heure est dégradée")
    return parser.parse_args()


def read_logs(spark: SparkSession, base: str, start: date, end: date) -> DataFrame:
    """Lit les logs bruts en n'ouvrant que les dossiers de la période demandée."""
    logs = read_csv(spark, f"{base}/raw/application_logs", schemas.LOG_SCHEMA)

    # Spark ajoute les colonnes year/month/day à partir des noms de dossiers.
    # Filtrer uniquement sur ces colonnes déclenche le partition pruning :
    # les fichiers hors période ne sont pas lus.
    year, month, day = (F.col(c).cast("int") for c in ("year", "month", "day"))
    day_key = year * 10000 + month * 100 + day
    if start:
        logs = logs.filter(day_key >= int(start.strftime("%Y%m%d")))
    if end:
        logs = logs.filter(day_key <= int(end.strftime("%Y%m%d")))

    # Traçabilité (comme source_team au TP 05) : fichier brut et jour d'origine de chaque ligne.
    return (
        logs
        .withColumn("source_file", F.input_file_name())
        .withColumn("source_date", F.format_string("%04d-%02d-%02d", year, month, day))
        .drop("year", "month", "day")
    )


def save(df: DataFrame, path: str, partition_cols: list, fmt: str, audit: RunAudit, name: str) -> int:
    """Écrit une sortie partitionnée, avec 1 fichier par partition, et la déclare dans l'audit.

    Sans repartition, chaque tâche Spark écrit un fichier dans chaque partition
    qu'elle touche (nb tâches x nb partitions petits fichiers). repartition sur
    les colonnes de partition regroupe une partition entière dans une seule tâche.
    """
    rows = df.count()
    write_dataset(df.repartition(*partition_cols), path, fmt, partition_cols)
    audit.add_output(name, path, rows)
    return rows


def run(spark: SparkSession, args, audit: RunAudit) -> None:
    base = args.base_path.rstrip("/")
    fmt = args.output_format
    processed = f"{base}/processed"

    # 1. Lecture avec schémas explicites
    refs = {name: read_csv(spark, f"{base}/reference/{name}", schema) for name, schema in REFERENCES.items()}
    logs = read_logs(spark, base, args.start_date, args.end_date)

    # 2. Enrichissement + jointures, puis séparation valides / rejetés (règles de quality.py)
    joined = join_referentials(enrich_logs(logs), refs)
    valid, rejected = split_valid_and_rejected(joined)

    # 3. Rejets -> audit (cache : comptés par motif puis écrits, calculés une seule fois)
    rejected = rejected.cache()
    rejected_count = audit.count_rejections(rejected)
    rejected_path = f"{base}/audit/spark/rejected_events"
    write_dataset(rejected.repartition("source_date"), rejected_path, fmt, ["source_date"])
    audit.add_output("rejected_events", rejected_path, rejected_count)

    # 4. Événements valides enrichis. Mis en cache car ils alimentent toutes les
    # sorties suivantes : le CSV n'est lu et joint qu'une seule fois.
    events = valid.drop("event_ts", "source_date").cache()
    valid_count = events.count()
    audit.set("rows_valid", valid_count)
    audit.set("rows_rejected", rejected_count)
    audit.set("rows_read", valid_count + rejected_count)
    audit.set("sla_flag_mismatches",
              events.filter(~F.col("is_sla_breach").eqNullSafe(F.col("sla_breached"))).count())
    audit.set("events_before_deployment", events.filter(F.col("deployment_after_event")).count())

    # Partitionnement date + application (comme au TP 05) : les requêtes Hive
    # filtrent par jour et souvent par application.
    events_path = f"{processed}/enriched_events"
    save(events, events_path, ["event_date", "app_id"], fmt, audit, "enriched_events")

    # 5. Incidents (épisodes) -- petite table, mise en cache car comptée puis écrite
    incidents = build_incidents(events, refs["deployments"], args.incident_error_threshold, events_path).cache()
    audit.set("incident_count", save(incidents, f"{processed}/incidents", ["event_date"], fmt, audit, "incidents"))
    audit.set("major_incident_count", incidents.filter(F.col("incident_severity") == "major").count())

    # 6. Indicateurs quotidiens. Petites tables : partition par date seulement
    # (partitionner aussi par app_id donnerait des fichiers d'une seule ligne).
    save(build_daily_app_metrics(events), f"{processed}/daily_app_metrics", ["event_date"], fmt, audit,
         "daily_app_metrics")
    save(build_daily_team_metrics(events, refs["team_budgets"]), f"{processed}/daily_team_metrics",
         ["event_date"], fmt, audit, "daily_team_metrics")

    for df in (incidents, events, rejected):
        df.unpersist()


def main():
    args = parse_args()
    spark = (
        SparkSession.builder
        .appName("dora-pipeline")
        # Overwrite dynamique : seules les partitions présentes dans les données
        # écrites sont remplacées. Retraiter un jour (logs arrivés en retard par
        # ex.) ne supprime pas les autres jours déjà produits.
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    audit = RunAudit(spark, vars(args))
    summary_path = f"{args.base_path.rstrip('/')}/audit/spark/run_summary"
    try:
        run(spark, args, audit)
        audit.write(summary_path, "SUCCESS")
    except Exception as exc:
        # Un run en échec laisse aussi une trace dans l'audit.
        audit.write(summary_path, "FAILED", f"{type(exc).__name__}: {exc}"[:1000])
        raise
    finally:
        print("=== Résumé d'exécution ===")
        print(json.dumps(audit.info, indent=2, ensure_ascii=False, default=str))
        spark.stop()


if __name__ == "__main__":
    main()
