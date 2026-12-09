"""Exporte deux petits jeux TSV depuis processed/ pour charger HBase via ImportTsv.

HBase ne duplique pas les 900 000 événements : on exporte uniquement
1) les épisodes d'incidents (processed/incidents)
2) le dernier statut de production connu par application (processed/daily_app_metrics)
"""
import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def parse_args():
    parser = argparse.ArgumentParser(description="Export TSV ciblé pour HBase ImportTsv")
    parser.add_argument("--base-path", required=True, help="Racine HDFS (/user/<user>/datalake)")
    return parser.parse_args()


def main():
    args = parse_args()
    base = args.base_path.rstrip("/")
    staging = f"{base}/audit/hbase_staging"

    spark = SparkSession.builder.appName("dora-export-hbase-tsv").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    # 1. Incidents -> RowKey = app_id#event_date#incident_id
    incidents = spark.read.parquet(f"{base}/processed/incidents")
    incidents_tsv = (
        incidents
        .withColumn("rowkey", F.concat_ws("#", "app_id", F.col("event_date").cast("string"), "incident_id"))
        .select(
            "rowkey",
            "incident_id",
            "app_id",
            F.coalesce("app_name", F.lit("")),
            F.coalesce("team_id", F.lit("")),
            F.coalesce("app_criticality", F.lit("")),
            F.col("start_ts").cast("string"),
            F.col("end_ts").cast("string"),
            F.col("duration_minutes").cast("string"),
            F.col("peak_error_rate").cast("string"),
            F.col("rto_exceeded").cast("string"),
            F.lit("OPEN").alias("status"),
            F.coalesce("incident_severity", F.lit("")),
            F.col("change_related").cast("string"),
            F.coalesce("evidence_path", F.lit("")),
            F.coalesce("last_deployment_id", F.lit("")),
            F.lit("auto-detected by spark pipeline").alias("last_update_reason"),
        )
    )
    (
        incidents_tsv
        .coalesce(1)
        .write.mode("overwrite")
        .option("sep", "\t")
        .option("header", False)
        .csv(f"{staging}/incidents_tsv")
    )

    # 2. Dernier statut connu par application en prod -> RowKey = app_id
    metrics = spark.read.parquet(f"{base}/processed/daily_app_metrics").filter(F.col("environment") == "prod")
    latest_by_app = Window.partitionBy("app_id").orderBy(F.col("event_date").desc())
    latest_status_tsv = (
        metrics
        .withColumn("_rn", F.row_number().over(latest_by_app))
        .filter(F.col("_rn") == 1)
        .select(
            F.col("app_id").alias("rowkey"),
            F.col("event_date").cast("string"),
            F.col("error_rate").cast("string"),
            F.col("sla_breach_rate").cast("string"),
            F.col("availability_pct").cast("string"),
            F.col("availability_target_met").cast("string"),
            F.col("p95_response_time_ms").cast("string"),
            F.coalesce("app_name", F.lit("")),
            F.coalesce("app_criticality", F.lit("")),
            F.coalesce("team_id", F.lit("")),
            F.col("sla_ms").cast("string"),
            F.col("availability_target").cast("string"),
        )
    )
    (
        latest_status_tsv
        .coalesce(1)
        .write.mode("overwrite")
        .option("sep", "\t")
        .option("header", False)
        .csv(f"{staging}/app_latest_status_tsv")
    )

    print(f"Exports TSV HBase écrits dans {staging}")
    spark.stop()


if __name__ == "__main__":
    main()
