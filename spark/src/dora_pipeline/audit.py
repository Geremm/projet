"""Résumé d'exécution du job Spark (une ligne par run dans audit/spark/run_summary).

Répond aux questions de l'exercice 14 du TP 05 : quelles métadonnées garder
pour chaque exécution, comment distinguer date d'événement et date de
traitement, comment prouver qu'un indicateur est reproductible.
"""
import json
from datetime import datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

# Schéma fixe : même un run en échec écrit les mêmes colonnes (valeurs nulles),
# ce qui permet de poser une table Hive externe stable sur ce dossier.
RUN_SUMMARY_SCHEMA = StructType([
    StructField("application_id", StringType()),      # id YARN/Spark -> yarn logs, History Server
    StructField("status", StringType()),              # SUCCESS / FAILED
    StructField("error_message", StringType()),
    StructField("run_date", StringType()),            # date de traitement (≠ date d'événement)
    StructField("started_at", StringType()),
    StructField("ended_at", StringType()),
    StructField("duration_s", DoubleType()),
    StructField("parameters", StringType()),          # JSON : période traitée, format, seuil
    StructField("rows_read", LongType()),
    StructField("rows_valid", LongType()),
    StructField("rows_rejected", LongType()),
    StructField("rejected_by_reason", StringType()),  # JSON {motif: nombre}
    StructField("sla_flag_mismatches", LongType()),   # is_sla_breach fourni != recalculé
    StructField("events_before_deployment", LongType()),  # incohérence logs / déploiements
    StructField("incident_count", LongType()),
    StructField("major_incident_count", LongType()),
    StructField("outputs", StringType()),             # JSON {sortie: {path, rows}}
])


class RunAudit:
    """Collecte les compteurs au fil du job, puis les écrit en une ligne."""

    def __init__(self, spark: SparkSession, params: dict):
        self.spark = spark
        self.started_at = datetime.now()
        self.outputs = {}
        self.info = {
            "application_id": spark.sparkContext.applicationId,
            "parameters": json.dumps(params, sort_keys=True, default=str),
        }

    def set(self, key: str, value) -> None:
        """Enregistre un compteur (la clé doit être une colonne du schéma)."""
        self.info[key] = value

    def count_rejections(self, rejected: DataFrame) -> int:
        """Compte les rejets par motif, les mémorise et renvoie le total."""
        by_reason = {
            row["rejection_reason"]: row["count"]
            for row in rejected.groupBy("rejection_reason").count().collect()
        }
        self.info["rejected_by_reason"] = json.dumps(by_reason, sort_keys=True)
        return sum(by_reason.values())

    def add_output(self, name: str, path: str, rows: int) -> None:
        """Mémorise une sortie produite : chemin HDFS et nombre de lignes."""
        self.outputs[name] = {"path": path, "rows": rows}

    def write(self, path: str, status: str, error_message: str = None) -> None:
        """Finalise le résumé et l'ajoute (append) au dossier d'audit."""
        ended_at = datetime.now()
        self.info.update({
            "status": status,
            "error_message": error_message,
            "run_date": self.started_at.date().isoformat(),
            "started_at": self.started_at.isoformat(timespec="seconds"),
            "ended_at": ended_at.isoformat(timespec="seconds"),
            "duration_s": round((ended_at - self.started_at).total_seconds(), 1),
            "outputs": json.dumps(self.outputs, sort_keys=True),
        })
        # Une colonne non renseignée (ex. run en échec avant les comptages) vaut null.
        row = tuple(self.info.get(field.name) for field in RUN_SUMMARY_SCHEMA.fields)
        (
            self.spark.createDataFrame([row], schema=RUN_SUMMARY_SCHEMA)
            .coalesce(1)  # un seul petit fichier par exécution
            .write.mode("append")
            .parquet(path)
        )
