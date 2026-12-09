"""Enrichissement des logs, jointures avec les référentiels et détection des incidents.

Ordre d'appel dans le job (même logique que le projet exemple du TP 05) :
    enrich_logs -> join_referentials -> quality.split_valid_and_rejected -> build_incidents
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Format des horodatages dans les CSV : 2026-02-10T04:58:52
TS_FORMAT = "yyyy-MM-dd'T'HH:mm:ss"


def enrich_logs(logs: DataFrame) -> DataFrame:
    """Colonnes dérivées calculables sans référentiel."""
    return (
        logs
        # null si l'horodatage est illisible -> rejet 'invalid_event_ts' dans quality.py
        .withColumn("event_timestamp", F.to_timestamp("event_ts", TS_FORMAT))
        # La date de partition est recalculée depuis le timestamp plutôt que lue
        # dans la colonne texte event_date du CSV.
        .withColumn("event_date", F.to_date("event_timestamp"))
        .withColumn("is_error", F.col("severity") == "ERROR")
        .withColumn("is_warning", F.col("severity") == "WARN")
        # Une réponse 5xx = service indisponible pour l'appelant (sert au calcul de disponibilité)
        .withColumn("is_server_error", F.col("status_code") >= 500)
    )


def join_referentials(logs: DataFrame, refs: dict) -> DataFrame:
    """Jointures avec les 6 référentiels.

    Les référentiels font quelques dizaines de lignes : on les diffuse
    (broadcast) à chaque executor pour éviter de redistribuer les logs.
    Les jointures sont 'left' : un app_id inconnu donne app_name = null, ce que
    quality.py transforme en rejet 'unknown_app_id' au lieu de perdre la ligne.
    """
    applications = refs["applications"].select(
        "app_id", "app_name", F.col("criticality").alias("app_criticality"), "tier",
    )
    teams = refs["teams"].select("team_id", "team_name", F.col("domain").alias("team_domain"))
    services = refs["services"].select(
        "app_id", "service_name", "audience", F.col("criticality").alias("service_criticality"),
    )
    sla = refs["sla_contracts"].select("app_id", "sla_ms", "availability_target", "rto_minutes")
    deployments = refs["deployments"].select(
        "deployment_id",
        F.col("strategy").alias("deployment_strategy"),
        F.to_timestamp("deployed_at", TS_FORMAT).alias("deployed_at"),
    )

    return (
        logs
        .join(F.broadcast(applications), on="app_id", how="left")
        .join(F.broadcast(teams), on="team_id", how="left")
        .join(F.broadcast(services), on=["app_id", "service_name"], how="left")
        .join(F.broadcast(sla), on="app_id", how="left")
        .join(F.broadcast(deployments), on="deployment_id", how="left")
        # Dépassement SLA recalculé depuis le contrat, qui fait foi. Le flag
        # is_sla_breach fourni est gardé : l'audit compte les écarts entre les deux.
        .withColumn("sla_breached", F.col("response_time_ms") > F.col("sla_ms"))
        # Contrôle de cohérence : un événement ne devrait pas tourner sur une
        # version déployée après lui. On signale sans rejeter (voir doc §4).
        .withColumn("deployment_after_event", F.col("deployed_at") > F.col("event_timestamp"))
    )


def build_incidents(events: DataFrame, deployments: DataFrame, error_threshold: float,
                    evidence_root: str) -> DataFrame:
    """Regroupe les erreurs de production en épisodes d'incident.

    1. On calcule le taux d'erreurs serveur (5xx) par application et par heure.
    2. Une heure est "dégradée" si ce taux dépasse `error_threshold`.
    3. Les heures dégradées consécutives d'une même application forment un
       seul incident, qui a donc un début, une fin et une durée.
    4. La durée est comparée au RTO du contrat et l'incident est classé.
    5. On rattache le dernier déploiement de l'application avant l'incident.
    """
    # 1-2. Heures dégradées (prod uniquement : la préprod n'impacte pas les clients)
    degraded_hours = (
        events
        .filter(F.col("environment") == "prod")
        .withColumn("hour_ts", F.date_trunc("hour", "event_timestamp"))
        .groupBy("app_id", "app_name", "app_criticality", "team_id", "rto_minutes", "hour_ts")
        .agg(
            F.count("*").alias("event_count"),
            F.sum(F.col("is_server_error").cast("int")).alias("error_count"),
        )
        .withColumn("error_rate", F.col("error_count") / F.col("event_count"))
        .filter(F.col("error_rate") >= error_threshold)
    )

    # 3. Numérotation des épisodes : une heure démarre un nouvel épisode si
    # l'heure dégradée précédente de la même application n'est pas l'heure juste avant.
    by_app = Window.partitionBy("app_id").orderBy("hour_ts")
    gap_s = F.unix_timestamp("hour_ts") - F.unix_timestamp(F.lag("hour_ts").over(by_app))
    episodes = (
        degraded_hours
        .withColumn("is_new_episode", F.when(gap_s == 3600, 0).otherwise(1))  # null (1re heure) -> 1
        .withColumn("episode_num", F.sum("is_new_episode").over(by_app))
        .groupBy("app_id", "app_name", "app_criticality", "team_id", "rto_minutes", "episode_num")
        .agg(
            F.min("hour_ts").alias("start_ts"),
            (F.max("hour_ts") + F.expr("INTERVAL 1 HOUR")).alias("end_ts"),
            F.count("*").alias("degraded_hours"),
            F.sum("event_count").alias("event_count"),
            F.sum("error_count").alias("error_count"),
            F.round(F.max("error_rate"), 3).alias("peak_error_rate"),
        )
    )

    # 4. Durée, RTO et classification (inspirée des critères DORA : durée et
    # criticité du service touché).
    is_critical = F.col("app_criticality") == "critical"
    incidents = (
        episodes
        # Identifiant stable : relancer le job redonne le même id (pas de compteur).
        .withColumn("incident_id", F.concat_ws("-", F.lit("INC"), "app_id", F.date_format("start_ts", "yyyyMMddHH")))
        .withColumn("event_date", F.to_date("start_ts"))
        .withColumn("duration_minutes", F.col("degraded_hours") * 60)
        .withColumn("rto_exceeded", F.col("duration_minutes") > F.col("rto_minutes"))
        .withColumn(
            "incident_severity",
            F.when(F.col("rto_exceeded") & is_critical, "major")
            .when(F.col("rto_exceeded") | is_critical, "significant")
            .otherwise("minor"),
        )
        # Lien vers les preuves détaillées dans HDFS (dossier des événements du jour de début)
        .withColumn(
            "evidence_path",
            F.concat(F.lit(f"{evidence_root}/event_date="), F.col("event_date").cast("string"),
                     F.lit("/app_id="), F.col("app_id")),
        )
        .drop("episode_num")
    )

    # 5. Dernier déploiement de l'application avant le début de l'incident
    # (gestion des changements : un incident juste après une mise en prod est suspect).
    deps = deployments.select(
        F.col("app_id").alias("dep_app_id"),
        F.col("deployment_id").alias("last_deployment_id"),
        F.to_timestamp("deployed_at", TS_FORMAT).alias("last_deployed_at"),
    )
    latest_first = Window.partitionBy("incident_id").orderBy(F.col("last_deployed_at").desc_nulls_last())
    return (
        incidents
        .join(
            F.broadcast(deps),
            on=(F.col("app_id") == F.col("dep_app_id")) & (F.col("last_deployed_at") <= F.col("start_ts")),
            how="left",
        )
        .withColumn("_rank", F.row_number().over(latest_first))
        .filter(F.col("_rank") == 1)
        .withColumn(
            "change_related",
            F.coalesce(
                (F.unix_timestamp("start_ts") - F.unix_timestamp("last_deployed_at")) <= 24 * 3600,
                F.lit(False),
            ),
        )
        .drop("dep_app_id", "_rank")
    )
