"""Indicateurs quotidiens par application et par équipe (noms alignés sur le TP 05)."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def build_daily_app_metrics(events: DataFrame) -> DataFrame:
    """Indicateurs par jour, application et environnement.

    L'environnement fait partie de la clé : la disponibilité contractuelle
    (availability_target) concerne la prod, pas la préprod.
    """
    return (
        events
        .groupBy(
            "event_date", "app_id", "environment", "app_name", "app_criticality",
            "team_id", "sla_ms", "availability_target",
        )
        .agg(
            F.count("*").alias("event_count"),
            F.sum(F.col("is_error").cast("int")).alias("error_count"),
            F.sum(F.col("is_warning").cast("int")).alias("warning_count"),
            F.sum(F.col("is_server_error").cast("int")).alias("server_error_count"),
            F.sum(F.col("sla_breached").cast("int")).alias("sla_breach_count"),
            F.round(F.avg("response_time_ms"), 1).alias("avg_response_time_ms"),
            # p95 : latence sous laquelle passent 95 % des requêtes, plus parlant
            # qu'une moyenne tirée par quelques valeurs extrêmes. percentile_approx
            # se calcule en une passe distribuée, sans trier toutes les lignes.
            F.percentile_approx("response_time_ms", 0.95).alias("p95_response_time_ms"),
            F.max("response_time_ms").alias("max_response_time_ms"),
            F.sum("retry_count").alias("retry_count"),
        )
        .withColumn("error_rate", F.round(F.col("error_count") / F.col("event_count"), 4))
        .withColumn("sla_breach_rate", F.round(F.col("sla_breach_count") / F.col("event_count"), 4))
        # Disponibilité observée en % (même unité que availability_target du contrat)
        .withColumn(
            "availability_pct",
            F.round(100 * (1 - F.col("server_error_count") / F.col("event_count")), 2),
        )
        .withColumn("availability_target_met", F.col("availability_pct") >= F.col("availability_target"))
    )


def build_daily_team_metrics(events: DataFrame, team_budgets: DataFrame) -> DataFrame:
    """Indicateurs par jour et par équipe, rapprochés du budget de run de l'équipe."""
    daily = (
        events
        .groupBy("event_date", "team_id", "team_name", "team_domain")
        .agg(
            F.count("*").alias("event_count"),
            F.countDistinct("app_id").alias("application_count"),
            F.sum(F.col("is_error").cast("int")).alias("error_count"),
            F.sum(F.col("sla_breached").cast("int")).alias("sla_breach_count"),
            F.round(F.avg("response_time_ms"), 1).alias("avg_response_time_ms"),
        )
        .withColumn("error_rate", F.round(F.col("error_count") / F.col("event_count"), 4))
        .withColumn("sla_breach_rate", F.round(F.col("sla_breach_count") / F.col("event_count"), 4))
    )

    # Le référentiel ne contient que 2026 : on prend pour chaque équipe le budget
    # de l'année la plus récente, appliqué aussi à décembre 2025 (voir doc §5).
    latest_year = team_budgets.groupBy("team_id").agg(F.max("budget_year").alias("budget_year"))
    budgets = (
        team_budgets
        .join(latest_year, on=["team_id", "budget_year"])
        .select("team_id", "budget_year", "currency", "run_budget", "run_budget_ratio")
    )

    return (
        daily
        .join(F.broadcast(budgets), on="team_id", how="left")
        # Budget de run ramené à la journée, puis au millier d'événements traités
        .withColumn("daily_run_budget", F.round(F.col("run_budget") / 365, 2))
        .withColumn("run_cost_per_1k_events", F.round(1000 * F.col("daily_run_budget") / F.col("event_count"), 2))
    )
