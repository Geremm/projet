from pyspark.sql import functions as F
from pyspark.sql.window import Window


def split_valid_and_rejected(logs):
    """Sépare les logs valides des lignes invalides ou en doublon avec la raison du rejet."""
    window_dedup = Window.partitionBy("event_id").orderBy(F.col("event_timestamp").asc_nulls_last())
    with_rn = logs.withColumn(
        "_row_num",
        F.when(F.col("event_id").isNotNull(), F.row_number().over(window_dedup)).otherwise(F.lit(1)),
    )

    is_valid = (
        F.col("event_id").isNotNull()
        & (F.col("_row_num") == 1)
        & F.col("event_timestamp").isNotNull()
        & F.col("app_id").isNotNull()
        & F.col("status_code").isNotNull()
        & F.col("status_code").between(100, 599)
        & F.col("response_time_ms").isNotNull()
        & (F.col("response_time_ms") >= 0)
        & F.col("app_name").isNotNull()
    )

    valid_logs = with_rn.filter(is_valid).drop("_row_num")
    rejected_logs = (
        with_rn
        .filter(~is_valid)
        .withColumn(
            "rejection_reason",
            F.when(F.col("event_id").isNull(), "missing_event_id")
            .when(F.col("_row_num") > 1, "duplicate_event_id")
            .when(F.col("event_timestamp").isNull(), "invalid_event_ts")
            .when(F.col("app_id").isNull(), "missing_app_id")
            .when(F.col("status_code").isNull(), "missing_status_code")
            .when(~F.col("status_code").between(100, 599), "invalid_status_code")
            .when(F.col("response_time_ms").isNull(), "missing_response_time_ms")
            .when(F.col("response_time_ms") < 0, "negative_response_time_ms")
            .when(F.col("app_name").isNull(), "unknown_app_id")
            .otherwise("unknown_reason"),
        )
        .drop("_row_num")
    )

    return valid_logs, rejected_logs
