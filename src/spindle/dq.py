"""Persist partition-level checks without treating warning counts as passing."""

from datetime import UTC, datetime

from pyspark.sql import functions as F

from spindle.tables import write

RULES = (
    "missing_serial",
    "invalid_date",
    "date_file_mismatch",
    "missing_model",
    "invalid_capacity",
    "invalid_failure",
    "duplicate_drive_day",
)


def record_partition(classified, lake, run_id):
    stats = classified.groupBy("snapshot_date").agg(
        F.count("*").alias("rows_checked"),
        *[F.count_if(F.col("reason") == rule).alias(rule) for rule in RULES],
    )
    tally = F.array(
        *[
            F.struct(F.lit(rule).alias("check"), F.col(rule).alias("affected_rows"))
            for rule in RULES
        ]
    )
    events = (
        stats.withColumn("entry", F.explode(tally))
        .select("snapshot_date", "rows_checked", "entry.*")
        .withColumn("run_id", F.lit(run_id))
        .withColumn("table_name", F.lit("silver.drive_days"))
        .withColumn(
            "status", F.when(F.col("affected_rows") == 0, "pass").otherwise("fail")
        )
        .withColumn("recorded_at", F.lit(datetime.now(UTC)))
    )
    write(
        events,
        lake,
        "ops.dq_results",
        ("run_id", "table_name", "snapshot_date", "check"),
    )
