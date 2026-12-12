"""Compare a full quarter with published model-level observations."""

import csv
from datetime import date

from pyspark.sql import functions as F

REFERENCE_SCHEMA = (
    "quarter_start date, model string, published_drive_count long, "
    "published_drive_days long, published_failures long, published_afr_pct double"
)


def load_reference(spark, path):
    with path.open(encoding="utf-8", newline="") as stream:
        rows = [
            (
                date.fromisoformat(r["quarter_start"]),
                r["model"],
                int(r["published_drive_count"]),
                int(r["published_drive_days"]),
                int(r["published_failures"]),
                float(r["published_afr_pct"]),
            )
            for r in csv.DictReader(stream)
        ]
    if not rows or len({(r[0], r[1]) for r in rows}) != len(rows):
        raise ValueError("Reference must contain unique model-quarter rows")
    return spark.createDataFrame(rows, REFERENCE_SCHEMA)


def compare(observed, reference):
    result = (
        reference.join(observed, ["quarter_start", "model"], "left")
        .withColumn("afr_delta_pp", F.col("afr_pct") - F.col("published_afr_pct"))
        .withColumn(
            "drive_days_delta", F.col("drive_days") - F.col("published_drive_days")
        )
        .withColumn("failures_delta", F.col("failures") - F.col("published_failures"))
        .withColumn(
            "end_count_delta",
            F.col("quarter_end_count") - F.col("published_drive_count"),
        )
        .withColumn(
            "unique_count_delta",
            F.col("quarter_drive_count") - F.col("published_drive_count"),
        )
    )
    return result.withColumn(
        "outcome",
        F.when(F.col("drive_days").isNull(), "missing_model")
        .when(~F.coalesce(F.col("complete_quarter"), F.lit(False)), "partial_quarter")
        .when(
            (F.col("drive_days_delta") == 0)
            & (F.col("failures_delta") == 0)
            & (F.col("unique_count_delta") == 0)
            & (F.abs("afr_delta_pp") <= 0.005000001),
            "match",
        )
        .otherwise("difference"),
    )
