"""Build SCD2 intervals from observed changes, independent of ingestion order."""

from pyspark.sql import Window
from pyspark.sql import functions as F


def drive_versions(days):
    w = Window.partitionBy("serial_number").orderBy("snapshot_date")
    with_attrs = days.withColumn("attrs", F.struct("model", "capacity_bytes"))
    numbered = with_attrs.withColumn(
        "version",
        F.sum(
            F.when(F.col("attrs").eqNullSafe(F.lag("attrs").over(w)), 0).otherwise(1)
        ).over(w.rowsBetween(Window.unboundedPreceding, Window.currentRow)),
    )
    roll = numbered.groupBy("serial_number", "version", "model", "capacity_bytes").agg(
        F.min("snapshot_date").alias("valid_from"),
        F.max("snapshot_date").alias("last_seen"),
        F.min(F.when(F.col("failure") == 1, F.col("snapshot_date"))).alias(
            "failure_date"
        ),
    )
    return roll.withColumn(
        "valid_to_exclusive",
        F.lead("valid_from").over(
            Window.partitionBy("serial_number").orderBy("valid_from")
        ),
    ).withColumn("is_current", F.col("valid_to_exclusive").isNull())
