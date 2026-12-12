"""Optional leakage-aware baseline inputs. No model-training dependency."""

from pyspark.sql import Window
from pyspark.sql import functions as F

from spindle.tables import read, write


def failure_features(days, readings):
    day_index = F.datediff("snapshot_date", F.lit("1970-01-01")).cast("long")
    order = Window.partitionBy("serial_number").orderBy("_day")
    next_30 = order.rangeBetween(1, 30)
    first_failure = F.min(F.when(F.col("failure") == 1, F.col("snapshot_date"))).over(
        Window.partitionBy("serial_number")
    )
    labels = (
        days.withColumn("_day", day_index)
        .withColumn("_first_failure", first_failure)
        .withColumn("_future_days", F.count("*").over(next_30))
        .withColumn("_future_failures", F.sum("failure").over(next_30))
        .where(
            F.col("_first_failure").isNull()
            | (F.col("snapshot_date") < F.col("_first_failure"))
        )
        .withColumn(
            "failed_within_30d",
            F.when(F.col("_future_failures") > 0, F.lit(1)).when(
                F.col("_future_days") == 30, F.lit(0)
            ),
        )
        .select("snapshot_date", "serial_number", "model", "failed_within_30d")
    )
    w = Window.partitionBy("serial_number", "attribute_id").orderBy("_day")
    x = readings.withColumn("_day", day_index)
    for lag in (7, 30):
        x = x.withColumn(
            f"raw_delta_{lag}d",
            F.col("raw") - F.max("raw").over(w.rangeBetween(-lag, -lag)),
        )
    return x.drop("_day").join(labels, ["snapshot_date", "serial_number"], "inner")


def build(spark, lake):
    write(
        failure_features(
            read(spark, lake, "silver.drive_days"),
            read(spark, lake, "silver.smart_readings"),
        ),
        lake,
        "gold.failure_features",
    )
