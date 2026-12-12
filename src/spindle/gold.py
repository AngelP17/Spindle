"""Fleet aggregates and coverage-aware annualized drive failure rates."""

from pyspark.sql import Window
from pyspark.sql import functions as F

from spindle.dims import drive_versions
from spindle.tables import read, write


def publisher_models(days):
    # Keep these aliases out of bronze and silver. Only the reporting model is normalized.
    return days.withColumn(
        "model", F.regexp_replace("model", r"^(?:HGST|TOSHIBA|WDC) ([A-Z0-9]+)$", "$1")
    )


def fleet_daily(days):
    return days.groupBy("snapshot_date", "model").agg(
        F.count("*").alias("active_drives"), F.sum("failure").alias("failures")
    )


def quarterly(daily, covered_dates):
    def start(col):
        return F.trunc(col, "quarter")

    tagged = daily.withColumn("quarter_start", start("snapshot_date"))
    stats = tagged.groupBy("quarter_start", "model").agg(
        F.sum("active_drives").alias("drive_days"),
        F.sum("failures").alias("failures"),
        F.sum(
            F.when(
                F.col("snapshot_date")
                == F.date_sub(F.add_months("quarter_start", 3), 1),
                F.col("active_drives"),
            ).otherwise(0)
        ).alias("quarter_end_count"),
    )
    coverage = (
        covered_dates.withColumn("quarter_start", start("snapshot_date"))
        .groupBy("quarter_start")
        .agg(F.countDistinct("snapshot_date").alias("loaded_days"))
    )
    return (
        stats.join(coverage, "quarter_start", "left")
        .withColumn(
            "expected_days",
            F.datediff(F.add_months("quarter_start", 3), "quarter_start"),
        )
        .withColumn("complete_quarter", F.col("expected_days") == F.col("loaded_days"))
        .withColumn("afr_pct", 36500 * F.col("failures") / F.col("drive_days"))
    )


def post_failure(days):
    by_serial = Window.partitionBy("serial_number")
    return days.withColumn(
        "first_failure",
        F.min(F.when(F.col("failure") == 1, F.col("snapshot_date"))).over(by_serial),
    ).where(F.col("snapshot_date") > F.col("first_failure"))


def build(spark, lake):
    days = read(spark, lake, "silver.drive_days")
    # A day contributes to coverage only when its manifest declares a nonempty source
    # and silver processed it (accepted or quarantined), even on partial-range rebuilds.
    processed = (
        days.select("snapshot_date")
        .union(read(spark, lake, "silver.quarantine").select("snapshot_date"))
        .distinct()
    )
    manifest = read(spark, lake, "ops.ingest_manifest").where("row_count > 0")
    covered = processed.join(manifest.select("snapshot_date"), "snapshot_date", "inner")
    reporting = publisher_models(days)
    daily = fleet_daily(reporting)
    write(drive_versions(days), lake, "silver.dim_drive")
    write(daily, lake, "gold.fleet_daily")
    population = (
        reporting.withColumn("quarter_start", F.trunc("snapshot_date", "quarter"))
        .groupBy("quarter_start", "model")
        .agg(F.countDistinct("serial_number").alias("quarter_drive_count"))
    )
    result = (
        quarterly(daily, covered)
        .join(population, ["quarter_start", "model"])
        .withColumn(
            "publisher_threshold",
            (F.col("quarter_drive_count") > 100) & (F.col("drive_days") > 10000),
        )
    )
    write(result, lake, "gold.afr_quarterly")
