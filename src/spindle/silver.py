"""Type drive rows, quarantine unsafe keys and normalize evolving SMART columns."""

import re

from pyspark.sql import Window
from pyspark.sql import functions as F

from spindle.tables import read, write

SMART = re.compile(r"smart_(\d+)_(normalized|raw)$")


def classify(bronze):
    x = (
        bronze.withColumn("serial", F.trim("serial_number"))
        .withColumn("drive_model", F.trim("model"))
        .withColumn("parsed_date", F.expr("try_cast(date AS DATE)"))
        .withColumn("capacity", F.expr("try_cast(capacity_bytes AS BIGINT)"))
        .withColumn("failed", F.expr("try_cast(failure AS INT)"))
    )
    # Exclude every copy of duplicate keys rather than choosing an arbitrary winner.
    x = x.withColumn(
        "key_rows", F.count("*").over(Window.partitionBy("snapshot_date", "serial"))
    )
    return x.withColumn(
        "reason",
        F.when(F.col("serial").isNull() | (F.col("serial") == ""), "missing_serial")
        .when(F.col("parsed_date").isNull(), "invalid_date")
        .when(F.col("parsed_date") != F.col("snapshot_date"), "date_file_mismatch")
        .when(
            F.col("drive_model").isNull() | (F.col("drive_model") == ""),
            "missing_model",
        )
        .when(F.col("capacity").isNull() | (F.col("capacity") <= 0), "invalid_capacity")
        .when(F.col("failed").isNull() | ~F.col("failed").isin(0, 1), "invalid_failure")
        .when(F.col("key_rows") > 1, "duplicate_drive_day"),
    )


def smart_long(good, attrs=None):
    slots = {}
    for name in good.columns:
        m = SMART.fullmatch(name)
        if m:
            slots.setdefault(int(m[1]), {})[m[2]] = name
    values = []
    for attr, types in sorted(slots.items()):
        if attrs is not None and attr not in attrs:
            continue

        def field(kind, typ, types=types):
            key = types.get(kind)
            return (
                F.expr(f"try_cast(`{key}` AS {typ})") if key else F.lit(None).cast(typ)
            )

        values.append(
            F.struct(
                F.lit(attr).alias("attribute_id"),
                field("normalized", "int").alias("normalized"),
                field("raw", "decimal(20,0)").alias("raw"),
            )
        )
    if not values:
        return good.selectExpr(
            "snapshot_date",
            "serial AS serial_number",
            "cast(null as int) attribute_id",
            "cast(null as int) normalized",
            "cast(null as decimal(20,0)) raw",
        ).limit(0)
    return (
        good.select(
            "snapshot_date",
            F.col("serial").alias("serial_number"),
            F.explode(F.array(*values)).alias("reading"),
        )
        .select("snapshot_date", "serial_number", "reading.*")
        .where("normalized IS NOT NULL OR raw IS NOT NULL")
    )


def build(spark, lake, start, end, attrs=None, skip_smart=False, run_id=None):
    bronze = read(spark, lake, "bronze.drive_days_raw").filter(
        F.col("snapshot_date").between(start, end)
    )
    # A rebuilt day keeps no row that these rules would not give it today.
    rebuilt = f"t.snapshot_date BETWEEN DATE'{start}' AND DATE'{end}'"
    # Before separating tables, cache the common Spark plan using Spark's spill-capable storage.
    core = ["date", "serial_number", "model", "capacity_bytes", "failure"]
    keep = core + ["snapshot_date", "_source_file"]
    smart_cols = [
        c
        for c in bronze.columns
        if (m := SMART.fullmatch(c))
        and not skip_smart
        and (attrs is None or int(m[1]) in attrs)
    ]
    classified = classify(bronze.select(*keep, *smart_cols)).persist()
    try:
        counts = classified.groupBy("reason").count().collect()
        good = classified.where(F.col("reason").isNull())
        bad = classified.where(F.col("reason").isNotNull())
        drives = good.select(
            "snapshot_date",
            F.col("serial").alias("serial_number"),
            F.col("drive_model").alias("model"),
            F.col("capacity").alias("capacity_bytes"),
            F.col("failed").alias("failure"),
            "_source_file",
        )
        write(
            drives,
            lake,
            "silver.drive_days",
            ("snapshot_date", "serial_number"),
            rebuilt,
        )
        if not skip_smart:
            readings = smart_long(good, attrs)
            rebuilt_smart = rebuilt
            if attrs is not None:
                ids = ", ".join(str(int(a)) for a in sorted(attrs))
                rebuilt_smart += f" AND t.attribute_id IN ({ids})"
            write(
                readings,
                lake,
                "silver.smart_readings",
                ("snapshot_date", "serial_number", "attribute_id"),
                rebuilt_smart,
            )
        quarantine = (
            bad.select(
                "snapshot_date",
                "_source_file",
                "reason",
                F.to_json(F.struct(*core)).alias("source_row"),
            )
            .withColumn("row_sha256", F.sha2("source_row", 256))
            .groupBy(
                "snapshot_date", "_source_file", "reason", "row_sha256", "source_row"
            )
            .count()
            .withColumnRenamed("count", "occurrences")
        )
        write(
            quarantine,
            lake,
            "silver.quarantine",
            ("snapshot_date", "_source_file", "reason", "row_sha256"),
            rebuilt,
        )
        if run_id:
            from spindle.dq import record_partition

            record_partition(classified, lake, run_id)
        return {(r.reason or "accepted"): r["count"] for r in counts}
    finally:
        classified.unpersist()
