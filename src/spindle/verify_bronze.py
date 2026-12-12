"""Quick checks on the bronze table. Usage: python -m spindle.verify_bronze data/lake"""

import sys

from pyspark.sql import functions as F

from spindle.spark import get_spark

lake = sys.argv[1] if len(sys.argv) > 1 else "data/lake"
spark = get_spark("spindle-verify")
b = spark.read.format("delta").load(f"{lake}/bronze/drive_days_raw")
m = spark.read.format("delta").load(f"{lake}/ops/ingest_manifest")
print(
    "bronze rows:",
    b.count(),
    "| days:",
    b.select("snapshot_date").distinct().count(),
    "| manifest files:",
    m.count(),
)
dups = b.groupBy("snapshot_date", "serial_number").count().where("count > 1").count()
print("duplicate (snapshot_date, serial_number):", dups)
print("failures:", b.where(F.col("failure") == "1").count())
print("smart columns:", len([c for c in b.columns if c.startswith("smart_")]))
b.groupBy("snapshot_date").count().orderBy("snapshot_date").show(5)
