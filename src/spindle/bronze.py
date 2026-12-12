"""Bronze ingest: raw Backblaze Drive Stats daily CSVs -> Delta, idempotent.

Usage:
    python -m spindle.bronze --landing data/landing/2026Q1 --lake data/lake
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import re
from collections import defaultdict
from datetime import UTC, date, datetime
from pathlib import Path
from uuid import uuid4

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from spindle.spark import get_spark

DAILY_FILE = re.compile(r"^(\d{4}-\d{2}-\d{2})\.csv$")
MANIFEST_SCHEMA = T.StructType(
    [
        T.StructField("file_name", T.StringType(), False),
        T.StructField("snapshot_date", T.DateType(), False),
        T.StructField("sha256", T.StringType(), False),
        T.StructField("header_hash", T.StringType(), False),
        T.StructField("row_count", T.LongType(), False),
        T.StructField("run_id", T.StringType(), False),
        T.StructField("ingested_at", T.TimestampType(), False),
    ]
)


def sha256_of(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def header_of(path: Path) -> str:
    with path.open("r", encoding="utf-8-sig") as f:
        return f.readline().strip()


def find_daily_files(landing: Path) -> list[Path]:
    files = [
        p
        for p in landing.rglob("*.csv")
        if DAILY_FILE.match(p.name) and "__MACOSX" not in p.parts
    ]
    return sorted(files, key=lambda p: p.name)


def already_ingested(spark: SparkSession, manifest_path: str) -> set[str]:
    if not DeltaTable.isDeltaTable(spark, manifest_path):
        return set()
    return {
        r.sha256
        for r in spark.read.format("delta")
        .load(manifest_path)
        .select("sha256")
        .collect()
    }


def read_group(spark: SparkSession, paths: list[Path]) -> DataFrame:
    """Read files that share one header. Every column stays a string in bronze."""
    return (
        spark.read.option("header", True)
        .option("inferSchema", False)
        .csv([str(p) for p in paths])
        .withColumn(
            "_source_file", F.regexp_extract(F.input_file_name(), r"([^/\\]+\.csv)$", 1)
        )
    )


def record_manifest(spark, rows, manifest_path):
    spark.createDataFrame(rows, MANIFEST_SCHEMA).write.format("delta").mode(
        "append"
    ).save(manifest_path)


def ingest(landing: Path, lake: Path, *, spark=None, start=None, end=None) -> dict:
    import fcntl

    lake.mkdir(parents=True, exist_ok=True)
    with (lake / ".write.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        return _ingest(landing, lake, spark or get_spark("spindle-bronze"), start, end)


def _ingest(landing, lake, spark, start, end):
    bronze_path = str(lake / "bronze" / "drive_days_raw")
    manifest_path = str(lake / "ops" / "ingest_manifest")
    run_id = uuid4().hex
    inputs = {}
    for p in find_daily_files(landing):
        day = date.fromisoformat(p.stem)
        if (start and day < start) or (end and day > end):
            continue
        if p.name in inputs:
            raise ValueError(f"Multiple source files for {p.name}")
        inputs[p.name] = (p, day)
    if not inputs:
        raise ValueError(f"No daily CSVs in the selected range under {landing}")

    manifest = {}
    if DeltaTable.isDeltaTable(spark, manifest_path):
        manifest = {
            r.file_name: r.sha256
            for r in spark.read.format("delta")
            .load(manifest_path)
            .select("file_name", "sha256")
            .collect()
        }
    todo = {}
    for name, (p, day) in inputs.items():
        digest = sha256_of(p)
        if name in manifest:
            if manifest[name] != digest:
                raise ValueError(f"Source {name} changed; rebuild in a fresh lake")
        else:
            header = header_of(p)
            cols = next(csv.reader([header]), [])
            required = {"date", "serial_number", "model", "capacity_bytes", "failure"}
            if (
                not required.issubset(cols)
                or len({c.lower() for c in cols}) != len(cols)
                or any(c.startswith("_") or c.lower() == "snapshot_date" for c in cols)
            ):
                raise ValueError(f"Invalid or conflicting CSV columns in {name}")
            todo[name] = (p, day, digest, hashlib.sha256(header.encode()).hexdigest())

    recovered = {}
    if todo and DeltaTable.isDeltaTable(spark, bronze_path):
        prior = spark.read.format("delta").load(bronze_path)
        if "_source_sha256" not in prior.columns:
            raise ValueError("Legacy starter bronze requires a fresh lake")
        recovered = {
            r._source_file: r
            for r in prior.where(F.col("_source_file").isin(list(todo)))
            .groupBy("_source_file")
            .agg(
                F.count("*").alias("n"),
                F.min("_source_sha256").alias("lo"),
                F.max("_source_sha256").alias("hi"),
            )
            .collect()
        }
        for name, r in recovered.items():
            if r.lo != todo[name][2] or r.hi != r.lo:
                raise ValueError(f"Conflicting committed source for {name}")

    fresh = {name: val for name, val in todo.items() if name not in recovered}
    groups = defaultdict(list)
    for p, _, _, header_hash in fresh.values():
        groups[header_hash].append(p)
    counts = {name: row.n for name, row in recovered.items()}
    if groups:
        frames = [
            read_group(spark, paths).withColumn("_header_hash", F.lit(hh))
            for hh, paths in groups.items()
        ]
        df = frames[0]
        for other in frames[1:]:
            df = df.unionByName(other, allowMissingColumns=True)
        hashes = F.create_map(
            *[
                item
                for name, val in fresh.items()
                for item in (F.lit(name), F.lit(val[2]))
            ]
        )
        df = (
            df.withColumn(
                "snapshot_date", F.to_date(F.substring("_source_file", 1, 10))
            )
            .withColumn("_source_sha256", F.element_at(hashes, F.col("_source_file")))
            .withColumn("_run_id", F.lit(run_id))
            .withColumn("_ingested_at", F.current_timestamp())
        )
        (
            df.write.format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .partitionBy("snapshot_date")
            .save(bronze_path)
        )
        counts.update(
            {
                r._source_file: r.n
                for r in spark.read.format("delta")
                .load(bronze_path)
                .where(F.col("_run_id") == run_id)
                .groupBy("_source_file")
                .agg(F.count("*").alias("n"))
                .collect()
            }
        )
    if todo:
        now = datetime.now(UTC).replace(tzinfo=None)
        rows = [
            (name, day, digest, hh, counts.get(name, 0), run_id, now)
            for name, (_, day, digest, hh) in todo.items()
        ]
        record_manifest(spark, rows, manifest_path)
    result = {
        "run_id": run_id,
        "files": len(inputs),
        "new_files": len(fresh),
        "recovered_files": len(recovered),
        "skipped_files": len(inputs) - len(todo),
        "new_rows": sum(counts.get(name, 0) for name in fresh),
    }
    print(f"[bronze] {result}")
    return result


def main():
    parser = argparse.ArgumentParser(
        description="Ingest Backblaze daily CSVs into bronze Delta."
    )
    parser.add_argument("--landing", type=Path, required=True)
    parser.add_argument("--lake", type=Path, default=Path("data/lake"))
    args = parser.parse_args()
    ingest(args.landing, args.lake)


if __name__ == "__main__":
    main()
