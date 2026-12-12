"""Run Spindle locally from CSVs or a small self-contained synthetic fixture."""

import argparse
import fcntl
import json
from datetime import date
from pathlib import Path
from uuid import uuid4

from pyspark.sql import functions as F

from spindle import features, gold, silver
from spindle.bronze import ingest
from spindle.reconcile import compare, load_reference
from spindle.spark import get_spark
from spindle.tables import read, write

FIXTURE = {
    "2025-12-31": "A,M1,100,0,91,1\nB,M2,200,0,92,2\n",
    "2026-01-01": "A,M1,100,0,90,2,100,0\nB,M2,200,0,92,3,100,0\n",
    "2026-01-02": "A,M1,110,1,89,3,100,0\nB,M2,200,0,92,4,100,0\nC,M3,-1,0,92,4,100,0\n",
}


def demo_data(landing):
    landing.mkdir(parents=True, exist_ok=True)
    for day, rows in FIXTURE.items():
        header = "date,serial_number,model,capacity_bytes,failure,smart_9_normalized,smart_9_raw"
        if day.startswith("2026"):
            header += ",smart_5_normalized,smart_5_raw"
        (landing / f"{day}.csv").write_text(
            header + "\n" + "".join(f"{day},{line}\n" for line in rows.splitlines()),
            encoding="utf-8",
        )


def run(
    spark,
    *,
    landing,
    lake,
    start,
    end,
    report_dir,
    attrs=None,
    skip_smart=False,
    reference=None,
    bronze_only=False,
    rebuild_gold=False,
    enforce_reference=False,
    build_features=False,
):
    if start > end:
        raise ValueError("Start date must precede end date")
    run_id = uuid4().hex
    report = {"run_id": run_id, "from": str(start), "to": str(end), "status": "failed"}
    report_dir.mkdir(parents=True, exist_ok=True)
    lake.mkdir(parents=True, exist_ok=True)
    try:
        with (lake / ".pipeline.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            if not rebuild_gold:
                report["bronze"] = ingest(
                    landing, lake, spark=spark, start=start, end=end
                )
            if not bronze_only:
                if not rebuild_gold:
                    report["silver"] = silver.build(
                        spark, lake, start, end, attrs, skip_smart, run_id
                    )
                gold.build(spark, lake)
                if build_features:
                    features.build(spark, lake)
                days = read(spark, lake, "silver.drive_days")
                by_day = gold.post_failure(days).groupBy("snapshot_date").count()
                report["post_failure_warnings"] = sum(
                    r["count"] for r in by_day.collect()
                )
                warning = (
                    by_day.withColumnRenamed("count", "affected_rows")
                    .withColumn("rows_checked", F.lit(None).cast("long"))
                    .withColumn("check", F.lit("observation_after_failure"))
                    .withColumn("table_name", F.lit("silver.drive_days"))
                    .withColumn("run_id", F.lit(run_id))
                    .withColumn("status", F.lit("warn"))
                    .withColumn("recorded_at", F.current_timestamp())
                )
                write(
                    warning,
                    lake,
                    "ops.dq_results",
                    ("run_id", "table_name", "snapshot_date", "check"),
                )
                if reference:
                    result = compare(
                        read(spark, lake, "gold.afr_quarterly"),
                        load_reference(spark, reference),
                    )
                    write(result, lake, "gold.reconciliation")
                    report["reconciliation"] = {
                        r.outcome: r["count"]
                        for r in result.groupBy("outcome").count().collect()
                    }
                    if enforce_reference and set(report["reconciliation"]) != {"match"}:
                        raise ValueError(
                            "Published reconciliation did not match every reference row"
                        )
            report["status"] = "complete"
            return report
    except Exception as e:
        report["error"] = str(e)
        raise
    finally:
        content = json.dumps(report, indent=2)
        (report_dir / f"{run_id}.json").write_text(content + "\n", encoding="utf-8")
        (report_dir / f"{run_id}.md").write_text(
            f"# Spindle run {run_id}\n\n```json\n{content}\n```\n", encoding="utf-8"
        )


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--landing", default=Path("data/landing"), type=Path)
    p.add_argument("--lake", default=Path("data/lake"), type=Path)
    p.add_argument("--from", dest="start", type=date.fromisoformat)
    p.add_argument("--to", dest="end", type=date.fromisoformat)
    p.add_argument("--reports", default=Path("tmp/reports"), type=Path)
    p.add_argument("--reference", type=Path)
    p.add_argument("--enforce-reference", action="store_true")
    exclusive = p.add_mutually_exclusive_group()
    exclusive.add_argument("--skip-smart", action="store_true")
    exclusive.add_argument(
        "--smart", help="Comma-separated SMART IDs; otherwise all available IDs."
    )
    p.add_argument("--demo", action="store_true")
    p.add_argument("--features", action="store_true")
    exclusive = p.add_mutually_exclusive_group()
    exclusive.add_argument("--bronze-only", action="store_true")
    exclusive.add_argument("--rebuild-gold", action="store_true")
    args = p.parse_args()
    if args.features and (args.bronze_only or args.skip_smart):
        p.error("--features requires SMART and a gold run")
    if args.enforce_reference and (not args.reference or args.bronze_only):
        p.error("--enforce-reference requires --reference and a gold run")
    if args.demo:
        args.landing, args.lake = Path("tmp/demo/landing"), Path("tmp/demo/lake")
        demo_data(args.landing)
        args.start = args.start or date(2025, 12, 31)
        args.end = args.end or date(2026, 1, 2)
    elif not (args.start and args.end):
        p.error("Use --demo or specify both --from and --to")
    spark = get_spark()
    try:
        print(
            json.dumps(
                run(
                    spark,
                    landing=args.landing,
                    lake=args.lake,
                    start=args.start,
                    end=args.end,
                    report_dir=args.reports,
                    attrs={int(x) for x in args.smart.split(",")}
                    if args.smart
                    else None,
                    skip_smart=args.skip_smart,
                    reference=args.reference,
                    bronze_only=args.bronze_only,
                    rebuild_gold=args.rebuild_gold,
                    enforce_reference=args.enforce_reference,
                    build_features=args.features,
                ),
                indent=2,
            )
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
