"""Real-data schema drift check: load two Backblaze eras in both orders and compare.

Usage:
    python scripts/drift_check.py --old data/landing/2016Q1 --new data/landing/2026Q1 \
        --work tmp/drift --out tmp/drift/result.json [--isolation]

Step 1 prints a header diff. Step 2 loads old then new, and new then old, into
separate lakes under --work, then compares columns, row counts, silver drive-days
and gold. --isolation also loads each era alone and checks that every quarter's gold
rows are the same with or without the other era.

--smart picks which SMART attributes silver expands into readings. The default,
"drift", takes SMART 5 and 9 plus every SMART ID that only one era reports, which is
where drift shows up; expanding every attribute for a real month is far heavier and
has never been measured. Bronze keeps every column either way.
"""

from __future__ import annotations

import argparse
import csv
import json
import re
import sys
from datetime import date
from pathlib import Path

from spindle.bronze import find_daily_files, header_of
from spindle.cli import run
from spindle.spark import get_spark
from spindle.tables import read

SMART = re.compile(r"smart_(\d+)_(?:normalized|raw)$")


def header_report(folder: Path) -> dict:
    files = find_daily_files(folder)
    if not files:
        raise SystemExit(f"No daily CSVs under {folder}")
    headers = {}
    for f in files:
        headers.setdefault(header_of(f), []).append(f.name)
    columns = set()
    for h in headers:
        columns |= set(next(csv.reader([h])))
    return {
        "files": len(files),
        "first": files[0].stem,
        "last": files[-1].stem,
        "distinct_headers": len(headers),
        "columns": columns,
    }


def smart_ids(cols):
    return sorted({int(m[1]) for c in cols if (m := SMART.fullmatch(c))})


def gold_rows(spark, lake, quarter=None):
    df = read(spark, lake, "gold.afr_quarterly")
    if quarter:
        df = df.where(f"quarter_start = '{quarter}'")
    cols = sorted(df.columns)
    return sorted(
        (tuple(r) for r in df.select(*cols).collect()),
        key=lambda row: tuple("" if v is None else str(v) for v in row),
    )


def quarter_totals(spark, lake):
    totals = {}
    for r in (
        read(spark, lake, "gold.afr_quarterly")
        .groupBy("quarter_start")
        .agg({"drive_days": "sum", "failures": "sum", "model": "count"})
        .collect()
    ):
        dd, fails = r["sum(drive_days)"], r["sum(failures)"]
        totals[str(r.quarter_start)] = {
            "drive_days": dd,
            "failures": fails,
            "models": r["count(model)"],
            "afr_pct": round(36500 * fails / dd, 4) if dd else None,
        }
    return totals


def load(spark, lake, reports, steps, attrs):
    for landing, (start, end) in steps:
        report = run(
            spark,
            landing=landing,
            lake=lake,
            start=start,
            end=end,
            report_dir=reports,
            attrs=attrs,
        )
        print(f"[drift] {lake.name} {start}..{end} silver={report.get('silver')}")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--old", type=Path, required=True)
    p.add_argument("--new", type=Path, required=True)
    p.add_argument("--work", type=Path, default=Path("tmp/drift"))
    p.add_argument("--out", type=Path)
    p.add_argument("--isolation", action="store_true")
    p.add_argument(
        "--smart",
        default="drift",
        help='"drift" (default), "all", or comma-separated SMART IDs',
    )
    args = p.parse_args()

    old, new = header_report(args.old), header_report(args.new)
    result = {
        "old": {k: v for k, v in old.items() if k != "columns"},
        "new": {k: v for k, v in new.items() if k != "columns"},
        "only_old": sorted(old["columns"] - new["columns"]),
        "only_new": sorted(new["columns"] - old["columns"]),
        "smart_only_old": sorted(
            set(smart_ids(old["columns"])) - set(smart_ids(new["columns"]))
        ),
        "smart_only_new": sorted(
            set(smart_ids(new["columns"])) - set(smart_ids(old["columns"]))
        ),
    }
    print(json.dumps(result, indent=2))
    if not (result["only_old"] or result["only_new"]):
        sys.exit("Headers are identical: nothing drifts, so there is nothing to test.")
    if args.smart == "all":
        attrs = None
    elif args.smart == "drift":
        attrs = {5, 9} | set(result["smart_only_old"]) | set(result["smart_only_new"])
    else:
        attrs = {int(x) for x in args.smart.split(",")}
    result["smart_expanded"] = "all" if attrs is None else sorted(attrs)

    old_step = (
        args.old,
        (date.fromisoformat(old["first"]), date.fromisoformat(old["last"])),
    )
    new_step = (
        args.new,
        (date.fromisoformat(new["first"]), date.fromisoformat(new["last"])),
    )
    plans = {"old_then_new": (old_step, new_step), "new_then_old": (new_step, old_step)}
    if args.isolation:
        plans |= {"old_only": (old_step,), "new_only": (new_step,)}
    lakes = {name: args.work / name for name in plans}
    for name in lakes.values():
        if name.exists():
            sys.exit(f"{name} already exists; remove --work first so lakes start empty")

    spark = get_spark("spindle-drift")
    try:
        for name, steps in plans.items():
            load(spark, lakes[name], args.work / "reports", steps, attrs)
        a, b = lakes["old_then_new"], lakes["new_then_old"]
        bronze_a = read(spark, a, "bronze.drive_days_raw")
        bronze_b = read(spark, b, "bronze.drive_days_raw")
        days_a = read(spark, a, "silver.drive_days")
        days_b = read(spark, b, "silver.drive_days")
        checks = {
            "bronze_columns_equal": set(bronze_a.columns) == set(bronze_b.columns),
            "bronze_keeps_all_source_columns": (old["columns"] | new["columns"])
            <= set(bronze_a.columns),
            "bronze_rows": [bronze_a.count(), bronze_b.count()],
            "silver_drive_days": [days_a.count(), days_b.count()],
            "silver_drive_days_differences": days_a.exceptAll(days_b).count()
            + days_b.exceptAll(days_a).count(),
            "gold_equal": gold_rows(spark, a) == gold_rows(spark, b),
        }
        smart_a = read(spark, a, "silver.smart_readings")
        smart_b = read(spark, b, "silver.smart_readings")
        checks |= {
            "silver_smart_readings": [smart_a.count(), smart_b.count()],
            "silver_smart_readings_differences": smart_a.exceptAll(smart_b).count()
            + smart_b.exceptAll(smart_a).count(),
        }
        if args.isolation:
            checks["quarters_unaffected"] = {}
            for alone in ("old_only", "new_only"):
                for q in quarter_totals(spark, lakes[alone]):
                    checks["quarters_unaffected"][q] = gold_rows(
                        spark, lakes[alone], q
                    ) == gold_rows(spark, a, q)
        result["checks"] = checks
        result["quarters"] = quarter_totals(spark, a)
    finally:
        spark.stop()

    ok = (
        checks["bronze_columns_equal"]
        and checks["bronze_keeps_all_source_columns"]
        and len(set(checks["bronze_rows"])) == 1
        and len(set(checks["silver_drive_days"])) == 1
        and checks["silver_drive_days_differences"] == 0
        and len(set(checks["silver_smart_readings"])) == 1
        and checks["silver_smart_readings_differences"] == 0
        and checks["gold_equal"]
        and all(checks.get("quarters_unaffected", {}).values())
    )
    result["passed"] = ok
    text = json.dumps(result, indent=2, default=str)
    print(text)
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(text + "\n", encoding="utf-8")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
