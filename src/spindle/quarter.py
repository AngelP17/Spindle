"""Reconcile a real quarter using a rolling extraction directory."""

import argparse
import calendar
import shutil
from datetime import date
from pathlib import Path

from spindle import silver
from spindle.bronze import ingest, sha256_of
from spindle.cli import run
from spindle.fetch import extract
from spindle.spark import get_spark


def replay(spark, archive, lake, report_dir, year, q, reference, enforce):
    months = range(q * 3 - 2, q * 3 + 1)
    first, last = (
        date(year, months.start, 1),
        date(year, months.stop - 1, calendar.monthrange(year, months.stop - 1)[1]),
    )
    staging = report_dir.parent / f"quarter-staging-{year}Q{q}"
    if staging.exists():
        raise ValueError(
            f"Staging exists at {staging}; verify and remove old extraction before retrying"
        )
    staging.mkdir(parents=True)
    print(f"[quarter] archive sha256={sha256_of(archive)}", flush=True)
    try:
        for month in months:
            start, end = (
                date(year, month, 1),
                date(year, month, calendar.monthrange(year, month)[1]),
            )
            days = extract(archive, staging, start, end)
            if len(days) != end.day:
                raise ValueError(f"Archive missing daily files for {year}-{month:02d}")
            print(ingest(staging, lake, spark=spark, start=start, end=end), flush=True)
            for filename in days:
                (staging / filename).unlink()
        from uuid import uuid4

        silver.build(spark, lake, first, last, skip_smart=True, run_id=uuid4().hex)
        return run(
            spark,
            landing=staging,
            lake=lake,
            start=first,
            end=last,
            report_dir=report_dir,
            rebuild_gold=True,
            reference=reference,
            enforce_reference=enforce,
        )
    finally:
        shutil.rmtree(staging)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--archive", type=Path, required=True)
    p.add_argument("--lake", type=Path, default=Path("data/quarter-lake"))
    p.add_argument("--reports", type=Path, default=Path("tmp/reports"))
    p.add_argument("--year", type=int, default=2026)
    p.add_argument("--quarter", type=int, choices=range(1, 5), default=1)
    p.add_argument(
        "--reference",
        type=Path,
        default=Path(__file__).parent / "reference/backblaze_2026q1.csv",
    )
    p.add_argument("--enforce", action="store_true")
    a = p.parse_args()
    spark = get_spark("spindle-quarter")
    try:
        print(
            replay(
                spark,
                a.archive,
                a.lake,
                a.reports,
                a.year,
                a.quarter,
                a.reference,
                a.enforce,
            )
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
