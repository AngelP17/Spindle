"""Compare persisted Spark AFR output to the independent archive scan."""

import argparse
import json
from collections import Counter
from pathlib import Path

from spindle.reconcile import compare, load_reference
from spindle.spark import get_spark
from spindle.tables import read

ROOT = Path(__file__).resolve().parents[1]
FIELDS = ("drive_days", "failures", "quarter_drive_count", "quarter_end_count")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--lake", type=Path, default=Path("data/quarter-lake"))
    p.add_argument(
        "--audit",
        type=Path,
        default=ROOT / "docs/evidence/2026-12-11-q1-archive-audit.json",
    )
    p.add_argument(
        "--reference",
        type=Path,
        default=ROOT / "src/spindle/reference/backblaze_2026q1.csv",
    )
    args = p.parse_args()
    auditor = json.loads(args.audit.read_text(encoding="utf-8"))
    expected = {r["model"]: r for r in auditor["models"]}
    spark = get_spark("spindle-evidence")
    try:
        observed = read(spark, args.lake, "gold.afr_quarterly")
        rows = compare(observed, load_reference(spark, args.reference)).collect()
        assert len(rows) == len(expected), "Model set size differs"
        assert {r.model for r in rows} == set(expected), "Model set differs"
        assert all(
            r.complete_quarter and r.loaded_days == auditor["days"] for r in rows
        ), "Incomplete quarter"
        for r in rows:
            for field in FIELDS:
                assert r[field] == expected[r.model][field], (
                    f"{r.model}: {field} differs"
                )
            assert abs(r.afr_pct - expected[r.model]["afr_pct"]) < 1e-10, (
                f"{r.model}: AFR differs"
            )
        outcomes = Counter(r.outcome for r in rows)
        assert outcomes == {"match": len(expected)}, "Publisher reference did not match"
        print(
            json.dumps(
                {
                    "mode": "spark_delta_vs_independent_archive",
                    "loaded_days": auditor["days"],
                    "models": len(rows),
                    "outcomes": outcomes,
                    "drive_days": sum(r.drive_days for r in rows),
                    "failures": sum(r.failures for r in rows),
                    "distinct_drive_counts_match": len(rows),
                },
                indent=2,
            )
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
