"""Schema drift across Backblaze eras: 2016-style and 2026-style daily CSVs.

Backblaze's published headers changed in two ways between Q1 2016 and Q1 2026:

* Six location columns sit between ``failure`` and the SMART columns in current
  files: vault_id, pod_id and is_legacy_format arrived with Q2 2023 data, and
  datacenter, cluster_id and pod_slot_num with Q3 2023 (Backblaze's Q2 and Q3 2023
  Drive Stats posts give the order used here).
* The SMART pairs reported change from quarter to quarter (90 SMART columns in
  2015-2017, more from 2018 on, per Backblaze's dataset card).

The fixture keeps the documented location columns and positions, and uses a made-up
SMART pair on each side (smart_13 only in the old era, smart_242 only in the new one)
to stand in for the SMART changes. Every lake loads the same files; only the order or
batching differs, so every table must end up identical.
"""

from datetime import date
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from spindle.cli import run
from spindle.tables import read

CORE = ["date", "serial_number", "model", "capacity_bytes", "failure"]
LOCATION = [
    "datacenter",
    "cluster_id",
    "vault_id",
    "pod_id",
    "pod_slot_num",
    "is_legacy_format",
]
OLD_SMART = ["1", "5", "9", "13", "194"]
NEW_SMART = ["1", "5", "9", "194", "242"]


def _smart(ids):
    return [f"smart_{i}_{kind}" for i in ids for kind in ("normalized", "raw")]


OLD_HEADER = CORE + _smart(OLD_SMART)
NEW_HEADER = CORE + LOCATION + _smart(NEW_SMART)

# serial, model, capacity, failure, then one (normalized, raw) per SMART id.
# Empty strings are how Backblaze writes a SMART value a drive did not report.
OLD_ROWS = {
    "2016-01-01": [
        (
            "S1",
            "HGST HMS5C4040ALE640",
            "4000787030016",
            "0",
            ["100", "0", "100", "0", "95", "8760", "100", "0", "171", "35"],
        ),
        (
            "S2",
            "ST4000DM000",
            "4000787030016",
            "0",
            ["117", "148579", "100", "0", "91", "8100", "", "", "26", "26"],
        ),
        (
            "S3",
            "ST4000DM000",
            "4000787030016",
            "0",
            ["119", "220000", "100", "8", "90", "8800", "", "", "28", "28"],
        ),
    ],
    "2016-01-02": [
        (
            "S1",
            "HGST HMS5C4040ALE640",
            "4000787030016",
            "0",
            ["100", "0", "100", "0", "95", "8784", "100", "0", "171", "35"],
        ),
        (
            "S2",
            "ST4000DM000",
            "4000787030016",
            "1",
            ["117", "150000", "100", "16", "91", "8124", "", "", "26", "26"],
        ),
        (
            "S3",
            "ST4000DM000",
            "4000787030016",
            "0",
            ["119", "220100", "100", "8", "90", "8824", "", "", "28", "28"],
        ),
    ],
}
NEW_ROWS = {
    "2026-01-01": [
        (
            "S1",
            "HGST HUH721212ALN604",
            "12000138625024",
            "0",
            ["phx1", "1", "1001", "3", "17", "0"],
            ["100", "0", "100", "0", "97", "30000", "150", "40", "", ""],
        ),
        (
            "S9",
            "ST16000NM001G",
            "16000900661248",
            "0",
            ["sac2", "2", "2004", "11", "52", "0"],
            ["83", "190000", "100", "0", "70", "26000", "28", "28", "100", "123456"],
        ),
    ],
    "2026-01-02": [
        (
            "S1",
            "HGST HUH721212ALN604",
            "12000138625024",
            "1",
            ["phx1", "1", "1001", "3", "17", "0"],
            ["100", "0", "100", "24", "97", "30024", "150", "40", "", ""],
        ),
        (
            "S9",
            "ST16000NM001G",
            "16000900661248",
            "0",
            ["sac2", "2", "2004", "11", "52", "0"],
            ["83", "190100", "100", "0", "70", "26024", "28", "28", "100", "123480"],
        ),
    ],
}

OLD_RANGE = (date(2016, 1, 1), date(2016, 1, 2))
NEW_RANGE = (date(2026, 1, 1), date(2026, 1, 2))
FULL_RANGE = (OLD_RANGE[0], NEW_RANGE[1])
VOLATILE = {"_run_id", "_ingested_at"}


def _write_landing(root: Path) -> None:
    old, new = root / "2016Q1", root / "2026Q1"
    old.mkdir(parents=True)
    new.mkdir(parents=True)
    for day, rows in OLD_ROWS.items():
        lines = [",".join(OLD_HEADER)]
        lines += [",".join([day, s, m, c, f, *smart]) for s, m, c, f, smart in rows]
        (old / f"{day}.csv").write_text("\n".join(lines) + "\n", encoding="utf-8")
    for day, rows in NEW_ROWS.items():
        lines = [",".join(NEW_HEADER)]
        lines += [
            ",".join([day, s, m, c, f, *loc, *smart]) for s, m, c, f, loc, smart in rows
        ]
        (new / f"{day}.csv").write_text("\n".join(lines) + "\n", encoding="utf-8")


def _load(spark, landing, lake, reports, ranges):
    return [
        run(
            spark,
            landing=landing,
            lake=lake,
            start=start,
            end=end,
            report_dir=reports,
        )
        for start, end in ranges
    ]


LOAD_PLANS = {
    "old_then_new": (OLD_RANGE, NEW_RANGE),
    "new_then_old": (NEW_RANGE, OLD_RANGE),
    "one_batch": (FULL_RANGE,),
    "old_only": (OLD_RANGE,),
    "new_only": (NEW_RANGE,),
}


@pytest.fixture(scope="module")
def lakes(spark, tmp_path_factory):
    base = tmp_path_factory.mktemp("drift")
    landing = base / "landing"
    _write_landing(landing)
    reports = {}
    for name, ranges in LOAD_PLANS.items():
        reports[name] = _load(spark, landing, base / name, base / "reports", ranges)
    return {name: base / name for name in LOAD_PLANS}, reports


def _rows(df, drop=()):
    cols = sorted(c for c in df.columns if c not in drop)
    return sorted(
        (tuple(r) for r in df.select(*cols).collect()),
        key=lambda row: tuple("" if v is None else str(v) for v in row),
    ), cols


def _same(spark, lakes, table, drop=()):
    a, cols_a = _rows(read(spark, lakes["old_then_new"], table), drop)
    for other in ("new_then_old", "one_batch"):
        b, cols_b = _rows(read(spark, lakes[other], table), drop)
        assert cols_b == cols_a, f"{table}: columns differ in {other}"
        assert b == a, f"{table}: rows differ in {other}"
    return a, cols_a


def test_every_load_completes(lakes):
    _, reports = lakes
    for name, runs in reports.items():
        assert all(r["status"] == "complete" for r in runs), name
    # Nothing is quarantined: both header shapes are valid input.
    for name in ("old_then_new", "new_then_old"):
        assert [r["silver"] for r in reports[name]] in (
            [{"accepted": 6}, {"accepted": 4}],
            [{"accepted": 4}, {"accepted": 6}],
        )
    assert reports["one_batch"][0]["silver"] == {"accepted": 10}


def test_bronze_keeps_every_column_in_any_order(spark, lakes):
    paths, _ = lakes
    rows, cols = _same(spark, paths, "bronze.drive_days_raw", VOLATILE)
    assert len(rows) == 10
    # Nothing dropped or renamed: the union of both headers, as strings.
    assert set(OLD_HEADER) | set(NEW_HEADER) <= set(cols)
    bronze = read(spark, paths["new_then_old"], "bronze.drive_days_raw")
    types = dict(bronze.dtypes)
    assert all(types[c] == "string" for c in set(OLD_HEADER) | set(NEW_HEADER))

    old = bronze.where("snapshot_date < '2020-01-01'")
    new = bronze.where("snapshot_date >= '2020-01-01'")
    for col in LOCATION + ["smart_242_normalized", "smart_242_raw"]:
        assert old.where(f"`{col}` IS NOT NULL").count() == 0, col
    for col in LOCATION:
        assert new.where(f"`{col}` IS NULL").count() == 0, col
    # S9 reports smart_242; S1 leaves it blank, which bronze reads as null.
    assert {
        r.serial_number
        for r in new.where("smart_242_raw IS NOT NULL")
        .select("serial_number")
        .collect()
    } == {"S9"}
    for col in ("smart_13_normalized", "smart_13_raw"):
        assert new.where(f"`{col}` IS NOT NULL").count() == 0, col
    assert {r.datacenter for r in new.select("datacenter").collect()} == {
        "phx1",
        "sac2",
    }


def test_manifest_records_both_header_shapes(spark, lakes):
    paths, _ = lakes
    _same(spark, paths, "ops.ingest_manifest", {"run_id", "ingested_at"})
    manifest = read(spark, paths["old_then_new"], "ops.ingest_manifest")
    assert manifest.count() == 4
    assert manifest.select("header_hash").distinct().count() == 2
    assert sorted(r.row_count for r in manifest.collect()) == [2, 2, 3, 3]


def test_silver_is_identical_in_any_order(spark, lakes):
    paths, _ = lakes
    days, _ = _same(spark, paths, "silver.drive_days")
    assert len(days) == 10
    _same(spark, paths, "silver.quarantine")
    _same(spark, paths, "silver.dim_drive")

    smart = read(spark, paths["new_then_old"], "silver.smart_readings")
    _same(spark, paths, "silver.smart_readings")
    assert smart.where("normalized IS NULL AND raw IS NULL").count() == 0
    by_attr = {
        r.attribute_id: (r.lo, r.hi)
        for r in smart.groupBy("attribute_id")
        .agg(F.min("snapshot_date").alias("lo"), F.max("snapshot_date").alias("hi"))
        .collect()
    }
    # An attribute one era lacks simply has no readings there.
    assert by_attr[13] == (date(2016, 1, 1), date(2016, 1, 2))
    assert by_attr[242] == (date(2026, 1, 1), date(2026, 1, 2))
    assert by_attr[9] == (date(2016, 1, 1), date(2026, 1, 2))
    # Blank SMART values in 2016 rows are absent, not zero.
    assert smart.where("attribute_id = 13 AND serial_number = 'S2'").count() == 0
    # S1 reports smart_242 as blank in 2026, so it has no reading for it.
    assert smart.where("attribute_id = 242 AND serial_number = 'S1'").count() == 0


def test_serial_seen_in_both_eras_gets_two_versions(spark, lakes):
    paths, _ = lakes
    versions = (
        read(spark, paths["new_then_old"], "silver.dim_drive")
        .where("serial_number = 'S1'")
        .orderBy("valid_from")
        .collect()
    )
    assert [(v.model, v.valid_from, v.valid_to_exclusive) for v in versions] == [
        ("HGST HMS5C4040ALE640", date(2016, 1, 1), date(2026, 1, 1)),
        ("HGST HUH721212ALN604", date(2026, 1, 1), None),
    ]
    assert versions[1].failure_date == date(2026, 1, 2)


def test_gold_is_identical_and_each_quarter_is_unaffected(spark, lakes):
    paths, _ = lakes
    gold, cols = _same(spark, paths, "gold.afr_quarterly")
    _same(spark, paths, "gold.fleet_daily")
    combined = read(spark, paths["old_then_new"], "gold.afr_quarterly")
    assert {r.quarter_start for r in combined.collect()} == {
        date(2016, 1, 1),
        date(2026, 1, 1),
    }
    # Loading the other era changes nothing in a quarter's numbers.
    for lake, quarter in (("old_only", "2016-01-01"), ("new_only", "2026-01-01")):
        alone, alone_cols = _rows(read(spark, paths[lake], "gold.afr_quarterly"))
        assert alone_cols == cols
        mixed, _ = _rows(combined.where(f"quarter_start = '{quarter}'"))
        assert mixed == alone, lake

    q2016 = {
        r.model: (r.drive_days, r.failures, r.loaded_days)
        for r in combined.where("quarter_start = '2016-01-01'").collect()
    }
    assert q2016 == {"HMS5C4040ALE640": (2, 0, 2), "ST4000DM000": (4, 1, 2)}
    q2026 = {
        r.model: (r.drive_days, r.failures)
        for r in combined.where("quarter_start = '2026-01-01'").collect()
    }
    assert q2026 == {"HUH721212ALN604": (2, 1), "ST16000NM001G": (2, 0)}
