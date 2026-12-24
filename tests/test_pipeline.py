from datetime import date, timedelta
from zipfile import ZipFile

import pytest
from pyspark.sql import functions as F

from spindle.cli import demo_data, run
from spindle.features import failure_features
from spindle.fetch import extract
from spindle.reconcile import compare
from spindle.tables import read


def test_end_to_end_cross_quarter_and_rerun(spark, tmp_path):
    landing, lake = tmp_path / "landing", tmp_path / "lake"
    demo_data(landing)
    settings = {
        "landing": landing,
        "lake": lake,
        "start": date(2025, 12, 31),
        "end": date(2026, 1, 2),
        "report_dir": tmp_path / "reports",
        "build_features": True,
    }
    a = run(spark, **settings)
    b = run(spark, **settings)
    assert a["silver"] == b["silver"] == {"accepted": 6, "invalid_capacity": 1}
    assert b["bronze"]["new_rows"] == 0
    assert len(list(settings["report_dir"].glob("*.json"))) == 2
    assert read(spark, lake, "silver.drive_days").count() == 6
    assert read(spark, lake, "silver.quarantine").first().reason == "invalid_capacity"
    s = read(spark, lake, "silver.smart_readings")
    assert s.where("attribute_id = 5").count() == 4
    assert s.where("attribute_id = 9").count() == 6
    versions = (
        read(spark, lake, "silver.dim_drive")
        .where("serial_number = 'A'")
        .orderBy("valid_from")
        .collect()
    )
    assert [v.capacity_bytes for v in versions] == [100, 110]
    assert versions[0].valid_to_exclusive == date(2026, 1, 2)
    assert versions[1].failure_date == date(2026, 1, 2)
    afr = (
        read(spark, lake, "gold.afr_quarterly")
        .where("quarter_start = '2026-01-01' AND model = 'M1'")
        .first()
    )
    assert (afr.drive_days, afr.failures, afr.loaded_days, afr.complete_quarter) == (
        2,
        1,
        2,
        False,
    )
    assert afr.afr_pct == 18250
    assert read(spark, lake, "ops.dq_results").where("status = 'fail'").count() == 2


def test_rerun_replaces_rows_the_current_rules_no_longer_give(
    spark, tmp_path, monkeypatch
):
    from spindle import silver

    landing, lake = tmp_path / "landing", tmp_path / "lake"
    demo_data(landing)
    start, end = date(2025, 12, 31), date(2026, 1, 2)
    settings = {"landing": landing, "lake": lake, "report_dir": tmp_path / "reports"}
    run(spark, **settings, start=start, end=end)
    before = read(spark, lake, "silver.drive_days").where("serial_number = 'A'").count()
    assert before == 3

    accepts_all = silver.classify

    def rejects_drive_a(bronze):
        rows = accepts_all(bronze)
        return rows.withColumn(
            "reason",
            F.when(F.col("serial") == "A", "missing_model").otherwise(F.col("reason")),
        )

    # Only the last two days are rebuilt, so the first day keeps its row.
    monkeypatch.setattr(silver, "classify", rejects_drive_a)
    run(spark, **settings, start=date(2026, 1, 1), end=end)
    for table in ("silver.drive_days", "silver.smart_readings"):
        days = {
            r.snapshot_date
            for r in read(spark, lake, table).where("serial_number = 'A'").collect()
        }
        assert days == {start}, table
    quarantine = read(spark, lake, "silver.quarantine")
    assert quarantine.where("reason = 'missing_model'").count() == 2

    monkeypatch.undo()
    run(spark, **settings, start=start, end=end)
    assert read(spark, lake, "silver.drive_days").count() == 6
    quarantine = read(spark, lake, "silver.quarantine")
    assert [r.reason for r in quarantine.collect()] == ["invalid_capacity"]


def test_reconciliation_distinguishes_difference_partial_and_missing(spark):
    ref = spark.createDataFrame(
        [
            (date(2026, 1, 1), model, 123, 20_000, 2, 3.65)
            for model in ["M1", "M2", "M3", "M4", "M5"]
        ],
        "quarter_start date, model string, published_drive_count long, published_drive_days long, "
        "published_failures long, published_afr_pct double",
    )
    obs = spark.createDataFrame(
        [
            (date(2026, 1, 1), "M1", 119, 123, 20_000, 2, 3.65, True),
            (date(2026, 1, 1), "M2", 123, 123, 20_000, 2, 3.65, False),
            (date(2026, 1, 1), "M3", 123, 123, 20_001, 2, 3.65, True),
            (date(2026, 1, 1), "M5", 123, 124, 20_000, 2, 3.65, True),
        ],
        "quarter_start date, model string, quarter_end_count long, quarter_drive_count long, drive_days long, "
        "failures long, afr_pct double, complete_quarter boolean",
    )
    assert {r.model: r.outcome for r in compare(obs, ref).collect()} == {
        "M1": "match",
        "M2": "partial_quarter",
        "M3": "difference",
        "M4": "missing_model",
        "M5": "difference",
    }


def test_feature_delta_and_right_censoring(spark):
    d = date(2026, 1, 1)
    rows = [(d + timedelta(days=n), "S", "M", int(n == 38)) for n in range(39)]
    days = spark.createDataFrame(
        rows, "snapshot_date date, serial_number string, model string, failure int"
    )
    smart = spark.createDataFrame(
        [(x[0], "S", 9, n) for n, x in enumerate(rows)],
        "snapshot_date date, serial_number string, attribute_id int, raw long",
    )
    vals = {r.snapshot_date: r for r in failure_features(days, smart).collect()}
    assert vals[d].failed_within_30d == 0 and vals[d].raw_delta_7d is None
    assert vals[d + timedelta(days=8)].failed_within_30d == 1
    assert vals[d + timedelta(days=30)].raw_delta_30d == 30
    assert d + timedelta(days=38) not in vals
    truncated = days.where("snapshot_date < '2026-01-20'")
    assert (
        failure_features(truncated, smart)
        .where("failed_within_30d IS NOT NULL")
        .count()
        == 0
    )


def test_extract_date_filter_and_duplicate_guard(tmp_path):
    archive = tmp_path / "data.zip"
    with ZipFile(archive, "w") as z:
        z.writestr("q/2026-01-01.csv", "one")
        z.writestr("q/2026-01-02.csv", "two")
        z.writestr("__MACOSX/2026-01-01.csv", "junk")
    assert extract(
        archive, tmp_path / "landing", date(2026, 1, 2), date(2026, 1, 2)
    ) == ["2026-01-02.csv"]
    assert (tmp_path / "landing" / "2026-01-02.csv").read_text() == "two"
    with ZipFile(archive, "a") as z:
        z.writestr("other/2026-01-01.csv", "duplicate")
    with pytest.raises(ValueError, match="Duplicate"):
        extract(archive, tmp_path / "new")


def test_classification_quarantines_every_duplicate_and_bad_core_values(spark):
    from spindle.silver import classify

    d = date(2026, 1, 1)
    rows = [
        ("2026-01-01", "A", "M", "10", "0", d),
        ("2026-01-01", " A ", "M", "10", "0", d),
        ("nonsense", "B", "M", "10", "0", d),
        ("2026-01-02", "C", "M", "10", "0", d),
        ("2026-01-01", "D", "M", "10", "2", d),
        ("2026-01-01", "", "M", "10", "0", d),
        ("2026-01-01", "E", "M", "10", "0", d),
    ]
    columns = (
        "date string, serial_number string, model string, capacity_bytes string, "
        "failure string, snapshot_date date"
    )
    counts = {
        r.reason: r["count"]
        for r in classify(spark.createDataFrame(rows, columns))
        .groupBy("reason")
        .count()
        .collect()
    }
    assert counts == {
        "duplicate_drive_day": 2,
        "invalid_date": 1,
        "date_file_mismatch": 1,
        "invalid_failure": 1,
        "missing_serial": 1,
        None: 1,
    }


def test_report_model_normalization_is_scoped(spark):
    from spindle.gold import publisher_models

    raw = [
        "HGST HUH721212ALE604",
        "TOSHIBA MG08ACA16TA",
        "WDC WUH722222ALE6L4",
        "WUH722222ALE6L4",
        "Seagate BarraCuda 120 SSD ZA250CM10003",
        "M1",
    ]
    df = spark.createDataFrame(
        [(i, m) for i, m in enumerate(raw)], "idx int, model string"
    )
    assert [r.model for r in publisher_models(df).orderBy("idx").collect()] == [
        "HUH721212ALE604",
        "MG08ACA16TA",
        "WUH722222ALE6L4",
        "WUH722222ALE6L4",
        "Seagate BarraCuda 120 SSD ZA250CM10003",
        "M1",
    ]
