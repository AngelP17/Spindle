from pathlib import Path

from spindle.bronze import ingest
from spindle.spark import get_spark

HEADER_A = (
    "date,serial_number,model,capacity_bytes,failure,smart_9_normalized,smart_9_raw"
)
HEADER_B = HEADER_A + ",smart_5_normalized,smart_5_raw"


def _write(landing: Path) -> None:
    landing.mkdir(parents=True)
    (landing / "2026-01-01.csv").write_text(
        f"{HEADER_A}\n2026-01-01,S1,M1,100,0,98,1\n2026-01-01,S2,M2,100,0,99,1\n"
    )
    (landing / "2026-01-02.csv").write_text(
        f"{HEADER_A}\n2026-01-02,S1,M1,100,1,98,2\n2026-01-02,S2,M2,100,0,99,2\n"
    )
    (landing / "2026-01-03.csv").write_text(
        f"{HEADER_B}\n2026-01-03,S2,M2,100,0,99,3,100,0\n"
    )


def test_bronze_is_idempotent_and_handles_schema_drift(tmp_path: Path) -> None:
    landing, lake = tmp_path / "landing", tmp_path / "lake"
    _write(landing)
    ingest(landing, lake)
    ingest(landing, lake)  # rerun must add nothing

    spark = get_spark("spindle-test")
    bronze = spark.read.format("delta").load(str(lake / "bronze" / "drive_days_raw"))
    manifest = spark.read.format("delta").load(str(lake / "ops" / "ingest_manifest"))

    assert bronze.count() == 5
    assert manifest.count() == 3
    assert {"smart_5_normalized", "smart_5_raw"} <= set(bronze.columns)
    assert (
        bronze.where("snapshot_date = '2026-01-01' AND smart_5_raw IS NOT NULL").count()
        == 0
    )


def test_crash_after_append_recovers_without_duplicates(spark, monkeypatch, tmp_path):
    import pytest

    from spindle import bronze

    landing, lake = tmp_path / "landing", tmp_path / "lake"
    _write(landing)
    original = bronze.record_manifest

    def crash(*args):
        raise OSError("manifest unavailable after bronze commit")

    monkeypatch.setattr(bronze, "record_manifest", crash)
    with pytest.raises(OSError, match="manifest unavailable"):
        ingest(landing, lake, spark=spark)
    assert (
        spark.read.format("delta").load(str(lake / "bronze" / "drive_days_raw")).count()
        == 5
    )

    monkeypatch.setattr(bronze, "record_manifest", original)
    result = ingest(landing, lake, spark=spark)
    assert result["recovered_files"] == 3
    assert result["new_rows"] == 0
    assert (
        spark.read.format("delta").load(str(lake / "bronze" / "drive_days_raw")).count()
        == 5
    )
    assert (
        spark.read.format("delta").load(str(lake / "ops" / "ingest_manifest")).count()
        == 3
    )
    (landing / "2026-01-01.csv").write_text(
        HEADER_A + "\n2026-01-01,S9,M9,100,0,98,1\n"
    )
    with pytest.raises(ValueError, match="Source 2026-01-01.csv changed"):
        ingest(landing, lake, spark=spark)
