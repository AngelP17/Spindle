import csv
import os
import platform
import subprocess
import sys
import time
from datetime import date

import pytest

from spindle import bench
from spindle.cli import demo_data

META = {"git_sha": "abc", "host_label": "test", "start_date": "2026-01-01", "smart": "skipped"}
SIZE = {"days": 1, "input_files": 1, "input_bytes": 10, "rows_in": 3}


def test_count_rows_handles_missing_final_newline(tmp_path):
    a, b = tmp_path / "a.csv", tmp_path / "b.csv"
    a.write_text("h\n1\n2\n")
    b.write_text("h\n1\n2")
    assert bench.count_rows(a) == bench.count_rows(b) == 2


@pytest.mark.skipif(platform.system() != "Linux", reason="reads /proc")
def test_tree_rss_counts_child_processes():
    alone = bench.tree_rss(os.getpid())
    child = subprocess.Popen(
        [sys.executable, "-c", "import time; x = bytearray(64 * 1024 * 1024); time.sleep(5)"]
    )
    try:
        for _ in range(50):
            grown = bench.tree_rss(os.getpid())
            if grown - alone > 48 * 1024 * 1024:
                break
            time.sleep(0.1)
        assert grown - alone > 48 * 1024 * 1024
    finally:
        child.kill()
        child.wait()


def test_select_inputs_requires_every_day(tmp_path):
    demo_data(tmp_path)
    assert len(bench.select_inputs(tmp_path, date(2025, 12, 31), 3)) == 3
    with pytest.raises(SystemExit, match="Need 4 daily CSVs"):
        bench.select_inputs(tmp_path, date(2025, 12, 31), 4)


def test_rows_for_failed_run_mark_unreached_layers():
    result = {
        "status": "failed in silver: OutOfMemoryError: Java heap space",
        "layers": {
            "bronze": {"wall_s": 1.5, "rows_out": 3, "output_bytes": 9, "status": "ok"},
            "silver": {"status": "failed in silver: OutOfMemoryError: Java heap space"},
        },
        "eventlog": {"bronze": {"disk_spilled_bytes": 5}, "_unattributed": {"disk_spilled_bytes": 1}},
    }
    rows = bench.rows_for_run(META, SIZE, 1, "r1", result)
    by_layer = {r["layer"]: r for r in rows}
    assert by_layer["bronze"]["status"] == "ok"
    assert by_layer["gold"]["status"] == "not run"
    assert by_layer["total"]["status"].startswith("failed in silver")
    assert by_layer["total"]["wall_s"] == ""
    assert by_layer["total"]["disk_spilled_bytes"] == 6


def test_what_was_not_measured_stays_blank():
    layer = {"wall_s": 1.0, "peak_rss_bytes": 0, "output_bytes": 9, "status": "ok"}
    result = {
        "status": "ok",
        "peak_rss_bytes": 0,
        "layers": {name: dict(layer) for name in bench.LAYERS},
        "warnings": ["event log: no log found"],
    }
    for row in bench.rows_for_run(META, SIZE, 1, "r1", result):
        assert row["peak_rss_bytes"] == ""
        for column in bench.SPILL_COLUMNS:
            assert row[column] == "", (row["layer"], column)


def test_append_rows_refuses_other_columns(tmp_path):
    out = tmp_path / "r.csv"
    out.write_text("a,b\n")
    with pytest.raises(SystemExit, match="different columns"):
        bench.append_rows(out, [])


def test_bench_end_to_end_on_fixture(tmp_path):
    """One real child run on the synthetic fixture: rows, layers, metrics, cleanup."""
    landing, out, work = tmp_path / "landing", tmp_path / "out.csv", tmp_path / "work"
    demo_data(landing)
    bench.main([
        "--landing", str(landing), "--start", "2025-12-31", "--sizes", "3",
        "--repeats", "1", "--warmup", "0", "--out", str(out), "--work", str(work),
    ])
    rows = list(csv.DictReader(out.open()))
    assert [r["layer"] for r in rows] == ["bronze", "silver", "gold", "total"]
    assert {r["status"] for r in rows} == {"ok"}
    by_layer = {r["layer"]: r for r in rows}
    assert by_layer["bronze"]["rows_in"] == "7"
    assert by_layer["silver"]["rows_out"] == "6"
    total = by_layer["total"]
    walls = sum(float(by_layer[x]["wall_s"]) for x in ("bronze", "silver", "gold"))
    assert float(total["wall_s"]) == pytest.approx(walls, abs=0.01)
    if platform.system() == "Linux":
        assert int(total["peak_rss_bytes"]) > 0
    assert int(total["shuffle_write_bytes"]) > 0
    assert not (work / "runs").exists()
