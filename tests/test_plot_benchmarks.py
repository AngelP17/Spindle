"""Unit tests for scripts/plot_benchmarks.py summary logic (no matplotlib needed)."""

import csv
import importlib.util
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "plot_benchmarks.py"
spec = importlib.util.spec_from_file_location("plot_benchmarks", SCRIPT)
pb = importlib.util.module_from_spec(spec)
sys.modules["plot_benchmarks"] = pb
spec.loader.exec_module(pb)

HEADER = ["run_id", "days", "layer", "repeat", "wall_s", "peak_rss_bytes",
          "disk_spilled_bytes", "rows_in", "input_files", "status"]


def write(tmp_path, rows):
    path = tmp_path / "results.csv"
    with path.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=HEADER)
        w.writeheader()
        for r in rows:
            w.writerow({k: r.get(k, "") for k in HEADER})
    return path


def run(run_id, days, repeat, walls, rss=1, spill=0, status="ok"):
    return [
        {"run_id": run_id, "days": days, "layer": layer, "repeat": repeat,
         "wall_s": wall, "peak_rss_bytes": rss, "disk_spilled_bytes": spill,
         "rows_in": 100 * days, "input_files": days,
         "status": status if layer == "gold" else "ok"}
        for layer, wall in zip(("bronze", "silver", "gold"), walls, strict=True)
    ]


def test_warmup_ignored_and_totals_summed(tmp_path):
    rows = run("w", 1, 0, (100, 100, 100)) + run("a", 1, 1, (1, 2, 3)) + run("b", 1, 2, (1, 2, 5))
    sizes = pb.summarize(pb.load(write(tmp_path, rows)))
    (s,) = sizes
    assert s.total_wall.n == 2
    assert s.total_wall.median == pytest.approx(7.0)
    assert s.layer_wall["gold"].median == pytest.approx(4.0)


def test_noise_flag_over_15_percent(tmp_path):
    rows = run("a", 7, 1, (10, 10, 10)) + run("b", 7, 2, (10, 10, 20)) + run("c", 7, 3, (10, 10, 10))
    (s,) = pb.summarize(pb.load(write(tmp_path, rows)))
    assert s.total_wall.noisy
    assert "noisy" in pb.markdown([s])


def test_failed_size_stays_visible(tmp_path):
    rows = run("a", 1, 1, (1, 1, 1)) + run("b", 90, 1, (1, 1, 1), status="oom")
    sizes = pb.summarize(pb.load(write(tmp_path, rows)))
    failed = [s for s in sizes if s.days == 90][0]
    assert failed.total_wall is None
    assert "gold: oom" in pb.markdown(sizes)


def test_missing_memory_and_spill_are_not_shown_as_zero(tmp_path):
    rows = run("a", 1, 1, (1, 1, 1), rss="", spill="")
    (s,) = pb.summarize(pb.load(write(tmp_path, rows)))
    assert s.peak_rss is None and s.disk_spill is None
    assert "| n/a | n/a |" in pb.markdown([s])
    rows = run("a", 1, 1, (1, 1, 1), rss=5, spill=0)
    (s,) = pb.summarize(pb.load(write(tmp_path, rows)))
    assert s.disk_spill.median == 0


def test_peak_rss_is_max_and_spill_is_sum(tmp_path):
    rows = run("a", 31, 1, (1, 1, 1), rss=5, spill=2)
    rows[1]["peak_rss_bytes"] = 9
    (s,) = pb.summarize(pb.load(write(tmp_path, rows)))
    assert s.peak_rss.median == 9
    assert s.disk_spill.median == 6
