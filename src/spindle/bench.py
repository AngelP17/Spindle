"""Benchmark the Bronze to Gold pipeline at several input sizes.

Each measured run is a fresh Python process with a fresh, empty lake, so Spark
starts cold while the OS file cache stays warm. Inside a run, bronze, silver
and gold are timed separately and tagged as Spark job groups, so the event log
can split spill, shuffle and JVM peaks per layer. Results append to one CSV
row per run and layer, plus a ``total`` row per run. See docs/benchmarks.md.

    python -m spindle.bench --archive data/archives/2026Q1.zip \
        --sizes 1,7,31,90 --repeats 3 --host-label my-machine

Linux only for memory sampling (it reads /proc); WSL2 counts as Linux.
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import platform
import shutil
import signal
import subprocess
import sys
import threading
import time
from collections import defaultdict
from datetime import date, timedelta
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from uuid import uuid4

LAYERS = ("bronze", "silver", "gold")
META_GROUP = "bench_meta"
COLUMNS = [
    "run_id",
    "git_sha",
    "host_label",
    "power_mode",
    "logical_cpus",
    "wsl_mem_gb",
    "java_version",
    "spark_version",
    "delta_version",
    "spark_master",
    "driver_memory",
    "shuffle_partitions",
    "days",
    "input_files",
    "input_bytes",
    "rows_in",
    "rows_out",
    "layer",
    "repeat",
    "wall_s",
    "peak_rss_bytes",
    "jvm_heap_peak_bytes",
    "jvm_rss_peak_bytes",
    "memory_spilled_bytes",
    "disk_spilled_bytes",
    "shuffle_write_bytes",
    "shuffle_read_bytes",
    "output_bytes",
    "status",
    "start_date",
    "smart",
    "reference_check",
]
SPILL_COLUMNS = (
    "memory_spilled_bytes",
    "disk_spilled_bytes",
    "shuffle_write_bytes",
    "shuffle_read_bytes",
)


# ---------------------------------------------------------------- measurement


def _children_by_parent() -> dict[int, list[int]]:
    children: dict[int, list[int]] = defaultdict(list)
    for entry in os.scandir("/proc"):
        if not entry.name.isdigit():
            continue
        try:
            with open(f"/proc/{entry.name}/stat", encoding="utf-8") as f:
                stat = f.read()
        except OSError:
            continue
        ppid = int(stat.rsplit(")", 1)[1].split()[1])
        children[ppid].append(int(entry.name))
    return children


def tree_rss(root: int) -> int | None:
    """Resident memory in bytes of a process and all its descendants (Linux)."""
    if not Path("/proc/self/statm").exists():
        return None
    page = os.sysconf("SC_PAGE_SIZE")
    children = _children_by_parent()
    total, stack, seen = 0, [root], set()
    while stack:
        pid = stack.pop()
        if pid in seen:
            continue
        seen.add(pid)
        try:
            with open(f"/proc/{pid}/statm", encoding="utf-8") as f:
                total += int(f.read().split()[1]) * page
        except OSError:
            continue
        stack.extend(children.get(pid, ()))
    return total


class RssSampler(threading.Thread):
    """Samples this process tree's RSS and keeps the peak overall and per layer."""

    def __init__(self, interval: float = 0.25):
        super().__init__(daemon=True)
        self.interval = interval
        self.root = os.getpid()
        self.peak = 0
        self.layer_peaks: dict[str, int] = {}
        self.current: str | None = None
        self._stop_event = threading.Event()
        self._lock = threading.Lock()

    def sample(self) -> None:
        rss = tree_rss(self.root)
        if rss is None:
            return
        with self._lock:
            self.peak = max(self.peak, rss)
            if self.current:
                self.layer_peaks[self.current] = max(
                    self.layer_peaks.get(self.current, 0), rss
                )

    def mark(self, layer: str | None) -> None:
        self.sample()
        with self._lock:
            self.current = layer
        self.sample()

    def run(self) -> None:
        while not self._stop_event.wait(self.interval):
            self.sample()

    def stop(self) -> None:
        self._stop_event.set()
        self.join(timeout=5)
        self.sample()


def dir_bytes(path: Path) -> int:
    total = 0
    for root, _, files in os.walk(path):
        for name in files:
            try:
                total += os.stat(os.path.join(root, name)).st_size
            except OSError:
                pass
    return total


def count_rows(path: Path) -> int:
    """Data rows in a CSV: newlines minus the header line."""
    lines, last = 0, b"\n"
    with path.open("rb") as f:
        while chunk := f.read(8 * 1024 * 1024):
            lines += chunk.count(b"\n")
            last = chunk[-1:]
    if last != b"\n":
        lines += 1
    return max(lines - 1, 0)


# ---------------------------------------------------------------- child run


def _write_json(path: Path, data: dict) -> None:
    partial = path.with_suffix(".part")
    partial.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
    partial.replace(path)


def child(spec_path: Path) -> int:
    """One measured run. Writes its result JSON after every layer."""
    spec = json.loads(spec_path.read_text(encoding="utf-8"))
    result_path = Path(spec["result"])
    lake, events = Path(spec["lake"]), Path(spec["events"])
    start, end = date.fromisoformat(spec["start"]), date.fromisoformat(spec["end"])
    events.mkdir(parents=True, exist_ok=True)
    result: dict = {"status": "ok", "layers": {}, "spark": {}}
    sampler = RssSampler()
    sampler.start()
    spark, current = None, "spark_start"
    try:
        from spindle import gold, silver
        from spindle.bronze import ingest
        from spindle.eventlog import EVENT_LOG_CONF
        from spindle.spark import get_spark
        from spindle.tables import read

        conf = {**EVENT_LOG_CONF, "spark.eventLog.dir": events.resolve().as_uri()}
        spark = get_spark("spindle-bench", conf)
        sc = spark.sparkContext
        sc_conf = sc.getConf()
        result["spark"] = {
            "spark_master": sc.master,
            "driver_memory": sc_conf.get("spark.driver.memory", ""),
            "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
            "java_version": sc._jvm.System.getProperty("java.version"),
            "spark_version": spark.version,
        }
        sc.setJobGroup(META_GROUP, "benchmark bookkeeping")
        attrs = set(spec["smart"]) if spec["smart"] else None
        skip_smart = not spec["smart"]
        before = dir_bytes(lake) if lake.exists() else 0

        def timed(name, fn):
            nonlocal before, current
            current = name
            sc.setJobGroup(name, f"spindle {name}")
            sampler.mark(name)
            t0 = time.perf_counter()
            out = fn()
            wall = time.perf_counter() - t0
            sampler.mark(None)
            sc.setJobGroup(META_GROUP, "benchmark bookkeeping")
            size = dir_bytes(lake)
            result["layers"][name] = {
                "wall_s": round(wall, 3),
                "peak_rss_bytes": sampler.layer_peaks.get(name, 0),
                "output_bytes": size - before,
                "status": "ok",
            }
            before = size
            _write_json(result_path, result)
            return out

        b = timed("bronze", lambda: ingest(Path(spec["landing"]), lake, spark=spark, start=start, end=end))
        result["layers"]["bronze"].update(rows_out=b["new_rows"], input_files=b["files"])
        s = timed(
            "silver",
            lambda: silver.build(spark, lake, start, end, attrs, skip_smart, uuid4().hex),
        )
        result["layers"]["silver"].update(rows_in=b["new_rows"], rows_out=s.get("accepted", 0))
        timed("gold", lambda: gold.build(spark, lake))
        result["layers"]["gold"].update(
            rows_in=s.get("accepted", 0),
            rows_out=read(spark, lake, "gold.afr_quarterly").count(),
        )
        current = "reference_check"
        if spec.get("reference"):
            from spindle.reconcile import compare, load_reference

            outcomes = (
                compare(
                    read(spark, lake, "gold.afr_quarterly"),
                    load_reference(spark, Path(spec["reference"])),
                )
                .groupBy("outcome")
                .count()
                .collect()
            )
            result["reference_check"] = ";".join(
                f"{r.outcome}={r['count']}" for r in sorted(outcomes, key=lambda r: r.outcome)
            )
    except Exception as e:  # recorded in the result; the exit code says it failed
        message = " ".join(str(e).split())[:200]
        result["status"] = f"failed in {current}: {type(e).__name__}: {message}"
        if current in LAYERS:
            result["layers"].setdefault(current, {})["status"] = result["status"]
    finally:
        if spark is not None:
            try:
                spark.stop()
            except Exception as e:
                result.setdefault("warnings", []).append(f"spark.stop: {e}")
        sampler.stop()
        result["peak_rss_bytes"] = sampler.peak
        try:
            from spindle.eventlog import find_log, summarize

            result["eventlog"] = summarize(find_log(events))
        except Exception as e:  # noqa: BLE001
            result.setdefault("warnings", []).append(f"event log: {e}")
        _write_json(result_path, result)
    return 0 if result["status"] == "ok" else 1


# ---------------------------------------------------------------- parent


def _git_sha() -> str:
    try:
        sha = subprocess.run(
            ["git", "rev-parse", "--short=12", "HEAD"],
            capture_output=True, text=True, check=True,
        ).stdout.strip()
        dirty = subprocess.run(
            ["git", "status", "--porcelain", "--", "src", "pyproject.toml"],
            capture_output=True, text=True, check=True,
        ).stdout.strip()
        return sha + ("-dirty" if dirty else "")
    except (OSError, subprocess.CalledProcessError):
        return "unknown"


def _mem_gb() -> str:
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            if line.startswith("MemTotal:"):
                return f"{int(line.split()[1]) / 1024**2:.1f}"
    except OSError:
        pass
    return ""


def _version(package: str) -> str:
    try:
        return version(package)
    except PackageNotFoundError:
        return ""


def select_inputs(landing: Path, start: date, days: int) -> list[Path]:
    from spindle.bronze import find_daily_files

    end = start + timedelta(days=days - 1)
    chosen = [
        p for p in find_daily_files(landing) if start <= date.fromisoformat(p.stem) <= end
    ]
    if len(chosen) != days:
        raise SystemExit(
            f"Need {days} daily CSVs from {start} to {end} in {landing}, found {len(chosen)}"
        )
    return chosen


def rows_for_run(meta: dict, size: dict, repeat: int, run_id: str, result: dict) -> list[dict]:
    spark_meta = result.get("spark", {})
    events = result.get("eventlog", {})
    base = {
        **meta,
        "run_id": run_id,
        "java_version": spark_meta.get("java_version", ""),
        "spark_master": spark_meta.get("spark_master", meta.get("spark_master", "")),
        "driver_memory": spark_meta.get("driver_memory", meta.get("driver_memory", "")),
        "shuffle_partitions": spark_meta.get(
            "shuffle_partitions", meta.get("shuffle_partitions", "")
        ),
        "days": size["days"],
        "input_files": size["input_files"],
        "input_bytes": size["input_bytes"],
        "repeat": repeat,
        "reference_check": result.get("reference_check", ""),
    }
    rows = []
    # Without an event log nothing was measured, and blank says so where 0 would not.
    totals = {c: 0 if events else "" for c in SPILL_COLUMNS}
    jvm_heap = jvm_rss = 0
    for layer in LAYERS:
        info = result.get("layers", {}).get(layer, {})
        ev = events.get(layer, {})
        status = info.get("status", "not run")
        row = {
            **base,
            "layer": layer,
            "wall_s": info.get("wall_s", ""),
            "rows_in": size["rows_in"] if layer == "bronze" else info.get("rows_in", ""),
            "rows_out": info.get("rows_out", ""),
            "peak_rss_bytes": info.get("peak_rss_bytes") or "",
            "jvm_heap_peak_bytes": ev.get("jvm_heap_peak_bytes", ""),
            "jvm_rss_peak_bytes": ev.get("jvm_rss_peak_bytes", ""),
            "output_bytes": info.get("output_bytes", ""),
            "status": status,
        }
        for c in SPILL_COLUMNS:
            row[c] = ev.get(c, "")
            if events:
                totals[c] += int(ev.get(c, 0) or 0)
        jvm_heap = max(jvm_heap, int(ev.get("jvm_heap_peak_bytes", 0) or 0))
        jvm_rss = max(jvm_rss, int(ev.get("jvm_rss_peak_bytes", 0) or 0))
        rows.append(row)
    from spindle.eventlog import UNATTRIBUTED

    stray = events.get(UNATTRIBUTED, {})
    if events:
        for c in SPILL_COLUMNS:
            totals[c] += int(stray.get(c, 0) or 0)
    ok = result.get("status") == "ok"
    rows.append(
        {
            **base,
            "layer": "total",
            "wall_s": round(sum(float(r["wall_s"]) for r in rows), 3) if ok else "",
            "rows_in": size["rows_in"],
            "rows_out": rows[-1]["rows_out"],
            "peak_rss_bytes": result.get("peak_rss_bytes") or "",
            "jvm_heap_peak_bytes": jvm_heap or "",
            "jvm_rss_peak_bytes": jvm_rss or "",
            "output_bytes": sum(int(r["output_bytes"] or 0) for r in rows),
            "status": result.get("status", "failed: no result"),
            **totals,
        }
    )
    return rows


def append_rows(out: Path, rows: list[dict]) -> None:
    out.parent.mkdir(parents=True, exist_ok=True)
    new = not out.exists() or out.stat().st_size == 0
    if not new:
        with out.open(newline="", encoding="utf-8") as f:
            header = next(csv.reader(f), [])
        if header != COLUMNS:
            raise SystemExit(f"{out} has different columns; write to a new --out file")
    with out.open("a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=COLUMNS, extrasaction="ignore")
        if new:
            w.writeheader()
        w.writerows(rows)


def run_once(spec: dict, run_dir: Path, timeout: float | None) -> dict:
    spec_path = run_dir / "spec.json"
    spec_path.write_text(json.dumps(spec), encoding="utf-8")
    log_path = run_dir / "child.log"
    with log_path.open("w", encoding="utf-8") as log:
        proc = subprocess.Popen(
            [sys.executable, "-m", "spindle.bench", "--child", str(spec_path)],
            stdout=log, stderr=subprocess.STDOUT, start_new_session=True,
        )
        try:
            code = proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            os.killpg(proc.pid, signal.SIGKILL)
            proc.wait()
            code = f"timeout after {timeout:.0f}s"
    result_path = Path(spec["result"])
    result = json.loads(result_path.read_text()) if result_path.exists() else {}
    if code != 0 and result.get("status", "ok") == "ok":
        tail = log_path.read_text(errors="replace").strip().splitlines()[-1:] or [""]
        result["status"] = f"failed: child exit {code}: {tail[0][:160]}"
    result.setdefault("status", "failed: no result")
    return result


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--child", type=Path, help=argparse.SUPPRESS)
    source = p.add_mutually_exclusive_group()
    source.add_argument("--archive", type=Path, help="Backblaze quarterly ZIP")
    source.add_argument("--landing", type=Path, help="folder of daily CSVs")
    p.add_argument("--start", type=date.fromisoformat, default=date(2026, 1, 1))
    p.add_argument("--sizes", default="1,7,31,90", help="comma-separated day counts")
    p.add_argument("--repeats", type=int, default=3)
    p.add_argument("--warmup", type=int, default=1, help="discarded runs per size")
    p.add_argument("--out", type=Path, default=Path("benchmarks/results/local.csv"))
    p.add_argument("--work", type=Path, default=Path("tmp/bench"))
    p.add_argument("--host-label", default="unlabeled")
    p.add_argument("--power-mode", default="")
    p.add_argument("--smart", help="SMART IDs to materialize; default skips SMART")
    p.add_argument("--reference", type=Path, help="published reference CSV to check gold")
    p.add_argument("--timeout", type=float, help="seconds before a run is killed")
    p.add_argument("--keep-landing", action="store_true")
    a = p.parse_args(argv)

    if a.child:
        sys.exit(child(a.child))
    if not (a.archive or a.landing):
        p.error("give --archive or --landing")
    sizes = sorted({int(x) for x in a.sizes.split(",") if x.strip()})
    if not sizes or sizes[0] < 1 or a.repeats < 1 or a.warmup < 0:
        p.error("sizes must be positive; repeats at least 1; warmup 0 or more")
    smart = sorted({int(x) for x in a.smart.split(",")}) if a.smart else []

    work = a.work.resolve()
    work.mkdir(parents=True, exist_ok=True)
    extracted = False
    if a.archive:
        from spindle.fetch import extract

        landing = work / "landing"
        end = a.start + timedelta(days=sizes[-1] - 1)
        have = len(list(landing.glob("*.csv"))) if landing.exists() else 0
        if have != sizes[-1]:
            print(f"[bench] extracting {a.start} to {end} into {landing}", flush=True)
            extract(a.archive, landing, a.start, end)
        extracted = True
    else:
        landing = a.landing.resolve()

    meta = {
        "git_sha": _git_sha(),
        "host_label": a.host_label,
        "power_mode": a.power_mode,
        "logical_cpus": os.cpu_count() or "",
        "wsl_mem_gb": _mem_gb(),
        "spark_version": _version("pyspark"),
        "delta_version": _version("delta-spark"),
        "spark_master": os.environ.get("SPINDLE_MASTER", "local[4]"),
        "driver_memory": os.environ.get("SPINDLE_DRIVER_MEMORY", "4g"),
        "shuffle_partitions": os.environ.get("SPINDLE_SHUFFLE_PARTITIONS", "8"),
        "start_date": a.start.isoformat(),
        "smart": ",".join(map(str, smart)) or "skipped",
    }
    if platform.system() != "Linux":
        print("[bench] not Linux: peak RSS will be blank", flush=True)

    failures = 0
    try:
        for days in sizes:
            files = select_inputs(landing, a.start, days)
            size = {
                "days": days,
                "input_files": len(files),
                "input_bytes": sum(f.stat().st_size for f in files),
                "rows_in": sum(count_rows(f) for f in files),
            }
            for i in range(a.warmup + a.repeats):
                repeat = 0 if i < a.warmup else i - a.warmup + 1
                run_id = uuid4().hex[:12]
                run_dir = work / "runs" / run_id
                run_dir.mkdir(parents=True)
                spec = {
                    "landing": str(landing),
                    "lake": str(run_dir / "lake"),
                    "events": str(run_dir / "events"),
                    "result": str(run_dir / "result.json"),
                    "start": a.start.isoformat(),
                    "end": (a.start + timedelta(days=days - 1)).isoformat(),
                    "smart": smart,
                    "reference": str(a.reference.resolve()) if a.reference else None,
                }
                result = run_once(spec, run_dir, a.timeout)
                rows = rows_for_run(meta, size, repeat, run_id, result)
                append_rows(a.out, rows)
                total = rows[-1]
                label = "warm-up" if repeat == 0 else f"repeat {repeat}"
                print(
                    f"[bench] {days:>3} days {label}: {total['status']}"
                    + (f", {total['wall_s']} s" if total["wall_s"] != "" else ""),
                    flush=True,
                )
                if result["status"] == "ok":
                    shutil.rmtree(run_dir)
                else:
                    failures += 1
                    kept = work / "failed" / run_id
                    kept.mkdir(parents=True, exist_ok=True)
                    shutil.move(str(run_dir / "child.log"), kept / "child.log")
                    shutil.rmtree(run_dir)
                    print(f"[bench] log kept at {kept / 'child.log'}", flush=True)
    finally:
        if extracted and not a.keep_landing:
            shutil.rmtree(landing, ignore_errors=True)
        runs = work / "runs"
        if runs.exists() and not any(runs.iterdir()):
            runs.rmdir()
    print(f"[bench] results in {a.out}" + (f"; {failures} run(s) failed" if failures else ""))
    if failures:
        sys.exit(2)  # failed runs stay in the CSV as findings; the exit code flags them


if __name__ == "__main__":
    main()
