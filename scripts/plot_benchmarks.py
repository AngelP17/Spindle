"""Summarize Spindle benchmark results and draw the README scaling chart.

Reads the per-run, per-layer CSV that `spindle.bench` writes (one row per
run and layer, columns as in docs/plan.md M8) and produces:

* a Markdown table for the README (median wall time per layer, peak RSS,
  disk spill, noise flag), printed or written with --markdown
* a two-panel chart (PNG and/or SVG): median wall time per layer by input
  days, and peak RSS plus disk spill by input days

Rules the summary follows:

* Only rows with status "ok" count toward timings. Sizes with any other
  status are listed as failed, with the status text, so an out-of-memory
  run stays visible as a finding instead of disappearing.
* Warm-up rows (repeat "0" or "warmup") are ignored.
* If the CSV has no "total" layer row, a run's total is the sum of its
  layer wall times, and its spill is the sum of its layer spills.
* Peak RSS for a run is the maximum peak_rss_bytes over its rows.
* A size is flagged noisy when (max - min) of total wall time is more than
  15% of the median, which the plan says to rerun.

The summary needs only the standard library. matplotlib is imported only
when a chart is requested, so the table works in CI without it.

Usage:
    python scripts/plot_benchmarks.py benchmarks/results/local.csv \
        --png benchmarks/results/scaling.png \
        --svg benchmarks/results/scaling.svg \
        --markdown benchmarks/results/summary.md
"""

from __future__ import annotations

import argparse
import csv
import statistics
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path

LAYERS = ("bronze", "silver", "gold")
WARMUP = {"0", "warmup"}
NOISE_LIMIT = 0.15
GB = 1024**3

# Categorical slots 1-3 (validated all-pairs) for the layers, and two
# further slots for the memory panel. Every line is also named at its end
# (labels pushed apart so they never overlap), so color is never the only cue.
LAYER_COLORS = {"bronze": "#257de0", "silver": "#f47230", "gold": "#00b894"}
RSS_COLOR = "#6a4ce2"
SPILL_COLOR = "#ec4647"
TEXT = "#191919"
TEXT_2 = "#666666"
GRID = "#e5e5e5"


@dataclass
class Stat:
    median: float
    low: float
    high: float
    n: int

    @classmethod
    def of(cls, values: list[float]) -> Stat:
        return cls(statistics.median(values), min(values), max(values), len(values))

    @property
    def noisy(self) -> bool:
        return self.n > 1 and (self.high - self.low) > NOISE_LIMIT * self.median


@dataclass
class SizeSummary:
    days: int
    input_files: str = ""
    rows_in: str = ""
    layer_wall: dict[str, Stat] = field(default_factory=dict)
    total_wall: Stat | None = None
    peak_rss: Stat | None = None
    disk_spill: Stat | None = None
    failed: list[str] = field(default_factory=list)


def _num(value: str) -> float:
    return float(value) if value not in ("", None) else 0.0


def _measured(rows: list[dict[str, str]], column: str) -> list[float]:
    """Values of a column that were recorded. A blank is missing, not zero."""
    return [float(r[column]) for r in rows if r.get(column) not in ("", None)]


def load(path: Path) -> list[dict[str, str]]:
    with path.open(newline="") as f:
        rows = [r for r in csv.DictReader(f)]
    missing = {"run_id", "days", "layer", "repeat", "wall_s", "status"} - set(
        rows[0].keys() if rows else ()
    )
    if missing:
        raise SystemExit(f"{path}: missing columns {sorted(missing)}")
    return [r for r in rows if r["repeat"].strip().lower() not in WARMUP]


def summarize(rows: list[dict[str, str]]) -> list[SizeSummary]:
    by_days: dict[int, list[dict[str, str]]] = defaultdict(list)
    for r in rows:
        by_days[int(r["days"])].append(r)

    out = []
    for days in sorted(by_days):
        size = SizeSummary(days)
        runs: dict[str, list[dict[str, str]]] = defaultdict(list)
        for r in by_days[days]:
            if r["status"].strip().lower() != "ok":
                note = f"{r['layer']}: {r['status'].strip()}"
                if note not in size.failed:
                    size.failed.append(note)
                continue
            runs[r["run_id"]].append(r)
        # A run counts only if every one of its rows is ok.
        bad_runs = {r["run_id"] for r in by_days[days] if r["status"].lower() != "ok"}
        runs = {k: v for k, v in runs.items() if k not in bad_runs}

        per_layer: dict[str, list[float]] = defaultdict(list)
        totals, rss, spill = [], [], []
        for run_rows in runs.values():
            layers = {r["layer"].strip().lower(): r for r in run_rows}
            for name in LAYERS:
                if name in layers:
                    per_layer[name].append(_num(layers[name]["wall_s"]))
            if "total" in layers:
                totals.append(_num(layers["total"]["wall_s"]))
                spill += _measured([layers["total"]], "disk_spilled_bytes")
            else:
                totals.append(sum(_num(layers[n]["wall_s"]) for n in LAYERS if n in layers))
                parts = _measured([layers[n] for n in LAYERS if n in layers], "disk_spilled_bytes")
                spill += [sum(parts)] if parts else []
            peaks = _measured(run_rows, "peak_rss_bytes")
            rss += [max(peaks)] if peaks else []
            if "bronze" in layers and not size.rows_in:
                size.input_files = layers["bronze"].get("input_files", "")
                size.rows_in = layers["bronze"].get("rows_in", "")

        size.layer_wall = {k: Stat.of(v) for k, v in per_layer.items()}
        if totals:
            size.total_wall = Stat.of(totals)
            size.peak_rss = Stat.of(rss) if rss else None
            size.disk_spill = Stat.of(spill) if spill else None
        out.append(size)
    return out


def _fmt_s(stat: Stat | None) -> str:
    return "n/a" if stat is None else f"{stat.median:,.0f}" if stat.median >= 100 else f"{stat.median:,.1f}"


def _fmt_gb(stat: Stat | None) -> str:
    return "n/a" if stat is None else f"{stat.median / GB:,.1f}"


def _fmt_rows(value: str) -> str:
    try:
        return f"{int(float(value)):,}"
    except ValueError:
        return value or "n/a"


def markdown(sizes: list[SizeSummary]) -> str:
    lines = [
        "| Days | Rows in | Bronze (s) | Silver (s) | Gold (s) | Total (s), median (min to max) | Peak RSS (GiB) | Disk spill (GiB) |",
        "|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for s in sizes:
        if s.total_wall is None:
            reason = "; ".join(s.failed) or "no ok runs"
            lines.append(f"| {s.days} | {_fmt_rows(s.rows_in)} | {reason} ||||||")
            continue
        t = s.total_wall
        total = f"{_fmt_s(t)} ({_fmt_s(Stat.of([t.low]))} to {_fmt_s(Stat.of([t.high]))})"
        if t.noisy:
            total += " noisy"
        lines.append(
            f"| {s.days} | {_fmt_rows(s.rows_in)} | "
            + " | ".join(_fmt_s(s.layer_wall.get(n)) for n in LAYERS)
            + f" | {total} | {_fmt_gb(s.peak_rss)} | {_fmt_gb(s.disk_spill)} |"
        )
    notes = [s for s in sizes if s.failed and s.total_wall is not None]
    for s in notes:
        lines.append("")
        lines.append(f"{s.days} days also had runs that did not finish: {'; '.join(s.failed)}.")
    return "\n".join(lines) + "\n"


def _context(rows: list[dict[str, str]]) -> str:
    first = rows[0]
    bits = [
        first.get("host_label", ""),
        f"Spark {first.get('spark_version', '?')}",
        first.get("spark_master", ""),
        f"driver {first.get('driver_memory', '?')}",
        f"{first.get('shuffle_partitions', '?')} shuffle partitions",
        f"commit {first.get('git_sha', '')[:7]}",
    ]
    return ", ".join(b for b in bits if b)


def _end_labels(ax, ends: list[tuple[str, float, float]], min_gap_pt: float = 13.0) -> None:
    """Write each series name at its last point, pushed apart so none overlap."""
    fig = ax.figure
    fig.canvas.draw()
    to_px = ax.transData.transform
    placed = sorted(((to_px((x, y))[1], text, x, y) for text, x, y in ends))
    px_per_pt = fig.dpi / 72
    min_gap_px = min_gap_pt * px_per_pt
    targets: list[float] = []
    for py, *_ in placed:
        targets.append(max(py, targets[-1] + min_gap_px) if targets else py)
    for (py, text, x, y), ty in zip(placed, targets, strict=True):
        ax.annotate(
            text, (x, y), xytext=(8, (ty - py) / px_per_pt), textcoords="offset points",
            va="center", color=TEXT, annotation_clip=False,
        )


def chart(sizes: list[SizeSummary], rows: list[dict[str, str]], targets: list[Path]) -> None:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.ticker import (
        FixedLocator,
        FuncFormatter,
        LogLocator,
        NullFormatter,
        NullLocator,
    )

    plt.rcParams.update(
        {
            "font.size": 10,
            "svg.fonttype": "none",
            "axes.edgecolor": GRID,
            "axes.labelcolor": TEXT_2,
            "xtick.color": TEXT_2,
            "ytick.color": TEXT_2,
            "text.color": TEXT,
        }
    )
    ok = [s for s in sizes if s.total_wall is not None]
    if not ok:
        raise SystemExit("No size has an ok run; nothing to chart.")
    days = [s.days for s in ok]
    repeats = max(s.total_wall.n for s in ok)

    fig, (left, right) = plt.subplots(1, 2, figsize=(10, 4.2), dpi=150)
    marker = dict(marker="o", markersize=8, markeredgecolor="white", markeredgewidth=2)

    def style(ax, ylabel):
        ax.set_xscale("log")
        ax.xaxis.set_major_locator(FixedLocator(days))
        ax.xaxis.set_minor_locator(NullLocator())
        ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g}"))
        ax.set_xlabel(f"Input days from {rows[0].get('start_date') or 'start'}")
        ax.set_ylabel(ylabel)
        ax.grid(True, axis="y", color=GRID, linewidth=1)
        ax.set_axisbelow(True)
        for side in ("top", "right"):
            ax.spines[side].set_visible(False)
        ax.set_xlim(days[0] / 1.4, days[-1] * 2.2)

    left_ends: list[tuple[str, float, float]] = []
    right_ends: list[tuple[str, float, float]] = []
    for name in LAYERS:
        pts = [(s.days, s.layer_wall[name].median) for s in ok if name in s.layer_wall]
        if not pts:
            continue
        xs, ys = zip(*pts, strict=True)
        color = LAYER_COLORS[name]
        left.plot(xs, ys, color=color, linewidth=2, label=name.title(), **marker)
        left_ends.append((name.title(), xs[-1], ys[-1]))
    left.set_yscale("log")
    left.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:,.0f}" if v >= 1 else f"{v:g}"))
    left.yaxis.set_major_locator(LogLocator(base=10, subs=(1.0, 2.0, 5.0)))
    left.yaxis.set_minor_formatter(NullFormatter())
    style(left, "Median wall time (s, log scale)")
    left.set_title("Time per layer", loc="left", color=TEXT)

    for label, color, getter in (
        ("Peak RSS", RSS_COLOR, lambda s: s.peak_rss),
        ("Disk spill", SPILL_COLOR, lambda s: s.disk_spill),
    ):
        points = [(s.days, getter(s).median / GB) for s in ok if getter(s)]
        if not points:
            continue
        xs, ys = zip(*points, strict=True)
        right.plot(xs, ys, color=color, linewidth=2, label=label, **marker)
        right_ends.append((f"{label} {ys[-1]:,.1f}", xs[-1], ys[-1]))
    right.set_ylim(bottom=0)
    style(right, "GiB (median)")
    right.set_title("Memory and spill, whole run", loc="left", color=TEXT)

    failed = [s for s in sizes if s.total_wall is None]
    note = f"Median of up to {repeats} measured runs per size (warm-ups dropped). {_context(rows)}."
    if failed:
        note += " Failed: " + ", ".join(f"{s.days} days ({'; '.join(s.failed)})" for s in failed) + "."
    fig.text(0.01, 0.01, note, color=TEXT_2, fontsize=8, ha="left", va="bottom", wrap=True)
    fig.tight_layout(rect=(0, 0.06, 1, 1))
    _end_labels(left, left_ends)
    _end_labels(right, right_ends)
    for path in targets:
        path.parent.mkdir(parents=True, exist_ok=True)
        fig.savefig(path, bbox_inches="tight", facecolor="white")
    plt.close(fig)


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("results", type=Path, help="per-run, per-layer results CSV")
    p.add_argument("--png", type=Path)
    p.add_argument("--svg", type=Path)
    p.add_argument("--markdown", type=Path, help="write the table here instead of stdout")
    a = p.parse_args(argv)

    rows = load(a.results)
    if not rows:
        raise SystemExit(f"{a.results}: no measured rows (only warm-ups or empty)")
    sizes = summarize(rows)
    table = markdown(sizes)
    if a.markdown:
        a.markdown.write_text(table)
    else:
        print(table, end="")
    targets = [t for t in (a.png, a.svg) if t]
    if targets:
        chart(sizes, rows, targets)


if __name__ == "__main__":
    main()
