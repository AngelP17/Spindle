# Benchmarks

`spindle.bench` times the same Bronze to Gold pipeline on 1, 7, 31 and 90 days of Q1 2026 and records where memory and spill grow.

## What one run does

1. Starts a fresh Python process with a fresh, empty lake. Spark starts cold; the OS file cache stays warm.
2. Runs `bronze.ingest`, `silver.build` (SMART skipped unless `--smart`) and `gold.build`, each timed with `time.perf_counter` and tagged as a Spark job group.
3. Samples the resident memory of the whole process tree (Python driver plus JVM) every 0.25 s from `/proc`, overall and per layer. Linux and WSL2 only; elsewhere the RSS columns stay blank.
4. Writes a plain JSON-lines Spark event log and splits it by job group: memory and disk spill, shuffle write and read, JVM heap and JVM RSS peaks (`spindle.eventlog`). If the log can't be read, those columns stay blank, and the summary shows n/a.
5. Untimed bookkeeping afterwards: row counts, lake size, and, with `--reference`, the gold-versus-Backblaze check (`reference_check`, for example `match=33` on the 90-day run).

Each size runs `--warmup` discarded runs (default 1, written with `repeat` 0) and then `--repeats` measured runs (default 3). Results append to one CSV: a row per layer and a `total` row per run. Total wall time is the sum of the three layers and excludes Spark start-up. Total spill and shuffle also include stages Spark ran outside any layer's job group.

A run that fails stays in the CSV with `status` saying where and why (for example `failed in silver: ... OutOfMemoryError`), its log is kept under `tmp/bench/failed/`, and the command exits 2. A memory failure on 90 days is a result, not a bug.

## Running it

Defaults come from `spindle.spark`: `local[4]`, 4 GB driver, 8 shuffle partitions. Override them with `SPINDLE_MASTER`, `SPINDLE_DRIVER_MEMORY` and `SPINDLE_SHUFFLE_PARTITIONS`; each run records what Spark actually used.

```sh
.venv/bin/python -m spindle.fetch 2026Q1 --archive-only \
  --sha256 cad66574292b89bae8ec8370dbb5e90d2e0b45d61341502708df328fdb15ed5c
make bench BENCH_SIZES=1 BENCH_REPEATS=1 BENCH_OUT=tmp/smoke.csv   # a few minutes
make bench BENCH_HOST=my-machine BENCH_OUT=benchmarks/results/my-machine.csv   # the full grid
.venv/bin/pip install -e '.[bench]'                                # matplotlib, once
make bench-report BENCH_OUT=benchmarks/results/my-machine.csv
```

`make bench` extracts the needed days from the archive into `tmp/bench/landing` (about 12 GB for 90 days) and deletes them at the end. Plan on 30 GB free on the Linux filesystem. Event logs and lakes live in `tmp/bench/runs/` and are deleted after each run.

`make bench-report` writes `benchmarks/results/summary.md` (median per layer, min to max, a `noisy` flag when the spread exceeds 15% of the median) and `scaling.png` / `scaling.svg`.

Compare one change at a time, into its own file so runs with different settings never mix:

```sh
SPINDLE_SHUFFLE_PARTITIONS=64 make bench BENCH_SIZES=90 BENCH_REPEATS=2 \
  BENCH_OUT=benchmarks/results/my-machine-p64.csv
```

## Columns

`run_id, git_sha, host_label, power_mode, logical_cpus, wsl_mem_gb, java_version, spark_version, delta_version, spark_master, driver_memory, shuffle_partitions, days, input_files, input_bytes, rows_in, rows_out, layer, repeat, wall_s, peak_rss_bytes, jvm_heap_peak_bytes, jvm_rss_peak_bytes, memory_spilled_bytes, disk_spilled_bytes, shuffle_write_bytes, shuffle_read_bytes, output_bytes, status, start_date, smart, reference_check`

- `wsl_mem_gb` is the memory Linux sees (`MemTotal`), which under WSL2 is the VM's limit.
- `rows_in` for bronze and total is counted from the CSVs; `rows_out` for gold is the number of `gold.afr_quarterly` rows.
- `output_bytes` is how much the lake grew during that layer.
- `git_sha` ends in `-dirty` when `src/` or `pyproject.toml` had uncommitted changes.

## Limits

- Peak RSS is sampled, so a spike shorter than 0.25 s can be missed. JVM peaks come from executor heartbeats, set to 1 s for the benchmark.
- Delta and Spark sometimes run work outside the caller's job group; that work counts toward the total row only.
- Real-data results so far come from one cloud VM: 3 measured runs for 1 day, 1 each for 7, 31 and 90 days. `n=1` says nothing about run-to-run variance.
