# Spindle

A local PySpark + Delta Lake project that turns Backblaze's daily drive snapshots into replayable reliability tables. It counts the drive-days and failures behind annualized failure rate instead of comparing percentages alone.

**Result:** a full replay of Backblaze's Q1 2026 data (30.6M raw rows, 90 days) matches all 33 models in [Backblaze's published Q1 2026 report](https://www.backblaze.com/blog/backblaze-drive-stats-for-q1-2026/): **30,203,180 drive-days, 1,030 failures, 1.24% AFR**. Raw rows run higher because the archive also holds drives outside the published model cohort. See [reconciliation](docs/reconciliation.md).

```mermaid
flowchart LR
  A[Backblaze ZIP] --> B[Daily CSV + SHA-256]
  B --> C[(Bronze: raw data)]
  C --> D[(Silver: typed drive days)]
  C --> E[(Quarantine)]
  D --> F[(SCD2 drive history)]
  D --> G[(Daily fleet and quarterly AFR)]
  G --> H[(Published comparison)]
  C --> I[(Manifest)]
  D --> J[(SMART readings)]
  J --> K[(Optional feature table)]
  E --> L[(DQ checks and run reports)]
```

## Run the demo

Use Java 21 and Python 3.12 on Linux, macOS, or WSL2. For WSL, keep the lake on the Linux filesystem. Python dependencies are pinned to Spark 4.2.0 and Delta Lake 4.4.1. Maven downloads the Delta JVM dependencies on first use. No cloud account is needed. If Java cannot reach Maven through your HTTP proxy but Python can, run `eval "$(python scripts/cache_delta_jars.py)"` first; the script checks SHA-256 pins for the five Maven artifacts.

```sh
make setup
make lint test
make demo
```

The demo spans December and January, introduces a SMART attribute, changes a drive's capacity, records a failure, and quarantines one invalid capacity. Run it twice: the second run should show zero new bronze rows. Reports go to `tmp/reports/` as JSON and Markdown. Tests use synthetic rows only.

## Run with real data

Start by extracting January from Backblaze's Q1 ZIP. The ZIP itself must download in full; only selected files are extracted.

```sh
make fetch QUARTER=2026Q1 FROM=2026-01-01 TO=2026-01-31
.venv/bin/python -m spindle.cli --landing data/landing/2026Q1 \
  --lake data/lake --from 2026-01-01 --to 2026-01-31 --smart 5,9,187,197,198
```

SMART rows can outnumber drive snapshots many times over. Use `--smart` to limit their volume, or `--skip-smart` for only the fleet and AFR pipeline. Use a separate lake for a fixed SMART profile if changing the selection matters to downstream users. Set `SPINDLE_DRIVER_MEMORY`, `SPINDLE_MASTER`, and `SPINDLE_SHUFFLE_PARTITIONS` to fit your machine. Call `make clean-tmp` only after runs finish and after saving any reports you want. It removes temporary data and the local Spark artifact cache, not the lake in `data/`.

For the published quarter, the rolling extractor stages one month at a time, retaining the archive and Delta outputs but not all uncompressed CSVs. Its AFR run skips materializing the large long SMART table:

```sh
.venv/bin/python -m spindle.fetch 2026Q1 --archive-only
.venv/bin/python -m spindle.quarter \
  --archive data/archives/2026Q1.zip --lake data/quarter-lake
```

Run `make verify-quarter` for a checksum-pinned full replay that exits nonzero if the reference does not match. Run `make quarter-audit` for a separate direct scan of the archive that does not need Spark. See [reconciliation](docs/reconciliation.md) and the [verification record](docs/validation.md) for evidence, limitations, and `--enforce` behavior. A month with plausible AFR is not a verified quarter. To generate the optional labeled feature table, pass `--features` to a CLI run that materializes SMART data.

## Benchmarks

Bronze-to-Gold scaling on Backblaze Q1 2026 (SMART skipped, cold Spark start per run, warm-ups excluded; `n=3` measured repeats for 1 day, `n=1` for 7, 31, and 90 days). All sizes including 90 days completed without out-of-memory errors (`reference_check=match=33` on 90 days).

| Days | Rows in | Bronze (s) | Silver (s) | Gold (s) | Total (s), median (min to max) | Peak RSS (GiB) | Disk spill (GiB) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 338,760 | 37.4 | 11.6 | 16.1 | 67.6 (64.5 to 68.8) | 3.0 | 0.0 |
| 7 | 2,370,587 | 95.6 | 20.4 | 23.1 | 139 (139 to 139) | 4.6 | 0.4 |
| 31 | 10,463,270 | 288 | 55.5 | 48.2 | 391 (391 to 391) | 5.2 | 1.4 |
| 90 | 30,597,484 | 799 | 118 | 84.7 | 1,002 (1,002 to 1,002) | 5.0 | 4.4 |

Measured on a cloud VM: Intel(R) Xeon(R) CPU @ 2.30GHz, 4 cores, 15.6 GiB RAM (`free -g`: 15 GiB total, 7 GiB swap), Ubuntu 24.04.5 LTS, OpenJDK 21.0.13.0.3, Spark 4.2.0 (`spark_master=local[4]`, `driver_memory=4g`, `shuffle_partitions=8`).

![Spindle Q1 2026 scaling chart](benchmarks/results/scaling.png)

Full output: [summary.md](benchmarks/results/summary.md) · [q1_2026_antigravity.csv](benchmarks/results/q1_2026_antigravity.csv) · [scaling.svg](benchmarks/results/scaling.svg). See [docs/benchmarks.md](docs/benchmarks.md) for methodology.

## Schema drift

Backblaze's daily CSVs changed shape between 2016 and 2026. January 2026 files have six location columns (vault_id, pod_id, is_legacy_format, datacenter, cluster_id, pod_slot_num) and 48 SMART attributes that January 2016 files don't (`only_new` and `smart_only_new` in the result). No 2016 column is missing from 2026.

`make drift-check` loaded the 31 January 2016 files and the 31 January 2026 files in both orders into separate lakes, plus each year alone, and compared them. Every check passed:

| Check | Old then new | New then old |
|---|---:|---:|
| Bronze rows | 12,254,136 | 12,254,136 |
| Silver drive-days | 12,254,114 | 12,254,114 |
| Silver SMART readings | 38,783,027 | 38,783,027 |

Bronze ends with the same columns in both orders and keeps every source column. Silver drive-days and SMART readings have zero row differences between the orders, gold is identical, and each January's gold matches a lake that holds only that year (January 2016: 1,790,844 drive-days, 104 failures; January 2026: 10,463,270 drive-days, 306 failures). Silver expanded SMART 5 and 9 plus the 48 attributes only 2026 reports; the full SMART set was not expanded.

Run on a standard GitHub Actions runner (4 CPUs, 16 GB) on Dec 31, 2026; the check took 28 minutes. Result: [2026-12-31-schema-drift.json](docs/evidence/2026-12-31-schema-drift.json) · workflow: [drift-check.yml](.github/workflows/drift-check.yml). The synthetic version runs in CI as `tests/test_schema_drift.py`.

## What this proves

- The same source can be replayed without adding duplicate bronze rows, even if the manifest write was interrupted. This is a single-writer local pipeline, not distributed exactly-once processing.
- File-schema changes do not require adding columns to the long SMART table. Bad or ambiguous drive-day records are visible in quarantine.
- The comparison reports independent count and rate differences. It does not tune the output until the figures match.
- CI runs the fixture tests on free standard GitHub Actions runners. The full-quarter replay was verified on a Linux VM, not in CI. Databricks Free Edition and model training are optional and are not claimed as verified.

Read the [table contracts](docs/data-contract.md), [architecture](docs/architecture.md), and [design decisions](docs/decisions/001-storage-and-replay.md).

Data: [Backblaze Drive Stats](https://www.backblaze.com/cloud-storage/resources/hard-drive-test-data). No raw telemetry is included. The repo contains a small published model-level reference table for reproducibility. Attribute Backblaze when using the data and follow its published terms. This is not a hosted service.

## License

Code is MIT licensed. See [LICENSE](LICENSE). Backblaze data stays under Backblaze's own terms.
