# Where this stands and what is next

## Run it on your own machine

1. Install Java 21 and Python 3.12 on Linux, macOS or WSL2, clone the repo, then run `make setup` and `make lint test demo`. On WSL2, keep the project on the Linux filesystem.
2. Run `make verify-quarter` for the large real-data path. It downloads a 1.3 GB archive, checks its SHA-256, and fails if any published model count or rate disagrees. Compare your report with `docs/evidence/`, and save it before cleaning `tmp/`.

## Done

- Full Q1 2026 replay, matched against Backblaze's published table ([reconciliation](reconciliation.md)).
- Benchmark at 1, 7, 31 and 90 days on one cloud VM ([benchmarks](benchmarks.md)).

## Not done

- **A real schema change.** Schema drift is tested with synthetic headers. The two real files checked so far, December 31, 2025 and January 1, 2026, have identical headers.
- **More benchmark repeats.** Only the 1-day size has three measured runs. The others have one.
- **Databricks.** The notes in [databricks.md](databricks.md) have not been run.
- **Failure prediction.** `gold.failure_features` exists as an optional table. No model has been trained.

## Three behaviors worth knowing

- **Crash recovery.** A crash between the bronze append and the manifest write could once load a file twice. The checksum in the bronze commit now lets the retry rebuild the manifest.
- **Model keys.** Raw and published model names differ, so reconciliation maps one to the other.
- **Fleet size.** Drive-days and quarterly distinct drive counts are not the fleet size on March 31.
