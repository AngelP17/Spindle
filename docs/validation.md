# Verification record

Two sets of checks: the local runs of December 11, 2026 that produced the files in `docs/evidence/`, and the CI job that runs on every push.

## CI

[`fixture`](../.github/workflows/ci.yml) runs `make setup lint test` on a GitHub-hosted runner with Java 21 and Python 3.12. It uses synthetic fixtures only and never downloads Backblaze data. On main at `d8ffc39` it reported Ruff clean and 21 passed.

## Local runs, December 11, 2026

- Java 21, Python 3.12, PySpark 4.2.0, Delta 4.4.1 tested in the local Linux workspace. Used checksum-pinned jars because the JVM could not resolve Maven over the workspace network; the default Maven path remains for ordinary hosts.
- [January evidence](evidence/2026-12-11-january-bronze.json): 31 real CSVs, 10,463,270 raw rows, zero new rows on retry.
- [Cross-quarter run](evidence/2026-12-11-cross-quarter.json): December 31, 2025 and January 1, 2026, 677,577 accepted drive-days, two SMART attributes requested; both real file headers had the same field set. Schema drift is verified separately in tests with synthetic differing headers. These two real dates are not a claim of processing all December.
- No Databricks workspace or paid infrastructure was used. The Databricks notes in `databricks.md` have not been run.
- [Local test output](evidence/2026-12-11-tests.txt): eight passed, and Ruff is clean. The suite has since grown to 30 tests with the benchmark, event-log, plot and schema-drift tests. Coverage of the original eight includes interrupted bronze recovery, immutable input handling, replay, synthetic SMART changes, rejected data, SCD2/AFR, comparison gates, and feature-label censoring.
- [Cross-quarter replay](evidence/2026-12-11-cross-quarter-replay.json): both source files skipped on retry, zero new bronze rows, same accepted total after silver and gold rebuilt.
- [Full Spark and Delta Q1 replay](evidence/2026-12-11-q1-spark.json): all 90 dates and 30,597,484 Bronze rows loaded. Its persisted Gold result passed an independent model-by-model comparison against the archive scan and the published reference: all 33 matched, with 30,203,180 drive-days, 1,030 failures and 1.24% weighted AFR for the published cohort. The quarter run used the AFR-only mode (no long SMART expansion); the two-day real run verified SMART IDs 5 and 9.
- Schema drift across eras (M8): `tests/test_schema_drift.py` builds 2016-style files (no location columns) and 2026-style files (the six location columns Backblaze added in 2023: vault_id, pod_id, is_legacy_format in Q2, datacenter, cluster_id, pod_slot_num in Q3) with one made-up SMART pair unique to each side. It loads them old then new, new then old, and in one batch, and checks bronze, the manifest, silver, dim_drive and gold come out identical, and that each quarter's gold matches a lake holding only that era.
- [Real schema drift run](evidence/2026-12-31-schema-drift.json): `make drift-check` on the 31 January 2016 and 31 January 2026 files, run by `.github/workflows/drift-check.yml` on a standard GitHub Actions runner on Dec 31, 2026 (28 minutes). 2026 adds the six location columns and 48 SMART attributes; no 2016 column is missing in 2026, so the dropped-column case is covered only by the synthetic test. Both load orders give 12,254,136 bronze rows, 12,254,114 silver drive-days and 38,783,027 SMART readings with zero differences, identical gold, and the same January gold as each year loaded alone. SMART was expanded for IDs 5, 9 and the 48 new ones only.
