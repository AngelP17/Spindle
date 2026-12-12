# Q1 2026 reconciliation

Reference: [Backblaze Drive Stats for Q1 2026](https://www.backblaze.com/blog/backblaze-drive-stats-for-q1-2026/), the quarterly model table (not the lifetime table below it). The structured reference contains only model, reported Drive Count, drive-days, recorded failures, and reported AFR, transcribed from the published table. No raw data is redistributed.

Spindle defines AFR as `36,500 * failures / drive_days` in percent. A full-quarter result requires all 90 dates from January 1 through March 31. Backblaze describes a drive count above 100 and drive-days above 10,000 for reported models and excludes boot drives and models outside its criteria. Spindle compares the models actually published. Its threshold flag is diagnostic, not a guess at any unpublished exclusion logic. Neither unique drives observed over the quarter nor the fleet on the final day is a substitute for drive-days. The comparison exposes both population measures rather than assuming the publisher's Drive Count is a snapshot.

A match requires exact drive-days, failures and distinct drives observed in the quarter, plus AFR within 0.005 percentage points (two-decimal published rounding). Distinct drives matched the published Drive Count for all 33 models in the independent archive scan. The actual quarter-end fleet count remains separate and is not an AFR denominator. The reference rows drive the comparison, so missing models never disappear. Rounded agreement alone is insufficient. Disagreements can come from exclusions, publisher lookback or dataset revisions, or raw rows rejected by data quality checks; do not assert a cause without comparing evidence. `--enforce` fails if any published row does not match.

The new reporting key strips the manufacturer prefix only for single-token codes observed with HGST, TOSHIBA, and WDC prefixes. Bronze, Silver, and SCD2 keep the original raw model strings. Normalization is not a vendor's unpublished filter.

The CLI does not claim a partial period matches the report. See the run evidence in this folder for what was actually executed.

## Independent archive result

On December 11, 2026 the direct ZIP scan read **30,597,484 rows across 90 days** and matched **all 33** published models on drive-days, failures, distinct population, and AFR rounding. The matched population had **30,203,180 drive-days and 1,030 failures**, giving a weighted AFR of **1.24%**. Raw archive rows also include drives outside the published model cohort. The final-day count differed from the publisher's Drive Count for 32 models; comparing unique drives over the period, instead of using March 31 alone, resolved the discrepancy for all 33.

[Machine-readable comparison](evidence/2026-12-11-q1-archive-audit.json) · [Chart](evidence/q1-archive-audit.svg)

This was an independent standard-library audit of the raw source, not a full Spark runtime replay. The pinned archive SHA-256 is `cad66574292b89bae8ec8370dbb5e90d2e0b45d61341502708df328fdb15ed5c`.

## Spark replay and independent cross-check

The full Spark/Delta quarter completed. The persisted Gold table agreed model by model with the independent scanner on exposure, failures, unique population, quarter-end count and unrounded AFR. The strict publisher comparison also passed all 33 models. See [Spark evidence](evidence/2026-12-11-q1-spark.json). To rerun that cross-check after building the lake, use `.venv/bin/python scripts/check_spark_against_audit.py`.
