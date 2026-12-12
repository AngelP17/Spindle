# Table contracts

| Table | Grain and key | Validation or invariant |
| --- | --- | --- |
| bronze.drive_days_raw | One record per source CSV row; provenance by `_source_file`, `_source_sha256`, `_header_hash` | Input payload strings; typed metadata date matches filename, schema union by exact names |
| ops.ingest_manifest | One completed audited row per immutable daily filename | SHA-256, header hash, row count, run ID, UTC timestamp; five-row crash/recovery regression |
| silver.drive_days | (`snapshot_date`, `serial_number`) | Nonempty serial/model, valid matching dates, positive capacity, binary failure, key unique |
| silver.smart_readings | (`snapshot_date`, `serial_number`, `attribute_id`) | At least one parsed value; normalized INT, raw DECIMAL(20,0); only accepted drive rows |
| silver.quarantine | (`snapshot_date`, `_source_file`, `reason`, `row_sha256`) | Stores core input JSON and the number of equivalent rejected rows; use bronze to inspect full payload |
| silver.dim_drive | (`serial_number`, `valid_from`) | Model/capacity changes create a version. End is exclusive; first/last observed dates and failure are not imputed |
| gold.fleet_daily | (`snapshot_date`, `model`) | One drive-day per accepted observation; failure summed (failed drives still count that day) |
| gold.afr_quarterly | (`quarter_start`, `model`) | Exposure > 0; includes exposure, failures, final-day fleet and quarter distinct population; no implicit zero for missing dates; coverage flag required before comparison |
| gold.reconciliation | (`quarter_start`, `model`) for reference rows | Explicit missing, partial, match, difference outcomes; AFR and count deltas not suppressed |
| gold.failure_features | (`snapshot_date`, `serial_number`, `attribute_id`) | Optional; exact 7/30 day lags, null when missing. Failure day and later rows excluded |
| ops.dq_results | (`run_id`, `table_name`, `snapshot_date`, `check`) | Partition checks with examined and affected counts; post-failure observations logged as warnings, not dropped |
