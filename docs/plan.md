# Spindle milestones

| # | Milestone | Done when |
| --- | --- | --- |
| M0 | Skeleton and CI | Makefile (setup, lint, test, run, clean-tmp); GitHub Actions runs ruff + pytest with Java 21 and Python 3.12; green locally |
| M1 | Bronze hardening | Crash between bronze append and manifest write can't double-load (idempotent retry); run report per run; one month of real data loaded |
| M2 | Silver + schema drift | silver.drive_days typed and keyed on (date, serial_number) via MERGE; silver.smart_readings long table; silver.quarantine with reasons; Dec 2025 + Jan 2026 load across the quarter boundary |
| M3 | Dimension + gold | silver.dim_drive (SCD2); gold.fleet_daily; gold.afr_quarterly with AFR = failures / (drive_days / 365) * 100 |
| M4 | Reconciliation | gold AFR vs Backblaze's published Q1 2026 table; differences explained in docs/reconciliation.md |
| M5 | Data quality + observability | ops.dq_results per check per run; markdown run report |
| M6 | Databricks Free Edition (optional) | Job runs bronze to gold on an uploaded sample within free quotas |
| M7 | Hiring package | README, architecture diagram, ADRs in docs/decisions/, screenshots |
| Stretch | Failure prediction | gold.failure_features + baseline model tracked with local MLflow |
