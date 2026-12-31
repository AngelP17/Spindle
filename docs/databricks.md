# Optional Databricks follow-up (not validated)

The local code and tests do not require Databricks. To evaluate Free Edition separately:

1. Sign into a free personal workspace. Use a workspace you own, not a shared or company one.
2. Upload a small, public or synthetic CSV sample to a Unity Catalog volume as the landing area.
3. Build a thin notebook that imports the pure transforms (`classify`, `smart_long`, `drive_versions`, `fleet_daily`, `quarterly`) and passes the workspace's existing `spark` session. Do **not** call the local Spark builder.
4. Replace the local POSIX lock and path-based Delta I/O with a single-concurrency job and governed Delta tables registered in a writable catalog/schema. If the workspace disallows legacy connectors or volume paths, keep those differences explicit instead of silently dropping the writes.
5. Compare fixture results to local counts; run again, then record version, scope, quota limits, and outputs. A successful local run isn't evidence for a managed-runtime claim.

No account was created, no job or bundle was deployed, and there is no claim that the existing local CLI runs unchanged in Free Edition.
