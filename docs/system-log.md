# Systems Log draft: Can I reproduce a fleet failure-rate report?

Spindle is an offline PySpark and Delta Lake project built around a real audit question: when a fleet publisher says a model had a certain failure rate, can I reproduce the exposure, failures, and rate from its daily snapshots?

The most important bug I caught was in the first bronze design. It appended raw rows and then wrote a separate manifest. Crashing between those operations left the manifest saying “new” when the data already existed. I moved the file digest into the raw commit and made a retry reconstruct the missing manifest row. The test interrupts that boundary, retries, and checks that no raw row is added.

I kept SMART readings long. Not every model exposes the same fields, and new columns should not force a migration of the typed fact table. For AFR I only need a handful of fields, so the quarter proof can skip the expensive SMART expansion while keeping the original strings in bronze. Exposure is a count of drive-days, not quarter-end fleet size multiplied by the number of days.

The reconciliation distinguishes dates loaded from publisher agreement. It outputs the count deltas for every reported model, and it refuses to call partial dates a match. I keep those details together so anyone reviewing the repo can rerun the same calculation and see the same result or investigate a change in the source data.

The scope is deliberate: a locally reproducible lake, immutable source identities, explicit data quality results, and transparent evidence. There is no paid deployment or production claim. See the attached validation record for the exact runs and results.
