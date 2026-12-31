# AGENTS.md: Spindle

Spindle is a drive-fleet reliability lakehouse on Backblaze Drive Stats, built with PySpark 4.2.0 and delta-spark 4.4.1, run locally.

## Scope
- Work only on the milestone named in the prompt. The milestone list is docs/plan.md.
- Public data only (Backblaze Drive Stats). Never add private or proprietary data, code or credentials.
- Zero cost: no paid APIs, paid cloud resources or paid services.
- Do not create repos, push, open PRs, or publish anything without Angel's explicit yes.
- Do not add a dependency without saying why in the summary.

## File hygiene
- No backup copies before editing (.bak, _old, _v2, timestamped copies, backup folders). Use git for history: commit before risky changes, revert with git.
- Keep only ONE exported solution zip (the latest). Overwrite it; never version by filename.
- Temp and test outputs go in ./tmp/ and are deleted when the task ends.
- If a backup is truly necessary, ask Angel first.
- Never commit data/ or tmp/ (both are gitignored).

## Engineering rules
- Transforms are pure functions over DataFrames; file and table I/O live in the stage entry points (bronze.py, silver.py, gold.py).
- Every load is idempotent: rerunning the same input adds nothing.
- Bronze keeps every column as a string; typing happens in silver.
- Every new table gets a data contract entry in docs/data-contract.md and data quality checks.
- Tests use tiny synthetic fixtures; never real data in tests or CI.
- Before finishing: `ruff check src tests` and `pytest -q` pass, then summarize what changed and paste the test output.
