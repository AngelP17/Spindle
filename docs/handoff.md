# What to do next

1. Unzip on a personal machine. On the Zephyrus G14, use Ubuntu on WSL2 and place the project in its Linux home directory. Install Java 21 and Python 3.12, then run `make setup` and `make lint test demo`. Start here, not with GitHub or Databricks.
2. Run `make verify-quarter` when ready to verify the large real-data path. It pins the source archive checksum and fails if published model counts or rates disagree. Compare your report with `docs/evidence/`; save your run reports before cleaning `tmp/`.
3. When happy with the results, create an empty GitHub repository. Push the project, not the raw archives, extracted CSVs, local lake or scratch directory.

## Highest-impact improvements after verification

- **Evidence and measurement first.** Benchmark the same Bronze–Gold pipeline at 1, 7, 31 and 90 days. Record commit, machine, Spark configuration, archive hash, rows per second, elapsed time per stage, peak RSS, spill and peak disk use. Compare one tuning change at a time. A throughput chart backed by those numbers is stronger than a generic dashboard.
- **Add a real schema-change case.** Select small slices from official archives whose headers truly differ. Publish headers or hashes and counts, not raw CSVs. The December-to-January example crosses a reporting quarter, but the two verified headers themselves are identical.
- **Databricks after local proof.** Port the pure transforms to a small Free Edition sample and prove results match local Spark. Don't start with infrastructure, machine learning, or a hosted dashboard.

## Three behaviors worth knowing

- **Crash recovery.** A crash between the bronze append and the manifest write could once load a file twice. The checksum in the bronze commit now lets the retry rebuild the manifest.
- **Model keys.** Raw and published model names differ, so reconciliation maps one to the other.
- **Fleet size.** Drive-days and quarterly distinct drive counts are not the fleet size on March 31.
