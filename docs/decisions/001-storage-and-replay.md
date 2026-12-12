# ADR 001: Append-only raw data and keyed typed data

**Decision:** Bronze keeps original CSV fields as strings and keeps a durable source checksum in the same Delta commit as every row. The separate manifest is an audit index, not the sole record of committed inputs. A retry heals that index from the raw table. A changed daily file is treated as a new input revision that requires a clean lake, not as an unreviewed overwrite.

**Alternatives:** Overwrite daily bronze partitions (simple, but discards the raw append-only guarantee); use transaction IDs alone (works only if retry identities and batches are stable). Checksum recovery handles different retry batch sizes and makes row provenance directly queryable. Local OS locking prevents a second bronze writer. It does not provide distributed transaction guarantees.

**Silver:** Upsert the stable drive-day key. Quarantine all duplicates to avoid nondeterministic selection. Store SMART attributes long because device populations and optional columns evolve. The wider alternative is easier to query interactively at first, but makes changing schemas a downstream breaking change. Control the row multiplier with an explicit allowlist or the AFR-only mode.
