# Public Gold snapshot

These compact Parquet files are the actual synthetic Gold exports from Databricks Free Edition scale job `407431750702906`, initial successful run `334582329675169`. Snapshot timestamps and verified orchestration metrics are recorded in `snapshot_metadata.json`.

Only the aggregate, dimension, production and downtime tables needed by the public dashboard are included. AOI attempt fact and raw telemetry exports are deliberately excluded. All values are synthetic. The 12 Parquet files occupy 61,346 bytes. `snapshot_manifest.json` records SHA-256, row count and columns for each file.

Tables retain their exported column names and grain. See `docs/data_model.md` for definitions and `docs/performance_benchmark.md` for run evidence.
