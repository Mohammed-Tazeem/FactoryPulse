# Databricks Free Edition runbook

## Status

The bundle and notebook have been authenticated, deployed and run in the user's Databricks Free Edition workspace. Complete baseline runs `941823573842612` and `13998123546394` both succeeded with 66,058 Bronze telemetry rows, 63,692 accepted Silver telemetry events, 1,108 rejected events, 1,258 duplicate rows, 135 Gold production facts and 46 matched OEE reference groups. Late-correction run `431806949943818` also succeeded: one new Bronze row, unchanged Silver business-row count and a verified historical Silver/Gold update. The Phase 1 generator is unchanged. The uploaded source is `data/phase1`, the validated one-day batch; `data/landing` is an older local artifact.

## Connect and discover

The ignored `.tools/databricks/databricks.exe` is the official CLI v1.26.0. Authenticate with a **Free Edition workspace URL** using OAuth user-to-machine; never paste a password or token into this repository:

```powershell
.\.tools\databricks\databricks.exe auth login --host <workspace-url> --profile factorypulse-free
.\.tools\databricks\databricks.exe current-user me --profile factorypulse-free
.\.tools\databricks\databricks.exe catalogs list --profile factorypulse-free
.\.tools\databricks\databricks.exe schemas list <writable-catalog> --profile factorypulse-free
```

Use a writable catalog discovered in the workspace. Do not assume the default `workspace` catalog exists. Free Edition has a single workspace and metastore, serverless-only compute, and an account quota. [Free Edition limits](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) include a maximum of five concurrent job tasks; the workflow is sequential and has no schedule. No Azure profile, external ADLS path, paid trial, or classic cluster is used.

## Prepare and run

Create `factorypulse_bronze`, `factorypulse_silver`, `factorypulse_gold`, and `factorypulse_monitoring` schemas if the account permits. The Bronze notebook can create them during its first task; create the Bronze schema first to hold the managed volume. Create a managed volume named `landing` in the Bronze schema. The expected path is `/Volumes/<catalog>/factorypulse_bronze/landing`.

The shared `factorypulse.environment` Python module is the only environment map. `databricks.yml` syncs `src/factorypulse/**` into the bundle workspace files area, and each notebook task receives `${var.project_source_root}` (`${workspace.file_path}/src`). The notebook prepends this explicit absolute workspace path to `sys.path` before importing `resolve_environment`; it does not use a user-specific workspace path or notebook working directory. Each task must receive an `environment` parameter. `baseline` is the default Free target and `scale_test` selects separate table schemas, landing, checkpoint, schema-tracking and export paths. The PowerShell upload helper also resolves its volume through the same module.

| Resource | `baseline` | `scale_test` |
| --- | --- | --- |
| Schemas | `factorypulse_bronze`, `factorypulse_silver`, `factorypulse_gold`, `factorypulse_monitoring` | `factorypulse_scale_bronze`, `factorypulse_scale_silver`, `factorypulse_scale_gold`, `factorypulse_scale_monitoring` |
| Landing | `/Volumes/workspace/factorypulse_bronze/landing` | `/Volumes/workspace/factorypulse_scale/landing` |
| Checkpoints | `<landing>/checkpoints` | `<landing>/checkpoints` |
| Schema tracking | `<landing>/schema_tracking` | `<landing>/schema_tracking` |
| Quarantine | `workspace.factorypulse_silver.quarantine` | `workspace.factorypulse_scale_silver.quarantine` |
| Monitoring | `workspace.factorypulse_monitoring` | `workspace.factorypulse_scale_monitoring` |
| Gold exports | `<landing>/exports/<gold_table>` | `<landing>/exports/<gold_table>` |

The resolved paths are disjoint because `<landing>` differs by environment. Write helpers check every table target against an allowlist and storage writes against the selected environment roots.

```powershell
.\.tools\databricks\databricks.exe schemas create factorypulse_bronze <catalog> --profile factorypulse-free
.\.tools\databricks\databricks.exe volumes create <catalog> factorypulse_bronze landing MANAGED --profile factorypulse-free
.\tools\upload_landing.ps1 -Profile factorypulse-free -Catalog <catalog> -Environment baseline
.\.tools\databricks\databricks.exe bundle validate -t free --profile factorypulse-free
.\.tools\databricks\databricks.exe bundle deploy -t free --profile factorypulse-free
.\.tools\databricks\databricks.exe bundle run -t free factorypulse_pipeline --profile factorypulse-free
```

For isolated scale testing, use `-Environment scale_test` for the uploader and `-t scale_test` for bundle validation/deployment/run. Validate both target configurations before deployment. This Task 2 integration was not deployed or executed in Databricks.

The baseline `bundle run` command was executed twice successfully; both run IDs, states and counts are in PROGRESS.md. The current remote manifest also includes the one-row synthetic late correction, so a further rerun will show 66,059 Bronze telemetry rows and 1,259 duplicate business-key rows. The environment integration bundle validation passed for both `free` and `scale_test`; it was not deployed or run as part of that configuration task. If `bundle validate` or any task fails, inspect the error and correct the code before claiming a milestone. Confirm the CLI flags against `--help` for the installed version.

## Implementation and metrics

The Bronze task checks every uploaded file against the local manifest's SHA-256 and row count before ingestion. Telemetry uses Auto Loader `cloudFiles` text ingestion with `availableNow` and a durable checkpoint on the volume. If runtime support fails, it logs the exception type and uses manifest batch ingestion. The small CSV/Parquet sources use manifest batch ingestion because master CSV files have different schemas. All Bronze sources preserve raw payload, file path and hash, ingestion time, batch ID and parsed event timestamp. Delta MERGE on deterministic row IDs protects retry after a task failure; the processed file ledger avoids unnecessary reprocessing.

Silver parses explicit source schemas. Telemetry deduplicates by event ID, preferring later `arrival_timestamp`, and quarantines missing/out-of-range temperature and unknown machines. MES, AOI and maintenance receive key, range and reference checks. The synthetic SCD2 fixture moves `DE01-L01-M01` to line `DE01-L02` at `2025-01-15T11:00:00Z`; the event-time join should produce both historical assignments. Plant shift dates use IANA zones on UTC timestamps. Source events on DST transition days remain outside this one-day demo because the Phase 1 generator has fixed 1,440 local slots.

Gold facts retain machine and attempt grain. Line throughput uses only final station 5, while FPY and defective PPM reduce AOI attempts to unique units. OEE is calculated from summed minutes and quantities. The 60-second ideal cycle reference expects OEE at machine-line-day grain to equal `sum(good_quantity) / sum(planned_production_min)`; the SCD2 move creates two line groups for one machine, giving 46 groups across 45 machines. A separate quality gate checks disjoint Bronze outcomes before Gold. Run status/duration and source row metrics are stored in managed monitoring Delta tables. The export task writes **synthetic** Parquet snapshots under the managed volume `exports/` path.

Current implementation limits: Gold rebuilds from all Silver data on each run, which makes this one-day late-arrival case correct but is not a scalable partition-level incremental strategy. The SCD2 change fixture is deterministic; removal of a previously applied change is unsupported. The maintenance source records only a subset of MES downtime. A 30-day batch, million-row benchmark, Fabric integration and public deployment have not been run.

Official references: [CLI OAuth](https://docs.databricks.com/aws/en/dev-tools/cli/authentication), [volume paths](https://docs.databricks.com/aws/en/volumes/), [Auto Loader on volumes](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader), [available-now](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/production), [serverless bundle jobs](https://docs.databricks.com/aws/en/dev-tools/bundles/examples).
