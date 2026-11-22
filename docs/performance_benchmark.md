# FactoryPulse seven-day scale benchmark

## Scope and environment

This benchmark records actual Databricks Free Edition execution of the already-generated seven-day synthetic dataset. It was not regenerated or reuploaded. The data contains seven daily folders (2025-01-15 through 2025-01-21), five master-data files and a separate synthetic SCD2 fixture. The fixture was added to the existing scale landing volume because the Silver pipeline requires it; it is not included in the source manifest.

| Item | Observed value |
| --- | --- |
| Databricks job ID | `407431750702906` |
| Job name | `factorypulse-scale-test-pipeline` (workspace-generated development prefix omitted) |
| Environment | `scale_test`, Free Edition serverless notebook tasks |
| Landing volume | `/Volumes/workspace/factorypulse_scale/landing` |
| First full run | `334582329675169`, SUCCESS |
| Unchanged-data replay | `612893587480549`, SUCCESS |
| Smoke-only validation | `363516322389714`, SUCCESS |
| Final read-only verify | `380259504319794`, SUCCESS; ETL tasks skipped |
| Source files | 33 manifest entries; 126 MB reported at upload |

The workflow plan created the separate scale-test job only. The baseline job remained ID `22186748989188` under its `free` target state path. Both bundle targets validated successfully. The active-run limit briefly queued notebook startup; there was no quota failure. Run metadata reported `PERFORMANCE_OPTIMIZED`. No Azure or paid compute was used.

## Processing times

Durations below are Databricks task `execution_duration` values rounded to seconds. Workflow elapsed time includes scheduling and orchestration overhead.

| Task | First run | Idempotency replay |
| --- | ---: | ---: |
| Preflight smoke | 20 s | 41 s |
| Bronze | 291 s | 41 s |
| Silver | 102 s | 107 s |
| Quality gate | 9 s | 8 s |
| Gold | 50 s | 49 s |
| Export | 26 s | 33 s |
| Verify | 13 s | 28 s |
| **Sum of task execution times** | **511 s** | **307 s** |
| **Total workflow elapsed** | **534 s (8m54s)** | **336 s (5m36s)** |

Bronze replay is substantially shorter because all 33 immutable source files were recognized and skipped. Silver and Gold recompute from existing Bronze/Silver tables, so they remain the dominant replay stages. These numbers describe this Free Edition run and dataset; they are not a general capacity or cost estimate.

## Source and medallion reconciliation

Manifest row totals were checked in the runtime smoke task, and Bronze verified each file's SHA-256 and row count before ingesting it.

| Source | Bronze rows | Silver accepted | Quarantined/rejected | Notes |
| --- | ---: | ---: | ---: | --- |
| Telemetry | 462,619 | 445,879 | 7,721 | 453,600 unique event IDs; 9,019 exact duplicate rows retained in Bronze |
| MES / production | 945 | 945 | 0 | All accepted |
| AOI / quality | 409,229 | 409,229 | 0 | Attempts retained at inspection grain |
| Maintenance | 63 | 63 | 0 | Nine records per day |
| Master data | 61 | 61 | 0 | Five files: 3 plants, 9 lines, 45 machines, 1 product, 3 shifts |

Telemetry reconciles exactly: `462,619 = 9,019 duplicates + 445,879 accepted + 7,721 rejected`. The Silver quarantine table held 7,721 records, all from telemetry. On the second run, all Bronze file outcomes were `skipped`; no source data changed.

Ten Silver tables were checked for key uniqueness. Row count equaled distinct-key count for machine (45), line (9), plant (3), product (1), shift (3), machine history (46), telemetry (445,879), production (945), quality (409,229) and maintenance (63). The SCD2 fixture produced 705 historical events assigned to the old line and 9,199 assigned to the new line.

## Gold outputs and KPI validation

All 15 expected Gold Parquet export directories were present after execution.

| Gold table | Rows |
| --- | ---: |
| `dim_plant` | 3 |
| `dim_line` | 9 |
| `dim_machine` | 46 |
| `dim_date` | 7 |
| `dim_shift` | 3 |
| `dim_product` | 1 |
| `fact_production` | 945 |
| `fact_quality` | 409,229 |
| `fact_downtime` | 63 |
| `fact_telemetry_hourly` | 7,575 |
| `agg_daily_oee` | 316 |
| `agg_line_throughput` | 63 |
| `agg_daily_quality` | 316 |
| `agg_defect_analysis` | 316 |
| `agg_daily_downtime` | 63 |

The manual OEE reference matched all 316 machine/line/day groups. The verifier now compares every matched group with the computed group count, rather than the earlier one-day constant of 46. Final-station throughput was 81,336 units. AOI attempts totaled 409,229 and reduced to 406,394 unique inspected units, avoiding attempt-level double counting in the aggregate.

The idempotency run produced the same Silver, quarantine, Gold table counts, OEE groups, SCD2 event counts, line throughput and unique-inspected-unit metrics. Monitoring held 33 processed-file rows and eight quality-metric rows (four sources per full run). There were 15 run records before the final verification-only task recorded its own expected run.

## Isolation and baseline preservation

The scale bundle resolves all tasks to `environment=scale_test`, with source code under the separate scale bundle files path. Runtime smoke reported the scale catalog, schemas, checkpoint and schema-tracking roots, quarantine table, monitoring tables, exports and all 33 input files. It reported zero baseline write targets. On replay, source discovery continued to read the manifest's source files while generated `checkpoints`, `schema_tracking` and `exports` directories existed at the landing root.

After the scale runs, a read-only verify task compared baseline counts with the previously recorded evidence. Bronze counts remained telemetry 66,059, MES 135, quality 58,393, maintenance 9 and master data 61. Silver counts remained telemetry 63,692, production 135, quality 58,393, maintenance 9 and quarantine 1,108; Gold `fact_production` remained 135. The baseline job remained ID `22186748989188` with its original name and `free` state path. No baseline destination appeared in the scale plan or runtime targets. A before/after Delta transaction-version snapshot was not captured, so preservation is evidenced by the plan, resolved write guards, unchanged job identity and matching table counts.

## Failures and limitations

- The first smoke-only attempt (`1002558446802787`) failed while recording run status because the scale monitoring schema did not exist. Its Bronze task and all downstream ETL tasks were skipped. The smoke stage was updated to create the selected environment's schemas first; the following smoke and both full runs succeeded.
- Free Edition queued some startup during active-run saturation, but all requested tasks eventually completed. No quota exhaustion occurred.
- This benchmark covers only seven days. Thirty-day scaling, DST transitions, failure recovery during a data task, and incremental Gold aggregation were not tested here. The scale run contains no late-arriving correction file (`late_correction_verified=false`).
- Times do not include a billed-cost measurement. Free Edition runtime, serverless configuration and quotas limit generalization to paid compute.
