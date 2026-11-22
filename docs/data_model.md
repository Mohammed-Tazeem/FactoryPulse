# FactoryPulse one-day data model

All tables are managed Delta tables in the workspace's `workspace` catalog. Source files and Parquet exports live in the managed `workspace.factorypulse_bronze.landing` volume. Every row is synthetic. The run IDs and observed counts are in [PROGRESS.md](../PROGRESS.md).

| Layer | Table | Grain and key |
| --- | --- | --- |
| Bronze | `telemetry`, `mes`, `quality`, `maintenance`, `master_data` | One physical source row, keyed by deterministic `record_id`. Raw payload and source file hash/path are retained; exact duplicate telemetry rows remain separate. |
| Silver | `machine_history` | One machine assignment version, keyed by `machine_sk`; `[valid_from, valid_to)` in UTC. |
| Silver | `telemetry` | One accepted event ID; later arrival wins, with event-time machine assignment and plant-local shift date. |
| Silver | `production` | One MES production ID, one machine/product/shift. |
| Silver | `quality` | One AOI inspection ID; retries are separate attempts for the same unit. |
| Silver | `maintenance` | One maintenance interval ID. |
| Silver | `quarantine` | One rejected business key per source with reason and raw payload. |
| Gold | `fact_production` | One production ID at machine/product/shift grain. |
| Gold | `fact_quality` | One AOI inspection attempt. |
| Gold | `fact_downtime` | One maintenance interval. |
| Gold | `fact_telemetry_hourly` | One accepted machine, assignment and UTC hour. |
| Gold | `agg_daily_oee` | One machine, assigned line and plant-local shift date. |
| Gold | `agg_line_throughput` | One line and plant-local shift date, using designated final station 5 only. |
| Gold | `agg_daily_quality` | One machine, line and shift date, reduced to unique inspected units. |

`dim_machine` contains SCD2 versions; `dim_plant`, `dim_line`, `dim_date`, `dim_shift` and `dim_product` define other Gold joins. The deterministic fixture moves `DE01-L01-M01` at 2025-01-15 11:00 UTC. Gold therefore has 46 machine/line/day OEE groups for 45 machines; a machine that changes line during the day must be split by assignment.

## KPI formulas used

- Availability = `sum(operating_min) / sum(planned_production_min)`, with `operating_min = planned_production_min - downtime_min`.
- Performance = `sum(ideal_cycle_time_sec * produced_quantity / 60) / sum(operating_min)`.
- Quality = `sum(good_quantity) / sum(produced_quantity)`.
- OEE = Availability × Performance × Quality, calculated from summed numerators and denominators. Undefined denominators return null; performance above 100% is flagged, not clamped.
- FPY = distinct first-attempt passed units / distinct inspected units. Defective PPM = distinct first-attempt failed units / distinct inspected units × 1,000,000. Reinspection attempts do not create new units.
- Scrap rate = units never passed after all attempts / distinct inspected units.
- Line throughput sums final-station production only. Machine-level counts across serial stations must not be added as line output.
- MTTR = total repair minutes / completed unplanned repairs. MTBF here = MES operating minutes / distinct unplanned failure count for the same machine and local date. Maintenance records cover only a subset of MES downtime, so this is an observed-failure metric for the synthetic example.
- Hourly energy = sum of one-minute `power_kw / 60` only with at least 57 valid samples in that UTC hour. Sparse hours return null rather than an unqualified energy estimate.

The present synthetic maintenance intervals do not overlap; interval union logic is not implemented. Gold tables rebuild from Silver on every one-day run, including late corrections. Partition-scoped incremental Gold recomputation remains future work before larger datasets.
