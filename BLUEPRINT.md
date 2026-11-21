# FactoryPulse — complete project blueprint

## Goal
Build a publicly demonstrable industrial manufacturing lakehouse for German data engineering interviews. Demonstrate Python, SQL, PySpark, Delta Lake, Azure, Databricks, data modelling, orchestration, governance, CI/CD and analytics. Connect manufacturing MES and AOI domain knowledge with cloud engineering without using proprietary data.

## Architecture
```mermaid
flowchart TD
 A[Python synthetic factory simulator] --> B[ADLS Gen2 landing / local or UC volume alternative]
 B --> C[Databricks Bronze: incremental ingestion]
 C --> D[Silver: validation, deduplication, enrichment, MERGE]
 D --> E[Gold: star schema and manufacturing KPIs]
 D --> Q[Quarantine and quality metrics]
 E --> F[Fabric Lakehouse / OneLake]
 F --> G[Power BI semantic model and report]
 E --> H[Versioned synthetic snapshot]
 H --> I[Public Streamlit dashboard]
```
Cross-cutting: Unity Catalog, Lakeflow Jobs, Terraform, GitHub Actions, monitoring and tests. Local profile uses filesystem and compatible Spark/Delta dependencies; Free Edition profile uses supported managed storage/volumes and ingestion methods; Azure profile uses ADLS and Auto Loader where supported. Do not claim parity across profiles. Implement file-based incremental ingestion locally, with explicit manifest and stable event IDs.

## Data contracts
Three plants (DE01 Germany, IN01 India, MX01 Mexico), three lines each, five machines per line: 45 machines. One telemetry event per machine per minute, 64,800 daily, 1,944,000 over 30 days before anomalies. Configurable seed, dates, volume, time zones (IANA), shifts and anomaly rates. Default development dataset one day; full demonstration 30 days. Use UTC timestamps with explicit timezone and derive plant-local shift dates.

| Source / format | Grain and fields |
|---|---|
| Telemetry / JSON | event_id, timestamp, plant_id, line_id, machine_id, temperature_c, vibration_mm_s, power_kw, cycle_time_ms, machine_status |
| MES / CSV | production_id, machine_id, product_id, batch_id, shift_id, shift_start/end, planned_quantity, produced_quantity, good_quantity, planned_production_min, downtime_min, ideal_cycle_time_sec |
| AOI / Parquet | inspection_id, production_id, unit_id, attempt_number, inspection_timestamp, defect_type, inspection_result, confidence_score, inspection_system |
| Maintenance / CSV | maintenance_id, machine_id, failure_id, failure_code, start/end, maintenance_type, component, repair_duration_min |
| Master data / CSV or Parquet | plant, line, machine, product, shift definitions, ideal cycle times, operating ranges, effective dates |

Generate internally consistent production counts, unique units and inspection attempts, maintenance intervals, and sensor behavior. Planned production time excludes planned non-production periods. Inject deterministic duplicates (2%), missing sensor values (1%), invalid measurements (0.5%), late events (3%), unknown machine IDs (0.2%) and a controlled additive schema change. Document denominators and overlap. Preserve event time vs arrival time. Files partitioned by source/date; manifests identify immutable files.

## Infrastructure and cost
Azure resource group rg-factorypulse-dev; standard LRS HNS storage account; Premium Azure Databricks workspace; access connector managed identity and appropriate storage RBAC; UC external locations if supported; optional Key Vault. Region chosen after eligibility/pricing checks. Azure for Students eligibility and credits must be verified. Fabric trial only after local implementation; verify tenant access. Optional ADF, Event Hubs and Functions are phase 2, not required for MVP.

Logical storage: landing/{telemetry,mes,quality,maintenance,master_data}, checkpoints, quarantine, exports; managed or external lakehouse tables in bronze/silver/gold. Separate access boundaries via containers or suitable paths. Never directly expose managed table storage or bypass UC permissions.

Use on-demand jobs, availableNow triggers where supported, short termination/timeouts, no permanent cluster. Configure budget alerts at €5/10/20; alerts are not hard limits. Illustrative budget: storage €0.10–1, compute €5–20, optional ADF €0–3; total roughly €5–25 excluding paid Fabric, tax, networking and other extras. Verify actual DBU/VM or serverless costs using measured runs. No paid deployment without approval. Document teardown and retained storage costs.

## Medallion implementation
Catalog factorypulse; schemas bronze, silver, gold, monitoring (use configurable names if restricted).
- Bronze: raw append-only events, explicit source contracts, source filename, ingestion time, batch ID, rescued data. Auto Loader + durable schema/checkpoint paths and availableNow on supported cloud profile. Local manifest-based ingestion alternative. Preserve duplicates for audit; file replay should not duplicate ingestion unintentionally.
- Silver: typed schemas, business key deduplication, deterministic winner selection, null/range/reference checks, reject reason and payload quarantine, UTC normalization, master-data enrichment. Delta MERGE with unique source keys. Handle late events and corrections by recomputing affected historical partitions; use CDF or watermark/manifest tracking where appropriate. SCD2 machine assignment includes surrogate key, valid_from, valid_to (exclusive), current flag and event-time lookup. Handle out-of-order changes or explicitly reject unsupported cases.
- Gold: dim_plant, dim_line, dim_machine, dim_date, dim_shift, dim_product; fact_production (machine/product/shift or production_id grain), fact_quality (inspection attempt grain), fact_downtime (interval grain), fact_telemetry_hourly (machine/hour); agg_daily_oee, agg_defect_analysis, agg_data_quality. No double-counting across serial machines: distinguish machine-level counts from line output, using designated final station for line throughput. Document keys and grains.
- Governance: engineer, analyst, business user roles; least privilege; Gold-only consumption for business users. Demonstrate actual grants only if account allows; otherwise document intended configuration.

## KPI definitions
Availability = operating time / planned production time. Performance = ideal cycle time × total units / operating time (consistent units). Quality = good units / total units. OEE = product of three ratios. Aggregate from underlying numerators and denominators, not average percentages; use ideal productive time weighting when cycle times differ and document roll-up. Null for undefined denominators; flag performance >100%, do not silently clamp. FPY = first-pass good units / unique inspected units. Defective PPM = defective units / inspected units × 1e6 (distinguish defects vs defective units). MTBF = operating time / failure count; MTTR = total repair time / completed repairs. Scrap rate, throughput, energy per unit (integrate power over time with coverage checks), unplanned downtime (merge overlapping intervals). Define tests for each.

## Orchestration and observability
Lakeflow Jobs DAG: ingest bronze -> parallel silver telemetry/production/quality/maintenance/master dependencies -> quality gate -> gold -> export + monitoring. Ensure master data precedes dependent enrichment. Parameter processing date, reruns, backfill, retries, timeout, manual/scheduled trigger and failure notifications. No continuous schedule by default. Quality gate configurable thresholds. Audit run ID, timestamps, input/accepted/rejected/duplicate counts, freshness, duration, status and error reason. Reconcile counts using disjoint outcomes. Preserve evidence and real cost/benchmark data. Test failed runs and retry recovery. Optional external ADF trigger later.

## Fabric and dashboard
Databricks owns transformations; Fabric owns consumption. Export compatible Gold Delta tables to approved ADLS publication area, create shortcuts in Fabric Lakehouse and expose SQL analytics endpoint. Verify Delta protocol/features and permissions; fallback to Fabric Copy activity or compatible snapshot import into OneLake. Build Power BI semantic model and DAX measures; Desktop alternative if trial unavailable. Clearly mark unimplemented integration. Four pages: executive OEE/production/defect/downtime, machine performance and shifts, quality Pareto and FPY, engineering observability and freshness.

Public Streamlit/Plotly app uses small versioned Gold Parquet/CSV exports plus actual run metrics. Filter plant, dates, machines; show last real data refresh, synthetic label, architecture, GitHub link. No cloud secrets or paid compute needed for viewing. Deploy only after approval. Include screenshots, reproducible demo and brief recorded walkthrough if desired.

## Repository layout
```text
AGENTS.md BLUEPRINT.md PLAN.md PROGRESS.md README.md LICENSE
pyproject.toml databricks.yml .env.example .gitignore
config/{factory,data_quality,environments}.yaml
simulator/{generator,telemetry,mes,quality,maintenance,anomalies}.py
src/factorypulse/{bronze,silver,gold,common,monitoring}/
notebooks/{01_bronze,02_silver,03_gold,04_monitoring}.py
resources/factorypulse.job.yml
infrastructure/terraform/{main,variables,outputs,providers}.tf
fabric/{sql,dax,setup.md}
dashboard/{app.py,sample_data,powerbi}/
tests/{unit,integration,data_quality}/
docs/{architecture,data_model,cost_analysis,runbook}.md
docs/screenshots/
.github/workflows/{ci,deploy}.yml
```
Use compatible pinned dependency versions and a documented Windows/WSL or Linux setup. GitHub Actions lint (Ruff), pytest, Terraform validate and bundle validation where credentials permit. Deploy via explicit manual approval; prefer OIDC/federation. Never commit real Terraform state, tokens, generated large data or secrets.

## Acceptance tests
Replay file and event without duplicate business rows; unknown machines and invalid values quarantined; controlled new column captured; late event updates affected Gold dates; retry after failure safe; SCD2 historical join correct; counts reconcile; known OEE calculations pass; million-row benchmark recorded with environment and actual timing; public dashboard renders from exported data alone. Document limitations, no fabricated results.

## Interview story
One GitHub link and public dashboard demonstrating incremental ETL, governance, modelling, reliability and cost tradeoffs. Show architecture, actual pipeline execution, a deliberate invalid record, rerun/idempotency, late-event handling and Gold dashboard. CV claims must match implemented and verified functionality. Optional future work: Event Hubs/Kafka streaming, predictive maintenance, ADF and Functions. Do not add until MVP is working.
