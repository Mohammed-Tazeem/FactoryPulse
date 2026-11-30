# FactoryPulse

**A synthetic manufacturing lakehouse and public analytics demo.** FactoryPulse turns MES, AOI inspection, maintenance, machine telemetry and master data into validated Bronze, Silver and Gold data, then serves a compact Gold snapshot in an offline Streamlit dashboard.

Every factory record is deterministic synthetic data. No employer, customer or production data is used. The dashboard reads local Parquet files only; it needs no Databricks credentials and does not start cloud compute.

## Architecture

```mermaid
flowchart LR
    S[Python synthetic source generator] --> L[Managed Unity Catalog landing volume]
    L --> B[Bronze Delta: immutable source rows]
    B --> V[Silver Delta: typed, deduplicated, enriched]
    V --> Q[Quarantine and quality metrics]
    V --> G[Gold facts, dimensions and KPI aggregates]
    G --> P[Small versioned Parquet snapshot]
    P --> D[Streamlit and Plotly dashboard]
```

The tested cloud execution profile is **Databricks Free Edition** using serverless Jobs and Unity Catalog managed storage. Scale testing uses isolated `factorypulse_scale_*` schemas and a separate landing volume. Read the [architecture review](docs/architecture.md), [data model](docs/data_model.md), [Free Edition runbook](docs/databricks_free.md) and [seven-day benchmark](docs/performance_benchmark.md) for implementation evidence and limits.

## Verified results

| Evidence | Result |
| --- | --- |
| One-day baseline workflow | 66,058 Bronze telemetry rows; 63,692 accepted Silver events; 1,108 quarantined; 1,258 duplicates; 135 Gold production facts |
| One-day KPI reference | 46/46 machine/line/day OEE checks passed |
| Seven-day scale workflow | 462,619 Bronze telemetry rows; 445,879 accepted; 7,721 quarantined; 9,019 duplicates; 945 production facts |
| Seven-day KPI reference | 316/316 machine/line/day OEE checks passed |
| Seven-day initial / unchanged replay | 8m54s / 5m36s; the replay skipped all 33 unchanged Bronze files |
| Environment isolation | Baseline and scale-test resource namespaces remained separate; baseline counts matched recorded evidence after scale execution |

These are observed Databricks Free Edition results, not local estimates. Run IDs, task durations, reconciliation and limitations are in [the benchmark](docs/performance_benchmark.md) and [progress log](PROGRESS.md).

## Dashboard

Five views cover executive OEE and final-station throughput, machine-grain quality and defects, downtime and reliability, pipeline observability, and architecture. Filters select plant-local production dates, plants and lines. OEE is rolled up from additive numerators and denominators; it is not an average of machine percentages. Serial-machine throughput is not added together: line output comes from the designated final station. AOI retry counts and machine-grain inspected-unit counts are labelled separately.

The checked-in snapshot consists of 12 real synthetic Gold Parquet exports (61,346 bytes), plus metadata and a SHA-256/schema/row-count manifest. It excludes raw telemetry and detailed AOI-attempt facts. The data covers 2025-01-15 through 2025-01-21. Snapshot provenance and refresh time are displayed in the dashboard.

### Run locally

Python 3.11 is used for local validation and the dashboard dependency set.

```powershell
python -m pip install -r dashboard/requirements.txt
python -m streamlit run dashboard/app.py
```

Open `http://localhost:8501`. The app resolves its Parquet directory relative to `dashboard/app.py`, so it runs from the repository root without a Databricks profile, `.env` file or generated landing data.

To show the repository link, configure the URL in `dashboard/data/snapshot_metadata.json` or set an environment variable in PowerShell:

```powershell
$env:FACTORYPULSE_REPOSITORY_URL = "https://github.com/OWNER/REPOSITORY"
python -m streamlit run dashboard/app.py
```

Only HTTPS URLs on `github.com` are accepted; an unset or invalid value hides the link without breaking the app. No Git remote is configured in this checkout, so the repository URL is intentionally blank.

For Community Cloud preparation and deployment instructions, see [docs/dashboard_deployment.md](docs/dashboard_deployment.md). The dashboard is locally validated but **not publicly deployed**. Public deployment requires an authorized GitHub repository and a separate deployment action.

## Technology

Python 3.11 · PyArrow · PyYAML · PySpark · Delta Lake · Databricks Free Edition · Unity Catalog · Lakeflow Jobs · Streamlit · Plotly · Parquet · Ruff · unittest

## Implemented and planned

**Implemented and verified:** deterministic synthetic generation and manifest validation; isolated Databricks baseline and scale-test bundles; Bronze ingestion; Silver schema validation, deduplication, quarantine and SCD Type 2; Gold facts/dimensions and manufacturing KPI checks; run monitoring; export; static dashboard; local automated validation.

**Not implemented or not verified:** Azure infrastructure/ADLS deployment, Microsoft Fabric/OneLake and Power BI integration, 30-day scale execution, DST transition testing, public GitHub publication and Streamlit Community Cloud deployment. No paid service or trial has been provisioned.

## Validate locally

On Windows PowerShell:

```powershell
$env:PYTHONPATH = "src"
python -m unittest discover -s tests -v
python -m ruff check src tests dashboard notebooks
python -m compileall -q src tests dashboard notebooks
```

The `PYTHONPATH` assignment supports the repository's `src/factorypulse` layout when editable installation is unavailable. Dashboard calculations, exported snapshot integrity, configuration handling, environment isolation and generator contracts are covered by the test suite.
