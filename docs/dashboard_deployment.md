# Public recruiter dashboard

FactoryPulse's Streamlit dashboard reads only the small, versioned files in `dashboard/data/`. It has no Databricks client, workspace URL, secret, or live query. Visitors do not start or depend on Databricks compute. The checked-in Parquet tables are actual synthetic Gold exports from the seven-day scale run; their names and schemas retain the Databricks export contracts.

The dashboard has Executive, Quality, Downtime, Data Engineering and Architecture views. Its OEE rollup uses summed planned minutes, operating minutes, ideal productive minutes, total units and good units. It does not average machine OEE percentages. Throughput uses the Gold final-station aggregate, quality uses the machine/day unique-unit aggregates, and maintenance rows are assigned to their active SCD2 line using their event-time start timestamp. Equipment downtime is labelled in accumulated machine-minutes; it is not represented as elapsed line downtime. Detailed grains and formulas are in [the data model](data_model.md).

All values are synthetic. The displayed seven-day production range is 2025-01-15 through 2025-01-21. Workflow run history and telemetry reconciliation are recorded facts from Databricks runs `334582329675169` and `612893587480549`; see [the benchmark](performance_benchmark.md). The repository URL is configurable and blank until the actual public repository URL is known. Set `FACTORYPULSE_REPOSITORY_URL` locally or edit `dashboard/data/snapshot_metadata.json` before deploying.

## Local run

Use Python 3.11, matching the project and intended Community Cloud runtime. From the repository root in PowerShell:

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install -r dashboard/requirements.txt
python -m streamlit run dashboard/app.py
```

The dashboard opens at Streamlit's local URL (normally `http://localhost:8501`). No `.env`, Databricks profile, or local generator output is required. To set the repository link for a local session:

```powershell
$env:FACTORYPULSE_REPOSITORY_URL = "https://github.com/OWNER/REPOSITORY"
python -m streamlit run dashboard/app.py
```

On macOS/Linux, activate with `source .venv/bin/activate`; set the variable with `export FACTORYPULSE_REPOSITORY_URL=https://github.com/OWNER/REPOSITORY`.

## Streamlit Community Cloud deployment

Community Cloud searches the app entrypoint directory for dependency files before searching the repository root, and selects the first file it finds. `dashboard/requirements.txt` is therefore colocated with `dashboard/app.py`; it is the only requirements file in the repo. The root `pyproject.toml` remains for the source package and developer tooling, but the app-local requirements file is selected first. The pinned app dependencies are limited to Streamlit, Plotly, pandas and PyArrow; PySpark, Databricks SDK and Azure SDK are not used. Community Cloud has finite shared CPU, memory and storage limits that may change. See the official [Community Cloud overview](https://docs.streamlit.io/deploy/streamlit-community-cloud), [deployment guide](https://docs.streamlit.io/deploy/streamlit-community-cloud/deploy-your-app/deploy), [dependency guide](https://docs.streamlit.io/deploy/streamlit-community-cloud/deploy-your-app/app-dependencies) and [resource-limit notes](https://docs.streamlit.io/deploy/streamlit-community-cloud/manage-your-app#resource-limits).

### Plotly import failure investigation

The previous root `requirements.txt` already pinned `plotly==6.9.0`, so the current repository did not lack the Plotly declaration. The reported `ModuleNotFoundError` means the deployed environment did not receive that requirements set; the available evidence cannot distinguish a stale Cloud build/cache from a branch or entrypoint configuration mismatch. To remove dependency discovery ambiguity, the pins now live beside `dashboard/app.py` in `dashboard/requirements.txt`, and the duplicate root requirements file was removed. Community Cloud searches the entrypoint directory first, so that file is selected before the root project's `pyproject.toml`. If the error persists after deployment, check the selected branch and app path, then inspect build logs and clear the app cache/reboot.

1. Push the repository, including `dashboard/requirements.txt`, `dashboard/data/*.parquet`, `dashboard/data/snapshot_metadata.json` and the snapshot manifest, to GitHub. Confirm the repository does not contain local `.databricks/`, `.env`, tokens or large generated `data/` folders.
2. Sign in at [share.streamlit.io](https://share.streamlit.io/) with GitHub and grant access to the repository.
3. Choose **Create app**, select the repository and branch, and set the app file path to `dashboard/app.py`. In **Advanced settings**, choose Python **3.11** to match local validation. Community Cloud currently defaults new apps to Python 3.12; it supports currently security-maintained Python releases and lets you select the version during deployment. See the official [deploy guide](https://docs.streamlit.io/deploy/streamlit-community-cloud/deploy-your-app/deploy).
4. In the app settings' Secrets section, optionally set a link in metadata instead; there are no required secrets. Do not add Databricks credentials.
5. Deploy and wait for the build to finish. Open the assigned `*.streamlit.app` URL in a private browser session to verify the public pages and filters. Only record the dashboard as deployed after that URL is reachable and checked.

If the app reports `ModuleNotFoundError` for a pinned package after a push, first confirm the selected branch contains `dashboard/requirements.txt` and the entrypoint is `dashboard/app.py`. Check the Community Cloud build logs for the dependency installation step; clear the app cache and reboot/redeploy if the running environment predates the requirements change. Do not add Databricks credentials to resolve dashboard import errors.

Public deployment itself is intentionally not performed as part of local readiness work. It requires the repository to be pushed and an authorized Community Cloud deployment action. Community Cloud's current free-tier resources are shared and can change; it is appropriate for this small static synthetic portfolio demo, not a production SLA.

## Refreshing the static snapshot

Export compatible Gold Parquet tables from a separately authorized Databricks workflow, copy only the tables needed by the dashboard, and replace the files under `dashboard/data/`. Update `snapshot_metadata.json` only from verified run outputs. Do not put workspace tokens or a live connection into the public app. Keep a copy of the prior snapshot and run `python -m unittest discover -s tests -v` before committing an update.
