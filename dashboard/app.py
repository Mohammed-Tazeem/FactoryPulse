"""Public, offline FactoryPulse manufacturing analytics dashboard."""

from __future__ import annotations

import json
import os
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

from analytics import (
    assign_downtime_lines,
    configured_repository_url,
    filter_frame,
    oee_components,
    quality_rates,
    table_rollup,
)


ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data"
REQUIRED = {
    "agg_daily_oee": {"plant_id", "line_id", "machine_id", "shift_date", "planned_min",
                      "operating_min", "ideal_productive_min", "total_units", "good_units"},
    "agg_line_throughput": {"plant_id", "line_id", "shift_date", "produced_units", "good_units"},
    "agg_daily_quality": {"plant_id", "line_id", "machine_id", "shift_date",
                          "inspected_units", "first_pass_good_units",
                          "first_pass_defective_units", "final_good_units", "fpy",
                          "defective_ppm", "scrap_rate"},
    "agg_defect_analysis": {"plant_id", "line_id", "machine_id", "shift_date",
                            "defect_type", "defective_units"},
    "agg_daily_downtime": {"plant_id", "machine_id", "local_date", "failure_count",
                           "repair_min", "completed_repairs", "operating_min",
                           "mttr_min", "mtbf_operating_min"},
    "dim_date": {"date_key", "year", "month", "day_of_month"},
    "dim_shift": {"shift_id", "local_start_hour", "duration_min"},
    "fact_production": {"plant_id", "line_id", "machine_id", "shift_date", "produced_quantity",
                        "good_quantity", "planned_production_min", "downtime_min",
                        "operating_min", "ideal_cycle_time_sec", "station_number"},
    "fact_downtime": {"plant_id", "machine_id", "local_date", "maintenance_type",
                      "repair_duration_min", "failure_code"},
    "dim_line": {"line_id", "plant_id", "final_station_number"},
    "dim_plant": {"plant_id", "timezone"},
    "dim_machine": {"machine_id", "plant_id", "line_id", "valid_from", "valid_to",
                    "is_current", "machine_sk"},
}


@st.cache_data(show_spinner="Loading the compact synthetic Gold snapshot…")
def load_snapshot() -> dict[str, pd.DataFrame]:
    tables = {}
    for name, required_columns in REQUIRED.items():
        path = DATA / f"{name}.parquet"
        if not path.is_file():
            raise FileNotFoundError(f"Missing public Gold snapshot table: {path.name}")
        frame = pd.read_parquet(path)
        missing = required_columns - set(frame.columns)
        if missing:
            raise ValueError(f"{name} is missing exported columns: {sorted(missing)}")
        tables[name] = frame
    return tables


st.set_page_config(page_title="FactoryPulse | Manufacturing Intelligence", page_icon="🏭",
                   layout="wide", initial_sidebar_state="expanded")
st.markdown("""
<style>
.stApp { background: #f3f6f8; font-family: 'Aptos', 'Segoe UI', sans-serif; }
[data-testid="stSidebar"] { background: #10242c; }
[data-testid="stSidebar"] * { color: #e8f0ed !important; }
.hero { padding: 1.4rem 1.7rem; border-radius: 18px; color: white;
 background: linear-gradient(115deg,#102b34,#185d58 70%,#46a68e); margin-bottom: 1rem; }
.hero h1 { margin: 0; font-size: 2.25rem; letter-spacing: -.04em; }
.hero p { margin: .4rem 0 0; color: #d7eee5; }
.eyebrow { color:#7dd9bd; font-family:'DM Mono',monospace; letter-spacing:.12em;
 text-transform:uppercase; font-size:.72rem; }
div[data-testid="stMetric"] { background:white; border:1px solid #dce5e6; padding:1rem;
 border-radius:14px; box-shadow:0 5px 20px #183a3b0a; }
.source-note { color:#667b80; font-size:.82rem; }
</style>
""", unsafe_allow_html=True)

try:
    tables = load_snapshot()
except (FileNotFoundError, ValueError, ImportError) as exc:
    st.error(f"Dashboard data could not be loaded: {exc}")
    st.stop()

metadata_path = DATA / "snapshot_metadata.json"
metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
oee_all = tables["agg_daily_oee"].copy()
oee_all["shift_date"] = pd.to_datetime(oee_all["shift_date"]).dt.date
dates = sorted(oee_all["shift_date"].unique())
plants = sorted(oee_all["plant_id"].unique())
lines = sorted(oee_all["line_id"].unique())

st.sidebar.markdown("### FACTORYPULSE")
st.sidebar.caption("Synthetic manufacturing lakehouse · Germany / India / Mexico")
date_range = st.sidebar.date_input("Plant-local production dates", value=(dates[0], dates[-1]),
                                   min_value=dates[0], max_value=dates[-1])
plant_selected = st.sidebar.multiselect("Plants", plants, default=plants)
line_selected = st.sidebar.multiselect("Production lines", lines, default=lines)
if not isinstance(date_range, tuple) or len(date_range) != 2:
    st.info("Choose both a start and end date to view the dashboard.")
    st.stop()
start_date, end_date = date_range

oee = filter_frame(oee_all, "shift_date", start_date, end_date, plant_selected, line_selected)
throughput = filter_frame(tables["agg_line_throughput"], "shift_date", start_date, end_date,
                          plant_selected, line_selected)
quality = filter_frame(tables["agg_daily_quality"], "shift_date", start_date, end_date,
                       plant_selected, line_selected)
defects = filter_frame(tables["agg_defect_analysis"], "shift_date", start_date, end_date,
                       plant_selected, line_selected)
production = filter_frame(tables["fact_production"], "shift_date", start_date, end_date,
                          plant_selected, line_selected)
maint_facts = filter_frame(tables["fact_downtime"], "local_date", start_date, end_date,
                           plant_selected, None)
maint_facts = assign_downtime_lines(maint_facts, tables["dim_machine"])
maint_facts = maint_facts.loc[maint_facts["line_id"].isin(line_selected)]

st.markdown("""
<div class="hero"><div class="eyebrow">Industrial data, made visible</div>
<h1>FactoryPulse</h1><p>Manufacturing performance and data reliability across a synthetic, multi-plant lakehouse.</p></div>
""", unsafe_allow_html=True)

tabs = st.tabs(["Executive", "Quality", "Downtime", "Data Engineering", "Architecture"])

with tabs[0]:
    st.subheader("Manufacturing performance")
    overall = oee_components(oee)
    throughput_total = int(throughput["produced_units"].sum())
    good_throughput = int(throughput["good_units"].sum())
    quality_summary = quality_rates(quality)
    metric_cols = st.columns(5)
    metric_data = [("OEE", overall["oee"], ".1%"), ("Availability", overall["availability"], ".1%"),
                   ("Performance", overall["performance"], ".1%"), ("Quality", overall["quality"], ".1%"),
                   ("Final-station output", throughput_total, ",")]
    for col, (label, value, fmt) in zip(metric_cols, metric_data):
        col.metric(label, "—" if value is None else format(value, fmt))
    st.caption("OEE, availability, performance and quality are machine-time weighted from additive Gold measures; machine percentages are not averaged. This is equipment-level OEE, distinct from final-station line throughput.")
    c1, c2 = st.columns([1.4, 1])
    if not oee.empty:
        daily = table_rollup(oee, ["shift_date"])
        daily["shift_date"] = pd.to_datetime(daily["shift_date"])
        c1.plotly_chart(px.line(daily, x="shift_date", y="oee", markers=True,
                                labels={"oee": "Equipment OEE", "shift_date": "Plant-local date"},
                                title="Machine-time weighted OEE by production date", color_discrete_sequence=["#168574"]),
                        width="stretch")
        by_line = table_rollup(oee, ["plant_id", "line_id"])
        by_line["line"] = by_line["plant_id"] + " · " + by_line["line_id"]
        c2.plotly_chart(px.bar(by_line.sort_values("oee"), x="oee", y="line", orientation="h",
                               color="plant_id", title="Equipment OEE by plant and line",
                               labels={"oee": "Machine-time weighted OEE", "line": "Production line"}), width="stretch")
    c3, c4 = st.columns(2)
    if not throughput.empty:
        by_day = throughput.groupby("shift_date", as_index=False)[["produced_units", "good_units"]].sum()
        by_day["shift_date"] = pd.to_datetime(by_day["shift_date"])
        c3.plotly_chart(px.bar(by_day, x="shift_date", y="produced_units", title="Final-station line throughput",
                               labels={"produced_units": "Units", "shift_date": "Plant-local date"},
                               color_discrete_sequence=["#e08a48"]), width="stretch")
    c4.metric("First-pass yield", "—" if quality_summary["fpy"] is None else f"{quality_summary['fpy']:.1%}")
    c4.metric("Good units at final station", f"{good_throughput:,}")

with tabs[1]:
    st.subheader("Quality and defects")
    summary = quality_rates(quality)
    a, b, c = st.columns(3)
    a.metric("Machine-grain inspected units", f"{summary['inspected_units']:,.0f}")
    b.metric("First-pass yield", "—" if summary["fpy"] is None else f"{summary['fpy']:.2%}")
    c.metric("Defective PPM", "—" if summary["defective_ppm"] is None else f"{summary['defective_ppm']:,.0f}")
    if defects.empty:
        st.info("No first-pass defect rows in this selection.")
    else:
        defect_trend = defects.groupby(["shift_date", "defect_type"], as_index=False)["defective_units"].sum()
        defect_trend["shift_date"] = pd.to_datetime(defect_trend["shift_date"])
        st.plotly_chart(px.bar(defect_trend, x="shift_date", y="defective_units", color="defect_type",
                               title="First-pass defective units by type", barmode="stack",
                               labels={"defective_units": "Distinct defective units", "shift_date": "Plant-local date"}),
                        width="stretch")
    st.caption("AOI retries reduce to one unit outcome within the production-machine grain. Summing across machines can count a serial unit at more than one station; the total is not a globally distinct factory-unit count. Defect analysis counts distinct machine-grain units failing first inspection.")

with tabs[2]:
    st.subheader("Downtime and reliability")
    if production.empty:
        st.info("No production rows match these filters.")
    else:
        machine_downtime = production.groupby(["plant_id", "line_id", "shift_date"], as_index=False).agg(
            equipment_downtime_min=("downtime_min", "sum"), operating_equipment_min=("operating_min", "sum"))
        machine_downtime["shift_date"] = pd.to_datetime(machine_downtime["shift_date"])
        st.plotly_chart(px.bar(machine_downtime, x="shift_date", y="equipment_downtime_min", color="line_id",
                               facet_col="plant_id", title="MES-recorded accumulated equipment downtime",
                               labels={"equipment_downtime_min": "Machine-minutes", "shift_date": "Plant-local date"}),
                        width="stretch")
        st.caption("Downtime is accumulated equipment-minutes from MES production records; serial machine intervals are not presented as wall-clock line downtime.")
    x, y = st.columns(2)
    unplanned = maint_facts.loc[maint_facts["maintenance_type"] == "UNPLANNED"]
    x.metric("Unplanned maintenance records", f"{len(unplanned):,}")
    x.metric("Recorded repair duration", f"{int(unplanned['repair_duration_min'].sum()):,} min")
    if not unplanned.empty:
        per_machine = unplanned.groupby(["plant_id", "line_id", "machine_id"], as_index=False).agg(
            failures=("failure_id", "nunique"), repair_min=("repair_duration_min", "sum"))
        per_machine["mttr_min"] = per_machine["repair_min"] / per_machine["failures"].where(per_machine["failures"] != 0)
        y.plotly_chart(px.scatter(per_machine, x="failures", y="mttr_min", color="plant_id",
                                  hover_name="machine_id", size="repair_min", title="Machine failure and MTTR profile",
                                  labels={"failures": "Recorded failures", "mttr_min": "MTTR (min)"}),
                        width="stretch")
    st.caption("Reliability aggregates use the Gold downtime table: unplanned failures, repair minutes, MTTR and operating minutes. Maintenance coverage is a subset of MES downtime.")

with tabs[3]:
    st.subheader("Data engineering observability")
    obs = metadata["observability"]
    r1, r2, r3, r4 = st.columns(4)
    r1.metric("Bronze telemetry rows", f"{obs['bronze_telemetry_rows']:,}")
    r2.metric("Accepted Silver events", f"{obs['accepted_telemetry_rows']:,}")
    r3.metric("Duplicate rows", f"{obs['duplicate_telemetry_rows']:,}")
    r4.metric("Quarantined events", f"{obs['quarantined_telemetry_rows']:,}")
    reconciled = (obs["duplicate_telemetry_rows"] + obs["accepted_telemetry_rows"]
                  + obs["quarantined_telemetry_rows"])
    st.success(f"Telemetry reconciles: {obs['bronze_telemetry_rows']:,} Bronze = "
               f"{reconciled:,} duplicate + accepted + quarantined rows.")
    n1, n2, n3 = st.columns(3)
    n1.metric("Silver acceptance rate", f"{obs['accepted_telemetry_rows'] / obs['bronze_telemetry_rows']:.2%}")
    n2.metric("Bronze duplicate rate", f"{obs['duplicate_telemetry_rows'] / obs['bronze_telemetry_rows']:.2%}")
    n3.metric("Telemetry quarantine rate", f"{obs['quarantined_telemetry_rows'] / obs['bronze_telemetry_rows']:.2%}")
    history = pd.DataFrame(metadata["workflow_runs"])
    st.dataframe(history, hide_index=True, width="stretch")
    st.caption(f"Gold snapshot export: {metadata['snapshot_exported_at_utc']} · "
               f"Source period: {metadata['source_period']}")
    runtime = history.set_index("run_type")["duration_seconds"]
    st.plotly_chart(px.bar(runtime.reset_index(), x="run_type", y="duration_seconds", color="run_type",
                           title="Verified Databricks workflow runtimes",
                           labels={"run_type": "Execution", "duration_seconds": "Workflow duration (seconds)"}),
                    width="stretch")
    st.caption("Quality and run history comes from the verified Databricks benchmark, not fabricated dashboard events. Full one-day baseline benchmark: 63,692 accepted, 1,108 quarantined and 1,258 duplicates.")

with tabs[4]:
    st.subheader("From synthetic events to manufacturing decisions")
    st.markdown("""
    **FactoryPulse** is a small, reproducible portfolio implementation of a manufacturing lakehouse.
    The public app runs entirely from versioned Parquet snapshots; it has no Databricks connection and
    requires no credentials or running compute.

    **Architecture**

    `Synthetic source simulator → Unity Catalog volume → Bronze Delta → Silver validation / dedup / SCD2 → Gold star schema and aggregates → Parquet snapshot → Streamlit + Plotly`

    **Engineering choices shown here**

    - Bronze preserves physical rows and source audit metadata; Silver deduplicates stable event keys and quarantines invalid records.
    - Machine assignments use SCD Type 2. Gold OEE compares machine, line and plant using additive numerators and denominators.
    - Line throughput uses designated final station 5. AOI retry attempts are reduced to unique units for FPY and defect rates.
    - Public analytics use local Parquet Gold exports. No visitor can query the Databricks workspace.
    """)
    st.code("Python · PySpark · Delta Lake · Unity Catalog · Lakeflow Jobs · Parquet · Streamlit · Plotly", language="text")
    st.info("All factory data is deterministic synthetic demonstration data. It does not describe a real factory or employer.")
    repo_url = configured_repository_url(
        os.getenv("FACTORYPULSE_REPOSITORY_URL"), metadata.get("repository_url")
    )
    if repo_url:
        st.link_button("View the GitHub repository", repo_url)
    else:
        st.caption("Set FACTORYPULSE_REPOSITORY_URL or repository_url in snapshot metadata to show the project link.")
    st.markdown(f"**Snapshot export time:** `{metadata['snapshot_exported_at_utc']}`  \n"
                f"**Source workflow run:** `{metadata['source_run_id']}`  \n"
                f"**Source period:** `{metadata['source_period']}`")
    st.caption("Plant-local shift dates are used for production, quality and downtime slices. Timestamp-level DST scenarios are outside this seven-day public snapshot.")
