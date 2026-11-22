"""Grain-aware calculations for the public FactoryPulse dashboard."""

from __future__ import annotations

from collections.abc import Iterable
from urllib.parse import urlparse

import pandas as pd


def configured_repository_url(env_value: str | None, metadata_value: str | None) -> str | None:
    """Accept only a complete HTTPS GitHub repository URL from config or metadata."""
    candidate = (env_value or metadata_value or "").strip()
    if not candidate:
        return None
    parsed = urlparse(candidate)
    segments = [part for part in parsed.path.split("/") if part]
    if (parsed.scheme != "https" or parsed.hostname not in {"github.com", "www.github.com"}
            or len(segments) < 2 or any(part in {".", ".."} for part in segments)):
        return None
    return candidate.rstrip("/")


def filter_frame(
    frame: pd.DataFrame,
    date_column: str,
    start_date: object,
    end_date: object,
    plants: Iterable[str] | None,
    lines: Iterable[str] | None,
) -> pd.DataFrame:
    """Filter Gold rows using their plant-local date and optional dimensions."""
    result = frame.copy()
    dates = pd.to_datetime(result[date_column]).dt.date
    result = result.loc[(dates >= start_date) & (dates <= end_date)]
    selected_plants = set(plants) if plants is not None else None
    selected_lines = set(lines) if lines is not None else None
    if selected_plants is not None:
        if not selected_plants:
            return result.iloc[0:0].reset_index(drop=True)
        result = result.loc[result["plant_id"].isin(selected_plants)]
    if selected_lines is not None and "line_id" in result:
        if not selected_lines:
            return result.iloc[0:0].reset_index(drop=True)
        result = result.loc[result["line_id"].isin(selected_lines)]
    return result.reset_index(drop=True)


def assign_downtime_lines(
    records: pd.DataFrame, machine_history: pd.DataFrame
) -> pd.DataFrame:
    """Resolve each maintenance interval to the machine line active at start_ts."""
    candidates = records.merge(
        machine_history[["machine_id", "plant_id", "line_id", "valid_from", "valid_to"]],
        on=["machine_id", "plant_id"],
        how="left",
        suffixes=("", "_history"),
    )
    starts = pd.to_datetime(candidates["start_ts"])
    valid_from = pd.to_datetime(candidates["valid_from"])
    valid_to = pd.to_datetime(candidates["valid_to"])
    active = starts.ge(valid_from) & (valid_to.isna() | starts.lt(valid_to))
    assigned = candidates.loc[active].drop_duplicates("maintenance_id").copy()
    if len(assigned) != len(records):
        missing = sorted(set(records["maintenance_id"]) - set(assigned["maintenance_id"]))
        raise ValueError(f"Could not resolve SCD2 line for downtime records: {missing[:5]}")
    return assigned.drop(columns=["valid_from", "valid_to"]).reset_index(drop=True)


def oee_components(frame: pd.DataFrame) -> dict[str, float | None]:
    """Roll up OEE from summed time/unit components, never averaged ratios."""
    planned = float(frame["planned_min"].sum())
    operating = float(frame["operating_min"].sum())
    ideal = float(frame["ideal_productive_min"].sum())
    produced = float(frame["total_units"].sum())
    good = float(frame["good_units"].sum())
    availability = operating / planned if planned else None
    performance = ideal / operating if operating else None
    quality = good / produced if produced else None
    oee = (ideal / planned) * (good / produced) if planned and produced else None
    return {
        "availability": availability,
        "performance": performance,
        "quality": quality,
        "oee": oee,
        "planned_min": planned,
        "operating_min": operating,
        "ideal_productive_min": ideal,
        "produced_units": produced,
        "good_units": good,
    }


def quality_rates(frame: pd.DataFrame) -> dict[str, float | None]:
    inspected = float(frame["inspected_units"].sum())
    first_good = float(frame["first_pass_good_units"].sum())
    first_defects = float(frame["first_pass_defective_units"].sum())
    final_good = float(frame["final_good_units"].sum())
    return {
        "fpy": first_good / inspected if inspected else None,
        "defective_ppm": first_defects / inspected * 1_000_000 if inspected else None,
        "scrap_rate": (inspected - final_good) / inspected if inspected else None,
        "inspected_units": inspected,
        "first_pass_defective_units": first_defects,
    }


def table_rollup(frame: pd.DataFrame, groups: list[str]) -> pd.DataFrame:
    """Recalculate ratios for the requested grain from additive components."""
    rolled = frame.groupby(groups, as_index=False, dropna=False).agg(
        planned_min=("planned_min", "sum"),
        operating_min=("operating_min", "sum"),
        ideal_productive_min=("ideal_productive_min", "sum"),
        total_units=("total_units", "sum"),
        good_units=("good_units", "sum"),
    )
    rolled["availability"] = rolled["operating_min"] / rolled["planned_min"].where(
        rolled["planned_min"] != 0
    )
    rolled["performance"] = rolled["ideal_productive_min"] / rolled[
        "operating_min"
    ].where(rolled["operating_min"] != 0)
    rolled["quality"] = rolled["good_units"] / rolled["total_units"].where(
        rolled["total_units"] != 0
    )
    rolled["oee"] = (
        rolled["ideal_productive_min"] / rolled["planned_min"].where(
            rolled["planned_min"] != 0
        )
    ) * (rolled["good_units"] / rolled["total_units"].where(rolled["total_units"] != 0))
    return rolled
