from __future__ import annotations

import ast
import hashlib
import unittest
from datetime import date
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

from dashboard.analytics import (
    assign_downtime_lines,
    configured_repository_url,
    filter_frame,
    oee_components,
    quality_rates,
)
from dashboard.snapshot_manifest import build_manifest


ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "dashboard" / "data"


class DashboardCalculationTests(unittest.TestCase):
    def test_cloud_requirements_cover_dashboard_imports_without_heavy_sdks(self):
        requirements = DATA.parent / "requirements.txt"
        self.assertTrue(requirements.is_file())
        self.assertFalse((ROOT / "requirements.txt").exists())
        pinned = {
            line.split("==", maxsplit=1)[0].strip().lower()
            for line in requirements.read_text(encoding="utf-8").splitlines()
            if line.strip() and not line.lstrip().startswith("#")
        }
        self.assertEqual(pinned, {"streamlit", "plotly", "pandas", "pyarrow"})
        devcontainer = (ROOT / ".devcontainer" / "devcontainer.json").read_text(
            encoding="utf-8"
        )
        self.assertIn("dashboard/requirements.txt", devcontainer)
        self.assertNotIn("pip3 install --user streamlit", devcontainer)

        imported = set()
        for module_path in (ROOT / "dashboard" / "app.py",
                            ROOT / "dashboard" / "analytics.py",
                            ROOT / "dashboard" / "snapshot_manifest.py"):
            tree = ast.parse(module_path.read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    imported.update(alias.name.split(".", maxsplit=1)[0] for alias in node.names)
                elif isinstance(node, ast.ImportFrom) and node.module:
                    imported.add(node.module.split(".", maxsplit=1)[0])
        external_runtime_imports = imported & {"streamlit", "plotly", "pandas", "pyarrow"}
        self.assertEqual(external_runtime_imports, pinned)
        self.assertFalse(imported & {"pyspark", "databricks", "azure"})

    def test_oee_rollup_uses_additive_components_not_average_percentages(self):
        frame = pd.DataFrame(
            [
                {"planned_min": 100, "operating_min": 90, "ideal_productive_min": 45,
                 "total_units": 100, "good_units": 90},
                {"planned_min": 900, "operating_min": 450, "ideal_productive_min": 225,
                 "total_units": 1000, "good_units": 800},
            ]
        )
        actual = oee_components(frame)
        self.assertAlmostEqual(actual["availability"], 0.54)
        self.assertAlmostEqual(actual["performance"], 270 / 540)
        self.assertAlmostEqual(actual["quality"], 890 / 1100)
        self.assertAlmostEqual(actual["oee"], (270 / 1000) * (890 / 1100))
        unweighted_average = ((0.45 * 0.9) + (0.25 * 0.8)) / 2
        self.assertNotAlmostEqual(actual["oee"], unweighted_average)

    def test_quality_rollup_uses_unit_counts_and_handles_empty_denominator(self):
        frame = pd.DataFrame(
            [{"inspected_units": 100, "first_pass_good_units": 92,
              "first_pass_defective_units": 8, "final_good_units": 97}]
        )
        actual = quality_rates(frame)
        self.assertAlmostEqual(actual["fpy"], 0.92)
        self.assertAlmostEqual(actual["defective_ppm"], 80_000)
        self.assertAlmostEqual(actual["scrap_rate"], 0.03)
        empty = quality_rates(frame.iloc[0:0])
        self.assertIsNone(empty["fpy"])

    def test_date_plant_line_filters_are_applied(self):
        frame = pd.DataFrame(
            [{"date": date(2025, 1, 15), "plant_id": "DE01", "line_id": "DE01-L01"},
             {"date": date(2025, 1, 16), "plant_id": "DE01", "line_id": "DE01-L02"},
             {"date": date(2025, 1, 15), "plant_id": "IN01", "line_id": "IN01-L01"}]
        )
        result = filter_frame(frame, "date", date(2025, 1, 15), date(2025, 1, 15),
                              ["DE01"], ["DE01-L01"])
        self.assertEqual(len(result), 1)
        self.assertEqual(result.iloc[0]["plant_id"], "DE01")

    def test_repository_url_configuration_is_optional_and_validated(self):
        self.assertIsNone(configured_repository_url(None, ""))
        self.assertEqual(
            configured_repository_url(None, "https://github.com/example/factorypulse"),
            "https://github.com/example/factorypulse",
        )
        self.assertEqual(
            configured_repository_url("https://github.com/owner/repo", "https://github.com/other/repo"),
            "https://github.com/owner/repo",
        )
        self.assertIsNone(configured_repository_url("http://example.com/repo", None))
        self.assertIsNone(configured_repository_url("https://github.com/owner", None))

    def test_downtime_assignment_resolves_scd2_line_at_event_time(self):
        records = pd.DataFrame(
            [{"maintenance_id": "m1", "machine_id": "M1", "plant_id": "DE01",
              "start_ts": "2025-01-15 10:30:00", "failure_id": "f1"},
             {"maintenance_id": "m2", "machine_id": "M1", "plant_id": "DE01",
              "start_ts": "2025-01-15 11:30:00", "failure_id": "f2"}]
        )
        history = pd.DataFrame(
            [{"machine_id": "M1", "plant_id": "DE01", "line_id": "L1",
              "valid_from": "2025-01-01 00:00:00", "valid_to": "2025-01-15 11:00:00"},
             {"machine_id": "M1", "plant_id": "DE01", "line_id": "L2",
              "valid_from": "2025-01-15 11:00:00", "valid_to": None}]
        )
        actual = assign_downtime_lines(records, history)
        self.assertEqual(actual["line_id"].tolist(), ["L1", "L2"])

    def test_public_snapshot_parquet_matches_export_table_grains(self):
        expected_rows = {
            "agg_daily_oee": 316,
            "agg_line_throughput": 63,
            "agg_daily_quality": 316,
            "agg_defect_analysis": 316,
            "agg_daily_downtime": 63,
            "dim_date": 7,
            "dim_line": 9,
            "dim_machine": 46,
            "dim_plant": 3,
            "dim_shift": 3,
            "fact_production": 945,
            "fact_downtime": 63,
        }
        self.assertEqual(len(list(DATA.glob("*.parquet"))), len(expected_rows))
        for table, rows in expected_rows.items():
            parquet_path = DATA / f"{table}.parquet"
            self.assertTrue(parquet_path.is_file(), table)
            metadata = pq.read_metadata(parquet_path)
            self.assertEqual(metadata.num_rows, rows, table)
            self.assertTrue(metadata.schema.to_arrow_schema().names, table)

    def test_snapshot_manifest_matches_parquet_checksums_and_real_gold_kpis(self):
        manifest = build_manifest()
        self.assertEqual(set(manifest["tables"]),
                         {path.name for path in DATA.glob("*.parquet")})
        for name, entry in manifest["tables"].items():
            raw = (DATA / name).read_bytes()
            self.assertEqual(hashlib.sha256(raw).hexdigest(), entry["sha256"])
            self.assertEqual(pq.read_metadata(DATA / name).num_rows, entry["rows"])

        oee = pd.read_parquet(DATA / "agg_daily_oee.parquet")
        components = oee_components(oee)
        self.assertAlmostEqual(components["oee"],
                               oee["ideal_productive_min"].sum()
                               / oee["planned_min"].sum()
                               * oee["good_units"].sum() / oee["total_units"].sum())
        throughput = pd.read_parquet(DATA / "agg_line_throughput.parquet")
        self.assertEqual(int(throughput["produced_units"].sum()), 81336)


if __name__ == "__main__":
    unittest.main()
