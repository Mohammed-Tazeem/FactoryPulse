"""Isolation checks for the paths the Databricks pipeline resolves and writes."""

from pathlib import Path
import unittest

import yaml

from factorypulse.environment import _ALLOWED_TABLES, resolve_environment


ROOT = Path(__file__).resolve().parents[1]
NOTEBOOK = ROOT / "notebooks" / "factorypulse_pipeline.py"


class EnvironmentIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.baseline = resolve_environment("baseline")
        self.scale = resolve_environment("scale_test")

    def test_every_generated_write_table_is_environment_scoped(self):
        for schema_role, table_names in _ALLOWED_TABLES.items():
            for table_name in table_names:
                resolved = self.scale.write_table(schema_role, table_name)
                self.assertIn("factorypulse_scale_", resolved)
                self.assertNotIn("factorypulse_bronze`", resolved)
                self.scale.assert_write_table(resolved)
        self.assertEqual(set(self.scale.write_targets()),
                         {self.scale.write_table(role, name)
                          for role, names in _ALLOWED_TABLES.items() for name in names})

    def test_pipeline_write_operations_use_guarded_environment_targets(self):
        source = NOTEBOOK.read_text(encoding="utf-8")
        self.assertIn("ENV_CONFIG.write_table(schema, name)", source)
        self.assertIn("ENV_CONFIG.assert_write_table(target)", source)
        self.assertIn("ENV_CONFIG.assert_write_table(name)", source)
        self.assertIn("write_table(\"bronze\", source)", source)
        self.assertIn("write_table(\"silver\", ENV_CONFIG.quarantine_table)", source)
        self.assertIn("write_table(\"monitoring\", \"quality_metrics\")", source)
        self.assertIn("ENV_CONFIG.assert_write_table(name)", source)
        self.assertIn("USING DELTA AS {query}", source)
        self.assertNotIn("ENVIRONMENTS = yaml.safe_load", source)

    def test_oee_verification_scales_beyond_the_one_day_reference_group_count(self):
        source = NOTEBOOK.read_text(encoding="utf-8")
        self.assertIn('reference["rows"] <= 0 or reference["matched"] != reference["rows"]',
                      source)
        self.assertNotIn('reference["rows"] != 46', source)
        self.assertIn('"gold_row_counts": gold_rows', source)
        self.assertIn('"silver_unique_keys": silver_unique_keys', source)
        self.assertIn('"quarantine_total": quarantine_count', source)
        self.assertIn('"baseline_read_only_counts": baseline_counts', source)
        self.assertIn('spark.table(baseline.table(schema, name)).count()', source)
        self.assertNotIn('write_table("baseline"', source)

    def test_preflight_checks_seven_day_manifest_and_generated_output_exclusion(self):
        source = NOTEBOOK.read_text(encoding="utf-8")
        self.assertIn("def smoke():", source)
        self.assertIn("# Create only the selected environment's schemas", source)
        self.assertIn('"telemetry": 462619', source)
        self.assertIn('"mes": 945', source)
        self.assertIn('"quality": 409229', source)
        self.assertIn('"telemetry": 7, "mes": 7, "quality": 7, "maintenance": 7',
                      source)
        self.assertIn('generated_roots = {"checkpoints", "schema_tracking", "exports"}',
                      source)
        self.assertIn('Manifest input discovery includes generated pipeline outputs', source)
        self.assertIn('ENV_CONFIG.landing_file("reference/machine_assignment_changes.csv")',
                      source)

    def test_smoke_stage_remains_compatible_with_baseline_environment(self):
        source = NOTEBOOK.read_text(encoding="utf-8")
        self.assertNotIn('if ENVIRONMENT != "scale_test":', source)
        self.assertIn('if ENVIRONMENT == "scale_test":', source)
        self.assertIn('baseline_write_target_count = len(ENV_CONFIG.write_targets())', source)

    def test_monitoring_quarantine_and_scd2_merge_targets(self):
        for name in ("runs", "processed_files", "quality_metrics"):
            self.assertEqual(
                self.scale.write_table("monitoring", name),
                f"`workspace`.`factorypulse_scale_monitoring`.`{name}`",
            )
        self.assertEqual(
            self.scale.write_table("silver", self.scale.quarantine_table),
            "`workspace`.`factorypulse_scale_silver`.`quarantine`",
        )
        self.assertEqual(
            self.scale.write_table("silver", "machine_history"),
            "`workspace`.`factorypulse_scale_silver`.`machine_history`",
        )

    def test_checkpoint_schema_tracking_export_and_landing_paths(self):
        fingerprint = "a" * 64
        self.assertEqual(
            self.scale.checkpoint_path("telemetry", fingerprint),
            "/Volumes/workspace/factorypulse_scale/landing/checkpoints/telemetry/"
            + fingerprint,
        )
        for source in ("telemetry", "mes", "quality", "maintenance", "master_data"):
            self.assertTrue(self.scale.schema_tracking_path(source).startswith(
                "/Volumes/workspace/factorypulse_scale/landing/schema_tracking/"))
        gold_tables = sorted(_ALLOWED_TABLES["gold"])
        for table_name in gold_tables:
            self.assertEqual(
                self.scale.export_path(table_name),
                f"/Volumes/workspace/factorypulse_scale/landing/exports/{table_name}",
            )
        self.assertEqual(
            self.scale.landing_file("manifest.json"),
            "/Volumes/workspace/factorypulse_scale/landing/manifest.json",
        )
        self.assertEqual(
            self.scale.landing_file("reference/machine_assignment_changes.csv"),
            "/Volumes/workspace/factorypulse_scale/landing/reference/"
            "machine_assignment_changes.csv",
        )
        source = NOTEBOOK.read_text(encoding="utf-8")
        self.assertIn('ENV_CONFIG.landing_file("manifest.json")', source)
        self.assertIn("ENV_CONFIG.landing_file(relative.as_posix())", source)
        self.assertIn('ENV_CONFIG.landing_file("reference/machine_assignment_changes.csv")',
                      source)
        self.assertIn("ENV_CONFIG.checkpoint_path(\"telemetry\", entry[\"sha256\"])",
                      source)
        self.assertIn("ENV_CONFIG.schema_tracking_path(\"telemetry\")", source)
        self.assertIn("ENV_CONFIG.export_path(name)", source)

    def test_scale_test_rejects_baseline_table_and_storage_targets(self):
        for schema_role, table_names in _ALLOWED_TABLES.items():
            for table_name in table_names:
                with self.assertRaises(ValueError):
                    self.scale.assert_write_table(self.baseline.table(schema_role, table_name))
        baseline_storage = (
            self.baseline.checkpoint_path("telemetry", "b" * 64),
            self.baseline.schema_tracking_path("telemetry"),
            self.baseline.export_path("fact_production"),
        )
        for path in baseline_storage:
            with self.assertRaises(ValueError):
                self.scale.assert_write_path(path)
        for invalid in (
            "/Volumes/workspace/factorypulse_bronze/landing/checkpoints/telemetry/" + "c" * 64,
            "/Volumes/workspace/factorypulse_scale/landing/../factorypulse_bronze/landing/exports/x",
        ):
            with self.assertRaises(ValueError):
                self.scale.assert_write_path(invalid)

    def test_notebook_requires_environment_and_imports_deployed_package(self):
        source = NOTEBOOK.read_text(encoding="utf-8")
        self.assertIn('ENVIRONMENT = widget("environment", "")', source)
        self.assertIn('if not ENVIRONMENT:', source)
        self.assertIn('raise ValueError("The environment job parameter is required")', source)
        self.assertIn('SOURCE_ROOT = widget("project_source_root", "")', source)
        self.assertIn("sys.path.insert(0, SOURCE_ROOT)", source)
        self.assertIn("from factorypulse.environment import resolve_environment", source)
        self.assertNotIn("open(\"/Workspace/Users/", source)

    def test_all_workflow_tasks_pass_explicit_environment_configuration(self):
        bundle = yaml.safe_load((ROOT / "resources" / "factorypulse.job.yml")
                                .read_text(encoding="utf-8"))
        tasks = bundle["resources"]["jobs"]["factorypulse_pipeline"]["tasks"]
        self.assertEqual(len(tasks), 7)
        self.assertEqual({task["task_key"] for task in tasks},
                         {"smoke", "bronze", "silver", "quality_gate", "gold", "export",
                          "verify"})
        for task in tasks:
            parameters = task["notebook_task"]["base_parameters"]
            self.assertEqual(parameters["environment"], "${var.environment}")
            self.assertEqual(parameters["project_source_root"], "${var.project_source_root}")
        bronze = next(task for task in tasks if task["task_key"] == "bronze")
        self.assertEqual(bronze["depends_on"], [{"task_key": "smoke"}])

    def test_bundle_has_distinct_scale_job_and_deploys_importable_source(self):
        config = yaml.safe_load((ROOT / "databricks.yml").read_text(encoding="utf-8"))
        self.assertIn("src/factorypulse/**", config["sync"]["include"])
        self.assertEqual(config["variables"]["project_source_root"]["default"],
                         "${workspace.file_path}/src")
        self.assertEqual(config["targets"]["free"].get("variables", {}).get("job_name"), None)
        self.assertEqual(config["targets"]["scale_test"]["variables"]["environment"],
                         "scale_test")
        self.assertEqual(config["targets"]["scale_test"]["variables"]["job_name"],
                         "factorypulse-scale-test-pipeline")

    def test_unknown_or_missing_environment_is_rejected_and_baseline_is_compatible(self):
        for value in (None, "", "scale", "production"):
            with self.assertRaises(ValueError):
                resolve_environment(value)
        self.assertEqual(self.baseline.table("bronze", "telemetry"),
                         "`workspace`.`factorypulse_bronze`.`telemetry`")
        self.assertEqual(self.baseline.landing_volume,
                         "/Volumes/workspace/factorypulse_bronze/landing")
        self.assertEqual(self.baseline.checkpoint_path("telemetry", "d" * 64),
                         "/Volumes/workspace/factorypulse_bronze/landing/checkpoints/"
                         "telemetry/" + "d" * 64)

    def test_landing_and_identifier_inputs_cannot_escape_configuration(self):
        for path in ("../baseline/table", "/Volumes/workspace/factorypulse_bronze/landing/x"):
            with self.assertRaises(ValueError):
                self.scale.landing_file(path)
        with self.assertRaises(ValueError):
            self.scale.write_table("silver", "quarantine`; DROP SCHEMA workspace")


if __name__ == "__main__":
    unittest.main()
