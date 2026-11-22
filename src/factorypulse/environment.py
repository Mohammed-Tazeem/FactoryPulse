"""Validated table and storage namespaces for FactoryPulse deployments."""

from dataclasses import dataclass
from pathlib import PurePosixPath
import posixpath
import re

_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_BASELINE_SCHEMAS = {
    "bronze": "factorypulse_bronze", "silver": "factorypulse_silver",
    "gold": "factorypulse_gold", "monitoring": "factorypulse_monitoring",
}
_SCALE_SCHEMAS = {
    "bronze": "factorypulse_scale_bronze", "silver": "factorypulse_scale_silver",
    "gold": "factorypulse_scale_gold", "monitoring": "factorypulse_scale_monitoring",
}


@dataclass(frozen=True)
class EnvironmentConfig:
    name: str
    catalog: str
    schemas: dict[str, str]
    landing_volume: str
    checkpoint_root: str
    schema_tracking_root: str
    export_root: str
    quarantine_table: str = "quarantine"

    def table(self, schema: str, name: str) -> str:
        if schema not in self.schemas or not _IDENT.fullmatch(name):
            raise ValueError("Unapproved table identifier")
        return f"`{self.catalog}`.`{self.schemas[schema]}`.`{name}`"

    def write_table(self, schema: str, name: str) -> str:
        """Resolve and validate a table identifier before a pipeline write."""
        identifier = self.table(schema, name)
        self.assert_write_table(identifier)
        return identifier

    def write_targets(self) -> tuple[str, ...]:
        """Return every approved table target for this environment."""
        return tuple(sorted(
            self.write_table(schema, name)
            for schema, names in _ALLOWED_TABLES.items()
            for name in names
        ))

    def assert_write_table(self, identifier: str) -> None:
        allowed = {self.table(schema, name) for schema, name in self.schemas.items()
                   for name in _ALLOWED_TABLES[schema]}
        if identifier not in allowed:
            raise ValueError(f"Write target is outside {self.name} allowlist: {identifier}")

    def create_schema_sql(self, schema: str) -> str:
        if schema not in self.schemas:
            raise ValueError("Unknown schema role")
        return f"CREATE SCHEMA IF NOT EXISTS `{self.catalog}`.`{self.schemas[schema]}`"

    def checkpoint_path(self, source: str, fingerprint: str) -> str:
        if source != "telemetry" or not re.fullmatch(r"[a-f0-9]{64}", fingerprint):
            raise ValueError("Invalid checkpoint components")
        return self.assert_write_path(f"{self.checkpoint_root}/{source}/{fingerprint}")

    def schema_tracking_path(self, source: str) -> str:
        if source not in {"telemetry", "mes", "quality", "maintenance", "master_data"}:
            raise ValueError("Invalid schema tracking source")
        return self.assert_write_path(f"{self.schema_tracking_root}/{source}")

    def export_path(self, name: str) -> str:
        if not _IDENT.fullmatch(name):
            raise ValueError("Invalid export name")
        return self.assert_write_path(f"{self.export_root}/{name}")

    def landing_file(self, relative_path: str) -> str:
        """Resolve a read path contained by this environment's landing volume."""
        relative = PurePosixPath(relative_path)
        if relative.is_absolute() or ".." in relative.parts or not relative.parts:
            raise ValueError("Invalid landing path")
        return f"{self.landing_volume}/{relative.as_posix()}"

    def assert_write_path(self, path: str) -> str:
        """Reject storage writes outside this environment's isolated roots."""
        if not path.startswith("/"):
            raise ValueError("Storage paths must be absolute")
        normalized = posixpath.normpath(path)
        roots = (self.checkpoint_root, self.schema_tracking_root, self.export_root)
        if not any(normalized == root or normalized.startswith(f"{root}/") for root in roots):
            raise ValueError(f"Write path is outside {self.name} storage roots: {path}")
        if self.name == "scale_test" and normalized.startswith(
                "/Volumes/workspace/factorypulse_bronze/"):
            raise ValueError(f"Scale-test write path targets baseline storage: {path}")
        return normalized


_ALLOWED_TABLES = {
    "bronze": {"telemetry", "mes", "quality", "maintenance", "master_data"},
    "silver": {"machine", "line", "plant", "product", "shift", "machine_history",
               "telemetry", "production", "quality", "maintenance", "quarantine"},
    "gold": {"dim_plant", "dim_line", "dim_machine", "dim_date", "dim_shift",
             "dim_product", "fact_production", "fact_quality", "fact_downtime",
             "fact_telemetry_hourly", "agg_daily_oee", "agg_line_throughput",
             "agg_daily_quality", "agg_defect_analysis", "agg_daily_downtime"},
    "monitoring": {"processed_files", "quality_metrics", "runs"},
}


def resolve_environment(name: str | None) -> EnvironmentConfig:
    if name == "baseline":
        schemas = _BASELINE_SCHEMAS
        volume = "/Volumes/workspace/factorypulse_bronze/landing"
    elif name == "scale_test":
        schemas = _SCALE_SCHEMAS
        volume = "/Volumes/workspace/factorypulse_scale/landing"
    else:
        raise ValueError("Environment must be baseline or scale_test")
    prefix = "/Volumes/workspace/factorypulse_bronze/landing" if name == "baseline" else volume
    return EnvironmentConfig(name, "workspace", schemas.copy(), volume,
                             f"{prefix}/checkpoints", f"{prefix}/schema_tracking",
                             f"{prefix}/exports")
