"""Landing checks: deterministic files, explicit fields, and source relationships."""

import csv
import hashlib
import json
from pathlib import Path

import pyarrow.parquet as pq

from factorypulse.contracts import AOI, MAINTENANCE, MES, TELEMETRY


def _csv_rows(path):
    with path.open(newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def validate(root: Path):
    root = Path(root)
    manifest = json.loads((root / "manifest.json").read_text(encoding="utf-8"))
    if not manifest.get("synthetic"):
        raise ValueError("Only synthetic landing manifests are accepted")
    counts = {}
    files = {}
    for entry in manifest["files"]:
        relative = Path(entry["path"])
        if relative.is_absolute() or ".." in relative.parts:
            raise ValueError("Manifest path escapes landing root")
        path = root / relative
        if hashlib.sha256(path.read_bytes()).hexdigest() != entry["sha256"]:
            raise ValueError(f"Checksum mismatch: {relative}")
        source = relative.parts[0]
        files.setdefault(source, []).append(path)
        counts[source] = counts.get(source, 0) + entry["rows"]
    if set(files) != {"master_data", "telemetry", "mes", "quality", "maintenance"}:
        raise ValueError("Missing source directory")

    machine_ids = {r["machine_id"] for p in files["master_data"] if p.stem == "machine"
                   for r in _csv_rows(p)}
    if len(machine_ids) != 15 * len(manifest["plants"]):
        raise ValueError("Machine count differs from plant configuration")
    production = {}
    for path in files["mes"]:
        rows = _csv_rows(path)
        if not set(MES.names).issubset(rows[0]):
            raise ValueError("MES columns missing")
        for row in rows:
            if row["production_id"] in production or row["machine_id"] not in machine_ids:
                raise ValueError("Invalid MES key or machine reference")
            if not 0 <= int(row["good_quantity"]) <= int(row["produced_quantity"]) <= int(row["planned_quantity"]):
                raise ValueError("MES quantities are inconsistent")
            production[row["production_id"]] = row

    inspections = {}
    first_pass_counts = {}
    accepted_final_counts = {}
    quality_rows = 0
    for path in files["quality"]:
        table = pq.ParquetFile(path).read()
        if not table.schema.equals(AOI):
            raise ValueError("AOI schema mismatch")
        for row in table.to_pylist():
            quality_rows += 1
            if row["production_id"] not in production or row["inspection_id"] in inspections:
                raise ValueError("Invalid AOI key or production reference")
            inspections[row["inspection_id"]] = row
            key = row["production_id"]
            if row["attempt_number"] == 1:
                first_pass_counts[key] = first_pass_counts.get(key, 0) + 1
            if row["inspection_result"] == "PASS":
                accepted_final_counts.setdefault(key, set()).add(row["unit_id"])
    if quality_rows != counts["quality"]:
        raise ValueError("AOI row count mismatch")
    for row in production.values():
        key = row["production_id"]
        if first_pass_counts.get(key) != int(row["produced_quantity"]):
            raise ValueError("AOI first-pass count differs from MES production")
        if len(accepted_final_counts.get(key, set())) != int(row["good_quantity"]):
            raise ValueError("AOI accepted units differ from MES good quantity")

    event_ids = set()
    duplicate_count = missing_count = invalid_count = late_count = unknown_count = 0
    telemetry_rows = 0
    for path in files["telemetry"]:
        with path.open(encoding="utf-8") as handle:
            for line in handle:
                row = json.loads(line)
                telemetry_rows += 1
                if not set(TELEMETRY.names[:-1]).issubset(row):
                    raise ValueError("Telemetry columns missing")
                if row["event_id"] in event_ids:
                    duplicate_count += 1
                else:
                    event_ids.add(row["event_id"])
                missing_count += row["temperature_c"] is None
                invalid_count += row["temperature_c"] is not None and row["temperature_c"] < 15
                late_count += row["arrival_timestamp"] > row["timestamp"]
                unknown_count += row["machine_id"] not in machine_ids
    expected_events = 1440 * len(machine_ids) * len(files["telemetry"])
    if telemetry_rows != counts["telemetry"] or len(event_ids) != expected_events:
        raise ValueError("Telemetry count or event IDs mismatch")
    for path in files["maintenance"]:
        rows = _csv_rows(path)
        if not set(MAINTENANCE.names).issubset(rows[0]):
            raise ValueError("Maintenance columns missing")
        if any(r["machine_id"] not in machine_ids for r in rows):
            raise ValueError("Unknown maintenance machine")
    return {
        "source_rows": counts, "unique_telemetry_events": len(event_ids),
        "telemetry_duplicate_rows": duplicate_count,
        "telemetry_missing_sensor_rows": missing_count,
        "telemetry_invalid_measurement_rows": invalid_count,
        "telemetry_late_arrival_rows": late_count,
        "telemetry_unknown_machine_rows": unknown_count,
        "production_records": len(production), "inspection_attempts": quality_rows,
    }
