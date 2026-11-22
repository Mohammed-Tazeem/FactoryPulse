"""Deterministic, synthetic factory landing files. No external systems are read."""

import csv
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import random
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq

from factorypulse.contracts import AOI

UTC = timezone.utc
PLANTS = {"DE01": "Europe/Berlin", "IN01": "Asia/Kolkata", "MX01": "America/Mexico_City"}
RATES = {
    "duplicate": 0.02,
    "missing_sensor": 0.01,
    "invalid_measurement": 0.005,
    "late_arrival": 0.03,
    "unknown_machine": 0.002,
}


def machines(plants=None):
    plants = PLANTS if plants is None else plants
    return [
        (plant, f"{plant}-L{line:02d}", f"{plant}-L{line:02d}-M{machine:02d}")
        for plant in plants for line in range(1, 4) for machine in range(1, 6)
    ]


def _write_csv(path, rows):
    if not rows:
        raise ValueError(f"No rows for {path}")
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def _iso(moment):
    return moment.isoformat(timespec="seconds")


def _entry(root, path, rows):
    return {
        "path": path.relative_to(root).as_posix(),
        "rows": rows,
        "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
    }


def generate(root: Path, start: date, days: int = 1, seed: int = 20251121,
             plants=None, rates=None):
    """Write immutable source files and a deterministic manifest into an empty directory."""
    root = Path(root)
    if days < 1:
        raise ValueError("days must be positive")
    plants = PLANTS if plants is None else plants
    rates = RATES if rates is None else rates
    if not plants or any(not 0 <= value <= 1 for value in rates.values()):
        raise ValueError("Plants and anomaly rates must be valid")
    if set(rates) != set(RATES):
        raise ValueError("All five anomaly rates are required")
    if root.exists() and any(root.iterdir()):
        raise FileExistsError(f"Output directory is not empty: {root}")
    root.mkdir(parents=True, exist_ok=True)
    rng = random.Random(seed)
    manifest = {"profile": "local", "synthetic": True, "seed": seed,
                "plants": plants, "anomaly_rates": rates, "files": []}
    machine_rows = []
    for plant, line, machine in machines(plants):
        machine_rows.append({
            "machine_id": machine, "line_id": line, "plant_id": plant,
            "station_number": int(machine[-2:]), "effective_from": "2020-01-01T00:00:00Z",
            "effective_to": "", "ideal_cycle_time_sec": 60,
            "temperature_min_c": 15, "temperature_max_c": 90,
        })
    master = {
        "plant": [{"plant_id": p, "timezone": tz} for p, tz in plants.items()],
        "line": [{"line_id": f"{p}-L{i:02d}", "plant_id": p,
                  "final_station_number": 5} for p in plants for i in range(1, 4)],
        "machine": machine_rows,
        "product": [{"product_id": "P01", "product_name": "Synthetic assembly",
                     "ideal_cycle_time_sec": 60}],
        "shift": [{"shift_id": f"S{i}", "local_start_hour": (i - 1) * 8,
                   "duration_min": 480} for i in range(1, 4)],
    }
    for name, rows in master.items():
        path = root / "master_data" / f"{name}.csv"
        _write_csv(path, rows)
        manifest["files"].append(_entry(root, path, len(rows)))

    for offset in range(days):
        day = start + timedelta(days=offset)
        stamp = day.isoformat()
        telemetry_path = root / "telemetry" / f"date={stamp}" / "events.jsonl"
        telemetry_path.parent.mkdir(parents=True, exist_ok=True)
        mes_rows, aoi_rows, maintenance_rows = [], [], []
        telemetry_count = 0
        with telemetry_path.open("w", encoding="utf-8", newline="\n") as handle:
            for plant, line, machine in machines(plants):
                local_midnight = datetime.combine(day, datetime.min.time(), ZoneInfo(plants[plant]))
                for minute in range(1440):
                    local_time = local_midnight + timedelta(minutes=minute)
                    event_time = local_time.astimezone(UTC)
                    event_id = f"T-{stamp}-{machine}-{minute:04d}"
                    missing = rng.random() < rates["missing_sensor"]
                    invalid = rng.random() < rates["invalid_measurement"]
                    late = rng.random() < rates["late_arrival"]
                    unknown = rng.random() < rates["unknown_machine"]
                    duplicate = rng.random() < rates["duplicate"]
                    row = {
                        "event_id": event_id, "timestamp": _iso(event_time),
                        "arrival_timestamp": _iso(event_time + timedelta(days=2 if late else 0)),
                        "plant_id": plant, "line_id": line,
                        "machine_id": "UNKNOWN-MACHINE" if unknown else machine,
                        "temperature_c": None if missing else (-20.0 if invalid else round(46 + rng.random() * 10, 2)),
                        "vibration_mm_s": round(1 + rng.random() * 2, 3),
                        "power_kw": round(4 + rng.random() * 2, 3),
                        "cycle_time_ms": 60000, "machine_status": "RUNNING",
                    }
                    if minute >= 720:
                        row["firmware_version"] = "2.0"
                    encoded = json.dumps(row, sort_keys=True, separators=(",", ":")) + "\n"
                    handle.write(encoded)
                    telemetry_count += 1
                    if duplicate:
                        handle.write(encoded)
                        telemetry_count += 1

                for shift_index in range(3):
                    shift_start = (local_midnight + timedelta(hours=shift_index * 8)).astimezone(UTC)
                    shift_end = (local_midnight + timedelta(hours=(shift_index + 1) * 8)).astimezone(UTC)
                    production_id = f"PR-{stamp}-{machine}-S{shift_index + 1}"
                    produced = 420 + rng.randrange(21)
                    first_fail = 8
                    reworked = 3
                    mes_rows.append({
                        "production_id": production_id, "machine_id": machine,
                        "product_id": "P01", "batch_id": f"B-{stamp}-{line}-S{shift_index + 1}",
                        "shift_id": f"S{shift_index + 1}", "shift_start": _iso(shift_start),
                        "shift_end": _iso(shift_end), "planned_quantity": 480,
                        "produced_quantity": produced, "good_quantity": produced - first_fail + reworked,
                        "planned_production_min": 480, "downtime_min": 20,
                        "ideal_cycle_time_sec": 60,
                    })
                    for unit in range(produced):
                        unit_id = f"U-{production_id}-{unit:04d}"
                        failed = unit < first_fail
                        inspection_time = shift_start + timedelta(minutes=unit)
                        aoi_rows.append({
                            "inspection_id": f"I-{unit_id}-1", "production_id": production_id,
                            "unit_id": unit_id, "attempt_number": 1,
                            "inspection_timestamp": inspection_time,
                            "defect_type": "solder_bridge" if failed else None,
                            "inspection_result": "FAIL" if failed else "PASS",
                            "confidence_score": 0.95, "inspection_system": "SYNTH-AOI-01",
                        })
                        if unit < reworked:
                            aoi_rows.append({
                                "inspection_id": f"I-{unit_id}-2", "production_id": production_id,
                                "unit_id": unit_id, "attempt_number": 2,
                                "inspection_timestamp": inspection_time + timedelta(minutes=1),
                                "defect_type": None, "inspection_result": "PASS",
                                "confidence_score": 0.93, "inspection_system": "SYNTH-AOI-01",
                            })
                if machine.endswith("M01"):
                    start_time = (local_midnight + timedelta(hours=3)).astimezone(UTC)
                    maintenance_rows.append({
                        "maintenance_id": f"MT-{stamp}-{machine}", "machine_id": machine,
                        "failure_id": f"F-{stamp}-{machine}", "failure_code": "BEARING",
                        "start": _iso(start_time), "end": _iso(start_time + timedelta(minutes=20)),
                        "maintenance_type": "UNPLANNED", "component": "spindle bearing",
                        "repair_duration_min": 20,
                    })
        manifest["files"].append(_entry(root, telemetry_path, telemetry_count))
        for source, rows in (("mes", mes_rows), ("maintenance", maintenance_rows)):
            path = root / source / f"date={stamp}" / "records.csv"
            _write_csv(path, rows)
            manifest["files"].append(_entry(root, path, len(rows)))
        quality_path = root / "quality" / f"date={stamp}" / "inspections.parquet"
        quality_path.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist(aoi_rows, schema=AOI), quality_path,
                       compression="zstd", use_dictionary=False)
        manifest["files"].append(_entry(root, quality_path, len(aoi_rows)))

    manifest_path = root / "manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    return manifest
