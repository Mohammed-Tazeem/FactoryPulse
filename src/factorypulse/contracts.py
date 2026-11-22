"""Explicit landing contracts shared by generation and validation."""

import pyarrow as pa

TELEMETRY = pa.schema([
    ("event_id", pa.string()), ("timestamp", pa.timestamp("us", tz="UTC")),
    ("arrival_timestamp", pa.timestamp("us", tz="UTC")),
    ("plant_id", pa.string()), ("line_id", pa.string()), ("machine_id", pa.string()),
    ("temperature_c", pa.float64()), ("vibration_mm_s", pa.float64()),
    ("power_kw", pa.float64()), ("cycle_time_ms", pa.int64()),
    ("machine_status", pa.string()), ("firmware_version", pa.string()),
])

MES = pa.schema([
    ("production_id", pa.string()), ("machine_id", pa.string()),
    ("product_id", pa.string()), ("batch_id", pa.string()), ("shift_id", pa.string()),
    ("shift_start", pa.timestamp("us", tz="UTC")),
    ("shift_end", pa.timestamp("us", tz="UTC")),
    ("planned_quantity", pa.int64()), ("produced_quantity", pa.int64()),
    ("good_quantity", pa.int64()), ("planned_production_min", pa.int64()),
    ("downtime_min", pa.int64()), ("ideal_cycle_time_sec", pa.float64()),
])

AOI = pa.schema([
    ("inspection_id", pa.string()), ("production_id", pa.string()),
    ("unit_id", pa.string()), ("attempt_number", pa.int64()),
    ("inspection_timestamp", pa.timestamp("us", tz="UTC")),
    ("defect_type", pa.string()), ("inspection_result", pa.string()),
    ("confidence_score", pa.float64()), ("inspection_system", pa.string()),
])

MAINTENANCE = pa.schema([
    ("maintenance_id", pa.string()), ("machine_id", pa.string()),
    ("failure_id", pa.string()), ("failure_code", pa.string()),
    ("start", pa.timestamp("us", tz="UTC")), ("end", pa.timestamp("us", tz="UTC")),
    ("maintenance_type", pa.string()), ("component", pa.string()),
    ("repair_duration_min", pa.int64()),
])
