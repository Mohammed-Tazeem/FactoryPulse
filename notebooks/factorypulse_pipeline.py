# Databricks notebook source
"""FactoryPulse Free Edition notebook entry point, run as a Jobs task."""

import hashlib
import json
import os
import re
import sys
from datetime import datetime, timezone
from pathlib import PurePosixPath
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import Window, functions as F, types as T
from delta.tables import DeltaTable

spark: SparkSession  # Injected by the Databricks notebook runtime.
dbutils: Any  # Injected by the Databricks notebook runtime.


def widget(name, default):
    dbutils.widgets.text(name, default)
    return dbutils.widgets.get(name)


STAGE = widget("stage", "bronze")
ENVIRONMENT = widget("environment", "")
SOURCE_ROOT = widget("project_source_root", "")
PROCESSING_DATE = widget("processing_date", "2025-01-15")
RUN_ID = widget("run_id", "manual")
if STAGE not in {"smoke", "bronze", "silver", "quality_gate", "gold", "export", "verify"}:
    raise ValueError("Unsupported stage")
if not ENVIRONMENT:
    raise ValueError("The environment job parameter is required")
if not SOURCE_ROOT.startswith("/"):
    raise ValueError("The project_source_root job parameter must be an absolute workspace path")
sys.path.insert(0, SOURCE_ROOT)
from factorypulse.environment import resolve_environment  # noqa: E402

if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", PROCESSING_DATE):
    raise ValueError("Invalid processing date")
ENV_CONFIG = resolve_environment(ENVIRONMENT)
spark.conf.set("spark.sql.session.timeZone", "UTC")


def table(schema, name):
    return ENV_CONFIG.table(schema, name)


def write_table(schema, name):
    return ENV_CONFIG.write_table(schema, name)


def merge_insert(target, frame, keys):
    """Merge a unique source frame; retries insert no duplicate business rows."""
    ENV_CONFIG.assert_write_table(target)
    source = frame.dropDuplicates(keys)
    target_delta = DeltaTable.forName(spark, target)
    condition = " AND ".join(f"t.`{key}` = s.`{key}`" for key in keys)
    target_delta.alias("t").merge(source.alias("s"), condition).whenNotMatchedInsertAll().execute()


def create_schemas():
    for schema in ("bronze", "silver", "gold", "monitoring"):
        spark.sql(ENV_CONFIG.create_schema_sql(schema))


def manifest():
    raw = open(ENV_CONFIG.landing_file("manifest.json"), "rb").read()
    value = json.loads(raw)
    if value.get("synthetic") is not True:
        raise ValueError("Landing batch must be marked synthetic")
    return value, hashlib.sha256(raw).hexdigest()


def smoke():
    """Validate runtime imports, scale namespaces and source discovery without ETL."""
    # Create only the selected environment's schemas so run monitoring can record the smoke.
    create_schemas()
    entries, _ = manifest()
    counts = {}
    file_counts = {}
    telemetry_dates = set()
    for entry in entries["files"]:
        relative = PurePosixPath(entry["path"])
        source = relative.parts[0]
        if source not in {"telemetry", "mes", "quality", "maintenance", "master_data"} or not os.path.isfile(
                ENV_CONFIG.landing_file(relative.as_posix())):
            raise ValueError(f"Unexpected or missing manifest input: {relative}")
        counts[source] = counts.get(source, 0) + entry["rows"]
        file_counts[source] = file_counts.get(source, 0) + 1
        if source == "telemetry":
            telemetry_dates.add(relative.parts[1])
    baseline_write_target_count = len(ENV_CONFIG.write_targets()) if ENVIRONMENT == "baseline" else 0
    if ENVIRONMENT == "scale_test":
        expected_rows = {"telemetry": 462619, "mes": 945, "quality": 409229,
                         "maintenance": 63, "master_data": 61}
        if counts != expected_rows or file_counts != {
                "telemetry": 7, "mes": 7, "quality": 7, "maintenance": 7,
                "master_data": 5} or len(telemetry_dates) != 7:
            raise ValueError(f"Seven-day manifest reconciliation failed: {counts}, {file_counts}")
        generated_roots = {"checkpoints", "schema_tracking", "exports"}
        if any(PurePosixPath(entry["path"]).parts[0] in generated_roots
               for entry in entries["files"]):
            raise ValueError("Manifest input discovery includes generated pipeline outputs")
        fixture = ENV_CONFIG.landing_file("reference/machine_assignment_changes.csv")
        if not os.path.isfile(fixture):
            raise ValueError("Required synthetic SCD2 reference fixture is missing")

        baseline = resolve_environment("baseline")
        if set(ENV_CONFIG.write_targets()).intersection(baseline.write_targets()):
            raise ValueError("Scale-test SQL targets overlap baseline write targets")
        fingerprint = "0" * 64
        storage_targets = [ENV_CONFIG.checkpoint_path("telemetry", fingerprint)]
        storage_targets.extend(ENV_CONFIG.schema_tracking_path(source) for source in
                               ("telemetry", "mes", "quality", "maintenance", "master_data"))
        storage_targets.extend(ENV_CONFIG.export_path(name) for name in EXPORTS)
        baseline_storage = {baseline.checkpoint_path("telemetry", fingerprint),
                            baseline.schema_tracking_path("telemetry"),
                            baseline.export_path("fact_production")}
        if set(storage_targets).intersection(baseline_storage):
            raise ValueError("Scale-test storage targets overlap baseline storage")
    return {
        "stage": "smoke", "environment": ENVIRONMENT,
        "catalog": ENV_CONFIG.catalog, "schemas": ENV_CONFIG.schemas,
        "landing": ENV_CONFIG.landing_volume,
        "checkpoints": ENV_CONFIG.checkpoint_root,
        "schema_tracking": ENV_CONFIG.schema_tracking_root,
        "quarantine": table("silver", ENV_CONFIG.quarantine_table),
        "monitoring": [table("monitoring", name) for name in
                       ("processed_files", "quality_metrics", "runs")],
        "gold_exports": [ENV_CONFIG.export_path(name) for name in EXPORTS],
        "source_rows": counts, "source_files": file_counts,
        "baseline_write_target_count": baseline_write_target_count,
        "sources_discoverable": True,
    }


def check_file(entry):
    relative = PurePosixPath(entry["path"])
    if relative.is_absolute() or ".." in relative.parts:
        raise ValueError("Unsafe manifest path")
    absolute = ENV_CONFIG.landing_file(relative.as_posix())
    digest = hashlib.sha256()
    with open(absolute, "rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    if digest.hexdigest() != entry["sha256"]:
        raise ValueError(f"Uploaded checksum differs: {relative}")
    return absolute


def stage_and_merge(raw, entry, batch_id, source):
    occurrence = Window.partitionBy("payload").orderBy(F.monotonically_increasing_id())
    staged = (raw.withColumn("occurrence", F.row_number().over(occurrence))
              .withColumn("record_id", F.sha2(F.concat_ws(":", F.lit(entry["sha256"]),
                                                          "payload", F.col("occurrence")), 256))
              .withColumn("source_path", F.lit(entry["path"]))
              .withColumn("source_sha256", F.lit(entry["sha256"]))
              .withColumn("ingested_at", F.current_timestamp())
              .withColumn("batch_id", F.lit(batch_id))
              .withColumn("event_timestamp", F.to_timestamp(
                  F.coalesce(F.get_json_object("payload", "$.timestamp"),
                             F.get_json_object("payload", "$.inspection_timestamp"),
                             F.get_json_object("payload", "$.shift_start"),
                             F.get_json_object("payload", "$.start"))))
              .withColumn("rescued_data", F.lit(None).cast("string"))
              .select("record_id", "payload", "source_path", "source_sha256",
                      "ingested_at", "batch_id", "event_timestamp", "rescued_data"))
    merge_insert(write_table("bronze", source), staged, ["record_id"])


def autoload_telemetry(path, entry, batch_id):
    """Process an immutable JSONL file as text with a durable available-now checkpoint."""
    checkpoint = ENV_CONFIG.checkpoint_path("telemetry", entry["sha256"])
    schema_location = ENV_CONFIG.schema_tracking_path("telemetry")
    stream = (spark.readStream.format("cloudFiles")
              .option("cloudFiles.format", "text")
              .option("cloudFiles.includeExistingFiles", "true")
              .option("cloudFiles.schemaLocation", schema_location)
              .option("pathGlobFilter", path.rsplit("/", 1)[1])
              .load(path.rsplit("/", 1)[0])
              .select(F.col("value").alias("payload")))

    def write_batch(batch, _batch_number):
        if batch.count() != entry["rows"]:
            raise ValueError("Auto Loader batch differs from manifest row count")
        stage_and_merge(batch, entry, batch_id, "telemetry")

    query = (stream.writeStream.foreachBatch(write_batch)
             .option("checkpointLocation", checkpoint)
             .trigger(availableNow=True).start())
    query.awaitTermination()


def bronze():
    create_schemas()
    spark.sql(f"CREATE TABLE IF NOT EXISTS {write_table('monitoring', 'runs')} (run_id STRING, stage STRING, processing_date DATE, started_at TIMESTAMP, finished_at TIMESTAMP, duration_sec DOUBLE, status STRING, error_reason STRING) USING DELTA")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {write_table('monitoring', 'processed_files')} (
        source STRING, source_path STRING, source_sha256 STRING, row_count BIGINT,
        processed_at TIMESTAMP, batch_id STRING) USING DELTA""")
    spec = "record_id STRING, payload STRING, source_path STRING, source_sha256 STRING, ingested_at TIMESTAMP, batch_id STRING, event_timestamp TIMESTAMP, rescued_data STRING"
    for source in ("telemetry", "mes", "quality", "maintenance", "master_data"):
        spark.sql(f"CREATE TABLE IF NOT EXISTS {write_table('bronze', source)} ({spec}) USING DELTA")
    entries, batch_id = manifest()
    outcomes = []
    for entry in entries["files"]:
        relative = entry["path"]
        source = relative.split("/")[0]
        if source not in {"telemetry", "mes", "quality", "maintenance", "master_data"}:
            raise ValueError("Unsupported source")
        path = check_file(entry)
        prior = spark.table(table("monitoring", "processed_files")).where(
            (F.col("source_path") == relative)).select("source_sha256").collect()
        if prior:
            if prior[0][0] != entry["sha256"]:
                raise ValueError("Immutable file changed")
            outcomes.append((relative, "skipped"))
            continue
        if relative.endswith(".jsonl"):
            raw = None
        elif relative.endswith(".csv"):
            fields = spark.read.option("header", True).csv(path)
            raw = fields.select(F.to_json(F.struct(*fields.columns)).alias("payload"))
        elif relative.endswith(".parquet"):
            fields = spark.read.parquet(path)
            raw = fields.select(F.to_json(F.struct(*fields.columns)).alias("payload"))
        else:
            raise ValueError("Unsupported file format")
        observed_rows = spark.read.text(path).count() if raw is None else raw.count()
        if observed_rows != entry["rows"]:
            raise ValueError(f"Uploaded row count differs: {relative}")
        if raw is None:
            try:
                autoload_telemetry(path, entry, batch_id)
            except Exception as exc:
                print(f"Auto Loader unavailable ({type(exc).__name__}); using manifest batch")
                stage_and_merge(spark.read.text(path).select(F.col("value").alias("payload")),
                                entry, batch_id, source)
        else:
            stage_and_merge(raw, entry, batch_id, source)
        processed = spark.createDataFrame([(source, relative, entry["sha256"],
                                            entry["rows"], datetime.now(timezone.utc),
                                            batch_id)], schema=spark.table(
                                                table("monitoring", "processed_files")).schema)
        merge_insert(write_table("monitoring", "processed_files"), processed,
                     ["source_path"])
        outcomes.append((relative, "ingested"))
    return {"stage": "bronze", "files": outcomes,
            "source_rows": {source: spark.table(table("bronze", source)).count()
                            for source in ("telemetry", "mes", "quality", "maintenance",
                                           "master_data")}}


TELEMETRY_SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType()), T.StructField("timestamp", T.StringType()),
    T.StructField("arrival_timestamp", T.StringType()),
    T.StructField("plant_id", T.StringType()), T.StructField("line_id", T.StringType()),
    T.StructField("machine_id", T.StringType()),
    T.StructField("temperature_c", T.DoubleType()),
    T.StructField("vibration_mm_s", T.DoubleType()),
    T.StructField("power_kw", T.DoubleType()),
    T.StructField("cycle_time_ms", T.LongType()),
    T.StructField("machine_status", T.StringType()),
    T.StructField("firmware_version", T.StringType()),
])
MES_SCHEMA = T.StructType([
    T.StructField("production_id", T.StringType()),
    T.StructField("machine_id", T.StringType()), T.StructField("product_id", T.StringType()),
    T.StructField("batch_id", T.StringType()), T.StructField("shift_id", T.StringType()),
    T.StructField("shift_start", T.StringType()), T.StructField("shift_end", T.StringType()),
    T.StructField("planned_quantity", T.StringType()),
    T.StructField("produced_quantity", T.StringType()), T.StructField("good_quantity", T.StringType()),
    T.StructField("planned_production_min", T.StringType()),
    T.StructField("downtime_min", T.StringType()),
    T.StructField("ideal_cycle_time_sec", T.StringType()),
])
QUALITY_SCHEMA = T.StructType([
    T.StructField("inspection_id", T.StringType()),
    T.StructField("production_id", T.StringType()), T.StructField("unit_id", T.StringType()),
    T.StructField("attempt_number", T.LongType()),
    T.StructField("inspection_timestamp", T.StringType()),
    T.StructField("defect_type", T.StringType()),
    T.StructField("inspection_result", T.StringType()),
    T.StructField("confidence_score", T.DoubleType()),
    T.StructField("inspection_system", T.StringType()),
])
MAINTENANCE_SCHEMA = T.StructType([
    T.StructField("maintenance_id", T.StringType()),
    T.StructField("machine_id", T.StringType()),
    T.StructField("failure_id", T.StringType()),
    T.StructField("failure_code", T.StringType()),
    T.StructField("start", T.StringType()), T.StructField("end", T.StringType()),
    T.StructField("maintenance_type", T.StringType()),
    T.StructField("component", T.StringType()),
    T.StructField("repair_duration_min", T.StringType()),
])
MASTER_SCHEMAS = {
    "plant": T.StructType([T.StructField("plant_id", T.StringType()),
                            T.StructField("timezone", T.StringType())]),
    "line": T.StructType([T.StructField("line_id", T.StringType()),
                           T.StructField("plant_id", T.StringType()),
                           T.StructField("final_station_number", T.StringType())]),
    "machine": T.StructType([T.StructField("machine_id", T.StringType()),
                              T.StructField("line_id", T.StringType()),
                              T.StructField("plant_id", T.StringType()),
                              T.StructField("station_number", T.StringType()),
                              T.StructField("effective_from", T.StringType()),
                              T.StructField("effective_to", T.StringType()),
                              T.StructField("ideal_cycle_time_sec", T.StringType()),
                              T.StructField("temperature_min_c", T.StringType()),
                              T.StructField("temperature_max_c", T.StringType())]),
    "product": T.StructType([T.StructField("product_id", T.StringType()),
                              T.StructField("product_name", T.StringType()),
                              T.StructField("ideal_cycle_time_sec", T.StringType())]),
    "shift": T.StructType([T.StructField("shift_id", T.StringType()),
                            T.StructField("local_start_hour", T.StringType()),
                            T.StructField("duration_min", T.StringType())]),
}

CSV_NUMERIC_FIELDS = {
    "line": {"final_station_number": "long"},
    "machine": {"station_number": "long", "ideal_cycle_time_sec": "double",
                "temperature_min_c": "double", "temperature_max_c": "double"},
    "product": {"ideal_cycle_time_sec": "double"},
    "shift": {"local_start_hour": "long", "duration_min": "long"},
    "mes": {"planned_quantity": "long", "produced_quantity": "long",
            "good_quantity": "long", "planned_production_min": "long",
            "downtime_min": "long", "ideal_cycle_time_sec": "double"},
    "maintenance": {"repair_duration_min": "long"},
}


def cast_csv_numbers(frame, kind):
    for field, datatype in CSV_NUMERIC_FIELDS.get(kind, {}).items():
        frame = frame.withColumn(field, F.expr(f"try_cast(`{field}` AS {datatype})"))
    return frame


def parsed(source, schema, path_filter=None):
    frame = spark.table(table("bronze", source))
    if path_filter:
        frame = frame.where(F.col("source_path").endswith(path_filter))
    return frame.select("record_id", "payload", "source_path", "ingested_at",
                        F.from_json("payload", schema).alias("v")).select("*", "v.*").drop("v")


def ensure_delta(name, frame):
    ENV_CONFIG.assert_write_table(name)
    if not spark.catalog.tableExists(name):
        frame.limit(0).write.format("delta").saveAsTable(name)


def merge_upsert(name, frame, keys):
    ENV_CONFIG.assert_write_table(name)
    source = frame.dropDuplicates(keys)
    ensure_delta(name, source)
    condition = " AND ".join(f"t.`{key}` = s.`{key}`" for key in keys)
    DeltaTable.forName(spark, name).alias("t").merge(source.alias("s"), condition).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()


def master_and_history():
    master = {}
    for kind, schema in MASTER_SCHEMAS.items():
        frame = cast_csv_numbers(parsed("master_data", schema, f"/{kind}.csv"), kind).drop(
            "record_id", "payload", "source_path", "ingested_at")
        if any(frame.where(F.col(field).isNull()).count()
               for field in CSV_NUMERIC_FIELDS.get(kind, {})):
            raise ValueError(f"Invalid numeric master data: {kind}")
        key = f"{kind}_id"
        if kind == "machine":
            frame = frame.withColumn("effective_from", F.to_timestamp("effective_from"))
        merge_upsert(write_table("silver", kind), frame, [key])
        master[kind] = frame
    base = master["machine"].select("machine_id", "line_id", "plant_id",
                                    "station_number", "effective_from")
    changes = (spark.read.option("header", True).csv(
                   ENV_CONFIG.landing_file("reference/machine_assignment_changes.csv"))
               .withColumn("effective_from", F.to_timestamp("effective_from"))
               .join(base.select("machine_id", "plant_id", "station_number"), "machine_id"))
    if changes.where(F.col("effective_from").isNull()).count():
        raise ValueError("Invalid machine assignment change timestamp")
    versions = base.unionByName(changes.select(base.columns))
    window = Window.partitionBy("machine_id").orderBy("effective_from")
    versions = (versions.withColumn("valid_to", F.lead("effective_from").over(window))
                .withColumnRenamed("effective_from", "valid_from")
                .withColumn("is_current", F.col("valid_to").isNull())
                .withColumn("machine_sk", F.sha2(F.concat_ws(":", "machine_id",
                                                            F.col("valid_from").cast("string")), 256)))
    merge_upsert(write_table("silver", "machine_history"), versions, ["machine_sk"])


def dedupe(frame, key, order):
    window = Window.partitionBy(key).orderBy(*order)
    return frame.withColumn("_rank", F.row_number().over(window)).where("_rank = 1").drop("_rank")


def split_and_merge(source, frame, key, reason):
    checked = frame.withColumn("reject_reason", reason)
    bad = checked.where(F.col("reject_reason").isNotNull())
    quarantine = bad.select(F.lit(source).alias("source"), F.col(key).alias("business_key"),
                            "record_id", "reject_reason", "payload", "source_path",
                            F.current_timestamp().alias("rejected_at"))
    merge_upsert(write_table("silver", ENV_CONFIG.quarantine_table), quarantine,
                 ["source", "business_key"])
    good = checked.where(F.col("reject_reason").isNull()).drop("reject_reason", "payload")
    merge_upsert(write_table("silver", source), good, [key])
    return {"source": source, "accepted": good.count(), "rejected": bad.count()}


def silver():
    create_schemas()
    master_and_history()
    history = spark.table(table("silver", "machine_history"))
    plants = spark.table(table("silver", "plant"))
    telemetry = parsed("telemetry", TELEMETRY_SCHEMA)
    telemetry = dedupe(telemetry, "event_id", [F.col("arrival_timestamp").desc(),
                                                 F.col("record_id").asc()])
    telemetry = (telemetry.withColumn("event_ts", F.to_timestamp("timestamp"))
                 .withColumn("arrival_ts", F.to_timestamp("arrival_timestamp"))
                 .drop("timestamp", "arrival_timestamp"))
    telemetry = (telemetry.alias("e").join(history.alias("h"),
                 (F.col("e.machine_id") == F.col("h.machine_id")) &
                 (F.col("e.event_ts") >= F.col("h.valid_from")) &
                 (F.col("h.valid_to").isNull() | (F.col("e.event_ts") < F.col("h.valid_to"))),
                 "left")
                 .join(plants.alias("p"), F.col("e.plant_id") == F.col("p.plant_id"), "left")
                 .select("e.*", F.col("h.machine_sk"),
                         F.col("h.line_id").alias("assigned_line_id"),
                         F.col("p.timezone").alias("plant_timezone")))
    telemetry = telemetry.withColumn("plant_shift_date", F.to_date(
        F.from_utc_timestamp("event_ts", F.col("plant_timezone"))))
    telemetry_reason = (F.when(F.col("event_id").isNull() | F.col("event_ts").isNull(),
                               "MISSING_EVENT_KEY_OR_TIME")
                        .when(F.col("machine_sk").isNull(), "UNKNOWN_MACHINE_AT_EVENT_TIME")
                        .when(F.col("temperature_c").isNull(), "MISSING_TEMPERATURE")
                        .when((F.col("temperature_c") < 15) |
                              (F.col("temperature_c") > 90), "TEMPERATURE_OUT_OF_RANGE")
                        .when((F.col("vibration_mm_s") < 0) | (F.col("power_kw") < 0) |
                              (F.col("cycle_time_ms") <= 0), "INVALID_SENSOR_MEASUREMENT"))
    outcomes = [split_and_merge("telemetry", telemetry, "event_id", telemetry_reason)]
    production = cast_csv_numbers(parsed("mes", MES_SCHEMA), "mes")
    production = dedupe(production, "production_id", [F.col("record_id").asc()])
    production = (production.withColumn("shift_start_ts", F.to_timestamp("shift_start"))
                  .withColumn("shift_end_ts", F.to_timestamp("shift_end"))
                  .drop("shift_start", "shift_end"))
    production = (production.alias("p").join(history.alias("h"),
                  (F.col("p.machine_id") == F.col("h.machine_id")) &
                  (F.col("p.shift_start_ts") >= F.col("h.valid_from")) &
                  (F.col("h.valid_to").isNull() |
                   (F.col("p.shift_start_ts") < F.col("h.valid_to"))), "left")
                  .select("p.*", F.col("h.machine_sk"),
                          F.col("h.line_id").alias("assigned_line_id"),
                          F.col("h.station_number")))
    prod_reason = (F.when(F.col("production_id").isNull() | F.col("shift_start_ts").isNull(),
                          "MISSING_PRODUCTION_KEY_OR_TIME")
                   .when(F.col("machine_sk").isNull(), "UNKNOWN_MACHINE_AT_SHIFT_START")
                   .when(F.col("good_quantity").isNull() |
                         F.col("produced_quantity").isNull() |
                         F.col("planned_quantity").isNull() |
                         F.col("planned_production_min").isNull() |
                         F.col("downtime_min").isNull() |
                         F.col("ideal_cycle_time_sec").isNull() |
                         (F.col("good_quantity") < 0) |
                         (F.col("good_quantity") > F.col("produced_quantity")) |
                         (F.col("produced_quantity") > F.col("planned_quantity")),
                         "INVALID_PRODUCTION_QUANTITY"))
    outcomes.append(split_and_merge("production", production, "production_id", prod_reason))
    valid_production = spark.table(table("silver", "production")).select("production_id")
    quality = dedupe(parsed("quality", QUALITY_SCHEMA), "inspection_id",
                     [F.col("record_id").asc()])
    quality = (quality.withColumn("inspection_ts", F.to_timestamp("inspection_timestamp"))
               .drop("inspection_timestamp").join(valid_production.withColumn(
                   "known_production", F.lit(True)), "production_id", "left"))
    quality_reason = (F.when(F.col("inspection_id").isNull() |
                             F.col("inspection_ts").isNull(), "MISSING_INSPECTION_KEY_OR_TIME")
                      .when(F.col("known_production").isNull(), "UNKNOWN_PRODUCTION")
                      .when(~F.col("inspection_result").isin("PASS", "FAIL"), "INVALID_RESULT")
                      .when(~F.col("confidence_score").between(0, 1), "INVALID_CONFIDENCE"))
    outcomes.append(split_and_merge("quality", quality, "inspection_id", quality_reason))
    maintenance = dedupe(cast_csv_numbers(parsed("maintenance", MAINTENANCE_SCHEMA),
                                          "maintenance"), "maintenance_id",
                         [F.col("record_id").asc()])
    maintenance = (maintenance.withColumn("start_ts", F.to_timestamp("start"))
                   .withColumn("end_ts", F.to_timestamp("end")).drop("start", "end")
                   .join(history.where("is_current").select("machine_id", "machine_sk"),
                         "machine_id", "left"))
    maintenance_reason = (F.when(F.col("maintenance_id").isNull() |
                                 F.col("start_ts").isNull(), "MISSING_MAINTENANCE_KEY_OR_TIME")
                          .when(F.col("machine_sk").isNull(), "UNKNOWN_MACHINE")
                          .when((F.col("end_ts") <= F.col("start_ts")) |
                                F.col("repair_duration_min").isNull(), "INVALID_INTERVAL"))
    outcomes.append(split_and_merge("maintenance", maintenance, "maintenance_id",
                                    maintenance_reason))
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {write_table('monitoring', 'quality_metrics')} (
        run_id STRING, source STRING, processing_date DATE, bronze_rows BIGINT,
        distinct_keys BIGINT, accepted BIGINT, rejected BIGINT, duplicates BIGINT,
        measured_at TIMESTAMP) USING DELTA""")
    bronze_sources = {"telemetry": ("telemetry", "event_id"),
                      "production": ("mes", "production_id"),
                      "quality": ("quality", "inspection_id"),
                      "maintenance": ("maintenance", "maintenance_id")}
    metrics = []
    for result in outcomes:
        source = result["source"]
        bronze_source, key = bronze_sources[source]
        frame = spark.table(table("bronze", bronze_source))
        bronze_rows = frame.count()
        distinct_keys = frame.select(F.get_json_object("payload", f"$.{key}")).distinct().count()
        duplicates = bronze_rows - distinct_keys
        if bronze_rows != duplicates + result["accepted"] + result["rejected"]:
            raise ValueError(f"Quality outcomes do not reconcile for {source}")
        metrics.append((RUN_ID, source, datetime.strptime(PROCESSING_DATE, "%Y-%m-%d").date(),
                        bronze_rows, distinct_keys, result["accepted"], result["rejected"],
                        duplicates, datetime.now(timezone.utc)))
    metric_frame = spark.createDataFrame(metrics, schema=spark.table(
        table("monitoring", "quality_metrics")).schema)
    merge_upsert(write_table("monitoring", "quality_metrics"), metric_frame,
                 ["run_id", "source"])
    return {"stage": "silver", "outcomes": outcomes}


def quality_gate():
    metrics = spark.table(table("monitoring", "quality_metrics")).where(
        F.col("run_id") == RUN_ID).collect()
    if len(metrics) != 4:
        raise ValueError("Missing source quality metrics")
    for metric in metrics:
        if metric["source"] == "telemetry" and metric["rejected"] / metric["distinct_keys"] > 0.05:
            raise ValueError("Telemetry rejection rate exceeds 5%")
        if metric["source"] != "telemetry" and metric["rejected"] > 0:
            raise ValueError(f"Unexpected {metric['source']} rejected records")
    return {"stage": "quality_gate", "status": "PASS"}


def replace_table(name, query):
    ENV_CONFIG.assert_write_table(name)
    spark.sql(f"CREATE OR REPLACE TABLE {name} USING DELTA AS {query}")


def gold():
    create_schemas()
    for kind in ("plant", "line", "product", "shift"):
        replace_table(table("gold", f"dim_{kind}"),
                      f"SELECT * FROM {table('silver', kind)}")
    replace_table(table("gold", "dim_machine"),
                  f"SELECT * FROM {table('silver', 'machine_history')}")
    replace_table(table("gold", "dim_date"), f"""
        SELECT DISTINCT plant_shift_date AS date_key,
               year(plant_shift_date) AS year, month(plant_shift_date) AS month,
               dayofmonth(plant_shift_date) AS day_of_month
        FROM {table('silver', 'telemetry')}""")
    replace_table(table("gold", "fact_production"), f"""
        SELECT p.production_id, p.machine_id, p.machine_sk, p.assigned_line_id AS line_id,
               m.plant_id, p.product_id, p.batch_id, p.shift_id,
               to_date(from_utc_timestamp(p.shift_start_ts, pl.timezone)) AS shift_date,
               p.shift_start_ts, p.shift_end_ts, p.station_number,
               p.planned_quantity, p.produced_quantity, p.good_quantity,
               p.planned_production_min, p.downtime_min, p.ideal_cycle_time_sec,
               p.planned_production_min - p.downtime_min AS operating_min,
               p.ideal_cycle_time_sec * p.produced_quantity / 60.0 AS ideal_productive_min
        FROM {table('silver', 'production')} p
        JOIN {table('silver', 'machine_history')} m ON p.machine_sk = m.machine_sk
        JOIN {table('silver', 'plant')} pl ON m.plant_id = pl.plant_id""")
    replace_table(table("gold", "fact_quality"), f"""
        SELECT q.inspection_id, q.production_id, q.unit_id, q.attempt_number,
               q.inspection_ts, q.defect_type, q.inspection_result,
               q.confidence_score, q.inspection_system,
               p.plant_id, p.line_id, p.machine_id, p.shift_date
        FROM {table('silver', 'quality')} q
        JOIN {table('gold', 'fact_production')} p USING (production_id)""")
    replace_table(table("gold", "fact_downtime"), f"""
        SELECT m.maintenance_id, m.machine_id, m.failure_id, m.failure_code,
               m.start_ts, m.end_ts, m.maintenance_type, m.component,
               m.repair_duration_min, h.plant_id,
               to_date(from_utc_timestamp(m.start_ts, pl.timezone)) AS local_date
        FROM {table('silver', 'maintenance')} m
        JOIN {table('silver', 'machine_history')} h
          ON m.machine_id = h.machine_id AND m.start_ts >= h.valid_from
          AND (h.valid_to IS NULL OR m.start_ts < h.valid_to)
        JOIN {table('silver', 'plant')} pl ON h.plant_id = pl.plant_id""")
    replace_table(table("gold", "fact_telemetry_hourly"), f"""
        SELECT plant_id, assigned_line_id AS line_id, machine_id, machine_sk,
               date_trunc('hour', event_ts) AS utc_hour,
               count(*) AS valid_samples,
               avg(temperature_c) AS avg_temperature_c,
               avg(vibration_mm_s) AS avg_vibration_mm_s,
               CASE WHEN count(*) >= 57 THEN sum(power_kw) / 60.0 END AS energy_kwh
        FROM {table('silver', 'telemetry')}
        GROUP BY plant_id, assigned_line_id, machine_id, machine_sk,
                 date_trunc('hour', event_ts)""")
    replace_table(table("gold", "agg_daily_oee"), f"""
        SELECT plant_id, line_id, machine_id, shift_date,
               sum(planned_production_min) AS planned_min,
               sum(operating_min) AS operating_min,
               sum(ideal_productive_min) AS ideal_productive_min,
               sum(produced_quantity) AS total_units,
               sum(good_quantity) AS good_units,
               CASE WHEN sum(planned_production_min) > 0
                    THEN sum(operating_min) / sum(planned_production_min) END AS availability,
               CASE WHEN sum(operating_min) > 0
                    THEN sum(ideal_productive_min) / sum(operating_min) END AS performance,
               CASE WHEN sum(produced_quantity) > 0
                    THEN sum(good_quantity) / sum(produced_quantity) END AS quality,
               CASE WHEN sum(planned_production_min) > 0 AND sum(produced_quantity) > 0
                    THEN sum(ideal_productive_min) / sum(planned_production_min)
                         * sum(good_quantity) / sum(produced_quantity) END AS oee,
               sum(ideal_productive_min) > sum(operating_min) AS performance_over_100pct
        FROM {table('gold', 'fact_production')}
        GROUP BY plant_id, line_id, machine_id, shift_date""")
    replace_table(table("gold", "agg_line_throughput"), f"""
        SELECT p.plant_id, p.line_id, p.shift_date,
               sum(p.produced_quantity) AS produced_units,
               sum(p.good_quantity) AS good_units
        FROM {table('gold', 'fact_production')} p
        JOIN {table('gold', 'dim_line')} l ON p.line_id = l.line_id
          AND p.station_number = l.final_station_number
        GROUP BY p.plant_id, p.line_id, p.shift_date""")
    replace_table(table("gold", "agg_daily_quality"), f"""
        WITH unit_outcomes AS (
            SELECT plant_id, line_id, machine_id, shift_date, production_id, unit_id,
                   max(CASE WHEN attempt_number = 1 AND inspection_result = 'PASS'
                            THEN 1 ELSE 0 END) AS first_pass_good,
                   max(CASE WHEN attempt_number = 1 AND inspection_result = 'FAIL'
                            THEN 1 ELSE 0 END) AS first_pass_defective,
                   max(CASE WHEN inspection_result = 'PASS' THEN 1 ELSE 0 END) AS final_good
            FROM {table('gold', 'fact_quality')}
            GROUP BY plant_id, line_id, machine_id, shift_date, production_id, unit_id
        )
        SELECT plant_id, line_id, machine_id, shift_date,
               count(*) AS inspected_units, sum(first_pass_good) AS first_pass_good_units,
               sum(first_pass_defective) AS first_pass_defective_units,
               sum(final_good) AS final_good_units,
               CASE WHEN count(*) > 0 THEN sum(first_pass_good) / count(*) END AS fpy,
               CASE WHEN count(*) > 0
                    THEN 1000000.0 * sum(first_pass_defective) / count(*) END AS defective_ppm,
               CASE WHEN count(*) > 0 THEN (count(*) - sum(final_good)) / count(*) END AS scrap_rate
        FROM unit_outcomes GROUP BY plant_id, line_id, machine_id, shift_date""")
    replace_table(table("gold", "agg_defect_analysis"), f"""
        SELECT plant_id, line_id, machine_id, shift_date, defect_type,
               count(DISTINCT unit_id) AS defective_units
        FROM {table('gold', 'fact_quality')}
        WHERE attempt_number = 1 AND inspection_result = 'FAIL'
        GROUP BY plant_id, line_id, machine_id, shift_date, defect_type""")
    replace_table(table("gold", "agg_daily_downtime"), f"""
        WITH failures AS (
          SELECT plant_id, machine_id, local_date,
                 count(DISTINCT failure_id) AS failure_count,
                 sum(repair_duration_min) AS repair_min,
                 count(*) AS completed_repairs
          FROM {table('gold', 'fact_downtime')}
          WHERE maintenance_type = 'UNPLANNED'
          GROUP BY plant_id, machine_id, local_date
        ), operating AS (
          SELECT plant_id, machine_id, shift_date, sum(operating_min) AS operating_min
          FROM {table('gold', 'fact_production')}
          GROUP BY plant_id, machine_id, shift_date
        )
        SELECT f.plant_id, f.machine_id, f.local_date, f.failure_count,
               f.repair_min, f.completed_repairs, o.operating_min,
               CASE WHEN f.completed_repairs > 0
                    THEN f.repair_min / f.completed_repairs END AS mttr_min,
               CASE WHEN f.failure_count > 0
                    THEN o.operating_min / f.failure_count END AS mtbf_operating_min
        FROM failures f JOIN operating o ON f.plant_id = o.plant_id
          AND f.machine_id = o.machine_id AND f.local_date = o.shift_date""")
    return {"stage": "gold", "production": spark.table(
        table("gold", "fact_production")).count()}


EXPORTS = ("dim_plant", "dim_line", "dim_machine", "dim_date", "dim_shift",
           "dim_product", "fact_production", "fact_quality", "fact_downtime",
           "fact_telemetry_hourly", "agg_daily_oee", "agg_line_throughput",
           "agg_daily_quality", "agg_defect_analysis", "agg_daily_downtime")


def export():
    for name in EXPORTS:
        spark.table(table("gold", name)).write.mode("overwrite").parquet(
            ENV_CONFIG.export_path(name))
    return {"stage": "export", "tables": EXPORTS, "synthetic": True}


def verify():
    bronze_count = spark.table(table("bronze", "telemetry")).count()
    silver_count = spark.table(table("silver", "telemetry")).count()
    quarantine = spark.table(table("silver", ENV_CONFIG.quarantine_table))
    rejected = quarantine.where("source = 'telemetry'").count()
    distinct_bronze = spark.table(table("bronze", "telemetry")).select(
        F.get_json_object("payload", "$.event_id").alias("event_id")).distinct().count()
    duplicates = bronze_count - distinct_bronze
    if bronze_count != duplicates + silver_count + rejected:
        raise ValueError("Telemetry Bronze/Silver outcome counts do not reconcile")
    reference = spark.sql(f"""
        WITH expected AS (
          SELECT machine_id, line_id, shift_date,
                 sum(good_quantity) / sum(planned_production_min) AS manual_oee
          FROM {table('gold', 'fact_production')}
          GROUP BY machine_id, line_id, shift_date
        )
        SELECT count(*) AS rows,
               sum(CASE WHEN abs(o.oee - e.manual_oee) < 1e-10 THEN 1 ELSE 0 END) AS matched,
               max(abs(o.oee - e.manual_oee)) AS max_error
        FROM expected e JOIN {table('gold', 'agg_daily_oee')} o
          ON e.machine_id = o.machine_id AND e.line_id = o.line_id
          AND e.shift_date = o.shift_date""").first()
    if reference["rows"] <= 0 or reference["matched"] != reference["rows"]:
        raise ValueError(f"Manual OEE reference case failed: {reference.asDict()}")
    scd = spark.sql(f"""
        SELECT sum(CASE WHEN event_ts < timestamp('2025-01-15T11:00:00Z')
                             AND assigned_line_id = 'DE01-L01' THEN 1 ELSE 0 END) AS old_rows,
               sum(CASE WHEN event_ts >= timestamp('2025-01-15T11:00:00Z')
                             AND assigned_line_id = 'DE01-L02' THEN 1 ELSE 0 END) AS new_rows
        FROM {table('silver', 'telemetry')}
        WHERE machine_id = 'DE01-L01-M01'""").first()
    if not scd["old_rows"] or not scd["new_rows"]:
        raise ValueError("SCD2 event-time assignment failed")
    totals = spark.sql(f"""
        SELECT (SELECT sum(produced_quantity) FROM {table('gold', 'fact_production')})
                 AS all_machine_units,
               (SELECT sum(produced_units) FROM {table('gold', 'agg_line_throughput')})
                 AS final_station_units,
               (SELECT sum(inspected_units) FROM {table('gold', 'agg_daily_quality')})
                 AS unique_inspected_units,
               (SELECT count(*) FROM {table('gold', 'fact_quality')})
                 AS inspection_attempts""").first()
    if totals["final_station_units"] >= totals["all_machine_units"]:
        raise ValueError("Line throughput double counted machine units")
    if totals["unique_inspected_units"] >= totals["inspection_attempts"]:
        raise ValueError("AOI attempts were not reduced to units")
    silver_key_columns = {
        "machine": "machine_id", "line": "line_id", "plant": "plant_id",
        "product": "product_id", "shift": "shift_id", "machine_history": "machine_sk",
        "telemetry": "event_id", "production": "production_id", "quality": "inspection_id",
        "maintenance": "maintenance_id",
    }
    silver_rows = {}
    silver_unique_keys = {}
    for name, key in silver_key_columns.items():
        frame = spark.table(table("silver", name))
        silver_rows[name] = frame.count()
        silver_unique_keys[name] = frame.select(key).distinct().count()
        if silver_rows[name] != silver_unique_keys[name]:
            raise ValueError(f"Silver business key is not unique: {name}")
    quarantine_counts = {row["source"]: row["count"] for row in quarantine.groupBy(
        "source").count().collect()}
    quarantine_count = quarantine.count()
    gold_tables = tuple(EXPORTS)
    gold_rows = {name: spark.table(table("gold", name)).count() for name in gold_tables}
    processed_file_count = spark.table(table("monitoring", "processed_files")).count()
    quality_metric_rows = spark.table(table("monitoring", "quality_metrics")).where(
        F.col("run_id") == RUN_ID).count()
    monitoring_counts = {
        name: spark.table(table("monitoring", name)).count()
        for name in ("processed_files", "quality_metrics", "runs")
    }
    baseline = resolve_environment("baseline")
    baseline_count_tables = {
        "bronze_telemetry": ("bronze", "telemetry"),
        "bronze_mes": ("bronze", "mes"),
        "bronze_quality": ("bronze", "quality"),
        "bronze_maintenance": ("bronze", "maintenance"),
        "bronze_master_data": ("bronze", "master_data"),
        "silver_telemetry": ("silver", "telemetry"),
        "silver_production": ("silver", "production"),
        "silver_quality": ("silver", "quality"),
        "silver_maintenance": ("silver", "maintenance"),
        "silver_quarantine": ("silver", "quarantine"),
        "gold_fact_production": ("gold", "fact_production"),
    }
    baseline_counts = {
        label: spark.table(baseline.table(schema, name)).count()
        for label, (schema, name) in baseline_count_tables.items()
    }
    correction = (spark.table(table("bronze", "telemetry"))
                  .where(F.col("source_path").endswith("late_correction.jsonl"))
                  .select(F.get_json_object("payload", "$.event_id").alias("event_id"),
                          F.get_json_object("payload", "$.temperature_c").cast("double")
                          .alias("expected_temperature_c")).first())
    late_correction_verified = False
    if correction:
        target = (spark.table(table("silver", "telemetry"))
                  .where(F.col("event_id") == correction["event_id"]).first())
        if (target is None or abs(target["temperature_c"] -
                                  correction["expected_temperature_c"]) > 1e-10
                or target["arrival_ts"] <= target["event_ts"]
                or str(target["plant_shift_date"]) != PROCESSING_DATE):
            raise ValueError("Late correction did not update historical Silver event")
        hour = F.date_trunc("hour", F.col("event_ts"))
        silver_avg = (spark.table(table("silver", "telemetry"))
                      .where((F.col("machine_id") == target["machine_id"]) &
                             (hour == F.lit(target["event_ts"].replace(
                                 minute=0, second=0, microsecond=0))))
                      .agg(F.avg("temperature_c")).first()[0])
        gold_avg = (spark.table(table("gold", "fact_telemetry_hourly"))
                    .where((F.col("machine_id") == target["machine_id"]) &
                           (F.col("utc_hour") == F.lit(target["event_ts"].replace(
                               minute=0, second=0, microsecond=0))))
                    .select("avg_temperature_c").first()[0])
        if abs(silver_avg - gold_avg) > 1e-10:
            raise ValueError("Late correction did not update historical Gold hour")
        late_correction_verified = True
    return {"stage": "verify", "bronze_telemetry": bronze_count,
            "duplicate_rows": duplicates, "silver_telemetry": silver_count,
            "rejected_telemetry": rejected, "reference_oee_rows": reference["matched"],
            "silver_rows": silver_rows, "silver_unique_keys": silver_unique_keys,
            "quarantine_total": quarantine_count, "quarantine_by_source": quarantine_counts,
            "gold_row_counts": gold_rows, "processed_file_count": processed_file_count,
            "quality_metric_rows_for_run": quality_metric_rows,
            "monitoring_counts_before_this_task": monitoring_counts,
            "baseline_read_only_counts": baseline_counts,
            "scd_old_rows": scd["old_rows"], "scd_new_rows": scd["new_rows"],
            "final_station_units": totals["final_station_units"],
            "unique_inspected_units": totals["unique_inspected_units"],
            "late_correction_verified": late_correction_verified}


def record_run(started, status, error=None):
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {write_table('monitoring', 'runs')} (
        run_id STRING, stage STRING, processing_date DATE, started_at TIMESTAMP,
        finished_at TIMESTAMP, duration_sec DOUBLE, status STRING, error_reason STRING)
        USING DELTA""")
    finished = datetime.now(timezone.utc)
    frame = spark.createDataFrame([(
        RUN_ID, STAGE, datetime.strptime(PROCESSING_DATE, "%Y-%m-%d").date(),
        started, finished, (finished - started).total_seconds(), status, error
    )], schema=spark.table(table("monitoring", "runs")).schema)
    merge_upsert(write_table("monitoring", "runs"), frame, ["run_id", "stage"])


started = datetime.now(timezone.utc)
try:
    result = {"smoke": smoke, "bronze": bronze, "silver": silver,
              "quality_gate": quality_gate, "gold": gold, "export": export,
              "verify": verify}[STAGE]()
    record_run(started, "SUCCESS")
except Exception as exc:
    record_run(started, "FAILED", type(exc).__name__)
    raise
dbutils.notebook.exit(json.dumps(result))
