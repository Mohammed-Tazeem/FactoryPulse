"""Create a small integrity manifest for the checked-in Parquet snapshot."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pyarrow.parquet as pq


DATA_DIR = Path(__file__).resolve().parent / "data"


def build_manifest() -> dict[str, object]:
    tables = {}
    for path in sorted(DATA_DIR.glob("*.parquet")):
        tables[path.name] = {
            "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
            "rows": pq.read_metadata(path).num_rows,
            "columns": pq.read_schema(path).names,
        }
    return {
        "source_run_id": "334582329675169",
        "snapshot_exported_at_utc": "2026-11-21T15:33:27.350755702Z",
        "tables": tables,
    }


if __name__ == "__main__":
    output = DATA_DIR / "snapshot_manifest.json"
    output.write_text(json.dumps(build_manifest(), indent=2) + "\n", encoding="utf-8")
    print(f"Wrote {len(build_manifest()['tables'])} table checksums to {output}")
