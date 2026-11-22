"""Build a new synthetic telemetry correction and append it to a manifest copy."""

import hashlib
import json
from pathlib import Path


def main():
    root = Path("data/phase1")
    original = json.loads((root / "manifest.json").read_text(encoding="utf-8"))
    event_id = "T-2025-01-15-DE01-L01-M02-0100"
    source = root / "telemetry/date=2025-01-15/events.jsonl"
    with source.open(encoding="utf-8") as handle:
        event = next(json.loads(line) for line in handle
                     if json.loads(line)["event_id"] == event_id)
    if event["temperature_c"] != 53.1:
        raise ValueError("Baseline event changed; correction fixture must be reviewed")
    event["temperature_c"] = 58.1
    event["arrival_timestamp"] = "2025-01-18T00:40:00+00:00"
    fixture = Path("fixtures/late_correction.jsonl")
    fixture.write_text(json.dumps(event, sort_keys=True, separators=(",", ":")) + "\n",
                       encoding="utf-8")
    manifest = dict(original)
    manifest["files"] = list(original["files"]) + [{
        "path": "telemetry/date=2025-01-15/late_correction.jsonl",
        "rows": 1, "sha256": hashlib.sha256(fixture.read_bytes()).hexdigest(),
    }]
    manifest["late_correction_of"] = event_id
    output = Path("data/late_batch/manifest.json")
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    print(f"Prepared synthetic correction for {event_id}: 53.1 C -> 58.1 C")


if __name__ == "__main__":
    main()
