"""Local entry point for reproducible landing generation and validation."""

import argparse
from datetime import date
import json
from pathlib import Path

import yaml

from factorypulse.generator import generate
from factorypulse.validation import validate


def main():
    parser = argparse.ArgumentParser(description="FactoryPulse synthetic local pipeline")
    parser.add_argument("command", choices=("generate", "validate", "run"))
    parser.add_argument("--config", type=Path, default=Path("config/factory.yaml"))
    parser.add_argument("--output", type=Path, default=Path("data/landing"))
    parser.add_argument("--start-date", type=date.fromisoformat)
    parser.add_argument("--days", type=int)
    parser.add_argument("--seed", type=int)
    args = parser.parse_args()
    if args.command in ("generate", "run"):
        config = yaml.safe_load(args.config.read_text(encoding="utf-8"))
        configured_rates = config["telemetry_anomalies"]
        rates = {key.removesuffix("_rate"): value for key, value in configured_rates.items()}
        generate(args.output, args.start_date or date.fromisoformat(config["start_date"]),
                 args.days if args.days is not None else config["days"],
                 args.seed if args.seed is not None else config["seed"],
                 plants=config["plants"], rates=rates)
    if args.command in ("validate", "run"):
        print(json.dumps(validate(args.output), indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
