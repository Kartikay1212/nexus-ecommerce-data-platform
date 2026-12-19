import argparse
import json
from pathlib import Path
from nexus.events import generate_orders


def main() -> None:
    parser = argparse.ArgumentParser(description="NEXUS development utilities")
    sub = parser.add_subparsers(dest="command", required=True)
    generate = sub.add_parser("generate", help="Write synthetic order events as JSONL")
    generate.add_argument("--count", type=int, default=1000)
    generate.add_argument("--seed", type=int, default=42)
    generate.add_argument("--output", type=Path, default=Path("data/raw/orders.jsonl"))
    args = parser.parse_args()
    if args.count < 0:
        parser.error("--count must be nonnegative")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("w", encoding="utf-8") as handle:
        for event in generate_orders(args.count, args.seed):
            handle.write(json.dumps(event, separators=(",", ":")) + "\n")
    print(f"Wrote {args.count} events to {args.output}")


if __name__ == "__main__":
    main()
