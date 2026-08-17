from __future__ import annotations

import argparse
import json
import shutil

from .contracts import validate_contract
from .pipeline import DATA_DIR, DB_PATH, audit, build, mitigate, summary
from .server import serve


def _print_checks(items: list[dict], label_key: str = "name") -> bool:
    passed = True
    for item in items:
        ok = item["passed"]
        passed &= ok
        print(f"{'PASS' if ok else 'FAIL':4}  {item[label_key]}")
    return passed


def main() -> None:
    parser = argparse.ArgumentParser(description="Apogee AI observability platform")
    commands = parser.add_subparsers(dest="command", required=True)
    demo = commands.add_parser("demo", help="build data and optionally serve the console")
    demo.add_argument("--seed", type=int, default=42)
    demo.add_argument("--requests", type=int, default=18_000)
    demo.add_argument("--no-serve", action="store_true")
    demo.add_argument("--host", default="127.0.0.1")
    demo.add_argument("--port", type=int, default=8000)
    serve_cmd = commands.add_parser("serve", help="serve the existing lakehouse")
    serve_cmd.add_argument("--host", default="127.0.0.1")
    serve_cmd.add_argument("--port", type=int, default=8000)
    commands.add_parser("mitigate", help="calculate and record the rollback decision")
    commands.add_parser("audit", help="run data quality and temporal audits")
    commands.add_parser("contract-check", help="validate source contract against bronze")
    commands.add_parser("summary", help="print the metric API payload")
    commands.add_parser("clean", help="remove generated data")
    args = parser.parse_args()

    if args.command == "demo":
        result = build(args.seed, args.requests)
        view = summary()
        print("Apogee AI observability platform is ready.")
        print(f"  bronze rows:          {result.raw:,}")
        print(f"  silver rows:          {result.silver:,}")
        print(f"  duplicates removed:   {result.duplicates_removed:,}")
        print(f"  quarantined:          {result.quarantined:,}")
        print(f"  late events:          {result.late_events:,}")
        print(f"  anomalous windows:    {result.anomalous_windows:,}")
        print(f"  detected rollout:     {view['incident']['prompt_version']}")
        print(f"  bootstrap time:       {result.elapsed_seconds:.2f}s")
        print(f"  database:             {DB_PATH}")
        if not args.no_serve:
            serve(args.host, args.port)
    elif args.command == "serve":
        if not DB_PATH.exists():
            parser.error("no lakehouse found; run `apogee demo --no-serve` first")
        serve(args.host, args.port)
    elif args.command == "mitigate":
        print(json.dumps(mitigate(), indent=2))
    elif args.command == "audit":
        raise SystemExit(0 if _print_checks(audit()) else 1)
    elif args.command == "contract-check":
        raise SystemExit(0 if _print_checks(validate_contract(), "field") else 1)
    elif args.command == "summary":
        print(json.dumps(summary(), indent=2))
    elif args.command == "clean":
        if DATA_DIR.exists():
            shutil.rmtree(DATA_DIR)
        print("Removed generated data.")
