"""Command line: ``python -m mockmesh validate <rules.json> [...]``."""
from __future__ import annotations

import argparse
import sys
from typing import List, Optional


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m mockmesh", description="MockMesh utilities")
    sub = parser.add_subparsers(dest="command", required=True)
    validate = sub.add_parser("validate", help="check rules files and report every problem")
    validate.add_argument("paths", nargs="+", help="rules files (config_path) to check")
    args = parser.parse_args(argv)

    from mockmesh import ConfigError, validate_config

    failed = False
    for path in args.paths:
        try:
            validate_config(path)
        except ConfigError as exc:
            failed = True
            print(f"✗ {path}")
            for problem in exc.problems:
                print(f"    - {problem}")
        else:
            print(f"✓ {path}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
