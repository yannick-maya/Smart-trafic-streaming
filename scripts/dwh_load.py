"""Run the idempotent ``staging → dwh`` load.

This is the same SQL entry point that the NiFi ``dwh-load`` processor calls
every minute. It is useful for tests, CI and manual recovery when NiFi is
stopped, and it can be replayed without creating duplicates.

Usage::

    python scripts/dwh_load.py
    python scripts/dwh_load.py --lookback "12 hours"
"""

from __future__ import annotations

import argparse
import re
import sys

import db

LOOKBACK_PATTERN = re.compile(r"^\d+\s+(minutes?|hours?|days?)$", re.IGNORECASE)


def validate_lookback(value: str) -> str:
    if not LOOKBACK_PATTERN.match(value.strip()):
        raise argparse.ArgumentTypeError(
            "lookback must look like '6 hours', '30 minutes' or '2 days'"
        )
    return value.strip()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--lookback",
        type=validate_lookback,
        default="6 hours",
        help="late-data tolerance window (default: 6 hours)",
    )
    args = parser.parse_args(argv)

    sql = (
        "SELECT pipeline, rows_loaded FROM dwh.load_all("
        f"interval '{args.lookback}'::interval) ORDER BY pipeline;"
    )
    print(db.run_sql(sql).strip() or "load completed (no staging rows)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
