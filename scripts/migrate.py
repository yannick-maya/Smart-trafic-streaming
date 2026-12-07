"""Apply the warehouse migrations, KPI views and reference dimensions.

Usage:
    python scripts/migrate.py            # apply everything (idempotent)
    python scripts/migrate.py --force    # re-apply already-recorded migrations

Design:
* Every ``sql/migrations/NNN_*.sql`` file is applied once and recorded in
  ``ops.schema_migration`` (filename + SHA-256). Re-running skips already
  applied files; editing an applied migration is refused so history stays
  linear (add a new numbered migration instead).
* ``sql/views/*.sql`` are always re-applied because they are ``CREATE OR
  REPLACE`` definitions that must follow schema changes.
* Reference dimensions are upserted from ``data/reference/`` on every run.
"""

from __future__ import annotations

import argparse
import hashlib
import sys
from pathlib import Path

import db
from load_dimensions import load_all

ROOT = Path(__file__).resolve().parents[1]
MIGRATIONS_DIR = ROOT / "sql" / "migrations"
VIEWS_DIR = ROOT / "sql" / "views"

BOOTSTRAP_SQL = """
CREATE SCHEMA IF NOT EXISTS ops;
CREATE TABLE IF NOT EXISTS ops.schema_migration (
    filename   text PRIMARY KEY,
    checksum   text NOT NULL,
    applied_at timestamptz NOT NULL DEFAULT now()
);
"""


def _checksum(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _applied() -> dict[str, str]:
    output = db.scalar(
        "SELECT filename || '|' || checksum FROM ops.schema_migration ORDER BY filename;"
    )
    applied: dict[str, str] = {}
    for line in output.splitlines():
        if "|" in line:
            filename, checksum = line.split("|", 1)
            applied[filename] = checksum
    return applied


def apply_migrations(force: bool) -> list[str]:
    applied = _applied()
    done: list[str] = []
    for path in sorted(MIGRATIONS_DIR.glob("*.sql")):
        checksum = _checksum(path)
        if path.name in applied and not force:
            if applied[path.name] != checksum:
                raise SystemExit(
                    f"migration {path.name} changed after being applied; "
                    "add a new numbered migration instead of editing history"
                )
            print(f"skip  {path.name} (already applied)")
            continue
        print(f"apply {path.name}")
        db.run_sql_file(path, single_transaction=True)
        db.run_sql(
            "INSERT INTO ops.schema_migration (filename, checksum) VALUES ("
            f"'{(path.name).replace(chr(39), chr(39) * 2)}', '{checksum}') "
            "ON CONFLICT (filename) DO UPDATE SET checksum = EXCLUDED.checksum, "
            "applied_at = now();"
        )
        done.append(path.name)
    return done


def apply_views() -> list[str]:
    """Apply every view definition in a single round-trip.

    The SQL files only contain ``CREATE OR REPLACE VIEW`` statements, so they can
    be concatenated safely. Batching avoids one Docker/psql round-trip per file.
    """
    paths = sorted(VIEWS_DIR.glob("*.sql"))
    if not paths:
        return []
    parts = []
    for path in paths:
        print(f"view  {path.name}")
        parts.append(f"-- {path.name}\n{path.read_text(encoding='utf-8')}")
    db.run_sql("\n\n".join(parts), single_transaction=True)
    return [path.name for path in paths]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--force", action="store_true", help="re-apply recorded migrations")
    parser.add_argument(
        "--skip-dimensions", action="store_true", help="do not reload reference CSV data"
    )
    args = parser.parse_args(argv)

    db.load_env()
    db.wait_ready()
    db.run_sql(BOOTSTRAP_SQL)

    done = apply_migrations(args.force)
    views = apply_views()

    counts: dict[str, int] = {}
    if not args.skip_dimensions:
        counts = load_all()

    print(
        f"migrate: {len(done)} migration(s), {len(views)} view(s)"
        + (
            ", dimensions " + ", ".join(f"{name}={count}" for name, count in counts.items())
            if counts
            else ""
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
