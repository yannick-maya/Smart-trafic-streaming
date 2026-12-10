"""Thin helpers to run SQL against the Compose PostgreSQL service.

The project intentionally avoids adding a database driver dependency for phase
5: ``psql`` ships inside the pinned PostGIS image, so migrations and fixture
loads reuse the same client the operator would use interactively. Credentials
and database name come from ``.env`` (never hardcoded).
"""

from __future__ import annotations

import os
import subprocess
import time
from pathlib import Path

from local_env import load_env_file

ROOT = Path(__file__).resolve().parents[1]


def load_env() -> None:
    load_env_file(ROOT / ".env")


def _psql_base(*, single_transaction: bool = False) -> list[str]:
    load_env()
    command = [
        "docker",
        "compose",
        "exec",
        "-T",
        "postgres",
        "psql",
        "-v",
        "ON_ERROR_STOP=1",
        "-X",
        "--username",
        os.environ.get("POSTGRES_USER", "traffic"),
        "--dbname",
        os.environ.get("POSTGRES_DB", "traffic"),
    ]
    if single_transaction:
        command.append("--single-transaction")
    return command


def run_sql(sql: str, *, single_transaction: bool = False) -> str:
    """Run ``sql`` through psql stdin and return stdout, raising on error."""
    process = subprocess.run(
        _psql_base(single_transaction=single_transaction),
        input=sql,
        text=True,
        encoding="utf-8",
        errors="replace",
        cwd=ROOT,
        capture_output=True,
    )
    if process.returncode != 0:
        raise RuntimeError(
            "psql failed:\n"
            f"--- stderr ---\n{process.stderr.strip()}\n"
            f"--- stdout ---\n{process.stdout.strip()}"
        )
    return process.stdout


def run_sql_file(path: Path, *, single_transaction: bool = False) -> str:
    return run_sql(path.read_text(encoding="utf-8"), single_transaction=single_transaction)


def scalar(sql: str) -> str:
    """Run a single-value query and return the raw (unquoted) result."""
    process = subprocess.run(
        [*_psql_base(), "--tuples-only", "--no-align", "--command", sql],
        text=True,
        encoding="utf-8",
        errors="replace",
        cwd=ROOT,
        capture_output=True,
    )
    if process.returncode != 0:
        raise RuntimeError(f"psql query failed:\n{process.stderr.strip()}")
    return process.stdout.strip()


def wait_ready(timeout_seconds: int = 180) -> None:
    """Block until the postgres container answers ``pg_isready``."""
    load_env()
    user = os.environ.get("POSTGRES_USER", "traffic")
    database = os.environ.get("POSTGRES_DB", "traffic")
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        process = subprocess.run(
            [
                "docker",
                "compose",
                "exec",
                "-T",
                "postgres",
                "pg_isready",
                "-U",
                user,
                "-d",
                database,
                # Docker Desktop on a slow disk can stall I/O for several
                # seconds; the default 3 s per attempt reports false negatives.
                "-t",
                "30",
            ],
            cwd=ROOT,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        if process.returncode == 0:
            return
        time.sleep(3)
    raise RuntimeError("Postgres is not ready; run `make up` first")
