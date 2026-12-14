"""Explicit PostgreSQL schema provisioning for the XETRA serving plane."""

from __future__ import annotations

import argparse
import json
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from psycopg import Connection

from xetra_loader.config import resolve_cores
from xetra_loader.logging_config import configure_logging
from xetra_loader.sync import connect_postgres

SCHEMA_FILES: tuple[str, ...] = (
    "sql/schema/001_xetra_loader.sql",
    "sql/schema/002_roles.sql",
    "sql/schema/003_listing_lifecycle.sql",
    "sql/sync/001_xetra_loader_sync.sql",
    "sql/schema/006_durable_jobs.sql",
)


def apply_postgres_schema(
    *,
    repository_root: Path | None = None,
    connection: Connection[Any] | None = None,
    cores: int | None = None,
) -> tuple[str, ...]:
    """Apply the loader-owned PostgreSQL schema explicitly.

    The command is intentionally separate from the weekly writer path. It uses
    an administrative connection and is safe to re-run because every owned
    SQL contract is idempotent.
    """

    root = (repository_root or Path.cwd()).resolve()
    own_connection = connection is None
    db: Connection[Any] = connection or connect_postgres(admin=True, cores=cores)
    try:
        db.execute(
            "SELECT set_config('xetra_loader.compute_cores', %s, false)",
            (str(resolve_cores(cores)),),
        )
        if own_connection:
            db.commit()
        applied_files = list(SCHEMA_FILES)
        for relative in SCHEMA_FILES:
            sql_text = (root / relative).read_text(encoding="utf-8")
            db.execute(sql_text)
        if own_connection:
            db.commit()
    finally:
        if own_connection:
            db.close()
    return tuple(applied_files)


def main(argv: Sequence[str] | None = None) -> int:
    """Provision the real target using the protected admin configuration."""

    configure_logging("xdl-migrate")
    parser = argparse.ArgumentParser(prog="xdl-migrate")
    parser.add_argument(
        "--cores",
        type=int,
        default=None,
        help="CPU budget for PostgreSQL parallel plans (default: config or 6)",
    )
    arguments = parser.parse_args(argv)
    cores = resolve_cores(arguments.cores)
    files = apply_postgres_schema(cores=cores)
    print(json.dumps({"status": "applied", "files": files}, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
