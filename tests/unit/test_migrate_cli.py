"""CLI contracts for bounded PostgreSQL schema provisioning."""

from pathlib import Path
from typing import Any, cast

import pytest
from psycopg import Connection

from xetra_loader.ops import migrate


class _RecordingConnection:
    def __init__(
        self,
        *,
        reader_role_exists: bool = False,
        server_version: int = 160000,
    ) -> None:
        self.statements: list[tuple[str, tuple[object, ...]]] = []
        self.reader_role_exists = reader_role_exists
        self.server_version = server_version
        self.commit_count = 0

    def execute(self, statement: str, params: tuple[object, ...] = ()) -> Any:
        self.statements.append((statement, params))
        if "FROM pg_roles" in statement:
            result = (self.reader_role_exists,)
        elif statement == "SHOW server_version_num":
            result = (self.server_version,)
        else:
            result = None
        return _RecordingResult(result)

    def commit(self) -> None:
        self.commit_count += 1


class _RecordingResult:
    def __init__(self, result: tuple[bool] | None) -> None:
        self.result = result

    def fetchone(self) -> tuple[bool] | None:
        return self.result


def test_xdl_migrate_passes_explicit_core_budget_to_schema_provisioning(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    observed: dict[str, int | None] = {}

    def apply_schema(*, cores: int | None = None) -> tuple[str, ...]:
        observed["cores"] = cores
        return ("sql/schema/001_xetra_loader.sql",)

    monkeypatch.setattr(migrate, "apply_postgres_schema", apply_schema)

    assert migrate.main(["--cores", "4"]) == 0
    assert observed["cores"] == 4
    assert '"status":"applied"' in capsys.readouterr().out


def test_schema_provisioner_sets_database_core_budget(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection = _RecordingConnection()
    for relative in migrate.SCHEMA_FILES:
        sql_path = tmp_path / relative
        sql_path.parent.mkdir(parents=True, exist_ok=True)
        sql_path.write_text("SELECT 1;", encoding="utf-8")

    applied = migrate.apply_postgres_schema(
        repository_root=tmp_path,
        connection=cast(Connection[Any], connection),
        cores=4,
    )

    assert applied == migrate.SCHEMA_FILES
    assert connection.statements[0] == (
        "SELECT set_config('xetra_loader.compute_cores', %s, false)", ("4",)
    )
