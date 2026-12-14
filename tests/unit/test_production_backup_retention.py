from __future__ import annotations

import json
import stat
from pathlib import Path
from types import SimpleNamespace

import pytest

import xetra_loader.ops.verify_postgres_sync as verifier
from xetra_loader.ops.backup_cli import main as verify_backup_main


def test_production_target_guard_accepts_only_new_port() -> None:
    new_target = SimpleNamespace(info=SimpleNamespace(host="10.10.1.3", port=5432))
    old_target = SimpleNamespace(info=SimpleNamespace(host="10.10.1.3", port=54321))

    assert verifier._verify_target(new_target)[3] is True
    assert verifier._verify_target(old_target)[3] is False


def test_full_sync_backup_retention_keeps_four_newest_owned_directories(
    tmp_path: Path,
) -> None:
    backup_root = tmp_path / "backups"
    backup_root.mkdir()
    backup_names = tuple(
        f"xetra-loader-202610{day:02d}T090000Z" for day in range(1, 7)
    )
    for name in backup_names:
        (backup_root / name).mkdir()

    checkpoint_names = tuple(
        f"weekly-checkpoint-202610{day:02d}T090000Z-{day}.parquet"
        for day in range(1, 7)
    )
    for name in checkpoint_names:
        (backup_root / name).write_text("checkpoint", encoding="utf-8")

    unrelated = backup_root / "weekly-checkpoint-keep.json"
    unrelated.write_text("checkpoint", encoding="utf-8")
    malformed_name = backup_root / "xetra-loader-20261006T090000Z-extra"
    malformed_name.mkdir()

    removed = verifier._prune_full_sync_backups(backup_root)

    assert removed == (*backup_names[:2], *checkpoint_names[:2])
    assert tuple(sorted(path.name for path in backup_root.iterdir() if path.is_dir())) == (
        *backup_names[2:],
        malformed_name.name,
    )
    assert all((backup_root / name).is_file() for name in checkpoint_names[2:])
    assert unrelated.read_text(encoding="utf-8") == "checkpoint"


def test_full_sync_backup_retention_never_follows_a_backup_symlink(
    tmp_path: Path,
) -> None:
    backup_root = tmp_path / "backups"
    backup_root.mkdir()
    outside = tmp_path / "outside-backup"
    outside.mkdir()
    symlink_backup = backup_root / "xetra-loader-20261001T090000Z"
    symlink_backup.symlink_to(outside, target_is_directory=True)

    assert verifier._prune_full_sync_backups(backup_root) == ()
    assert symlink_backup.is_symlink()
    assert outside.is_dir()


def test_full_sync_backup_retention_rejects_a_symlink_root(tmp_path: Path) -> None:
    actual_root = tmp_path / "actual-backups"
    actual_root.mkdir()
    linked_root = tmp_path / "linked-backups"
    linked_root.symlink_to(actual_root, target_is_directory=True)

    try:
        verifier._prune_full_sync_backups(linked_root)
    except verifier.ProductionVerificationError as exc:
        assert "symbolic link" in str(exc)
    else:
        raise AssertionError("a symlink backup root must not be pruned")


def test_backup_writer_enforces_private_modes_and_checksum_verification(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    backup_root = tmp_path / "backups"
    backup_root.mkdir(mode=0o777)
    backup_root.chmod(0o777)
    lake = tmp_path / "lake"
    lake.mkdir()
    monkeypatch.setattr(verifier, "_existing_owned_schemas", lambda: ())

    verifier._require_private_backup_root(backup_root)
    verifier._backup_owned_state(lake, backup_root)

    backup_directory = next(backup_root.glob("xetra-loader-*"))
    assert stat.S_IMODE(backup_root.stat().st_mode) == 0o700
    assert stat.S_IMODE(backup_directory.stat().st_mode) == 0o700
    assert stat.S_IMODE((backup_directory / "checksums.json").stat().st_mode) == 0o600
    assert verifier.verify_backup_checksums(backup_directory) == 1
    assert verify_backup_main([str(backup_directory)]) == 0
    assert json.loads(capsys.readouterr().out) == {"status": "PASS", "verified_files": 1}

    backup_file = backup_directory / "empty-postgres-state.json"
    backup_file.chmod(0o644)
    with pytest.raises(verifier.ProductionVerificationError, match="permissions"):
        verifier.verify_backup_checksums(backup_directory)
    backup_file.chmod(0o600)
    backup_file.write_text("tampered", encoding="utf-8")
    with pytest.raises(verifier.ProductionVerificationError, match="checksum"):
        verifier.verify_backup_checksums(backup_directory)
    assert verify_backup_main([str(backup_directory)]) == 1
    assert json.loads(capsys.readouterr().out) == {
        "status": "FAIL",
        "error": "backup_verification_failed",
    }


def test_weekly_checkpoint_archives_are_moved_by_full_sync_helper(tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    backup_root = tmp_path / "backups"
    lake.mkdir()
    backup_root.mkdir()
    parquet_checkpoint = lake / "weekly.checkpoint.parquet"
    legacy_checkpoint = lake / "weekly.checkpoint.json"
    parquet_checkpoint.write_bytes(b"parquet checkpoint")
    legacy_checkpoint.write_text('{"version":1}', encoding="utf-8")

    archived = verifier._archive_weekly_checkpoints(lake, backup_root)

    assert len(archived) == 2
    assert {path.suffix for path in archived} == {".parquet", ".json"}
    assert all(path.is_file() for path in archived)
    assert not parquet_checkpoint.exists()
    assert not legacy_checkpoint.exists()
    assert len(verifier._prune_full_sync_backups(backup_root)) == 0


class _FakeConnection:
    autocommit = False

    class _Context:
        def __enter__(self) -> _FakeConnection._Context:
            return self

        def __exit__(self, *_args: object) -> None:
            return None

    class _Cursor(_Context):
        def execute(self, *_args: object, **_kwargs: object) -> None:
            return None

        def fetchall(self) -> list[tuple[object, ...]]:
            return []

    def transaction(self) -> _Context:
        return self._Context()

    def cursor(self) -> _Cursor:
        return self._Cursor()

    def execute(self, *_args: object, **_kwargs: object) -> None:
        return None

    def close(self) -> None:
        return None


class _NoopLock:
    def __init__(self, *_args: object, **_kwargs: object) -> None:
        return None

    def __enter__(self) -> _NoopLock:
        return self

    def __exit__(self, *_args: object) -> None:
        return None


def _patch_full_sync(
    monkeypatch: pytest.MonkeyPatch,
    *,
    passed: bool,
) -> None:
    class FakeAdminRuntime:
        def promote_staging_state(self) -> None:
            return None

        def close(self) -> None:
            return None

    report = SimpleNamespace(
        passed=passed,
        as_dict=lambda: {"status": "PASS" if passed else "FAIL"},
    )
    monkeypatch.setattr(verifier, "_require_scheduler_disabled", lambda: None)
    monkeypatch.setattr(verifier, "LoaderLock", _NoopLock)
    monkeypatch.setattr(verifier, "connect_postgres", lambda **_kwargs: _FakeConnection())
    monkeypatch.setattr(
        verifier,
        "_verify_target",
        lambda _connection: ("10.10.1.3", 5432, ("10.10.1.3",), True),
    )
    monkeypatch.setattr(verifier, "_backup_owned_state", lambda *_args: None)
    monkeypatch.setattr(
        verifier.PostgresEodhdBootstrapRuntime,
        "from_admin_environment",
        lambda **_kwargs: FakeAdminRuntime(),
    )
    monkeypatch.setattr(verifier, "run_full_bootstrap", lambda *_args, **_kwargs: object())
    monkeypatch.setattr(
        verifier,
        "verify_postgres_sync",
        lambda *_args, **_kwargs: report,
    )


def _make_backup_set(backup_root: Path) -> tuple[str, ...]:
    backup_root.mkdir()
    names = tuple(f"xetra-loader-202610{day:02d}T090000Z" for day in range(1, 7))
    for name in names:
        (backup_root / name).mkdir()
    return names


def test_production_sync_prunes_only_after_a_verified_pass_report_is_written(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    backup_root = tmp_path / "backups"
    names = _make_backup_set(backup_root)
    output_path = tmp_path / "report.json"
    _patch_full_sync(monkeypatch, passed=True)

    report = verifier.execute_production_full_sync_and_verify(
        medallion_root=tmp_path / "lake",
        output_path=output_path,
        backup_root=backup_root,
        weekly_replay=False,
    )

    assert report.passed
    assert json.loads(output_path.read_text(encoding="utf-8"))["status"] == "PASS"
    assert not any((backup_root / name).exists() for name in names[:2])
    assert all((backup_root / name).is_dir() for name in names[2:])


def test_failed_production_sync_does_not_prune_backups(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    backup_root = tmp_path / "backups"
    names = _make_backup_set(backup_root)
    output_path = tmp_path / "report.json"
    _patch_full_sync(monkeypatch, passed=False)
    cleanup_calls: list[object] = []
    monkeypatch.setattr(
        verifier,
        "drop_previous_serving_schemas",
        lambda connection: cleanup_calls.append(connection),
    )

    with pytest.raises(verifier.ProductionVerificationError, match="not PASS"):
        verifier.execute_production_full_sync_and_verify(
            medallion_root=tmp_path / "lake",
            output_path=output_path,
            backup_root=backup_root,
            weekly_replay=False,
        )

    assert json.loads(output_path.read_text(encoding="utf-8"))["status"] == "FAIL"
    assert all((backup_root / name).is_dir() for name in names)
    assert cleanup_calls == []


def test_backup_cleanup_failure_does_not_fail_a_completed_production_sync(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
) -> None:
    backup_root = tmp_path / "backups"
    _make_backup_set(backup_root)
    output_path = tmp_path / "report.json"
    _patch_full_sync(monkeypatch, passed=True)

    def fail_cleanup(_backup_root: Path) -> tuple[str, ...]:
        raise PermissionError("cleanup unavailable")

    monkeypatch.setattr(verifier, "_prune_full_sync_backups", fail_cleanup)

    report = verifier.execute_production_full_sync_and_verify(
        medallion_root=tmp_path / "lake",
        output_path=output_path,
        backup_root=backup_root,
        weekly_replay=False,
    )

    assert report.passed
    assert json.loads(output_path.read_text(encoding="utf-8"))["status"] == "PASS"
    assert "backup retention cleanup failed" in capsys.readouterr().err
