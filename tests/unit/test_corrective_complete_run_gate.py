from pathlib import Path

from xetra_loader.ops.acceptance import read_scheduler_contract


def test_corrective_complete_run_contract_is_closed() -> None:
    cron_timezone, cron_expression = read_scheduler_contract()
    assert cron_timezone == "Europe/Vienna"
    assert cron_expression == "0 9 * * 0"


def test_corrective_run_keeps_configuration_and_logs_out_of_git() -> None:
    gitignore = Path(".gitignore").read_text(encoding="utf-8")
    assert "config.yaml" in gitignore
    assert "artifacts/cron/*.log" in gitignore
