"""Offline tests of the Makefile and deployment authentication checks."""
from pathlib import Path
import subprocess
from unittest.mock import patch

import pytest

from scripts import aws_session


def test_expected_account_and_profile(monkeypatch):
    monkeypatch.setenv("EXPECTED_ACCOUNT", "111111111111")
    monkeypatch.setattr(aws_session, "PROFILE", "test-dev")
    with patch.object(subprocess, "run") as run:
        run.return_value.stdout = '{"Account":"111111111111"}'
        aws_session.check_account("ap-southeast-1")
        cmd = run.call_args.args[0]
        assert cmd[cmd.index("--profile") + 1] == "test-dev"
        assert cmd[cmd.index("--region") + 1] == "ap-southeast-1"


def test_wrong_account(monkeypatch):
    monkeypatch.setenv("EXPECTED_ACCOUNT", "111111111111")
    with patch.object(subprocess, "run") as run:
        run.return_value.stdout = '{"Account":"222222222222"}'
        with pytest.raises(SystemExit, match="Sai tài khoản"):
            aws_session.check_account()


@pytest.mark.parametrize("target", ["spark-infra", "deploy", "update-code", "check-data"])
def test_expired_session_stops_before_deployment(target, tmp_path, monkeypatch):
    import os

    cli = tmp_path / "aws"
    cli.write_text('#!/bin/sh\necho "$@" >> "$CALLS"\necho InvalidClientTokenId >&2\nexit 254\n')
    cli.chmod(0o700)
    calls = tmp_path / "calls"
    monkeypatch.setenv("CALLS", str(calls))
    monkeypatch.setenv("PATH", f"{tmp_path}:{os.environ['PATH']}")
    proc = subprocess.run(
        ["make", target, "AWS_PROFILE=test-dev"], cwd=Path(__file__).resolve().parents[1],
        capture_output=True, text=True, timeout=10,
    )
    assert proc.returncode != 0
    assert "make aws-login" in proc.stderr and "Traceback" not in proc.stderr
    assert "scripts/test.sh" not in proc.stdout
    assert len(calls.read_text().splitlines()) == 1
    assert "--profile test-dev sts get-caller-identity" in calls.read_text()


@pytest.mark.parametrize("tables, missing", [([], 3), (["ompf"], 2), (["ompf", "y1dpf", "vw_loan_confi_d"], 0)])
def test_check_data_reports_each_input(tables, missing, monkeypatch, capsys):
    from types import SimpleNamespace

    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "scripts"))
    import deploy

    monkeypatch.setattr(deploy, "REGION", "ap-southeast-1", raising=False)
    monkeypatch.setattr(deploy, "check_account", lambda region: None)
    monkeypatch.setattr(deploy, "outputs", lambda stack: {
        "PreparedDatabaseName": "prepared", "DatamartsDatabaseName": "datamarts",
    })

    def read_tables(*args):
        assert args[:2] == ("glue", "get-tables")
        return [name for name in tables if (name == "vw_loan_confi_d") == (args[3] == "datamarts")]

    monkeypatch.setattr(deploy, "aws", read_tables)
    options = SimpleNamespace(spark_stack="spark-test", check_data=True)
    if missing:
        with pytest.raises(SystemExit, match=f"Thiếu {missing}/3"):
            deploy.deploy(options)
    else:
        deploy.deploy(options)
    output = capsys.readouterr().out
    assert output.count("Thiếu bảng") == missing
    for expected in ("prepared.ompf", "prepared.y1dpf", "datamarts.vw_loan_confi_d"):
        assert expected in output
