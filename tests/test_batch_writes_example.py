"""CLI and ownership checks for the write example, with no remote writes."""

import runpy
from pathlib import Path
from unittest.mock import MagicMock, Mock

import pytest

SOURCE = Path(__file__).resolve().parents[1] / "examples" / "batch_writes.py"
WORKSPACE = "11111111-1111-4111-8111-111111111111"
LAKEHOUSE = "22222222-2222-4222-8222-222222222222"


@pytest.fixture
def application(monkeypatch: pytest.MonkeyPatch) -> tuple[MagicMock, Mock]:
    constructor = MagicMock()
    constructor.return_value.__enter__.return_value = constructor.return_value
    load = Mock()
    monkeypatch.setattr("fabric.spark.livy.connect.FabricSparkSession", constructor)
    monkeypatch.setattr("dotenv.load_dotenv", load)
    monkeypatch.setenv("FABRIC_WORKSPACE_ID", WORKSPACE)
    monkeypatch.setenv("FABRIC_LAKEHOUSE_ID", LAKEHOUSE)
    monkeypatch.delenv("FABRIC_ENVIRONMENT_ID", raising=False)
    return constructor, load


def test_import_does_not_parse_arguments_or_create_a_session(
    application: tuple[MagicMock, Mock], monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("sys.argv", ["batch_writes.py", "--invalid-option"])
    runpy.run_path(str(SOURCE))
    for dependency in application:
        dependency.assert_not_called()


@pytest.mark.parametrize("arguments,code", [
    ([], 2), (["--table"], 2), (["--help"], 0),
    (["--table", "test.destination", "--mode", "errorifexists"], 2),
    (["--table", "test.destination", "--mode", "invalid"], 2),
])
def test_invalid_cli_or_help_never_reads_environment_or_opens_session(
    application: tuple[MagicMock, Mock], monkeypatch: pytest.MonkeyPatch,
    arguments: list[str], code: int,
) -> None:
    monkeypatch.setattr("sys.argv", [str(SOURCE), *arguments])
    with pytest.raises(SystemExit) as caught:
        runpy.run_path(str(SOURCE), run_name="__main__")
    assert caught.value.code == code
    for dependency in application:
        dependency.assert_not_called()


@pytest.mark.parametrize("mode", [None, "error", "ignore", "append", "overwrite"])
@pytest.mark.parametrize("environment", [None, "33333333-3333-4333-8333-333333333333"])
def test_only_explicit_destination_is_written_once_with_requested_mode(
    application: tuple[MagicMock, Mock], monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path, mode: str | None, environment: str | None,
) -> None:
    constructor, load = application
    monkeypatch.chdir(tmp_path)
    if environment is not None:
        monkeypatch.setenv("FABRIC_ENVIRONMENT_ID", environment)
    monkeypatch.setattr(
        "sys.argv", [str(SOURCE), "--table", "test.explicit_destination"]
        + (["--mode", mode] if mode else []),
    )
    runpy.run_path(str(SOURCE), run_name="__main__")
    load.assert_called_once_with(SOURCE.parents[1] / ".env")
    constructor.assert_called_once_with(
        workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE, environment_id=environment,
        authentication="azure-cli", max_local_rows=10_000, max_local_bytes=1_048_576,
    )
    session = constructor.return_value
    session.createDataFrame.assert_called_once_with(
        [(1, "Books"), (2, "Electronics")], "id BIGINT, category STRING",
    )
    writer = session.createDataFrame.return_value.write
    writer.format.assert_called_once_with("delta")
    writer.format.return_value.mode.assert_called_once_with(mode or "error")
    writer.format.return_value.mode.return_value.saveAsTable.assert_called_once_with(
        "test.explicit_destination",
    )
    session.__exit__.assert_called_once_with(None, None, None)


@pytest.mark.parametrize("stage", ["conversion", "write"])
def test_failed_write_workflow_is_not_retried_and_closes_session(
    application: tuple[MagicMock, Mock], monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str], stage: str,
) -> None:
    constructor, _ = application
    monkeypatch.setattr("sys.argv", [str(SOURCE), "--table", "test.destination"])
    session = constructor.return_value
    action = (
        session.createDataFrame if stage == "conversion" else
        session.createDataFrame.return_value.write.format.return_value.mode.return_value.saveAsTable
    )
    failure = RuntimeError("Generated write/conversion failure")
    action.side_effect = failure
    with pytest.raises(RuntimeError) as caught:
        runpy.run_path(str(SOURCE), run_name="__main__")
    assert caught.value is failure
    action.assert_called_once()
    session.__exit__.assert_called_once()
    assert session.__exit__.call_args.args[:2] == (RuntimeError, failure)
    assert "Write operation completed" not in capsys.readouterr().out


@pytest.mark.parametrize("missing", ["FABRIC_WORKSPACE_ID", "FABRIC_LAKEHOUSE_ID"])
def test_missing_target_cannot_start_write_session(
    application: tuple[MagicMock, Mock], monkeypatch: pytest.MonkeyPatch, missing: str,
) -> None:
    monkeypatch.delenv(missing)
    monkeypatch.setattr("sys.argv", [str(SOURCE), "--table", "test.destination"])
    with pytest.raises(KeyError, match=missing):
        runpy.run_path(str(SOURCE), run_name="__main__")
    application[0].assert_not_called()
