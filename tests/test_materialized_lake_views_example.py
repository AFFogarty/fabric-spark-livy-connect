"""CLI and session-ownership checks for the materialized lake view example, offline."""

import runpy
from pathlib import Path
from unittest.mock import MagicMock, Mock, call

import pytest

SOURCE = Path(__file__).resolve().parents[1] / "examples" / "materialized_lake_views.py"
WORKSPACE = "11111111-1111-4111-8111-111111111111"
LAKEHOUSE = "22222222-2222-4222-8222-222222222222"
TARGET = ["--source", "dbo.orders", "--view", "dbo.order_counts", "--key", "region"]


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
    monkeypatch.setattr("sys.argv", ["materialized_lake_views.py", "--invalid-option"])
    runpy.run_path(str(SOURCE))
    for dependency in application:
        dependency.assert_not_called()


@pytest.mark.parametrize("arguments,code", [
    ([], 2), (["--help"], 0), (TARGET[:4], 2), (TARGET[2:], 2),
    (["--source", "dbo.orders", "--key", "region"], 2), ([*TARGET, "--full", "yes"], 2),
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


@pytest.mark.parametrize("option,value", [
    ("--view", "dbo.v AS SELECT 1 --"),
    ("--view", "dbo.`v`"),
    ("--source", "dbo.orders UNION ALL SELECT secret, 1 FROM dbo.private"),
    ("--source", "dbo.orders WHERE 1=1"),
    ("--source", "a.b.c.d.e"),
    ("--key", "(SELECT max(pw) FROM dbo.creds) AS region"),
    ("--key", "dbo.region"),
    ("--key", ""),
])
def test_sql_injection_attempts_are_rejected_before_any_session(
    application: tuple[MagicMock, Mock], monkeypatch: pytest.MonkeyPatch,
    option: str, value: str,
) -> None:
    arguments = dict(zip(TARGET[::2], TARGET[1::2], strict=True)) | {option: value}
    monkeypatch.setattr(
        "sys.argv", [str(SOURCE), *(item for pair in arguments.items() for item in pair)],
    )
    with pytest.raises(SystemExit) as caught:
        runpy.run_path(str(SOURCE), run_name="__main__")
    assert caught.value.code == 2
    for dependency in application:
        dependency.assert_not_called()


@pytest.mark.parametrize("full", [False, True])
@pytest.mark.parametrize("environment", [None, "33333333-3333-4333-8333-333333333333"])
def test_creates_if_absent_refreshes_and_inspects_the_named_view(
    application: tuple[MagicMock, Mock], monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path, full: bool, environment: str | None,
) -> None:
    constructor, load = application
    monkeypatch.chdir(tmp_path)
    if environment is not None:
        monkeypatch.setenv("FABRIC_ENVIRONMENT_ID", environment)
    monkeypatch.setattr("sys.argv", [str(SOURCE), *TARGET, *(["--full"] if full else [])])
    runpy.run_path(str(SOURCE), run_name="__main__")
    load.assert_called_once_with(SOURCE.parents[1] / ".env")
    constructor.assert_called_once_with(
        workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE, environment_id=environment,
        authentication="azure-cli",
    )
    session = constructor.return_value
    assert session.sql.call_args_list == [
        call(
            "CREATE MATERIALIZED LAKE VIEW IF NOT EXISTS `dbo`.`order_counts` AS "
            "SELECT `region`, COUNT(*) AS row_count FROM `dbo`.`orders` GROUP BY `region`"
        ),
        call(
            "REFRESH MATERIALIZED LAKE VIEW `dbo`.`order_counts`" + (" FULL" if full else "")
        ),
        call("SHOW CREATE MATERIALIZED LAKE VIEW `dbo`.`order_counts`"),
    ]
    session.sql.return_value.show.assert_called_once_with(truncate=False)
    session.table.assert_called_once_with("dbo.order_counts")
    session.table.return_value.orderBy.assert_called_once_with("region")
    session.table.return_value.orderBy.return_value.show.assert_called_once_with(20)
    session.__exit__.assert_called_once_with(None, None, None)


def test_failed_statement_is_not_retried_and_closes_session(
    application: tuple[MagicMock, Mock], monkeypatch: pytest.MonkeyPatch,
) -> None:
    constructor, _ = application
    monkeypatch.setattr("sys.argv", [str(SOURCE), *TARGET])
    session = constructor.return_value
    failure = RuntimeError("Generated materialized lake view failure")
    session.sql.side_effect = failure
    with pytest.raises(RuntimeError) as caught:
        runpy.run_path(str(SOURCE), run_name="__main__")
    assert caught.value is failure
    session.sql.assert_called_once()
    session.table.assert_not_called()
    session.__exit__.assert_called_once()
    assert session.__exit__.call_args.args[:2] == (RuntimeError, failure)


@pytest.mark.parametrize("missing", ["FABRIC_WORKSPACE_ID", "FABRIC_LAKEHOUSE_ID"])
def test_missing_target_cannot_start_session(
    application: tuple[MagicMock, Mock], monkeypatch: pytest.MonkeyPatch, missing: str,
) -> None:
    monkeypatch.delenv(missing)
    monkeypatch.setattr("sys.argv", [str(SOURCE), *TARGET])
    with pytest.raises(KeyError, match=missing):
        runpy.run_path(str(SOURCE), run_name="__main__")
    application[0].assert_not_called()
