"""Validate the disposable MLV example's workflow and safety without Fabric."""

import re
import runpy
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock, Mock

import pytest

from fabric.spark.livy.connect.errors import UnsupportedOperationError
from fabric.spark.livy.connect.lifecycle import compile_lifecycle_sql
from fabric.spark.livy.connect.materialized_views import compile_materialized_view_sql
from fabric.spark.livy.connect.query import validate_read_query
from fabric.spark.livy.connect.writes import validate_sql_write

SOURCE = Path(__file__).resolve().parents[1] / "examples" / "materialized_lake_views_validation.py"
WORKSPACE = "11111111-1111-4111-8111-111111111111"
LAKEHOUSE = "22222222-2222-4222-8222-222222222222"


@pytest.fixture
def application(monkeypatch: pytest.MonkeyPatch) -> Any:
    work, cleanup = MagicMock(), MagicMock()
    for session in (work, cleanup):
        session.__enter__.return_value = session
        session.__exit__.return_value = False
        session.catalog.tableExists.return_value = False
    constructor = Mock(side_effect=[work, cleanup])
    load = Mock()
    queries: list[str] = []
    frames: list[tuple[str, MagicMock]] = []
    view = ""
    snapshots = iter([
        [("coffee", 2, 5), ("tea", 1, 1)],
        [("coffee", 3, 9), ("tea", 2, 3)],
        [("coffee", 3, 9), ("tea", 2, 6)],
    ])

    def execute(query: str) -> MagicMock:
        nonlocal view
        queries.append(query)
        frame = MagicMock()
        frame.collect.return_value = []
        frames.append((query, frame))
        if query.startswith("CREATE MATERIALIZED LAKE VIEW "):
            view = query.split()[4]
        elif query.startswith("SELECT product,"):
            frame.collect.return_value = next(snapshots)
        elif query == "SHOW MATERIALIZED LAKE VIEWS IN dbo":
            frame.collect.return_value = [("dbo", view.rsplit(".", 1)[-1])]
        return frame

    work.sql.side_effect = execute
    cleanup.sql.return_value.collect.return_value = []
    monkeypatch.setattr("fabric.spark.livy.connect.FabricSparkSession", constructor)
    monkeypatch.setattr("dotenv.load_dotenv", load)
    monkeypatch.setenv("FABRIC_WORKSPACE_ID", WORKSPACE)
    monkeypatch.setenv("FABRIC_LAKEHOUSE_ID", LAKEHOUSE)
    monkeypatch.delenv("FABRIC_ENVIRONMENT_ID", raising=False)
    return SimpleNamespace(
        constructor=constructor, load=load, work=work, cleanup=cleanup,
        queries=queries, frames=frames,
    )


def invoke(monkeypatch: pytest.MonkeyPatch, *arguments: str) -> None:
    monkeypatch.setattr("sys.argv", [str(SOURCE), *arguments])
    runpy.run_path(str(SOURCE), run_name="__main__")


def test_import_is_inert(application: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("sys.argv", [str(SOURCE), "--invalid"])
    runpy.run_path(str(SOURCE))
    application.constructor.assert_not_called()
    application.load.assert_not_called()


@pytest.mark.parametrize("arguments,code", [
    ([], 2), (["--help"], 0), (["--allow-writes", "yes"], 2),
    (["--allow-writes", "--livy-client", "auto"], 2),
    (["--allow-writes", "--source", "dbo.existing"], 2),
])
def test_cli_requires_explicit_safe_opt_in(
    application: Any, monkeypatch: pytest.MonkeyPatch, arguments: list[str], code: int,
) -> None:
    with pytest.raises(SystemExit) as caught:
        invoke(monkeypatch, *arguments)
    assert caught.value.code == code
    application.constructor.assert_not_called()
    application.load.assert_not_called()


@pytest.mark.parametrize("backend", ["sdk", "custom"])
@pytest.mark.parametrize("environment", [None, "", "33333333-3333-4333-8333-333333333333"])
def test_generated_workflow_and_exact_cleanup(
    application: Any, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
    capsys: pytest.CaptureFixture[str], backend: str, environment: str | None,
) -> None:
    monkeypatch.chdir(tmp_path)
    if environment is not None:
        monkeypatch.setenv("FABRIC_ENVIRONMENT_ID", environment)
    invoke(monkeypatch, "--allow-writes", "--livy-client", backend)
    application.load.assert_called_once_with(SOURCE.parents[1] / ".env")
    assert application.constructor.call_count == 2
    for call in application.constructor.call_args_list:
        assert call.kwargs == {
            "workspace_id": WORKSPACE, "lakehouse_id": LAKEHOUSE,
            "environment_id": environment or None, "authentication": "azure-cli",
            "livy_client": backend, "livy_session_reuse": False,
        }
    source, view = [call.args[0] for call in application.work.catalog.tableExists.call_args_list]
    assert re.fullmatch(r"dbo\.fabric_connect_mlv_example_source_[0-9a-f]{32}", source)
    assert view == source.replace("_source_", "_")
    cleanup_queries = [call.args[0] for call in application.cleanup.sql.call_args_list]
    assert cleanup_queries == [
        f"DROP MATERIALIZED LAKE VIEW IF EXISTS {view}",
        f"DROP TABLE IF EXISTS {source}",
        "SHOW MATERIALIZED LAKE VIEWS IN dbo",
    ]
    application.cleanup.catalog.tableExists.assert_called_once_with(source)
    queries = application.queries + cleanup_queries
    for query in queries:
        try:
            validate_read_query(query)
        except UnsupportedOperationError:
            if (
                compile_lifecycle_sql(query) is None
                and compile_materialized_view_sql(query) is None
            ):
                validate_sql_write(query)
    assert sum(query.startswith("SELECT product,") for query in queries) == 3
    assert f"REFRESH MATERIALIZED LAKE VIEW {view}" in queries
    assert f"REFRESH MATERIALIZED LAKE VIEW {view} FULL" in queries
    definition = next(frame for query, frame in application.frames
                      if query.startswith("SHOW CREATE"))
    definition.show.assert_called_once_with(truncate=False)
    application.work.__exit__.assert_called_once_with(None, None, None)
    application.cleanup.__exit__.assert_called_once_with(None, None, None)
    assert "validation passed" in capsys.readouterr().out


def test_default_backend_is_sdk(application: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    invoke(monkeypatch, "--allow-writes")
    assert all(call.kwargs["livy_client"] == "sdk"
               for call in application.constructor.call_args_list)


def test_existing_object_is_never_modified_or_cleaned(
    application: Any, monkeypatch: pytest.MonkeyPatch,
) -> None:
    application.work.catalog.tableExists.return_value = True
    with pytest.raises(RuntimeError, match="Refusing to modify"):
        invoke(monkeypatch, "--allow-writes")
    application.work.sql.assert_not_called()
    application.cleanup.sql.assert_not_called()
    assert application.constructor.call_count == 1


def test_failed_write_is_not_replayed_and_cleanup_uses_fresh_session(
    application: Any, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    failure = RuntimeError("Generated write failed")
    application.work.sql.side_effect = failure
    with pytest.raises(RuntimeError) as caught:
        invoke(monkeypatch, "--allow-writes")
    assert caught.value is failure
    application.work.sql.assert_called_once()
    assert application.constructor.call_count == 2
    assert application.cleanup.sql.call_count == 3
    assert "validation passed" not in capsys.readouterr().out


@pytest.mark.parametrize("work_failed", [False, True])
def test_cleanup_failure_is_explicit_and_preserves_original_failure(
    application: Any, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str], work_failed: bool,
) -> None:
    failure = RuntimeError("Generated write failed")
    cleanup_failure = RuntimeError("Generated cleanup failed")
    if work_failed:
        application.work.sql.side_effect = failure
    application.cleanup.sql.side_effect = cleanup_failure
    with pytest.raises(RuntimeError) as caught:
        invoke(monkeypatch, "--allow-writes")
    assert caught.value is cleanup_failure
    if work_failed:
        assert caught.value.__context__ is failure
    assert "validation passed" not in capsys.readouterr().out


def test_unconfirmed_cleanup_is_not_success(
    application: Any, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    application.cleanup.catalog.tableExists.return_value = True
    with pytest.raises(RuntimeError, match="cleanup was not confirmed"):
        invoke(monkeypatch, "--allow-writes")
    assert "validation passed" not in capsys.readouterr().out


@pytest.mark.parametrize("missing", ["FABRIC_WORKSPACE_ID", "FABRIC_LAKEHOUSE_ID"])
def test_missing_target_never_opens_session(
    application: Any, monkeypatch: pytest.MonkeyPatch, missing: str,
) -> None:
    monkeypatch.delenv(missing)
    with pytest.raises(KeyError, match=missing):
        invoke(monkeypatch, "--allow-writes")
    application.constructor.assert_not_called()
