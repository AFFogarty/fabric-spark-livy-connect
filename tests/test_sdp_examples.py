"""Offline contracts for generated-data SDP examples; never submit Fabric work."""

import ast
import runpy
import sys
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest.mock import MagicMock, Mock

import pytest

from fabric.spark.livy.connect.pipelines import classify_pipeline_statement, split_pipeline_sql

SOURCE = Path(__file__).resolve().parents[1] / "examples" / "spark_declarative_pipelines.py"


@pytest.fixture
def application(monkeypatch: pytest.MonkeyPatch) -> Any:
    events: list[str] = []
    tables: set[str] = set()
    folders: set[str] = set()
    remote = MagicMock()
    remote.catalog.tableExists.side_effect = lambda name: name in tables
    remote.sql.side_effect = lambda sql: (
        tables.discard(sql.removeprefix("DROP TABLE IF EXISTS `dbo`.`").removesuffix("`"))
        or MagicMock()
    )
    fs = Mock()
    fs.exists.side_effect = lambda path: path in folders
    fs.rm.side_effect = lambda path, recursive: folders.discard(path)
    module = ModuleType("notebookutils")
    module.fs = fs  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "notebookutils", module)
    backend = Mock()
    commands: list[Any] = []

    def execute(command: Any) -> None:
        events.append("preflight" if not commands else "cleanup")
        commands.append(command)
        exec(compile("\n".join(command.statements), "<sdp-example>", "exec"), {"spark": remote})

    backend.execute_write.side_effect = execute
    backend.close.side_effect = lambda: events.append("backend closed")
    credential = Mock(scopes=("https://api.fabric.microsoft.com/.default",))
    spark = Mock()
    spark.stop.side_effect = lambda: events.append("workload closed")
    spark.table.return_value.collect.return_value = [(1, "coffee", 2), (2, "tea", 3)]
    spark.table.return_value.first.return_value = (2, 5)
    constructor = Mock(return_value=spark)
    factory = Mock(return_value=credential)
    backend_constructor = Mock(return_value=backend)
    load = Mock()
    specs: list[str] = []

    def pipeline(session: Any, path: Path, *, dry: bool) -> None:
        assert session is spark
        text = path.read_text(encoding="utf-8")
        specs.append(text)
        storage = next(line.split(": ", 1)[1] for line in text.splitlines()
                       if line.startswith("storage:"))
        folder = path.parent / "transformations"
        sql = (folder / "generated.sql").read_text(encoding="utf-8")
        kinds = [classify_pipeline_statement(statement)[0]
                 for statement, _, _ in split_pipeline_sql(sql)]
        assert kinds == ["materialized_view", "streaming_table"]
        ast.parse((folder / "totals.py").read_text(encoding="utf-8"))
        assert "sdp_example_" not in sql + text
        if not dry:
            prefix = storage.removeprefix("Files/").removesuffix("_storage")
            tables.update(prefix + "_" + suffix for suffix in ("seed", "copy", "totals"))
            folders.add(storage)

    runner = Mock(side_effect=pipeline)
    monkeypatch.setattr("fabric.spark.livy.connect.FabricSparkSession", constructor)
    monkeypatch.setattr("fabric.spark.livy.connect.auth.create_credential", factory)
    monkeypatch.setattr("fabric.spark.livy.connect.livy.LivyClient", backend_constructor)
    monkeypatch.setattr("fabric.spark.livy.connect.pipeline_cli.run_pipeline", runner)
    monkeypatch.setattr("dotenv.load_dotenv", load)
    monkeypatch.setenv("FABRIC_WORKSPACE_ID", "11111111-1111-4111-8111-111111111111")
    monkeypatch.setenv("FABRIC_LAKEHOUSE_ID", "22222222-2222-4222-8222-222222222222")
    monkeypatch.delenv("FABRIC_ENVIRONMENT_ID", raising=False)
    return SimpleNamespace(
        source=runpy.run_path(str(SOURCE)), constructor=constructor, factory=factory,
        backend_constructor=backend_constructor, load=load, spark=spark, backend=backend,
        remote=remote, tables=tables, folders=folders, events=events, runner=runner, specs=specs,
    )


def invoke(monkeypatch: pytest.MonkeyPatch, *arguments: str) -> None:
    monkeypatch.setattr(sys, "argv", [str(SOURCE), *arguments])
    runpy.run_path(str(SOURCE), run_name="__main__")


def test_import_is_inert(application: Any) -> None:
    for mock in (application.constructor, application.factory,
                 application.backend_constructor, application.load):
        mock.assert_not_called()


@pytest.mark.parametrize("arguments,status", [
    ([], 2), (["--help"], 0), (["--dry-run"], 2),
    (["--allow-writes", "--livy-client", "auto"], 2),
])
def test_requires_explicit_approval_before_any_session(
    application: Any, monkeypatch: pytest.MonkeyPatch, arguments: list[str], status: int,
) -> None:
    with pytest.raises(SystemExit) as caught:
        invoke(monkeypatch, *arguments)
    assert caught.value.code == status
    test_import_is_inert(application)


@pytest.mark.parametrize("backend", ["sdk", "custom"])
@pytest.mark.parametrize("dry", [False, True])
def test_generated_project_and_scoped_cleanup(
    application: Any, monkeypatch: pytest.MonkeyPatch, backend: str, dry: bool,
) -> None:
    arguments = ["--allow-writes", "--livy-client", backend, *(["--dry-run"] if dry else [])]
    invoke(monkeypatch, *arguments)
    options = application.constructor.call_args.kwargs
    assert options["livy_client"] == backend and options["allow_pipelines"] is True
    assert options["high_concurrency"] is False and options["livy_session_reuse"] is False
    assert application.events == ["preflight", "workload closed", "cleanup", "backend closed"]
    assert not application.tables and not application.folders
    assert application.runner.call_args.kwargs == {"dry": dry}
    assert application.spark.table.call_count == (0 if dry else 3)


def test_bad_output_fails_and_cleans_up(application: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    application.spark.table.return_value.collect.return_value = [(99, "wrong", 0)]
    with pytest.raises(AssertionError, match="output mismatch"):
        invoke(monkeypatch, "--allow-writes")
    assert not application.tables and not application.folders
    assert application.events.index("workload closed") < application.events.index("cleanup")


def test_unconfirmed_close_does_not_delete_checkpoints(
    application: Any, monkeypatch: pytest.MonkeyPatch,
) -> None:
    application.spark.stop.side_effect = RuntimeError("close unconfirmed")
    with pytest.raises(RuntimeError, match="close unconfirmed"):
        invoke(monkeypatch, "--allow-writes")
    assert application.folders and application.tables
    assert "cleanup" not in application.events


def test_existing_table_is_not_removed(application: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    application.remote.catalog.tableExists.side_effect = lambda name: True
    with pytest.raises(RuntimeError, match="existing SDP example table"):
        invoke(monkeypatch, "--allow-writes")
    application.constructor.assert_not_called()
    assert "cleanup" not in application.events
