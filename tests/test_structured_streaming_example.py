"""Exercise the streaming samples and their safety gates without Fabric."""

import re
import runpy
import sys
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest.mock import MagicMock, Mock

import pytest
from pyspark.sql.connect.session import SparkSession

from fabric.spark.livy.connect.streaming import compile_stream_start

SOURCE = Path(__file__).resolve().parents[1] / "examples" / "structured_streaming.py"
WORKSPACE = "11111111-1111-4111-8111-111111111111"
LAKEHOUSE = "22222222-2222-4222-8222-222222222222"
ROWS = [(1, "coffee"), (2, "tea")]


@pytest.fixture
def application(monkeypatch: pytest.MonkeyPatch) -> Any:
    events: list[str] = []
    tables: set[str] = set()
    folders: set[str] = set()
    commands: list[Any] = []
    remote = MagicMock()
    remote.catalog.tableExists.side_effect = lambda name: name in tables
    remote.sql.side_effect = lambda sql: (
        tables.discard(sql.removeprefix("DROP TABLE IF EXISTS `").removesuffix("`"))
        or MagicMock()
    )
    fs = MagicMock()
    fs.exists.side_effect = lambda path: path in folders
    fs.rm.side_effect = lambda path, recursive: folders.discard(path)
    notebookutils = ModuleType("notebookutils")
    monkeypatch.setattr(notebookutils, "fs", fs, raising=False)
    monkeypatch.setitem(sys.modules, "notebookutils", notebookutils)

    backend = MagicMock()

    def execute(command: Any) -> None:
        events.append("preflight" if not commands else "cleanup")
        commands.append(command)
        exec(compile("\n".join(command.statements), "<example-operation>", "exec"),
             {"spark": remote})

    backend.execute_write.side_effect = execute
    backend.close.side_effect = lambda: events.append("backend closed")
    backend_constructor = Mock(return_value=backend)
    credential = Mock(scopes=("https://api.fabric.microsoft.com/.default",))
    credential.close.side_effect = lambda: events.append("credential closed")
    credential_factory = Mock(return_value=credential)
    spark = MagicMock()
    spark.stop.side_effect = lambda: events.append("workload closed")
    batch_writer = spark.createDataFrame.return_value.write
    batch_writer.format.return_value = batch_writer
    batch_writer.mode.return_value = batch_writer
    batch_writer.saveAsTable.side_effect = tables.add

    def write_parquet(path: str) -> None:
        folders.add("/".join(path.split("/")[:2]))

    batch_writer.parquet.side_effect = write_parquet
    queries = []
    for run in ("first", "resumed", "files"):
        query = Mock(id="stable-query-id", runId=run)
        query.awaitTermination.return_value = True
        query.lastProgress = SimpleNamespace(numInputRows=1)
        queries.append(query)
    table_writer = spark.readStream.table.return_value.writeStream
    for method in ("format", "outputMode", "option", "trigger"):
        getattr(table_writer, method).return_value = table_writer
    table_runs = iter(queries[:2])

    def to_table(name: str) -> Any:
        tables.add(name)
        return next(table_runs)

    table_writer.toTable.side_effect = to_table
    stream_reader = spark.readStream.format.return_value
    stream_reader.schema.return_value = stream_reader
    file_writer = stream_reader.load.return_value.writeStream
    for method in ("format", "outputMode", "option", "trigger"):
        getattr(file_writer, method).return_value = file_writer
    file_writer.start.return_value = queries[2]
    spark.table.return_value.collect.side_effect = [ROWS, [*ROWS, (3, "new")]]
    spark.read.schema.return_value.json.return_value.collect.return_value = ROWS
    constructor = Mock(return_value=spark)
    load = Mock()
    monkeypatch.setattr("fabric.spark.livy.connect.FabricSparkSession", constructor)
    monkeypatch.setattr("fabric.spark.livy.connect.livy.LivyClient", backend_constructor)
    monkeypatch.setattr("fabric.spark.livy.connect.auth.create_credential", credential_factory)
    monkeypatch.setattr("dotenv.load_dotenv", load)
    monkeypatch.setenv("FABRIC_WORKSPACE_ID", WORKSPACE)
    monkeypatch.setenv("FABRIC_LAKEHOUSE_ID", LAKEHOUSE)
    monkeypatch.delenv("FABRIC_ENVIRONMENT_ID", raising=False)
    return SimpleNamespace(
        module=runpy.run_path(str(SOURCE)), spark=spark, constructor=constructor,
        backend=backend, backend_constructor=backend_constructor, credential=credential,
        credential_factory=credential_factory, load=load, tables=tables, folders=folders,
        remote=remote, fs=fs, commands=commands, events=events, queries=queries,
        table_writer=table_writer, file_writer=file_writer,
    )


def invoke(monkeypatch: pytest.MonkeyPatch, *arguments: str) -> None:
    monkeypatch.setattr("sys.argv", [str(SOURCE), *arguments])
    runpy.run_path(str(SOURCE), run_name="__main__")


def test_import_is_inert(application: Any) -> None:
    application.constructor.assert_not_called()
    application.credential_factory.assert_not_called()
    application.backend_constructor.assert_not_called()
    application.load.assert_not_called()


@pytest.mark.parametrize("arguments,code", [
    ([], 2), (["--help"], 0),
    (["--allow-writes", "--scenario", "continuous"], 2),
    (["--allow-writes", "--livy-client", "auto"], 2),
    (["--allow-writes", "--source", "existing_table"], 2),
])
def test_cli_does_not_start_work_without_valid_explicit_approval(
    application: Any, monkeypatch: pytest.MonkeyPatch, arguments: list[str], code: int,
) -> None:
    with pytest.raises(SystemExit) as caught:
        invoke(monkeypatch, *arguments)
    assert caught.value.code == code
    test_import_is_inert(application)


@pytest.mark.parametrize("scenario", ["all", "table", "files"])
@pytest.mark.parametrize("backend", ["sdk", "custom"])
def test_scenarios_verify_results_and_clean_only_generated_resources(
    application: Any, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
    capsys: pytest.CaptureFixture[str], scenario: str, backend: str,
) -> None:
    monkeypatch.chdir(tmp_path)
    invoke(monkeypatch, "--allow-writes", "--scenario", scenario, "--livy-client", backend)
    application.load.assert_called_once_with(SOURCE.parents[1] / ".env")
    config = application.backend_constructor.call_args.args[0]
    assert (config.workspace_id, config.lakehouse_id, config.livy_client) == (
        WORKSPACE, LAKEHOUSE, backend,
    )
    assert config.livy_session_reuse is False and config.high_concurrency is False
    application.constructor.assert_called_once_with(
        workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE, environment_id=None,
        authentication="azure-cli", livy_client=backend, livy_session_reuse=False,
        high_concurrency=False, allow_streaming=True,
    )
    assert application.events == [
        "preflight", "workload closed", "cleanup", "backend closed", "credential closed",
    ]
    assert not application.tables and not application.folders
    assert len(application.commands) == 2
    code = "\n".join(application.commands[1].statements)
    folder = re.search(r"Files/fabric_connect_stream_example_[0-9a-f]{32}", code)
    assert folder is not None
    for call in application.fs.rm.call_args_list:
        assert call.args == (folder.group(), True)
    if scenario in {"all", "table"}:
        source, sink = [call.args[0] for call in application.spark.readStream.table.call_args_list]
        assert source == sink
        assert re.fullmatch(r"fabric_connect_stream_example_[0-9a-f]{32}_source", source)
        assert application.table_writer.toTable.call_count == 2
        assert application.table_writer.toTable.call_args_list[0].args == (
            source.replace("_source", "_copy"),
        )
        assert application.table_writer.option.call_count == 2
        for call in application.table_writer.option.call_args_list:
            assert call.args == ("checkpointLocation", folder.group() + "/table_checkpoint")
        assert application.spark.table.return_value.collect.call_count == 2
    else:
        application.spark.readStream.table.assert_not_called()
    if scenario in {"all", "files"}:
        application.file_writer.start.assert_called_once_with(folder.group() + "/output_json")
        application.file_writer.option.assert_called_once_with(
            "checkpointLocation", folder.group() + "/files_checkpoint",
        )
        application.spark.readStream.format.return_value.schema.assert_called_once_with(
            application.module["SCHEMA"],
        )
        application.spark.read.schema.return_value.json.return_value.collect.assert_called_once()
    else:
        application.file_writer.start.assert_not_called()
    for query in application.queries[:2] if scenario == "table" else (
        application.queries[2:] if scenario == "files" else application.queries
    ):
        query.awaitTermination.assert_called_once_with(600)
        query.stop.assert_not_called()
    assert "examples passed" in capsys.readouterr().out


def test_defaults_and_optional_environment(
    application: Any, monkeypatch: pytest.MonkeyPatch,
) -> None:
    environment = "33333333-3333-4333-8333-333333333333"
    monkeypatch.setenv("FABRIC_ENVIRONMENT_ID", environment)
    invoke(monkeypatch, "--allow-writes")
    assert application.constructor.call_args.kwargs["livy_client"] == "sdk"
    assert application.constructor.call_args.kwargs["environment_id"] == environment
    assert application.backend_constructor.call_args.args[0].environment_id == environment


@pytest.mark.parametrize("kind", ["table", "folder"])
def test_existing_resources_are_never_modified(
    application: Any, monkeypatch: pytest.MonkeyPatch, kind: str,
) -> None:
    if kind == "table":
        application.remote.catalog.tableExists.side_effect = None
        application.remote.catalog.tableExists.return_value = True
    else:
        application.fs.exists.side_effect = None
        application.fs.exists.return_value = True
    with pytest.raises(RuntimeError, match="Refusing to modify"):
        invoke(monkeypatch, "--allow-writes")
    application.constructor.assert_not_called()
    assert len(application.commands) == 1
    application.remote.sql.assert_not_called()
    application.fs.rm.assert_not_called()
    application.backend.close.assert_called_once()
    application.credential.close.assert_called_once()


@pytest.mark.parametrize("failure_kind", ["start", "timeout", "rows", "identity"])
def test_failed_work_is_not_replayed_but_session_and_resources_are_cleaned(
    application: Any, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str], failure_kind: str,
) -> None:
    failure = RuntimeError("Start acknowledgement lost")
    if failure_kind == "start":
        application.table_writer.toTable.side_effect = failure
    elif failure_kind == "timeout":
        application.queries[0].awaitTermination.return_value = False
    elif failure_kind == "rows":
        application.spark.table.return_value.collect.side_effect = [[(999, "wrong")]]
    else:
        application.queries[1].id = "different-query-id"
    error = {"start": RuntimeError, "timeout": TimeoutError,
             "rows": AssertionError, "identity": AssertionError}[failure_kind]
    with pytest.raises(error) as caught:
        invoke(monkeypatch, "--allow-writes", "--scenario", "table")
    if failure_kind == "start":
        assert caught.value is failure
    if failure_kind == "timeout":
        application.queries[0].stop.assert_called_once()
    assert application.table_writer.toTable.call_count == (2 if failure_kind == "identity" else 1)
    assert not application.tables and not application.folders
    assert application.events[-4:] == [
        "workload closed", "cleanup", "backend closed", "credential closed",
    ]
    assert "examples passed" not in capsys.readouterr().out


def test_unconfirmed_session_close_preserves_checkpoints(
    application: Any, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    application.spark.stop.side_effect = RuntimeError("Session deletion unconfirmed")
    with pytest.raises(RuntimeError, match="Session deletion unconfirmed"):
        invoke(monkeypatch, "--allow-writes")
    assert len(application.commands) == 1
    assert application.tables and application.folders
    application.fs.rm.assert_not_called()
    application.backend.close.assert_called_once()
    assert "examples passed" not in capsys.readouterr().out


@pytest.mark.parametrize("work_failed", [False, True])
def test_unverified_cleanup_is_explicit_and_preserves_workload_error(
    application: Any, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str], work_failed: bool,
) -> None:
    failure = RuntimeError("Workload failed")
    if work_failed:
        application.file_writer.start.side_effect = failure
    application.fs.rm.side_effect = None
    with pytest.raises(RuntimeError, match="Generated folder cleanup was not confirmed") as caught:
        invoke(monkeypatch, "--allow-writes", "--scenario", "files")
    if work_failed:
        assert caught.value.__context__ is failure
    application.backend.close.assert_called_once()
    assert "examples passed" not in capsys.readouterr().out


def test_unverified_table_cleanup_is_explicit(
    application: Any, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    application.remote.sql.side_effect = None
    with pytest.raises(RuntimeError, match="Generated table cleanup was not confirmed"):
        invoke(monkeypatch, "--allow-writes", "--scenario", "table")
    assert application.tables
    application.backend.close.assert_called_once()
    assert "examples passed" not in capsys.readouterr().out


@pytest.mark.parametrize("resource", ["backend", "credential"])
def test_cleanup_session_or_credential_close_failure_cannot_report_success(
    application: Any, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str], resource: str,
) -> None:
    getattr(application, resource).close.side_effect = RuntimeError("Close unconfirmed")
    with pytest.raises(RuntimeError, match="Close unconfirmed"):
        invoke(monkeypatch, "--allow-writes")
    application.credential.close.assert_called_once()
    assert "examples passed" not in capsys.readouterr().out


@pytest.mark.parametrize("scenario", ["table", "files"])
def test_real_pinned_client_streaming_plans_compile_without_network(
    application: Any, monkeypatch: pytest.MonkeyPatch,
    offline_plan_client: Any, scenario: str,
) -> None:
    class Captured(Exception):
        pass

    commands = []
    session = SparkSession("sc://localhost:1")
    offline_plan_client(session)
    monkeypatch.setattr(session, "createDataFrame", MagicMock())

    def capture(command: Any, observations: Any = None) -> Any:
        commands.append(command)
        raise Captured

    monkeypatch.setattr(session.client, "execute_command", capture)
    try:
        with pytest.raises(Captured):
            if scenario == "table":
                application.module["table_example"](
                    session, "example_source", "example_copy", "Files/example",
                )
            else:
                application.module["files_example"](session, "Files/example")
        assert len(commands) == 1
        compiled = compile_stream_start(commands[0])
        code = "\n".join((*compiled.statements, compiled.start))
        assert "availableNow" in code
        assert f"Files/example/{'table' if scenario == 'table' else 'files'}_checkpoint" in code
    finally:
        session.client.close()
