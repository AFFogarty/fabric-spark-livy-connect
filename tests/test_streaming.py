"""Offline phase-1 Structured Streaming: compiler policy, Livy codegen and real-gRPC bridge.

Bridge cases use the installed pyspark-client against a simulated Livy backend whose
remote ``spark`` executes the generated source, as the Fabric driver would.
"""

import ast
import base64
import io
import json
import pickle
import sys
import time
import types
from collections.abc import Callable, Iterator
from contextlib import contextmanager, redirect_stdout
from dataclasses import replace
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4

import pytest
from pyspark import cloudpickle
from pyspark.errors import (
    AnalysisException,
    IllegalArgumentException,
    PySparkException,
    StreamingQueryException,
)
from pyspark.sql.connect.client.core import DefaultChannelBuilder
from pyspark.sql.connect.dataframe import DataFrame as ConnectDataFrame
from pyspark.sql.connect.proto import base_pb2 as pb
from pyspark.sql.connect.proto import base_pb2_grpc as rpc
from pyspark.sql.connect.proto import commands_pb2 as commands
from pyspark.sql.connect.proto import relations_pb2 as relations
from pyspark.sql.connect.session import SparkSession
from pyspark.sql.streaming.listener import StreamingQueryListener, StreamingQueryProgress
from pyspark.sql.types import LongType, StringType, StructField, StructType
from test_livy import Clock, Credential, Response
from test_livy_analytics import RuntimeConfig

from fabric.spark.livy.connect import livy
from fabric.spark.livy.connect.bridge import LocalBridge
from fabric.spark.livy.connect.config import FabricConfig
from fabric.spark.livy.connect.dataframe import compile_dataframe, contains_streaming_read
from fabric.spark.livy.connect.errors import (
    FabricLivyError,
    FabricRemoteError,
    FabricResultError,
    UnsupportedOperationError,
)
from fabric.spark.livy.connect.livy import LivyClient
from fabric.spark.livy.connect.query import compile_sql_write, validate_query, validate_read_query
from fabric.spark.livy.connect.streaming import (
    StreamCommand,
    command_body,
    compile_manager_command,
    compile_query_command,
    compile_stream_start,
    event_time_column,
    query_name,
    query_uuid,
    remote_path,
    source_options,
    validate_foreach_batch,
    watermark_delay,
)

WORKSPACE = "11111111-1111-4111-8111-111111111111"
LAKEHOUSE = "22222222-2222-4222-8222-222222222222"
CHECKPOINT = "Files/stream-test/checkpoint"
INJECTION = "x'); import os; os.system('id'); ('"
REMOTE_DETAIL = "remote-private-detail"


class _Captured(Exception):
    def __init__(self, command: commands.Command) -> None:
        super().__init__("captured")
        self.command = command


@pytest.fixture
def plans(
    monkeypatch: pytest.MonkeyPatch, offline_plan_client: Callable[[SparkSession], None],
) -> Iterator[SparkSession]:
    """Real pinned-client plans; commands are captured, never sent."""
    session = SparkSession("sc://localhost:1")
    offline_plan_client(session)

    def capture(command: commands.Command, observations: Any = None) -> Any:
        raise _Captured(command)

    def no_network(*args: Any, **kwargs: Any) -> Any:
        pytest.fail("Streaming compiler tests must not issue requests")

    monkeypatch.setattr(session.client, "execute_command", capture)
    for name in ("_analyze", "_execute", "_execute_and_fetch"):
        monkeypatch.setattr(session.client, name, no_network)
    try:
        yield session
    finally:
        session.client.close()


def captured(start: Callable[[], Any]) -> commands.Command:
    with pytest.raises(_Captured) as error:
        start()
    return error.value.command


def relation(frame: Any) -> relations.Relation:
    connect = cast(ConnectDataFrame, frame)
    return connect._plan.to_proto(connect._session.client).root


def table_start(spark: SparkSession, **options: str) -> commands.Command:
    writer = spark.readStream.table("dbo.source").writeStream.option(
        "checkpointLocation", CHECKPOINT,
    )
    for key, value in options.items():
        writer = writer.option(key, value)
    return captured(lambda: writer.trigger(availableNow=True).toTable("dbo.target"))


def source(command: commands.Command, **settings: Any) -> str:
    plan = compile_stream_start(command, **settings)
    return "\n".join((*plan.statements, plan.start))


def calls(code: str, method: str) -> list[ast.Call]:
    found = [
        node for node in ast.walk(ast.parse(code))
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
        and node.func.attr == method
    ]
    return sorted(found, key=lambda node: (node.lineno, node.col_offset))


def arguments(code: str, method: str) -> list[tuple[Any, ...]]:
    return [tuple(ast.literal_eval(item) for item in call.args) for call in calls(code, method)]


def keywords(code: str, method: str) -> list[Any]:
    found = []
    for call in calls(code, method):
        assert len(call.keywords) == 1 and call.keywords[0].arg is None
        found.append(ast.literal_eval(call.keywords[0].value))
    return found


def named_calls(code: str, name: str) -> list[tuple[Any, ...]]:
    return [
        tuple(ast.literal_eval(item) for item in node.args)
        for node in sorted(
            (node for node in ast.walk(ast.parse(code)) if isinstance(node, ast.Call)
             and isinstance(node.func, ast.Name) and node.func.id == name),
            key=lambda node: (node.lineno, node.col_offset),
        )
    ]


def registry_keys(code: str) -> list[tuple[Any, ...]]:
    return [
        tuple(ast.literal_eval(call.args[0])) for call in calls(code, "get")
        if call.args and isinstance(call.args[0], ast.Tuple)
    ]


def assert_inert(code: str) -> None:
    tree = ast.parse(code)
    imported = {
        alias.name for node in ast.walk(tree)
        if isinstance(node, (ast.Import, ast.ImportFrom)) for alias in node.names
    }
    assert "os" not in imported
    assert not calls(code, "system")


# Compiler policy -----------------------------------------------------------------


@pytest.mark.parametrize("build", [
    lambda spark: spark.readStream.table("dbo.source"),
    lambda spark: spark.readStream.format("delta").load("Files/source"),
    lambda spark: spark.table("dbo.batch").join(spark.readStream.table("dbo.source"), "id"),
])
def test_streaming_relations_are_rejected_unless_explicitly_allowed(
    plans: SparkSession, build: Callable[[SparkSession], Any],
) -> None:
    plan = relation(build(plans))
    with pytest.raises(UnsupportedOperationError, match="Streaming reads are unsupported"):
        compile_dataframe(plan)
    assert compile_dataframe(plan, allow_streaming_reads=True).statements


def test_watermark_requires_streaming_context(plans: SparkSession) -> None:
    for frame in (
        plans.readStream.table("dbo.source").withWatermark("ts", "10 minutes"),
        plans.table("dbo.batch").withWatermark("ts", "10 minutes"),
    ):
        with pytest.raises(UnsupportedOperationError, match="withWatermark is supported only"):
            compile_dataframe(relation(frame))


def test_table_stream_start_places_each_value_in_its_literal_argument(
    plans: SparkSession,
) -> None:
    command = captured(lambda: plans.readStream.option("maxFilesPerTrigger", "1").table(
        "dbo.source",
    ).withWatermark("event.ts", "10 minutes").writeStream.option(
        "checkpointLocation", CHECKPOINT,
    ).option("userMetadata", "run 1").outputMode("Complete").queryName("orders_q").trigger(
        availableNow=True,
    ).toTable("dbo.target"))
    plan = compile_stream_start(command)
    code = "\n".join((*plan.statements, plan.start))
    assert plan.query_name == "orders_q"
    assert arguments(code, "table") == [("dbo.source",)]
    assert keywords(code, "options") == [
        {"maxFilesPerTrigger": "1"},
        {"checkpointLocation": CHECKPOINT, "userMetadata": "run 1"},
    ]
    assert arguments(code, "withWatermark") == [("event.ts", "10 minutes")]
    assert arguments(code, "format") == [("delta",)]
    assert arguments(code, "outputMode") == [("complete",)]
    assert arguments(code, "queryName") == [("orders_q",)]
    assert arguments(code, "toTable") == [("dbo.target",)]
    assert named_calls(code, "_fabric_stream_table") == [
        ("dbo.source", True), ("dbo.target", False),
    ]
    assert calls(code, "trigger")[0].keywords[0].arg == "availableNow"


def test_injection_attempts_remain_exact_literals(plans: SparkSession) -> None:
    table = f"`dbo`.`{INJECTION}`"
    path = f"Files/{INJECTION}"
    checkpoint = f"Files/checkpoints/{INJECTION}"
    command = captured(lambda: plans.readStream.format("json").schema("id BIGINT").option(
        "dateFormat", INJECTION,
    ).load(path).writeStream.format("parquet").option("checkpointLocation", checkpoint).option(
        "compression", "a'\n); import os #",
    ).trigger(availableNow=True).start(f"Files/sink/{INJECTION}"))
    code = source(command)
    assert_inert(code)
    assert arguments(code, "load") == [(path,)]
    assert arguments(code, "start") == [(f"Files/sink/{INJECTION}",)]
    assert keywords(code, "options") == [
        {"dateFormat": INJECTION},
        {"checkpointLocation": checkpoint, "compression": "a'\n); import os #"},
    ]
    named = source(captured(lambda: plans.readStream.table(table).writeStream.option(
        "checkpointLocation", checkpoint,
    ).trigger(availableNow=True).toTable(table)))
    assert_inert(named)
    assert arguments(named, "table") == [(table,)]
    assert arguments(named, "toTable") == [(table,)]


@pytest.mark.parametrize("mutate,match", [
    (lambda c: c.write_stream_operation_start.options.update({"a'); import os": "x"}),
     "ASCII names"),
    (lambda c: c.write_stream_operation_start.options.update({"mergeSchema\n": "x"}),
     "ASCII names"),
    (lambda c: setattr(c.write_stream_operation_start, "query_name", f"q{INJECTION}"),
     "queryName"),
    (lambda c: setattr(c.write_stream_operation_start, "query_name", "q\nimport os"),
     "queryName"),
    (lambda c: setattr(c.write_stream_operation_start, "table_name", INJECTION),
     "table identifier"),
    (lambda c: c.write_stream_operation_start.options.update(
        {"checkpointLocation": "Files/cp\n'); import os"}), "control characters"),
    (lambda c: c.write_stream_operation_start.options.update({"userMetadata": "a\x00b"}),
     "without NUL"),
])
def test_injection_attempts_in_validated_positions_are_rejected(
    plans: SparkSession, mutate: Callable[[commands.Command], None], match: str,
) -> None:
    command = table_start(plans)
    mutate(command)
    with pytest.raises(UnsupportedOperationError, match=match):
        compile_stream_start(command)


@pytest.mark.parametrize("delay", [
    f"10 minutes{INJECTION}", "10 minutes\n", "10 minutes'", "010 minutes", "0 seconds",
    "10  minutes", "1000000 days", "10 weeks", "10 MINUTES", "-1 seconds", "1e3 seconds",
    "9" * 100_000 + " minutes",
], ids=lambda delay: delay[:80])
def test_watermark_delay_is_anchored_and_bounded(plans: SparkSession, delay: str) -> None:
    with pytest.raises(UnsupportedOperationError, match="withWatermark requires a delay"):
        watermark_delay(delay)
    command = captured(lambda: plans.readStream.table("dbo.source").withWatermark(
        "ts", delay,
    ).writeStream.option("checkpointLocation", CHECKPOINT).trigger(
        availableNow=True,
    ).toTable("dbo.target"))
    with pytest.raises(UnsupportedOperationError, match="withWatermark requires a delay"):
        compile_stream_start(command)


@pytest.mark.parametrize("delay", ["1 second", "999999 days", "10 minutes", "2 hours"])
def test_watermark_delay_boundaries_accept(delay: str) -> None:
    assert watermark_delay(delay) == delay


@pytest.mark.parametrize("check,value", [
    (watermark_delay, "1" * 100_000),
    (event_time_column, "a." * 100_000),
    (event_time_column, "a" * 129),
    (event_time_column, ".".join(["a"] * 9)),
    (event_time_column, f"ts{INJECTION}"),
    (query_name, "a" * 100_000),
    (query_name, "a" * 129),
    (query_name, "9abc"),
    (query_uuid, "0" * 100_000),
    (query_uuid, str(uuid4()).upper()),
    (query_uuid, "{" + str(uuid4()) + "}"),
    (lambda value: remote_path(value, "path"), "F" * 100_000),
    (lambda value: remote_path(value, "path"), "Z:\\local\\data"),
    (lambda value: remote_path(value, "path"), "file:///tmp/data"),
    (lambda value: remote_path(value, "path"), "~/data"),
    (lambda value: source_options({value: "1"}, "delta"), "a" * 100_000),
    (lambda value: source_options({"maxFilesPerTrigger": value}, "delta"), "1" * 100_000),
], ids=lambda value: value[:80] if isinstance(value, str) else None)
def test_long_and_near_miss_inputs_fail_fast(check: Callable[[str], Any], value: str) -> None:
    started = time.perf_counter()
    with pytest.raises(UnsupportedOperationError):
        check(value)
    assert time.perf_counter() - started < 0.5


def test_bounded_names_accept_their_maximum_lengths() -> None:
    assert query_name("a" * 128) == "a" * 128
    assert event_time_column(".".join(["a" * 128] * 8)) == ".".join(["a" * 128] * 8)
    identifier = str(uuid4())
    assert query_uuid(identifier) == identifier


@pytest.mark.parametrize("options,match", [
    ({"maxFilesPerTrigger": "1", "MAXFILESPERTRIGGER": "2"}, "Duplicate case-insensitive"),
    ({"path": "Files/x"}, "not a 'path' option"),
    ({"PATH": "Files/x"}, "not a 'path' option"),
    ({"readChangeFeed": "true"}, "Unsupported delta streaming source option"),
    ({"readChangeData": "true"}, "Unsupported delta streaming source option"),
    ({"cleanSource": "delete"}, "Unsupported delta streaming source option"),
    ({"versionAsOf": "1"}, "Unsupported delta streaming source option"),
])
def test_delta_source_options_are_allowlisted(
    plans: SparkSession, options: dict[str, str], match: str,
) -> None:
    command = captured(lambda: plans.readStream.options(**options).table(
        "dbo.source",
    ).writeStream.option("checkpointLocation", CHECKPOINT).trigger(
        availableNow=True,
    ).toTable("dbo.target"))
    with pytest.raises(UnsupportedOperationError, match=match):
        compile_stream_start(command)


@pytest.mark.parametrize("format,options,match", [
    ("csv", {"cleanSource": "archive"}, "Unsupported csv streaming source option"),
    ("csv", {"sourceArchiveDir": "Files/a"}, "Unsupported csv streaming source option"),
    ("json", {"header": "true"}, "Unsupported json streaming source option"),
    ("parquet", {"inferSchema": "true"}, "Unsupported parquet streaming source option"),
    ("text", {"Header": "true"}, "Unsupported text streaming source option"),
    ("csv", {"sep": ",", "SEP": ";"}, "Duplicate case-insensitive"),
])
def test_file_source_options_are_format_specific(
    plans: SparkSession, format: str, options: dict[str, str], match: str,
) -> None:
    frame = plans.readStream.format(format).options(**options)
    if format != "text":
        frame = frame.schema("id BIGINT")
    plan = relation(frame.load("Files/input"))
    with pytest.raises(UnsupportedOperationError, match=match):
        compile_dataframe(plan, allow_streaming_reads=True)


def test_file_sources_require_format_one_path_and_schema(plans: SparkSession) -> None:
    for frame, match in (
        (plans.readStream.load("Files/input"), "explicit delta, parquet"),
        (plans.readStream.format("orc").schema("id BIGINT").load("Files/input"), "explicit"),
        (plans.readStream.format("csv").load("Files/input"), "explicit schema"),
        (plans.readStream.format("delta").schema("id BIGINT").load("Files/input"),
         "do not accept a schema"),
        (plans.readStream.format("json").schema("id BIGINT").load("Z:\\data"), "Client-local"),
    ):
        with pytest.raises(UnsupportedOperationError, match=match):
            compile_dataframe(relation(frame), allow_streaming_reads=True)
    many = relation(plans.readStream.format("json").schema("id BIGINT").load("Files/a"))
    many.read.data_source.paths.append("Files/b")
    with pytest.raises(UnsupportedOperationError, match="exactly one remote path"):
        compile_dataframe(many, allow_streaming_reads=True)
    text = compile_dataframe(
        relation(plans.readStream.format("text").load("Files/text")), allow_streaming_reads=True,
    )
    assert arguments("\n".join(text.statements), "load") == [("Files/text",)]


@pytest.mark.parametrize("trigger", [
    {"processingTime": "10 seconds"}, {"continuous": "1 second"}, None,
])
def test_only_finite_triggers_are_supported(
    plans: SparkSession, trigger: dict[str, str] | None,
) -> None:
    writer = plans.readStream.table("dbo.source").writeStream.option(
        "checkpointLocation", CHECKPOINT,
    )
    if trigger is not None:
        writer = writer.trigger(**trigger)  # type: ignore[call-overload]
    command = captured(lambda: writer.toTable("dbo.target"))
    with pytest.raises(UnsupportedOperationError, match="Phase-1 streaming supports only finite"):
        compile_stream_start(command)


def test_once_trigger_is_finite(plans: SparkSession) -> None:
    command = captured(lambda: plans.readStream.table("dbo.source").writeStream.option(
        "checkpointLocation", CHECKPOINT,
    ).trigger(once=True).toTable("dbo.target"))
    assert calls(source(command), "trigger")[0].keywords[0].arg == "once"


@pytest.mark.parametrize("build,match", [
    (lambda s: s.readStream.table("dbo.source").writeStream.format("parquet").option(
        "checkpointLocation", CHECKPOINT).trigger(availableNow=True).toTable("dbo.t"),
     "only Delta tables"),
    (lambda s: s.readStream.table("dbo.source").writeStream.option(
        "checkpointLocation", CHECKPOINT).trigger(availableNow=True).start("Files/out"),
     "explicit delta, parquet, csv or json"),
    (lambda s: s.readStream.table("dbo.source").writeStream.format("text").option(
        "checkpointLocation", CHECKPOINT).trigger(availableNow=True).start("Files/out"),
     "explicit delta, parquet, csv or json"),
    (lambda s: s.readStream.table("dbo.source").writeStream.format("delta").option(
        "path", "Files/a").option("checkpointLocation", CHECKPOINT).trigger(
        availableNow=True).start("Files/b"), "Supply a streaming sink path once"),
    (lambda s: s.readStream.table("dbo.source").writeStream.option("path", "Files/a").option(
        "checkpointLocation", CHECKPOINT).trigger(availableNow=True).toTable("dbo.t"),
     "Supply a streaming sink path once"),
    (lambda s: s.readStream.table("dbo.source").writeStream.format("delta").option(
        "checkpointLocation", CHECKPOINT).trigger(availableNow=True).start(),
     "exactly one of toTable"),
    (lambda s: s.readStream.table("dbo.source").writeStream.format("delta").option(
        "checkpointLocation", CHECKPOINT).option("queryName", "q").trigger(
        availableNow=True).start("Files/out"), "Use queryName"),
    (lambda s: s.readStream.table("dbo.source").writeStream.option(
        "checkpointLocation", CHECKPOINT).option("overwriteSchema", "true").trigger(
        availableNow=True).toTable("dbo.t"), "Unsupported streaming sink option"),
    (lambda s: s.readStream.table("dbo.source").writeStream.option(
        "checkpointlocation", CHECKPOINT).option("CHECKPOINTLOCATION", "Files/other").trigger(
        availableNow=True).toTable("dbo.t"), "Duplicate case-insensitive"),
    (lambda s: s.readStream.table("dbo.source").writeStream.trigger(
        availableNow=True).toTable("dbo.t"), "explicit checkpointLocation"),
    (lambda s: s.readStream.table("dbo.source").writeStream.option(
        "checkpointLocation", "file:///tmp/cp").trigger(availableNow=True).toTable("dbo.t"),
     "Client-local"),
    (lambda s: s.readStream.table("dbo.source").writeStream.format("delta").option(
        "checkpointLocation", "Files/out/_checkpoint").trigger(availableNow=True).start(
        "Files/out"), "separate locations"),
    (lambda s: s.readStream.table("dbo.source").writeStream.format("delta").option(
        "checkpointLocation", "Files/OUT/").trigger(availableNow=True).start("Files/out"),
     "separate locations"),
    (lambda s: s.readStream.table("dbo.source").writeStream.format("delta").option(
        "checkpointLocation", "Files/cp").trigger(availableNow=True).start("Files/cp/data"),
     "separate locations"),
    (lambda s: s.readStream.format("text").load("Files/in").writeStream.format("json").option(
        "checkpointLocation", "Files/in/cp").trigger(availableNow=True).start("Files/out"),
     "checkpointLocation and streaming source path"),
    (lambda s: s.readStream.format("text").load("Files/in").writeStream.format("json").option(
        "checkpointLocation", CHECKPOINT).trigger(availableNow=True).start("Files/in/out"),
     "sink path and source path"),
    (lambda s: s.readStream.table("dbo.source").writeStream.outputMode("update").option(
        "checkpointLocation", CHECKPOINT).trigger(availableNow=True).toTable("dbo.t"),
     "Unsupported output mode"),
    (lambda s: s.readStream.table("dbo.source").writeStream.format("parquet").outputMode(
        "complete").option("checkpointLocation", CHECKPOINT).trigger(
        availableNow=True).start("Files/out"), "Unsupported output mode"),
    (lambda s: s.readStream.table("dbo.source").writeStream.format("parquet").clusterBy(
        "id").option("checkpointLocation", CHECKPOINT).trigger(availableNow=True).start(
        "Files/out"), "only for Delta sinks"),
    (lambda s: s.readStream.table("dbo.source").writeStream.partitionBy("a").clusterBy(
        "b").option("checkpointLocation", CHECKPOINT).trigger(availableNow=True).toTable(
        "dbo.t"), "cannot be combined"),
    (lambda s: s.readStream.table("dbo.source").writeStream.partitionBy("a", "a").option(
        "checkpointLocation", CHECKPOINT).trigger(availableNow=True).toTable("dbo.t"),
     "Duplicate writer layout"),
    (lambda s: s.range(3).writeStream.option("checkpointLocation", CHECKPOINT).trigger(
        availableNow=True).toTable("dbo.t"), "requires a streaming DataFrame"),
    (lambda s: s.readStream.table("dbo.source").writeStream.option(
        "checkpointLocation", CHECKPOINT).trigger(availableNow=True).foreach(
        lambda row: None).start(), "foreach is not implemented"),
])
def test_sink_policy_rejections(
    plans: SparkSession, build: Callable[[SparkSession], Any], match: str,
) -> None:
    command = captured(lambda: build(plans))
    with pytest.raises(UnsupportedOperationError, match=match):
        compile_stream_start(command)


def test_path_option_is_normalized_into_the_single_sink_path(plans: SparkSession) -> None:
    command = captured(lambda: plans.readStream.table("dbo.source").writeStream.format(
        "CSV",
    ).option("Path", "Files/out").option("checkpointLocation", CHECKPOINT).option(
        "header", "true",
    ).partitionBy("day").trigger(availableNow=True).start())
    code = source(command)
    assert arguments(code, "start") == [("Files/out",)]
    assert arguments(code, "format") == [("csv",)]
    assert keywords(code, "options") == [{"checkpointLocation": CHECKPOINT, "header": "true"}]
    assert calls(code, "partitionBy")[0].args[0].value.elts[0].value == "day"  # type: ignore


def test_unknown_fields_and_scala_functions_fail_closed(plans: SparkSession) -> None:
    command = table_start(plans)
    command.write_stream_operation_start.MergeFromString(b"\xf8\x07\x01")
    with pytest.raises(UnsupportedOperationError, match="Unknown fields"):
        compile_stream_start(command)
    scala = table_start(plans)
    start = scala.write_stream_operation_start
    start.ClearField("table_name")
    start.foreach_batch.scala_function.payload = b"x"
    with pytest.raises(UnsupportedOperationError, match="allow_python_udfs"):
        compile_stream_start(scala)
    with pytest.raises(UnsupportedOperationError, match="scala_function"):
        compile_stream_start(scala, allow_python_udfs=True)


def _batch(frame: Any, batch_id: int) -> None:
    frame.remote.calls.append(("batch", batch_id))


def foreach_command(spark: SparkSession, **writer: str) -> commands.Command:
    stream = spark.readStream.table("dbo.source").writeStream.option(
        "checkpointLocation", CHECKPOINT,
    )
    if "output_mode" in writer:
        stream = stream.outputMode(writer["output_mode"])
    return captured(lambda: stream.trigger(availableNow=True).foreachBatch(_batch).start())


def test_foreach_batch_requires_python_opt_in_and_is_never_unpickled_locally(
    plans: SparkSession, monkeypatch: pytest.MonkeyPatch,
) -> None:
    command = foreach_command(plans, output_mode="update")
    with pytest.raises(UnsupportedOperationError, match="allow_streaming=True and allow_python"):
        compile_stream_start(command)

    def forbidden(*args: Any, **kwargs: Any) -> Any:
        pytest.fail("foreachBatch payloads must never be unpickled on the client")

    monkeypatch.setattr(pickle, "loads", forbidden)
    monkeypatch.setattr(cloudpickle, "loads", forbidden)
    plan = compile_stream_start(command, allow_python_udfs=True)
    code = "\n".join((*plan.statements, plan.start))
    payload = command.write_stream_operation_start.foreach_batch.python_function
    assert named_calls(code, "_fabric_foreach_batch") == [(
        base64.b64encode(payload.command).decode("ascii"), payload.python_ver,
        cloudpickle.__version__,
    )]
    assert arguments(code, "outputMode") == [("update",)]
    assert arguments(code, "start") == [()]
    assert not calls(code, "format")
    assert plan.runtime_compatibility == (
        f"Python {payload.python_ver}; Fabric Runtime 2.0 / PySpark 4.1.x; "
        f"cloudpickle {cloudpickle.__version__}",
    )


@pytest.mark.parametrize("mutate,match", [
    (lambda f: setattr(f.python_function, "python_ver", "2.7"), "Python 3 major.minor"),
    (lambda f: setattr(f.python_function, "python_ver", "3.13'); import os"),
     "Python 3 major.minor"),
    (lambda f: setattr(f.python_function, "python_ver", "3." + "1" * 100), "Python 3"),
    (lambda f: setattr(f.python_function, "command", b""), "1..max_python_udf_bytes"),
    (lambda f: setattr(f.python_function, "command", b"x" * 65), "1..max_python_udf_bytes"),
    (lambda f: setattr(f.python_function, "eval_type", 100), "Unsupported PythonUDF options"),
    (lambda f: f.python_function.additional_includes.append("x"),
     "Unsupported PythonUDF options"),
])
def test_foreach_batch_decoder_checks_the_pinned_format(
    plans: SparkSession, mutate: Callable[[commands.StreamingForeachFunction], None],
    match: str,
) -> None:
    command = foreach_command(plans)
    function = command.write_stream_operation_start.foreach_batch
    assert validate_foreach_batch(
        function, allow_python_udfs=True, max_python_udf_bytes=262_144,
    ).payload_bytes == len(function.python_function.command)
    mutate(function)
    with pytest.raises(UnsupportedOperationError, match=match):
        validate_foreach_batch(function, allow_python_udfs=True, max_python_udf_bytes=64)


@pytest.mark.parametrize("build,match", [
    (lambda s: s.readStream.table("dbo.source").writeStream.format("delta").option(
        "checkpointLocation", CHECKPOINT).trigger(availableNow=True).foreachBatch(
        _batch).start(), "does not accept a sink format"),
    (lambda s: s.readStream.table("dbo.source").writeStream.partitionBy("a").option(
        "checkpointLocation", CHECKPOINT).trigger(availableNow=True).foreachBatch(
        _batch).start(), "does not accept partitionBy"),
    (lambda s: s.readStream.table("dbo.source").writeStream.option(
        "checkpointLocation", CHECKPOINT).option("mergeSchema", "true").trigger(
        availableNow=True).foreachBatch(_batch).start(), "Unsupported streaming sink option"),
])
def test_foreach_batch_is_exclusive_with_native_sink_settings(
    plans: SparkSession, build: Callable[[SparkSession], Any], match: str,
) -> None:
    with pytest.raises(UnsupportedOperationError, match=match):
        compile_stream_start(captured(lambda: build(plans)), allow_python_udfs=True)


def _query_command(kind: str, query: tuple[str, str] | None = None) -> commands.Command:
    command = commands.Command()
    value = command.streaming_query_command
    identifier, run = query or (str(uuid4()), str(uuid4()))
    value.query_id.id, value.query_id.run_id = identifier, run
    if kind == "explain":
        value.explain.extended = True
    elif kind == "await_termination":
        value.await_termination.SetInParent()
    else:
        setattr(value, kind, True)
    return command


def test_control_commands_validate_ids_timeouts_and_deferred_operations() -> None:
    query = (str(uuid4()), str(uuid4()))
    assert compile_query_command(_query_command("status", query).streaming_query_command) == (
        StreamCommand("status", query)
    )
    awaited = _query_command("await_termination", query).streaming_query_command
    assert compile_query_command(awaited).timeout_ms is None
    awaited.await_termination.timeout_ms = 0
    with pytest.raises(UnsupportedOperationError, match="must be positive"):
        compile_query_command(awaited)
    awaited.await_termination.timeout_ms = -5
    with pytest.raises(UnsupportedOperationError, match="must be positive"):
        compile_query_command(awaited)
    deferred = _query_command("process_all_available").streaming_query_command
    with pytest.raises(UnsupportedOperationError, match="processAllAvailable is not implemented"):
        compile_query_command(deferred)
    for identifier in (query[0].upper(), INJECTION, "", "0" * 100_000):
        bad = _query_command("status", (identifier, query[1])).streaming_query_command
        with pytest.raises(UnsupportedOperationError, match="canonical"):
            compile_query_command(bad)
    flagged = _query_command("stop", query).streaming_query_command
    flagged.stop = False
    with pytest.raises(UnsupportedOperationError, match="set to true"):
        compile_query_command(flagged)
    manager = commands.StreamingQueryManagerCommand()
    manager.get_query = query[0].upper()
    assert compile_manager_command(manager).query_id == query[0]
    manager.get_query = INJECTION
    with pytest.raises(UnsupportedOperationError, match="UUID"):
        compile_manager_command(manager)
    listener = commands.StreamingQueryManagerCommand()
    listener.list_listeners = True
    with pytest.raises(UnsupportedOperationError, match="listeners are not implemented"):
        compile_manager_command(listener)


def test_control_code_embeds_ids_only_as_the_registry_key_literal(
    stream: SimpleNamespace,
) -> None:
    query = (str(uuid4()), str(uuid4()))
    for operation in ("status", "last_progress", "recent_progress", "explain", "exception",
                      "stop", "await_termination"):
        command = StreamCommand(
            operation, query, timeout_ms=7 if operation == "await_termination" else None,
        )
        code = stream.client._stream_code(command_body(command, 1_000_000), "0" * 32)
        assert registry_keys(code) == [query]
        assert sum(code.count(item) for item in query) == 2
    code = stream.client._stream_code(
        command_body(StreamCommand("get_query", query_id=query[0]), 1_000_000), "0" * 32,
    )
    compared = [
        node.comparators[0].value for node in ast.walk(ast.parse(code))
        if isinstance(node, ast.Compare) and isinstance(node.comparators[0], ast.Constant)
        and isinstance(node.comparators[0].value, str)
    ]
    assert compared == [query[0]]


def test_configuration_flag_is_strict_and_dedicated_only() -> None:
    assert FabricConfig(WORKSPACE, LAKEHOUSE).allow_streaming is False
    with pytest.raises(ValueError, match="allow_streaming must be boolean"):
        FabricConfig(WORKSPACE, LAKEHOUSE, allow_streaming=1)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="dedicated session"):
        FabricConfig(WORKSPACE, LAKEHOUSE, high_concurrency=True, allow_streaming=True)


# Simulated Fabric driver --------------------------------------------------------


class Option:
    def __init__(self, value: Any) -> None:
        self.value = value

    def isDefined(self) -> bool:
        return self.value is not None

    def get(self) -> Any:
        return self.value


class JvmError:
    def __init__(self, condition: str | None, cause: "JvmError | None" = None) -> None:
        self.condition = condition
        self.cause = cause

    def getCondition(self) -> str:
        if self.condition is None:
            raise RuntimeError("not a SparkThrowable")
        return self.condition

    def getCause(self) -> "JvmError | None":
        return self.cause


class RemoteFailure(StreamingQueryException):
    def __init__(self, origin: JvmError) -> None:
        super().__init__(message=f"{REMOTE_DETAIL} at /private/path")
        self._origin = origin


class Progress:
    def __init__(self, text: str) -> None:
        self.text = text

    def json(self) -> str:
        return self.text


def progress(query: "FakeQuery", batch: int, padding: int = 0) -> str:
    return json.dumps({
        "id": query.id, "runId": query.runId, "name": query.name,
        "timestamp": "2026-01-01T00:00:00.000Z", "batchId": batch, "batchDuration": 5,
        "durationMs": {"triggerExecution": 5}, "eventTime": {}, "stateOperators": [],
        "sources": [{
            "description": "DeltaSource[" + "s" * padding + "]", "startOffset": None,
            "endOffset": {"reservoirVersion": batch}, "latestOffset": None,
            "numInputRows": batch, "inputRowsPerSecond": 0.0, "processedRowsPerSecond": 1.0,
        }],
        "sink": {"description": "DeltaSink[\"quoted\"]", "numOutputRows": -1},
        "numInputRows": batch, "inputRowsPerSecond": 0.0, "processedRowsPerSecond": 1.0,
    })


class FakeJsq:
    def __init__(self, query: "FakeQuery") -> None:
        self.query = query

    def lastProgress(self) -> Progress | None:
        return Progress(self.query.progress[-1]) if self.query.progress else None

    def recentProgress(self) -> list[Progress]:
        return [Progress(item) for item in self.query.progress]

    def explainInternal(self, extended: bool) -> str:
        return f"== Physical Plan ==\nextended={extended}"

    def exception(self) -> Option:
        return Option(self.query.failure)

    def awaitTermination(self, milliseconds: int) -> bool:
        self.query.remote.calls.append(("await", self.query.id, milliseconds))
        if self.query.failure is not None:
            raise RemoteFailure(self.query.failure)
        self.query.waits += 1
        if self.query.waits >= self.query.terminate_after:
            self.query.isActive = False
        else:
            self.query.remote.clock.now += milliseconds / 1000
        return not self.query.isActive


class FakeQuery:
    def __init__(self, remote: "StreamingRemote", writer: "FakeWriter") -> None:
        self.remote = remote
        self.writer = writer
        self.id, self.runId = str(uuid4()), str(uuid4())
        self.name = writer.settings.get("queryName")
        self.isActive = True
        self.failure: JvmError | None = None
        self.progress: list[str] = []
        self.terminate_after = 1
        self.waits = 0
        self._jsq = FakeJsq(self)

    @property
    def status(self) -> dict[str, Any]:
        active = self.isActive
        return {
            "message": "Processing new data" if active else "Stopped",
            "isDataAvailable": active, "isTriggerActive": active,
        }

    def stop(self) -> None:
        self.remote.calls.append(("stop", self.id))
        self.isActive = False


class FakeFrame:
    isStreaming = True
    schema = StructType([StructField("id", LongType()), StructField("ts", StringType())])

    def __init__(self, remote: "StreamingRemote", origin: tuple[Any, ...]) -> None:
        self.remote = remote
        self.origin = origin

    def withWatermark(self, column: str, delay: str) -> "FakeFrame":
        return FakeFrame(self.remote, ("watermark", self.origin, column, delay))

    @property
    def writeStream(self) -> "FakeWriter":
        return FakeWriter(self.remote, self)


class FakeReader:
    def __init__(self, remote: "StreamingRemote") -> None:
        self.remote = remote
        self.settings: dict[str, Any] = {}

    def options(self, **options: str) -> "FakeReader":
        self.settings["options"] = options
        return self

    def format(self, value: str) -> "FakeReader":
        self.settings["format"] = value
        return self

    def schema(self, value: str) -> "FakeReader":
        self.settings["schema"] = value
        return self

    def load(self, path: str) -> FakeFrame:
        return FakeFrame(self.remote, ("load", path, self.settings))

    def table(self, name: str) -> FakeFrame:
        self.remote.calls.append(("readStream.table", name))
        return FakeFrame(self.remote, ("table", name, self.settings))


class FakeWriter:
    def __init__(self, remote: "StreamingRemote", frame: FakeFrame) -> None:
        self.remote = remote
        self.frame = frame
        self.settings: dict[str, Any] = {}

    def _set(self, key: str, value: Any) -> "FakeWriter":
        self.settings[key] = value
        return self

    def format(self, value: str) -> "FakeWriter":
        return self._set("format", value)

    def outputMode(self, value: str) -> "FakeWriter":
        return self._set("outputMode", value)

    def options(self, **options: str) -> "FakeWriter":
        return self._set("options", options)

    def partitionBy(self, *columns: str) -> "FakeWriter":
        return self._set("partitionBy", columns)

    def clusterBy(self, *columns: str) -> "FakeWriter":
        return self._set("clusterBy", columns)

    def queryName(self, value: str) -> "FakeWriter":
        return self._set("queryName", value)

    def trigger(self, **trigger: bool) -> "FakeWriter":
        return self._set("trigger", trigger)

    def foreachBatch(self, function: Callable[[Any, int], Any]) -> "FakeWriter":
        return self._set("foreachBatch", function)

    def toTable(self, name: str) -> FakeQuery:
        return self.remote.started(self, ("table", name))

    def start(self, path: str | None = None) -> FakeQuery:
        return self.remote.started(self, ("path", path))


class FakeStreams:
    def __init__(self, remote: "StreamingRemote") -> None:
        self.remote = remote
        self._jsqm = SimpleNamespace(awaitAnyTermination=self.await_any)

    @property
    def active(self) -> list[FakeQuery]:
        return [query for query in self.remote.queries if query.isActive]

    def resetTerminated(self) -> None:
        self.remote.calls.append(("resetTerminated",))

    def await_any(self, milliseconds: int) -> bool:
        self.remote.calls.append(("awaitAny", milliseconds))
        return not all(query.isActive for query in self.remote.queries)


class StreamingRemote:
    """A persistent remote interpreter; ``globals()`` survives between statements."""

    def __init__(self) -> None:
        self.namespace: dict[str, Any] = {"spark": self}
        self.clock = Clock()
        self.calls: list[tuple[Any, ...]] = []
        self.codes: list[str] = []
        self.queries: list[FakeQuery] = []
        self.providers = {"dbo.source": "delta", "dbo.target": "delta", "dbo.parquet": "parquet"}
        self.noise = ""
        self.start_error: Exception | None = None
        self.conf = RuntimeConfig()
        self.catalog = SimpleNamespace(
            tableExists=lambda name: name in self.providers,
            setCurrentDatabase=lambda name: self.calls.append(("database", name)),
        )
        self.streams = FakeStreams(self)

    @property
    def readStream(self) -> FakeReader:
        return FakeReader(self)

    def started(self, writer: FakeWriter, target: tuple[str, str | None]) -> FakeQuery:
        if self.start_error is not None:
            raise self.start_error
        query = FakeQuery(self, writer)
        self.calls.append(("start", target, dict(writer.settings)))
        if "foreachBatch" in writer.settings:
            writer.settings["foreachBatch"](writer.frame, 7)
        self.queries.append(query)
        return query

    def execute(self, transport: "RoutingTransport") -> Response:
        self.codes.append(transport.last_code)
        output = io.StringIO()
        try:
            with redirect_stdout(output):
                if self.noise:
                    print(self.noise)
                exec(compile(transport.last_code, "<streaming-remote>", "exec"), self.namespace)
                if self.noise:
                    print(self.noise)
        except Exception as error:
            return Response({
                "state": "available",
                "output": {"status": "error", "ename": type(error).__name__,
                           "evalue": str(error)},
            })
        assert "_fabric_operation" not in self.namespace
        return Response({
            "state": "available",
            "output": {"status": "ok", "data": {"text/plain": output.getvalue()}},
        })


class RoutingTransport:
    def __init__(self, remote: StreamingRemote) -> None:
        self.remote = remote
        self.calls: list[tuple[str, str, dict[str, Any]]] = []
        self.overrides: list[Callable[[RoutingTransport], Response]] = []
        self.closed = False
        self.trust_env = True
        self.last_code = ""
        self.statement = 0
        self.delete_status = 200

    def request(self, method: str, url: str, **kwargs: Any) -> Response:
        self.calls.append((method, url, kwargs))
        path = url.split("/livyapi/versions/2023-12-01", 1)[1]
        if method == "POST" and path == "/sessions":
            return Response({"id": "owned-session"}, 202)
        if method == "GET" and path == "/sessions/owned-session":
            return Response({"state": "idle"})
        if method == "POST" and path == "/sessions/owned-session/statements":
            self.last_code = kwargs["json"]["code"]
            self.statement += 1
            return Response({"id": self.statement})
        if method == "GET" and path.startswith("/sessions/owned-session/statements/"):
            if self.overrides:
                return self.overrides.pop(0)(self)
            return self.remote.execute(self)
        if method == "DELETE" and path == "/sessions/owned-session":
            return Response({}, self.delete_status)
        raise AssertionError(f"Unexpected request: {method} {path}")

    def close(self) -> None:
        self.closed = True

    def statements(self) -> list[str]:
        return [
            kwargs["json"]["code"] for method, url, kwargs in self.calls
            if method == "POST" and url.endswith("/statements")
        ]


@pytest.fixture
def stream(monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    remote = StreamingRemote()
    tables = types.ModuleType("delta.tables")

    class DeltaTable:
        @staticmethod
        def forName(spark: StreamingRemote, name: str) -> None:
            if spark.providers.get(name) != "delta":
                raise RuntimeError(f"{name} is not a Delta table")

    tables.DeltaTable = DeltaTable  # type: ignore[attr-defined]
    package = types.ModuleType("delta")
    package.tables = tables  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "delta", package)
    monkeypatch.setitem(sys.modules, "delta.tables", tables)
    transport = RoutingTransport(remote)
    clock = remote.clock
    monkeypatch.setattr(livy.requests, "Session", lambda: transport)
    monkeypatch.setattr(livy.time, "monotonic", clock.monotonic)
    monkeypatch.setattr(livy.time, "sleep", clock.sleep)
    config = FabricConfig(
        WORKSPACE, LAKEHOUSE, livy_client="custom", allow_streaming=True,
        session_timeout=10, execution_timeout=10, request_timeout=3, poll_interval=1,
    )
    client = LivyClient(config, Credential())
    monkeypatch.setattr(
        client._closing, "wait",
        lambda timeout: clock.sleep(timeout) or client._closing.is_set(),
    )
    return SimpleNamespace(remote=remote, transport=transport, config=config, client=client)


@contextmanager
def connected(stream: SimpleNamespace, **options: Any) -> Iterator[SparkSession]:
    if options:
        stream.config = replace(stream.config, **options)
        stream.client._config = stream.config
    bridge = LocalBridge(stream.client, stream.config)
    spark = SparkSession(bridge.connection)
    try:
        yield spark
    finally:
        spark.stop()
        bridge.close()


def start(spark: SparkSession, name: str | None = None, table: str = "dbo.source") -> Any:
    writer = spark.readStream.table(table).writeStream.option("checkpointLocation", CHECKPOINT)
    if name is not None:
        writer = writer.queryName(name)
    return writer.trigger(availableNow=True).toTable("dbo.target")


# Real pyspark-client over the local gRPC bridge ---------------------------------


def test_table_stream_round_trip_covers_every_query_result_shape(
    stream: SimpleNamespace, capsys: pytest.CaptureFixture[str],
) -> None:
    with connected(stream) as spark:
        query = start(spark, "orders_q")
        remote = stream.remote.queries[0]
        assert (query.id, query.runId, query.name) == (remote.id, remote.runId, "orders_q")
        assert str(UUID(query.id)) == query.id
        assert stream.remote.calls[:2] == [
            ("readStream.table", "dbo.source"),
            ("start", ("table", "dbo.target"), {
                "format": "delta", "outputMode": "append",
                "options": {"checkpointLocation": CHECKPOINT}, "queryName": "orders_q",
                "trigger": {"availableNow": True},
            }),
        ]
        assert query.isActive is True
        assert query.status == {
            "message": "Processing new data", "isDataAvailable": True, "isTriggerActive": True,
        }
        assert query.lastProgress is None
        assert query.recentProgress == []
        remote.progress = [progress(remote, 0), progress(remote, 1)]
        last = query.lastProgress
        assert isinstance(last, StreamingQueryProgress) and last.batchId == 1
        assert [item.batchId for item in query.recentProgress] == [0, 1]
        assert last.sink.description == 'DeltaSink["quoted"]'
        query.explain(True)
        assert "extended=True" in capsys.readouterr().out
        assert query.exception() is None
        assert query.awaitTermination(5) is True
        assert query.isActive is False
        assert query.stop() is None
        assert ("stop", remote.id) in stream.remote.calls
        assert spark.streams.active == []
    for code in stream.transport.statements()[1:]:
        if "_streams.get(" in code:
            assert registry_keys(code) == [(remote.id, remote.runId)]
    assert stream.transport.calls[-1][0] == "DELETE"


def test_analysis_of_streaming_relations_is_allowed_only_for_schema_queries(
    stream: SimpleNamespace,
) -> None:
    with connected(stream) as spark:
        frame = spark.readStream.table("dbo.source")
        assert frame.isStreaming is True
        assert frame.columns == ["id", "ts"]
        before = len(stream.transport.statements())
        for action in (
            frame.collect, frame.count, frame.show, frame.toPandas, frame.cache,
            frame.localCheckpoint, frame.inputFiles, frame.isLocal,
            lambda: frame.createOrReplaceTempView("streaming_view"),
            lambda: frame.write.saveAsTable("dbo.batch_target"),
            lambda: frame.writeTo("dbo.batch_target").append(),
            lambda: frame.union(spark.table("dbo.batch")).collect(),
        ):
            with pytest.raises(PySparkException, match="Streaming reads are unsupported"):
                action()
        assert not any("readStream" in code for code in stream.transport.statements()[before:])
        assert stream.client._failed is False and stream.client._uncertain is False


def test_await_uses_bounded_slices_under_one_budget(stream: SimpleNamespace) -> None:
    with connected(stream) as spark:
        query = start(spark)
        remote = stream.remote.queries[0]
        remote.terminate_after = 3
        assert query.awaitTermination() is None
        waits = [call for call in stream.remote.calls if call[0] == "await"]
        assert len(waits) == 3 and all(0 < call[2] <= 5000 for call in waits)
        second = start(spark)
        stream.remote.queries[1].terminate_after = 10_000
        assert second.awaitTermination(0.05) is False
        tail = [call for call in stream.remote.calls if call[0] == "await"][3:]
        assert tail and all(0 < call[2] <= 50 for call in tail)


def test_failed_query_raises_streaming_exception_every_time_without_poisoning(
    stream: SimpleNamespace,
) -> None:
    with connected(stream) as spark:
        query = start(spark)
        stream.remote.queries[0].failure = JvmError(
            "STREAM_FAILED", JvmError(None, JvmError("DELTA_METADATA_MISMATCH")),
        )
        for _ in range(2):
            with pytest.raises(StreamingQueryException) as error:
                query.awaitTermination()
            assert type(error.value).__module__ == "pyspark.errors.exceptions.connect"
            assert error.value.getCondition() == "STREAM_FAILED"
            assert "[DELTA_METADATA_MISMATCH]" in str(error.value)
            assert REMOTE_DETAIL not in str(error.value) and "/private" not in str(error.value)
        with pytest.raises(StreamingQueryException):
            query.awaitTermination(3)
        failure = query.exception()
        assert isinstance(failure, StreamingQueryException)
        assert "(STREAM_FAILED)" in str(failure) and "DELTA_METADATA_MISMATCH" in str(failure)
        assert REMOTE_DETAIL not in str(failure)
        assert query.status["message"] == "Processing new data"
        assert stream.client._failed is False and stream.client._uncertain is False


def test_only_spark_condition_names_survive_failure_sanitization(
    stream: SimpleNamespace,
) -> None:
    with connected(stream) as spark:
        query = start(spark)
        stream.remote.queries[0].failure = JvmError(
            "lower case", JvmError(f"{REMOTE_DETAIL} 'quoted'"),
        )
        with pytest.raises(StreamingQueryException) as error:
            query.awaitTermination(1)
        failure = query.exception()
        assert error.value.getCondition() is None
        for text in (str(error.value), str(failure)):
            assert "The remote streaming query failed. See the Fabric" in text
            assert REMOTE_DETAIL not in text and "lower case" not in text


def test_manager_commands_return_owned_active_runs(stream: SimpleNamespace) -> None:
    with connected(stream) as spark:
        assert spark.streams.active == []
        assert spark.streams.get(str(uuid4())) is None
        assert stream.transport.statements() == []
        named, unnamed = start(spark, "named_q"), start(spark)
        # The pinned client maps an absent optional name to "" for active queries.
        active = sorted(
            ((item.id, item.runId, item.name or None) for item in spark.streams.active),
            key=lambda item: item[2] or "",
        )
        assert active == [(unnamed.id, unnamed.runId, None), (named.id, named.runId, "named_q")]
        hit = spark.streams.get(named.id.upper())
        assert hit is not None and (hit.id, hit.runId, hit.name) == (
            named.id, named.runId, "named_q",
        )
        before = len(stream.transport.statements())
        assert spark.streams.get(str(uuid4())) is None
        assert len(stream.transport.statements()) == before
        with pytest.raises(PySparkException, match="UUID"):
            spark.streams.get("not-a-uuid")
        named.stop()
        assert spark.streams.get(named.id) is None
        assert spark.streams.awaitAnyTermination(1) is True
        spark.streams.resetTerminated()
        assert ("resetTerminated",) in stream.remote.calls
        assert ("awaitAny", 1000) in stream.remote.calls


def test_deferred_controls_fail_explicitly(stream: SimpleNamespace) -> None:
    class Listener(StreamingQueryListener):
        def onQueryStarted(self, event: Any) -> None: ...

        def onQueryProgress(self, event: Any) -> None: ...

        def onQueryIdle(self, event: Any) -> None: ...

        def onQueryTerminated(self, event: Any) -> None: ...

    with connected(stream) as spark:
        with pytest.raises(PySparkException, match="awaitAnyTermination requires"):
            spark.streams.awaitAnyTermination(1)
        query = start(spark)
        with pytest.raises(PySparkException, match="processAllAvailable is not implemented"):
            query.processAllAvailable()
        with pytest.warns(UserWarning, match="listeners are not implemented"):
            spark.streams.addListener(Listener())
        assert query.isActive is True


def test_start_rejections_are_typed_and_leave_the_client_usable(
    stream: SimpleNamespace,
) -> None:
    with connected(stream) as spark:
        first = start(spark, "unique_q")
        with pytest.raises(PySparkException, match="already active"):
            start(spark, "unique_q")
        assert stream.remote.queries[0].isActive is True
        assert ("stop", first.id) not in stream.remote.calls
        with pytest.raises(PySparkException, match="must be Delta tables"):
            start(spark, table="dbo.parquet")
        with pytest.raises(PySparkException, match="does not exist"):
            start(spark, table="dbo.missing")
        assert len(stream.remote.queries) == 1
        assert first.status["isTriggerActive"] is True
        assert stream.client._failed is False and stream.client._uncertain is False
        assert stream.client._state_touched is True


def test_start_is_answered_once_per_operation_id_and_ids_must_be_owned(
    stream: SimpleNamespace,
) -> None:
    command = commands.Command()
    value = command.write_stream_operation_start
    value.input.read.named_table.unparsed_identifier = "dbo.source"
    value.input.read.is_streaming = True
    value.options["checkpointLocation"] = CHECKPOINT
    value.available_now = True
    value.table_name = "dbo.target"
    bridge = LocalBridge(stream.client, stream.config)
    channel = DefaultChannelBuilder(bridge.connection).toChannel()
    session = str(uuid4())
    try:
        stub = rpc.SparkConnectServiceStub(channel)
        request = pb.ExecutePlanRequest(session_id=session, operation_id=str(uuid4()))
        request.plan.command.CopyFrom(command)
        first = list(stub.ExecutePlan(request, timeout=10))
        assert first == list(stub.ExecutePlan(request, timeout=10))
        started = first[0].write_stream_operation_start_result
        assert not started.HasField("query_started_event_json")
        assert len(stream.remote.queries) == 1
        statements = len(stream.transport.statements())
        for query in ((str(uuid4()), started.query_id.run_id),
                      (started.query_id.id.upper(), started.query_id.run_id)):
            control = pb.ExecutePlanRequest(session_id=session, operation_id=str(uuid4()))
            control.plan.command.CopyFrom(_query_command("status", query))
            with pytest.raises(Exception, match="(Unknown streaming query|canonical)"):
                list(stub.ExecutePlan(control, timeout=10))
        assert len(stream.transport.statements()) == statements
    finally:
        channel.close()
        bridge.close()


def test_streaming_requires_explicit_opt_in_before_any_livy_call(
    stream: SimpleNamespace,
) -> None:
    with connected(stream, allow_streaming=False) as spark:
        with pytest.raises(PySparkException, match="allow_streaming=True"):
            start(spark)
        with pytest.raises(PySparkException, match="Streaming reads are unsupported"):
            assert spark.readStream.table("dbo.source").isStreaming
    assert stream.transport.calls == []


class RecordingBackend:
    def __init__(self) -> None:
        self.calls: list[str] = []

    def close(self) -> None:
        self.calls.append("close")

    def __getattr__(self, name: str) -> Any:
        def call(*args: Any, **kwargs: Any) -> Any:
            self.calls.append(name)
            raise AssertionError(f"Unexpected backend call: {name}")

        return call


def test_high_concurrency_rejects_streaming_relations_and_commands_recursively() -> None:
    backend = RecordingBackend()
    config = FabricConfig(WORKSPACE, LAKEHOUSE, high_concurrency=True)
    bridge = LocalBridge(backend, config)  # type: ignore[arg-type]
    spark = SparkSession(bridge.connection)
    try:
        with pytest.raises(PySparkException, match="high-concurrency"):
            start(spark)
        nested = spark.table("dbo.batch").join(spark.readStream.table("dbo.source"), "id")
        with pytest.raises(PySparkException, match="Streaming reads"):
            nested.collect()
        with pytest.raises(PySparkException, match="Streaming reads"):
            assert spark.readStream.table("dbo.source").isStreaming
        with pytest.raises(PySparkException, match="high-concurrency"):
            spark.streams.active
    finally:
        spark.stop()
        bridge.close()
    assert backend.calls == ["close"]


def test_close_stops_owned_runs_in_band_when_healthy(stream: SimpleNamespace) -> None:
    with connected(stream) as spark:
        query = start(spark)
    stop = stream.transport.statements()[-1]
    assert "_query.stop()" in stop and "_streams.values()" in stop
    assert ("stop", query.id) in stream.remote.calls
    assert stream.client._stream_runs == set()
    assert [method for method, _, _ in stream.transport.calls][-1] == "DELETE"


def test_close_skips_in_band_stop_after_uncertain_start(stream: SimpleNamespace) -> None:
    def lost(transport: RoutingTransport) -> Response:
        stream.remote.execute(transport)
        return Response({
            "state": "available", "output": {"status": "ok", "data": {"text/plain": "lost"}},
        })

    stream.transport.overrides.append(lost)
    with connected(stream) as spark:
        with pytest.raises(PySparkException, match="outcome could not be confirmed"):
            start(spark)
        assert stream.client._uncertain is True
        posted = len(stream.transport.statements())
    assert len(stream.transport.statements()) == posted
    assert stream.remote.queries[0].isActive is True
    assert [method for method, _, _ in stream.transport.calls][-1] == "DELETE"


def test_close_skips_in_band_stop_after_failed_control(stream: SimpleNamespace) -> None:
    with connected(stream) as spark:
        query = start(spark)
        stream.transport.overrides.append(lambda transport: Response({
            "state": "available",
            "output": {"status": "error", "ename": "RuntimeError", "evalue": REMOTE_DETAIL},
        }))
        with pytest.raises(PySparkException) as error:
            query.status
        assert REMOTE_DETAIL not in str(error.value)
        posted = len(stream.transport.statements())
    assert len(stream.transport.statements()) == posted
    assert [method for method, _, _ in stream.transport.calls][-1] == "DELETE"


def test_unconfirmed_deletion_reports_the_session_with_streams(
    stream: SimpleNamespace, plans: SparkSession,
) -> None:
    stream.client.start_stream(compile_stream_start(table_start(plans)))
    stream.transport.delete_status = 503
    with pytest.raises(FabricLivyError, match="owned-session and its streaming queries"):
        stream.client.close()
    assert stream.remote.queries[0].isActive is False


def test_foreach_batch_requires_both_opt_ins_over_the_bridge(stream: SimpleNamespace) -> None:
    with connected(stream) as spark:
        writer = spark.readStream.table("dbo.source").writeStream.option(
            "checkpointLocation", CHECKPOINT,
        ).trigger(availableNow=True).foreachBatch(_batch)
        with pytest.raises(PySparkException, match="allow_python_udfs"):
            writer.start()
    assert stream.transport.statements() == []


def test_foreach_batch_round_trip_decodes_only_remotely(stream: SimpleNamespace) -> None:
    with connected(stream, allow_python_udfs=True) as spark:
        query = spark.readStream.table("dbo.source").writeStream.option(
            "checkpointLocation", CHECKPOINT,
        ).trigger(availableNow=True).foreachBatch(_batch).start()
        assert ("batch", 7) in stream.remote.calls
        assert query.awaitTermination(5) is True


def test_foreach_batch_version_mismatch_is_controlled_and_not_poisoning(
    stream: SimpleNamespace, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from pyspark.sql.connect.streaming import readwriter

    with connected(stream, allow_python_udfs=True) as spark:
        monkeypatch.setattr(readwriter, "get_python_ver", lambda: "3.99")
        with pytest.raises(PySparkException, match="remote Python major.minor"):
            spark.readStream.table("dbo.source").writeStream.option(
                "checkpointLocation", CHECKPOINT,
            ).trigger(availableNow=True).foreachBatch(_batch).start()
        assert stream.remote.queries == []
        assert spark.streams.active == []
        assert stream.client._failed is False and stream.client._uncertain is False


def test_recent_progress_drops_oldest_whole_entries_within_the_byte_budget(
    stream: SimpleNamespace,
) -> None:
    with connected(stream, max_result_bytes=6000) as spark:
        query = start(spark)
        remote = stream.remote.queries[0]
        remote.progress = [progress(remote, batch, padding=300) for batch in range(10)]
        recent = [item.batchId for item in query.recentProgress]
        assert recent and recent == list(range(10 - len(recent), 10)) and len(recent) < 10
        assert query.lastProgress.batchId == 9
        remote.progress = [progress(remote, 0, padding=5000)]
        with pytest.raises(PySparkException, match="exceeds max_result_bytes"):
            query.lastProgress
        assert query.isActive is True


def test_callback_output_around_the_envelope_is_tolerated(stream: SimpleNamespace) -> None:
    with connected(stream) as spark:
        query = start(spark)
        stream.remote.noise = "batch callback output FABRIC_STREAM_BEGIN_"
        assert query.isActive is True
        assert spark.streams.active[0].id == query.id
        stream.remote.noise = ""


@pytest.mark.parametrize("text", [
    None, "", "FABRIC_STREAM_BEGIN_{n}\ne30=\nFABRIC_STREAM_END_{n}x",
    "FABRIC_STREAM_BEGIN_{n}\ne30=\nFABRIC_STREAM_BEGIN_{n}\ne30=\nFABRIC_STREAM_END_{n}\n",
    "FABRIC_STREAM_BEGIN_{n}\ne30\nFABRIC_STREAM_END_{n}\n",
    "FABRIC_STREAM_BEGIN_{n}\nFABRIC_STREAM_END_{n}\n",
    "FABRIC_STREAM_BEGIN_{n}\ne30=\n",
])
def test_streaming_envelope_must_be_unique_complete_and_canonical(
    stream: SimpleNamespace, text: str | None,
) -> None:
    nonce = "a" * 32
    value = text.replace("{n}", nonce) if text is not None else None
    with pytest.raises(FabricResultError):
        stream.client._stream_decode(value, nonce)
    noisy = f"noise\nFABRIC_STREAM_BEGIN_{nonce}\ne30=\nFABRIC_STREAM_END_{nonce}\nmore\n"
    assert stream.client._stream_decode(noisy, nonce) == {}


def test_owned_run_limits_are_enforced_locally_and_remotely(
    stream: SimpleNamespace, plans: SparkSession,
) -> None:
    bridge = LocalBridge(stream.client, stream.config)
    bridge._service.streams = {(str(uuid4()), str(uuid4())): None for _ in range(32)}
    spark = SparkSession(bridge.connection)
    try:
        with pytest.raises(PySparkException, match="limit of 32 streaming query runs"):
            start(spark)
    finally:
        spark.client.close()
        bridge.close()
    assert stream.transport.statements() == []
    stream.remote.namespace["_fabric_streams"] = {
        (str(uuid4()), str(uuid4())): None for _ in range(32)
    }
    with pytest.raises(FabricRemoteError, match="limit of 32 streaming query runs"):
        stream.client.start_stream(compile_stream_start(table_start(plans)))
    assert stream.remote.queries == []
    assert stream.client._failed is False and stream.client._uncertain is False

# SQL STREAM relations -----------------------------------------------------------

STREAM_SQL = [
    "SELECT * FROM STREAM(dbo.b)",
    "select * from StReAm (b)",
    "SELECT * FROM STREAM /* comment */ (b)",
    "SELECT * FROM STREAM -- comment\n(b)",
    "SELECT * FROM STREAM b",
    "SELECT * FROM stream b AS x",
    "SELECT * FROM STREAM `b`",
    "SELECT * FROM STREAM(delta.`Files/source`)",
    "SELECT * FROM a JOIN STREAM(b) ON a.id = b.id",
    "SELECT * FROM a LEFT OUTER JOIN STREAM b ON a.id = b.id",
    "SELECT * FROM a, STREAM(b)",
    "SELECT * FROM a, stream b",
    "SELECT * FROM (SELECT * FROM STREAM(b)) q",
    "SELECT * FROM (STREAM b)",
    "WITH s AS (SELECT * FROM STREAM(b)) SELECT * FROM s",
    "SELECT * FROM t WHERE id IN (SELECT id FROM STREAM b)",
    "SELECT * FROM t UNION ALL SELECT * FROM STREAM(b)",
    # Non-ANSI mode makes WHERE and AS non-reserved, so Spark reads a stream here.
    "SELECT * FROM stream WHERE x = 1",
    "SELECT * FROM stream AS s",
    # DELETE and DISTINCT are non-reserved: as names they do not hide the next FROM.
    "SELECT event AS delete FROM LATERAL STREAM(lake.events) AS s",
    "SELECT a AS distinct FROM LATERAL STREAM(lake.events)", "SELECT x AS delete FROM STREAM b",
    "WITH c AS (SELECT a AS delete FROM LATERAL STREAM(b)) SELECT * FROM c",
    "SELECT * FROM LATERAL STREAM(b)",
]
ALLOWED_SQL = [
    "SELECT stream FROM t",
    "SELECT * FROM stream",
    "SELECT * FROM t AS stream",
    "SELECT * FROM t stream",
    "SELECT * FROM `stream`",
    "SELECT * FROM `stream` s WHERE stream = 1",
    "SELECT a, stream, stream AS s, stream b FROM t",
    "SELECT * FROM t ORDER BY a, stream DESC",
    "SELECT * FROM t GROUP BY a, stream",
    "SELECT * FROM a, stream",
    "SELECT * FROM (stream)",
    "SELECT * FROM stream.t",
    "SELECT EXTRACT(YEAR FROM stream) FROM t",
    "SELECT * FROM t WHERE label = 'FROM STREAM (x)'",
    "WITH stream AS (SELECT 1 AS id) SELECT * FROM stream",
    "SELECT * FROM a JOIN b ON a.stream = b.stream",
    "SELECT * FROM t WHERE a IS DISTINCT FROM stream AND b = 1",
    "SELECT * FROM t WHERE a IS NOT DISTINCT FROM stream AND b = 1",
    "SELECT lake.stream(a) FROM t", "SELECT `stream`(a) FROM t",
]


@pytest.mark.parametrize("query", STREAM_SQL)
def test_sql_stream_relations_are_rejected_for_reads_and_writes(query: str) -> None:
    for validate in (validate_query, validate_read_query):
        with pytest.raises(UnsupportedOperationError, match="SQL STREAM relations"):
            validate(query)
    with pytest.raises(UnsupportedOperationError, match="SQL STREAM relations"):
        compile_sql_write(f"CREATE TABLE target USING delta AS {query}")
    plan = relations.Relation()
    plan.sql.query = query
    for allowed in (False, True):
        with pytest.raises(UnsupportedOperationError):
            compile_dataframe(plan, allow_streaming_reads=allowed)


@pytest.mark.parametrize("query", ALLOWED_SQL)
def test_stream_as_an_ordinary_name_remains_valid(query: str) -> None:
    validate_query(query)
    validate_read_query(query)


@pytest.mark.parametrize("query", [
    "INSERT INTO target SELECT stream FROM t",
    "INSERT INTO target SELECT * FROM `stream`",
    "INSERT INTO target SELECT * FROM t AS stream",
    "INSERT INTO stream SELECT * FROM t",
    "DELETE FROM stream WHERE id = 1",
    # DML targets and a MERGE source table are table names, even when aliased.
    "DELETE FROM stream s WHERE s.id = 1", "UPDATE stream s SET s.v = 1 WHERE s.id = 2",
    "MERGE INTO stream t USING src s ON t.id = s.id WHEN MATCHED THEN DELETE",
    "MERGE INTO t USING stream s ON t.id = s.id WHEN MATCHED THEN DELETE",
])
def test_writes_keep_accepting_stream_as_an_ordinary_name(query: str) -> None:
    assert compile_sql_write(query) == query


def test_stream_relation_scan_is_linear_for_long_near_misses() -> None:
    near_miss = "SELECT * FROM " + "a, " * 40_000 + "stream WHERE x = 1"
    started = time.perf_counter()
    with pytest.raises(UnsupportedOperationError, match="SQL STREAM relations"):
        validate_query(near_miss)
    assert time.perf_counter() - started < 10


def test_streaming_plans_cannot_include_sql_relations(plans: SparkSession) -> None:
    sql = relations.Relation()
    sql.sql.query = "SELECT id FROM dbo.dimension"
    assert compile_dataframe(sql).statements
    with pytest.raises(UnsupportedOperationError, match="SQL relations cannot be combined"):
        compile_dataframe(sql, allow_streaming_reads=True)
    stream = relation(plans.readStream.table("dbo.source"))
    union = relations.Relation()
    union.set_op.left_input.CopyFrom(stream)
    union.set_op.right_input.CopyFrom(sql)
    union.set_op.set_op_type = relations.SetOperation.SET_OP_TYPE_UNION
    union.set_op.by_name = True
    command = commands.Command()
    start = command.write_stream_operation_start
    start.input.CopyFrom(union)
    start.options["checkpointLocation"] = CHECKPOINT
    start.available_now = True
    start.table_name = "dbo.target"
    with pytest.raises(UnsupportedOperationError, match="SQL relations cannot be combined"):
        compile_stream_start(command)
    assert contains_streaming_read(union) is True
    assert contains_streaming_read(sql) is False
    assert contains_streaming_read(
        relation(plans.table("dbo.batch").withWatermark("ts", "1 minute")),
    ) is True


def test_sql_stream_relations_are_rejected_locally_without_streaming(
    stream: SimpleNamespace,
) -> None:
    with connected(stream, allow_streaming=False) as spark:
        with pytest.raises(PySparkException, match="SQL STREAM relations"):
            spark.sql("SELECT * FROM STREAM(dbo.target)").collect()
    assert stream.transport.calls == []


def test_streaming_starts_reject_sql_stream_unions_and_sql_joins(
    stream: SimpleNamespace,
) -> None:
    with connected(stream) as spark:
        with pytest.raises(PySparkException, match="SQL STREAM relations"):
            spark.readStream.table("dbo.source").unionByName(
                spark.sql("SELECT * FROM STREAM(dbo.other)"),
            )
        source = spark.readStream.table("dbo.source")
        for frame in (
            source.unionByName(spark.sql("SELECT * FROM dbo.other")),
            source.join(spark.sql("SELECT id FROM dbo.dimension"), "id"),
        ):
            with pytest.raises(PySparkException, match="SQL relations cannot be combined"):
                frame.writeStream.option("checkpointLocation", CHECKPOINT).trigger(
                    availableNow=True,
                ).toTable("dbo.target")
            with pytest.raises(PySparkException, match="SQL relations cannot be combined"):
                assert frame.isStreaming
    assert stream.transport.statements() == []
    assert stream.remote.queries == []


# Spark start-time rejections ----------------------------------------------------


class _StartAnalysisError(AnalysisException):
    def getCondition(self) -> str:
        return "STREAMING_OUTPUT_MODE.UNSUPPORTED_OPERATION"


# Converted classic exceptions keep Spark's class name.
_StartAnalysisError.__name__ = "AnalysisException"


@pytest.mark.parametrize("error,label,sink", [
    (_StartAnalysisError(message=f"Complete output mode not supported {REMOTE_DETAIL}"),
     r"\(AnalysisException\) \[STREAMING_OUTPUT_MODE.UNSUPPORTED_OPERATION\]", "table"),
    (IllegalArgumentException(message=f"Cannot start query with name x {REMOTE_DETAIL}"),
     r"\(IllegalArgumentException\)\.", "path"),
])
def test_spark_start_rejections_are_typed_and_leave_no_registry_entry(
    stream: SimpleNamespace, error: Exception, label: str, sink: str,
) -> None:
    def begin(spark: SparkSession) -> Any:
        writer = spark.readStream.table("dbo.source").writeStream.option(
            "checkpointLocation", CHECKPOINT,
        ).trigger(availableNow=True)
        if sink == "table":
            return writer.outputMode("complete").toTable("dbo.target")
        return writer.format("delta").start("Files/stream-test/out")

    with connected(stream) as spark:
        stream.remote.start_error = error
        with pytest.raises(PySparkException, match="Spark rejected it at start " + label) as raised:
            begin(spark)
        assert REMOTE_DETAIL not in str(raised.value)
        assert stream.client._failed is False and stream.client._uncertain is False
        assert stream.client._stream_runs == set()
        assert stream.remote.namespace["_fabric_streams"] == {}
        assert spark.streams.active == []
        stream.remote.start_error = None
        query = begin(spark)
        assert list(stream.remote.namespace["_fabric_streams"]) == [(query.id, query.runId)]
        assert [item.id for item in spark.streams.active] == [query.id]


def test_other_start_failures_keep_the_fail_closed_write_policy(stream: SimpleNamespace) -> None:
    with connected(stream) as spark:
        stream.remote.start_error = RuntimeError(REMOTE_DETAIL)
        with pytest.raises(PySparkException, match="remote Spark write failed") as raised:
            start(spark)
        assert REMOTE_DETAIL not in str(raised.value)
        assert stream.client._failed is True
        stream.remote.start_error = None
        with pytest.raises(PySparkException, match="prior operation failed"):
            start(spark)
        posted = len(stream.transport.statements())
    assert len(stream.transport.statements()) == posted
    assert stream.client._stream_runs == set()
    assert [method for method, _, _ in stream.transport.calls][-1] == "DELETE"
