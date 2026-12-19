"""Offline tests for opt-in Spark Declarative Pipelines (SQL and Python definitions).

The driver runtime runs against a fake py4j JVM that mirrors the Spark 4.1 surface it
uses on Fabric: a parser chain whose Fabric layer claims CREATE STREAMING TABLE, the
multipart-namespace helper (with Fabric's re-encoding TRUNCATE bug switchable),
SessionHolder/SparkConnectPlanner/PipelinesHandler, SqlGraphRegistrationContext and the
pipeline execution. End-to-end cases use the real pyspark-client, pyspark.pipelines,
local gRPC bridge and LivyClient over a simulated Livy transport that executes the
generated statements, including the shipped driver module, in-process.
"""

from __future__ import annotations

import ast
import base64
import io
import json
import sys
import threading
import time
import traceback
import types
import uuid
from collections.abc import Iterator
from contextlib import redirect_stdout
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from pyspark.errors import PySparkException
from pyspark.sql.connect.proto import pipelines_pb2 as pipelines
from pyspark.sql.connect.proto import relations_pb2 as relations
from pyspark.sql.connect.session import SparkSession
from test_livy import Credential, Response

from fabric.spark.livy.connect import FabricSparkSession, livy, pipeline_cli
from fabric.spark.livy.connect import pipeline_driver as driver
from fabric.spark.livy.connect.bridge import LocalBridge
from fabric.spark.livy.connect.config import MIN_PIPELINE_RESULT_BYTES, FabricConfig
from fabric.spark.livy.connect.errors import (
    FabricRemoteError,
    FabricResultError,
    FabricSparkError,
    UnsupportedOperationError,
)
from fabric.spark.livy.connect.livy import LivyClient
from fabric.spark.livy.connect.pipeline_cli import run_pipeline
from fabric.spark.livy.connect.pipelines import (
    FULL_MESSAGE_BYTES,
    CompiledPipelineRun,
    PipelineControl,
    PipelineGraphs,
    classify_pipeline_statement,
    control_body,
    control_budget,
    driver_source,
    split_pipeline_sql,
    start_body,
    storage_root,
    validate_poll,
    validate_start,
    validate_stop,
)

WS = "11111111-1111-4111-8111-111111111111"
LH = "22222222-2222-4222-8222-222222222222"
ENC = {"dbo": "encdbo0", "sales": "encsales0", "gold": "encgold0"}
DEFAULT = ENC["dbo"]


# Local grammar ------------------------------------------------------------------


@pytest.mark.parametrize(("sql", "kind", "template", "name"), [
    ("CREATE MATERIALIZED VIEW mv AS SELECT id FROM dbo.src", "materialized_view",
     ("CREATE MATERIALIZED VIEW mv AS SELECT id FROM dbo.src",), ("mv",)),
    ("CREATE MATERIALIZED VIEW sales.mv AS SELECT 1 AS id", "materialized_view",
     ("CREATE MATERIALIZED VIEW ", ("sales",), ".mv AS SELECT 1 AS id"), ("sales", "mv")),
    ("create materialized view if not exists `mv` (id BIGINT COMMENT 'k') USING delta "
     "PARTITIONED BY (id) COMMENT 'c' TBLPROPERTIES ('a' = 'b') AS SELECT 1 AS id",
     "materialized_view", None, ("mv",)),
    ("create streaming table spark_catalog.`gold`.st", "streaming_table",
     ("create streaming table spark_catalog.", ("gold",), ".st"),
     ("spark_catalog", "gold", "st")),
    ("CREATE STREAMING TABLE st AS SELECT a.id FROM STREAM lh.dbo.src a JOIN STREAM(o) b "
     "ON a.id = b.id", "streaming_table", None, ("st",)),
    ("CREATE FLOW f COMMENT 'x' AS INSERT INTO TABLE sales.st BY NAME SELECT * FROM STREAM s",
     "flow", ("CREATE FLOW f COMMENT 'x' AS INSERT INTO TABLE ", ("sales",),
              ".st BY NAME SELECT * FROM STREAM s"), ("f",)),
    ("CREATE VIEW sales.v (a) COMMENT 'c' TBLPROPERTIES ('k' = 'v') AS SELECT a FROM sales.mv",
     "view", ("CREATE VIEW ", ("sales",),
              ".v (a) COMMENT 'c' TBLPROPERTIES ('k' = 'v') AS SELECT a FROM sales.mv"),
     ("sales", "v")),
    ("CREATE OR REPLACE VIEW v AS SELECT 1 AS a", "view", None, ("v",)),
    ("CREATE OR REPLACE TEMP VIEW tv (a) AS SELECT * FROM STREAM(src)", "temporary_view",
     None, ("tv",)),
    ("USE SCHEMA sales", "use_schema", ("USE SCHEMA ", ("sales",)), None),
    ("use database `gold`", "use_schema", ("use database ", ("gold",)), None),
    ("USE NAMESPACE spark_catalog.dbo", "use_schema",
     ("USE NAMESPACE spark_catalog.", ("dbo",)), None),
    ("SET CATALOG spark_catalog", "set_catalog", None, None),
    ("set catalog 'spark_catalog'", "set_catalog", None, None),
    ("SET spark.sql.shuffle.partitions = 8", "set", None, None),
])
def test_every_oss_pipeline_statement_is_classified_with_schema_placeholders(
    sql: str, kind: str, template: tuple[Any, ...] | None, name: tuple[str, ...] | None,
) -> None:
    assert classify_pipeline_statement(sql) == (kind, template or (sql,), name)


@pytest.mark.parametrize(("sql", "message"), [
    ("SET CATALOG other", "only SET CATALOG spark_catalog"),
    ("USE CATALOG spark_catalog", "no USE CATALOG"),
    ("USE DATABASE 'gold'", "must be identifiers"),
    ("USE sales", "reject a bare USE"),
    ("USE SCHEMA lh.dbo", "other lakehouses"),
    ("CREATE MATERIALIZED VIEW lh.dbo.mv AS SELECT 1", "other lakehouses"),
    ("CREATE MATERIALIZED VIEW a.b.c.d AS SELECT 1", "at most three parts"),
    ("CREATE FLOW dbo.f AS INSERT INTO st BY NAME SELECT * FROM STREAM(s)", "unqualified"),
    ("CREATE TEMPORARY VIEW dbo.v AS SELECT 1", "unqualified"),
    ("CREATE MATERIALIZED VIEW `my mv` AS SELECT 1", "ASCII letters"),
    ("CREATE MATERIALIZED LAKE VIEW mlv AS SELECT 1", "Fabric materialized lake view"),
    ("CREATE OR REPLACE MATERIALIZED LAKE VIEW mlv AS SELECT 1", "lake view"),
    ("CREATE MATERIALIZED VIEW mv", "requires AS"),
    ("CREATE MATERIALIZED VIEW mv AS SELECT * FROM STREAM(src)", "STREAM relations"),
    ("CREATE VIEW v AS SELECT * FROM STREAM(src)", "STREAM relations"),
    ("CREATE STREAMING TABLE st AS SELECT stream(id) FROM src", "STREAM relations"),
    ("CREATE STREAMING TABLE st AS SELECT * FROM src, STREAM x", "STREAM relations"),
    ("CREATE STREAMING TABLE st USING parquet", "Delta provider"),
    ("CREATE STREAMING TABLE st LOCATION 'abfss://x@y/z'", "malformed"),
    ("CREATE MATERIALIZED VIEW mv COMMENT 'a' COMMENT 'b' AS SELECT 1", "malformed"),
    ("CREATE FLOW f AS INSERT OVERWRITE st SELECT 1", "malformed"),
    ("CREATE FLOW f AS INSERT INTO st SELECT 1", "malformed"),
    ("CREATE TABLE t AS SELECT 1", "malformed"),
    ("DROP TABLE t", "malformed"),
    ("INSERT INTO t SELECT 1", "malformed"),
    ("SET spark.sql.extensions = x", "allowlisted"),
    ("SET spark.sql.session.timeZone = 'UTC'", "unquoted"),
    ("CREATE MATERIALIZED VIEW mv AS INSERT INTO t SELECT 1", "SELECT"),
    ("CREATE MATERIALIZED VIEW mv AS SELECT 1 UNION SELECT 2 FROM x; DROP TABLE y", "."),
])
def test_unsupported_or_unsafe_pipeline_sql_is_rejected_locally(sql: str, message: str) -> None:
    with pytest.raises(UnsupportedOperationError, match=message):
        for text, _, _ in split_pipeline_sql(sql):
            classify_pipeline_statement(text)


def test_split_keeps_offsets_and_allows_comments_only_between_statements() -> None:
    sql = "-- intro\nSET spark.sql.shuffle.partitions = 4;\n\n/* next */\nSELECT 2 ; -- tail\n"
    assert split_pipeline_sql(sql) == [
        ("SET spark.sql.shuffle.partitions = 4", 2, 9), ("SELECT 2", 5, 59),
    ]
    for inner in ("SELECT 1 -- c\n FROM t", "SELECT /*+ hint */ 1", "SELECT 1 /* c */ AS id"):
        with pytest.raises(UnsupportedOperationError, match="Comments inside"):
            split_pipeline_sql(inner)
    for bad in ("SELECT '${x}'", "SELECT 1\x00", "x" * 600_000):
        with pytest.raises(UnsupportedOperationError):
            split_pipeline_sql(bad)


@pytest.mark.parametrize("value", ["Files/p", "Files/a/b-1/c.d", "abfss://w@host/lh/Files/p"])
def test_storage_roots_accept_lakehouse_files_and_abfss(value: str) -> None:
    assert storage_root(value) == value


@pytest.mark.parametrize("value", [
    "", "Files", "Files/", "Files/../x", "Files/a b", "Tables/x", "C:\\tmp", "file:/tmp/x",
    "abfss://w@host", "abfss://w@host/a/../b", "abfss://w@host/a?x=1", "s3a://b/p", "/tmp/x",
    "Files/x\n",
])
def test_storage_roots_reject_other_locations(value: str) -> None:
    with pytest.raises(UnsupportedOperationError):
        storage_root(value)


# Graph store and Python definitions --------------------------------------------


def _graph(*sql: str, **create: Any) -> tuple[PipelineGraphs, str]:
    graphs = PipelineGraphs()
    graph_id = graphs.create(pipelines.PipelineCommand.CreateDataflowGraph(**create))
    for index, text in enumerate(sql):
        graphs.define_sql(pipelines.PipelineCommand.DefineSqlGraphElements(
            dataflow_graph_id=graph_id, sql_file_path=f"t/{index}.sql", sql_text=text,
        ))
    return graphs, graph_id


def _start(graphs: PipelineGraphs, graph_id: str, **options: Any) -> dict[str, Any]:
    detail = options.pop("detail", "sanitized")
    command = pipelines.PipelineCommand.StartRun(
        dataflow_graph_id=graph_id, storage=options.pop("storage", "Files/sdp"), **options,
    )
    return graphs.compile_start(command, default_schema="dbo", error_detail=detail).spec


def _output(graph_id: str, name: str,
            kind: pipelines.OutputType.ValueType = pipelines.OutputType.MATERIALIZED_VIEW,
            **fields: Any) -> pipelines.PipelineCommand.DefineOutput:
    return pipelines.PipelineCommand.DefineOutput(
        dataflow_graph_id=graph_id, output_name=name, output_type=kind, **fields,
    )


def _flow(graph_id: str, name: str, target: str | None = None,
          relation: relations.Relation | None = None,
          **fields: Any) -> pipelines.PipelineCommand.DefineFlow:
    details = pipelines.PipelineCommand.DefineFlow.WriteRelationFlowDetails(
        relation=relation or relations.Relation(range=relations.Range(end=3)),
    )
    return pipelines.PipelineCommand.DefineFlow(
        dataflow_graph_id=graph_id, flow_name=name, target_dataset_name=target or name,
        relation_flow_details=details, **fields,
    )


def _decoded(spec: dict[str, Any], index: int) -> pipelines.PipelineCommand:
    return pipelines.PipelineCommand.FromString(base64.b64decode(spec["elements"][index][1]))


def test_graph_commands_validate_settings_catalog_and_selections() -> None:
    graphs, graph_id = _graph(
        "CREATE STREAMING TABLE st; USE SCHEMA sales; CREATE MATERIALIZED VIEW mv AS SELECT 1",
        sql_conf={"spark.sql.shuffle.partitions": "4"},
    )
    spec = _start(graphs, graph_id, refresh_selection=["dbo.mv", "mv", "dbo.mv"])
    assert spec["database"] == spec["display"] == "dbo"
    assert spec["conf"] == (("spark.sql.shuffle.partitions", "4"),)
    assert spec["refresh"] == ("dbo.mv", "mv") and spec["full_refresh"] == ()
    assert [statement[0] for statement in spec["elements"][0][2]] == [
        "streaming_table", "use_schema", "materialized_view",
    ]
    assert spec["elements"][0][2][1][1] == ("USE SCHEMA ", ("sales",))
    assert _start(graphs, graph_id, full_refresh_all=True)["full_refresh_all"] is True
    for options, message in (
        ({"full_refresh_all": True, "refresh_selection": ["st"]}, "cannot be combined"),
        ({"refresh_selection": ["a b"]}, "one identifier"),
        ({"refresh_selection": ["lh.dbo.mv"]}, "other lakehouses"),
        ({"storage": "Tables/x"}, "storage root"),
    ):
        with pytest.raises(UnsupportedOperationError, match=message):
            _start(graphs, graph_id, **options)
    with pytest.raises(UnsupportedOperationError, match="storage root is required"):
        graphs.compile_start(
            pipelines.PipelineCommand.StartRun(dataflow_graph_id=graph_id), default_schema=None,
        )
    with pytest.raises(ValueError, match="error detail"):
        _start(graphs, graph_id, detail="verbose")
    for create, message in (
        ({"default_catalog": "other"}, "session catalog"),
        ({"default_database": "a.b"}, "simple identifier"),
        ({"sql_conf": {"spark.sql.extensions": "x"}}, "allowlisted"),
    ):
        with pytest.raises(UnsupportedOperationError, match=message):
            _graph(**create)
    empty, empty_id = _graph("SET spark.sql.shuffle.partitions = 4")
    with pytest.raises(UnsupportedOperationError, match="no materialized view"):
        _start(empty, empty_id)
    with pytest.raises(UnsupportedOperationError, match="Unknown dataflow graph"):
        graphs.compile_start(pipelines.PipelineCommand.StartRun(
            dataflow_graph_id="nope", storage="Files/x"), default_schema=None)


def test_python_outputs_are_rebuilt_from_validated_fields() -> None:
    graphs, graph_id = _graph()
    seen: list[Any] = []
    details = pipelines.PipelineCommand.DefineOutput.TableDetails(
        table_properties={"quality": "gold"}, partition_cols=["id"], format="delta",
        schema_string="id BIGINT, name STRING",
    )
    location = pipelines.SourceCodeLocation(
        file_name="C:\\Users\\someone\\project\\transformations\\defs.py", line_number=7,
    )
    assert graphs.define_output(_output(
        graph_id, "sales.mv", table_details=details, comment="c",
        source_code_location=location,
    ), seen.append) == ("sales", "mv")
    graphs.define_output(_output(graph_id, "tv", pipelines.OutputType.TEMPORARY_VIEW),
                         seen.append)
    graphs.define_output(_output(
        graph_id, "snk", pipelines.OutputType.SINK,
        sink_details=pipelines.PipelineCommand.DefineOutput.SinkDetails(
            format="delta", options={"path": "Files/sink", "mergeSchema": "true"},
        ),
    ), seen.append)
    typed = pipelines.PipelineCommand.DefineOutput.TableDetails()
    typed.schema_data_type.struct.fields.add(name="id").data_type.long.SetInParent()
    graphs.define_output(_output(graph_id, "st", pipelines.OutputType.TABLE,
                                 table_details=typed), seen.append)
    assert [item.struct.fields[0].name for item in seen] == ["id"]
    spec = _start(graphs, graph_id)
    first = _decoded(spec, 0).define_output
    assert first.output_name == "sales.mv" and first.dataflow_graph_id == ""
    assert first.source_code_location.file_name == "defs.py"
    assert dict(first.table_details.table_properties) == {"quality": "gold"}
    assert _decoded(spec, 2).define_output.sink_details.options["path"] == "Files/sink"
    for command, message in (
        (_output(graph_id, "dbo.tv", pipelines.OutputType.TEMPORARY_VIEW), "unqualified"),
        (_output(graph_id, "lh.dbo.mv"), "other lakehouses"),
        (_output(graph_id, "mv", table_details=pipelines.PipelineCommand.DefineOutput
                 .TableDetails(format="parquet")), "only the Delta format"),
        (_output(graph_id, "mv", table_details=pipelines.PipelineCommand.DefineOutput
                 .TableDetails(partition_cols=["a b"])), "simple column names"),
        (_output(graph_id, "mv", table_details=pipelines.PipelineCommand.DefineOutput
                 .TableDetails(schema_string="id VOIDISH")), "table schema"),
        (_output(graph_id, "mv", table_details=pipelines.PipelineCommand.DefineOutput
                 .TableDetails(table_properties={"path": "x"})), "table property"),
        (_output(graph_id, "tv", pipelines.OutputType.TEMPORARY_VIEW,
                 table_details=details), "only to materialized views"),
        (_output(graph_id, "snk", pipelines.OutputType.SINK), "requires sink details"),
        (_output(graph_id, "snk", pipelines.OutputType.SINK,
                 sink_details=pipelines.PipelineCommand.DefineOutput.SinkDetails(
                     format="kafka", options={"kafka.bootstrap.servers": "h:1"})),
         "only the Delta format"),
        (_output(graph_id, "snk", pipelines.OutputType.SINK,
                 sink_details=pipelines.PipelineCommand.DefineOutput.SinkDetails(
                     format="delta", options={"path": "C:\\local\\sink"})), "Client-local"),
        (_output(graph_id, "snk", pipelines.OutputType.SINK,
                 sink_details=pipelines.PipelineCommand.DefineOutput.SinkDetails(
                     format="delta", options={"path": "Files/s", "checkpointLocation": "x"})),
         "sink option"),
    ):
        with pytest.raises(UnsupportedOperationError, match=message):
            graphs.define_output(command, seen.append)
    extended = _output(graph_id, "mv").SerializeToString() + bytes([0xF8, 0x06, 0x01])
    with pytest.raises(UnsupportedOperationError, match="Unknown fields"):
        graphs.define_output(
            pipelines.PipelineCommand.DefineOutput.FromString(extended), seen.append,
        )


def test_python_flows_validate_relations_names_and_settings() -> None:
    graphs, graph_id = _graph()
    validated: list[relations.Relation] = []
    relation = relations.Relation(sql=relations.SQL(query="SELECT * FROM STREAM(sales.st)"))
    assert graphs.define_flow(
        _flow(graph_id, "sales.agg", relation=relation, sql_conf={
            "spark.sql.shuffle.partitions": "2",
        }), validated.append,
    ) == ("sales", "agg")
    assert graphs.define_flow(_flow(graph_id, "f", "sales.st2"), validated.append) == ("f",)
    assert validated[0] == relation
    stored = _decoded({"elements": tuple(graphs.graphs[graph_id].elements)}, 0).define_flow
    assert stored.relation_flow_details.relation == relation and stored.dataflow_graph_id == ""
    cached = relations.Relation(cached_remote_relation=relations.CachedRemoteRelation(
        relation_id="handle",
    ))
    for command, message in (
        (_flow(graph_id, "dbo.f", "st"), "unqualified"),
        (_flow(graph_id, "f", relation=cached), "cached or checkpointed"),
        (_flow(graph_id, "f", once=True), "do not support once"),
        (_flow(graph_id, "f", sql_conf={"spark.sql.extensions": "x"}), "allowlisted"),
        (_flow(graph_id, "f", "lh.dbo.st"), "other lakehouses"),
    ):
        with pytest.raises(UnsupportedOperationError, match=message):
            graphs.define_flow(command, validated.append)
    assert len(validated) == 2

    def reject(_: relations.Relation) -> None:
        raise UnsupportedOperationError("Python UDFs are unsupported unless allow_python_udfs")

    with pytest.raises(UnsupportedOperationError, match="allow_python_udfs"):
        graphs.define_flow(_flow(graph_id, "f"), reject)


def test_python_udf_versions_travel_with_the_run() -> None:
    from pyspark import cloudpickle

    graphs, graph_id = _graph("CREATE MATERIALIZED VIEW mv AS SELECT 1 AS id")
    relation = relations.Relation()
    project = relation.project
    project.input.range.end = 1
    udf = project.expressions.add().common_inline_user_defined_function
    udf.function_name = "f"
    udf.python_udf.python_ver = "3.13"
    graphs.define_flow(_flow(graph_id, "f", "mv", relation=relation), lambda _: None)
    assert _start(graphs, graph_id)["python"] == ("3.13", cloudpickle.__version__)
    udf.python_udf.python_ver = "3.12"
    with pytest.raises(UnsupportedOperationError, match="share one Python"):
        graphs.define_flow(_flow(graph_id, "g", "mv", relation=relation), lambda _: None)


def test_injection_attempts_stay_inside_one_literal() -> None:
    hostile = 'x"""); import os; os.system("echo pwned") #\n{__import__}\\\\'
    graphs, graph_id = _graph(
        f"CREATE MATERIALIZED VIEW mv COMMENT '{hostile}' AS SELECT '{hostile}' AS v",
    )
    graphs.define_output(_output(graph_id, "py_mv", comment=hostile), lambda _: None)
    spec = _start(graphs, graph_id, storage="Files/sdp")
    code = "\n".join(start_body(CompiledPipelineRun(spec), 1_000_000))
    tree = ast.parse(code)
    calls = [
        node for node in ast.walk(tree)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
        and node.func.attr == "start"
    ]
    assert len(calls) == 1 and ast.literal_eval(calls[0].args[1]) == spec
    assert not any(isinstance(node, ast.Name) and node.id == "os" for node in ast.walk(tree))
    source, digest = driver_source()
    assert code.count(repr(source)) == 1 and f"!= {digest!r}" in code
    with pytest.raises(ValueError, match="primitive"):
        start_body(CompiledPipelineRun({**spec, "storage": object()}), 1_000_000)


def test_control_statements_reuse_the_installed_runtime() -> None:
    run = str(uuid.uuid4())
    poll = "\n".join(control_body(PipelineControl("poll", run, 3, 500, 100), 100_000))
    stop = "\n".join(control_body(PipelineControl("stop", "*", 0, 900), 100_000))
    assert "_fabric_sdp.poll(" + repr(run) + ", 3, 500, 100, 98976)" in poll
    assert "_fabric_sdp.stop(None, 900)" in stop
    assert "exec(" not in poll + stop and driver_source()[0] not in poll
    for bad in (PipelineControl("poll", "x"), PipelineControl("poll", run, -1),
                PipelineControl("poll", run, 0, 0, 10**7), PipelineControl("drop", run)):
        with pytest.raises((ValueError, FabricResultError)):
            control_body(bad, 100_000)


def test_driver_results_are_strictly_validated_and_sanitized() -> None:
    run = str(uuid.uuid4())
    ok = {"ok": True, "run": run, "parsers": ["DeltaSqlParser"], "truncate": True,
          "timings": {"start_ms": 3}}
    assert validate_start(ok) == ok
    for broken in ({**ok, "parsers": ["a b"]}, {**ok, "timings": {"x": -1}},
                   {**ok, "extra": 1}, {**ok, "truncate": "yes"}):
        with pytest.raises(FabricResultError):
            validate_start(broken)
    rejected = validate_start({"ok": False, "marker": None, "error": "AnalysisException",
                               "condition": "lower secret", "cause": None, "detail": None})
    assert rejected["condition"] is None
    item = {
        "seconds": 1, "nanos": 2, "level": "ERROR", "kind": "FlowProgress", "state": "FAILED",
        "message": "Flow dbo.mv has FAILED.", "error": "AnalysisException",
        "condition": "TABLE_OR_VIEW_NOT_FOUND", "cause": "secret value",
    }
    result = {"ok": True, "events": [item], "next": 4, "done": True, "state": "FAILED",
              "condition": "lower case", "cause": None, "detail": None, "dropped": 0,
              "truncations": 1}
    checked = validate_poll(result, 3)
    assert checked["events"][0]["cause"] is None and checked["condition"] is None
    assert validate_poll({**result, "detail": "full text"}, 3, full=True)["detail"] == "full text"
    long = {**item, "message": "x" * 5000}
    assert validate_poll({**result, "events": [long]}, 3, full=True)["events"][0] == {
        **long, "cause": None,
    }
    malformed: tuple[dict[str, object], ...] = (
        {**result, "next": 9}, {**result, "state": "RUNNING"}, {**result, "done": False},
        {**result, "events": [{**item, "level": "DEBUG"}]}, {**result, "events": [long]},
        {**result, "detail": "full text"}, {**result, "truncations": -1},
        {**result, "extra": 1}, {"ok": False},
    )
    for broken in malformed:
        with pytest.raises(FabricResultError):
            validate_poll(broken, 3)
    with pytest.raises(FabricResultError, match="not registered"):
        validate_poll({"ok": False, "missing": True}, 0)
    assert validate_stop({"ok": True, "stopped": False})["stopped"] is False


def test_configuration_flags_are_strict_and_dedicated_only() -> None:
    config = FabricConfig(WS, LH)
    assert (config.allow_pipelines, config.pipeline_error_detail) == (False, "sanitized")
    with pytest.raises(ValueError, match="allow_pipelines must be boolean"):
        FabricConfig(WS, LH, allow_pipelines=1)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="dedicated session"):
        FabricConfig(WS, LH, allow_pipelines=True, high_concurrency=True)
    for mode in ("auto", "require", "new"):
        with pytest.raises(ValueError, match="cannot be combined with reattach"):
            FabricConfig(WS, LH, allow_pipelines=True, reattach=mode)
    assert FabricConfig(WS, LH, allow_pipelines=True, keepalive_interval=60).allow_pipelines
    with pytest.raises(ValueError, match="'sanitized' or 'full'"):
        FabricConfig(WS, LH, pipeline_error_detail="verbose")


# Fake py4j JVM ---------------------------------------------------------------------


class JavaError(Exception):
    """A py4j-style error whose cause chain carries Spark conditions."""

    def __init__(self, condition: str | None, simple: str = "AnalysisException") -> None:
        super().__init__("remote detail with secret literal")
        self.java_exception = Invocation(Throwable(simple, condition))


class JClass:
    def __init__(self, name: str, supers: tuple[str, ...] = (), *, fields: Any = None,
                 constructors: Any = None, module: Any = None) -> None:
        self.name, self.supers = name, {name, *supers}
        self.fields, self.constructors, self.module = fields or {}, constructors or [], module

    def getName(self) -> str:  # noqa: N802 - mirrors Java
        return self.name

    def getSimpleName(self) -> str:  # noqa: N802
        return self.name.rsplit(".", 1)[-1]

    def isAssignableFrom(self, other: JClass) -> bool:  # noqa: N802
        return self.name in other.supers

    def getDeclaredField(self, name: str) -> Any:  # noqa: N802
        if name not in self.fields:
            raise JavaError(None, "NoSuchFieldException")
        return self.fields[name]

    def getSuperclass(self) -> None:  # noqa: N802
        return None

    def getConstructors(self) -> list[Any]:  # noqa: N802
        return self.constructors

    def getField(self, name: str) -> Any:  # noqa: N802
        assert name == "MODULE$"
        return SimpleNamespace(get=lambda owner: self.module)


class Field:
    def __init__(self, name: str) -> None:
        self.name = name

    def setAccessible(self, value: bool) -> None:  # noqa: N802
        assert value is True

    def get(self, target: Any) -> Any:
        return getattr(target, self.name)

    def set(self, target: Any, value: Any) -> None:
        setattr(target, self.name, value)


PARSER = "org.apache.spark.sql.catalyst.parser.ParserInterface"
SESSION = "org.apache.spark.sql.SparkSession"
CLASSIC = JClass("org.apache.spark.sql.classic.SparkSession", (SESSION,))
CLASSES = {name: JClass(name) for name in (
    PARSER, SESSION, "org.apache.spark.sql.catalyst.plans.logical.LogicalPlan",
    "org.apache.spark.sql.pipelines.graph.QueryOrigin",
)}


class Throwable:
    def __init__(self, simple: str, condition: str | None, cause: Any = None,
                 message: str = "secret detail 4242") -> None:
        self.simple, self.condition, self.cause, self.message = simple, condition, cause, message

    def getClass(self) -> JClass:  # noqa: N802
        return JClass(f"org.apache.spark.sql.{self.simple}")

    def getCondition(self) -> str | None:  # noqa: N802
        return self.condition

    def getCause(self) -> Any:  # noqa: N802
        return self.cause

    def getMessage(self) -> str:  # noqa: N802
        return self.message


class Invocation(Throwable):
    def __init__(self, cause: Throwable) -> None:
        super().__init__("InvocationTargetException", None, cause)

    def getClass(self) -> JClass:  # noqa: N802
        return JClass("java.lang.reflect.InvocationTargetException")


class Plan:
    def __init__(self, simple: str) -> None:
        self.simple = simple

    def getClass(self) -> JClass:  # noqa: N802
        return JClass(f"fake.{self.simple}")


def _plan_class(text: str) -> str:
    words = text.upper().split()
    if words[:3] == ["CREATE", "MATERIALIZED", "VIEW"]:
        return "CreateMaterializedViewAsSelect"
    if words[:3] == ["CREATE", "STREAMING", "TABLE"]:
        return "CreateStreamingTableAsSelect" if " AS " in f" {text.upper()} " else (
            "CreateStreamingTable"
        )
    if words[:2] == ["CREATE", "FLOW"]:
        return "CreateFlowCommand"
    if words[:2] == ["SET", "CATALOG"]:
        return "SetCatalogCommand"
    if words[0] == "SET":
        return "SetCommand"
    if words[0] == "TRUNCATE":
        return "TruncateTable"
    if words[0] == "USE":
        return "SetNamespaceCommand"
    if "TEMPORARY" in words[:4] or "TEMP" in words[:4]:
        return "CreateViewCommand"
    return "CreateView"


class Layer:
    """One parser in the session chain; Fabric's layer claims CREATE STREAMING TABLE."""

    def __init__(self, remote: Remote, name: str, delegate: Layer | driver.EncodingParser | None,
                 session_parameter: bool = False) -> None:
        self.remote, self.delegate, self.session = remote, delegate, None
        parameters = [CLASSES[SESSION], CLASSES[PARSER]] if session_parameter else [
            CLASSES[PARSER]
        ]
        constructor = SimpleNamespace(
            getParameterTypes=lambda: parameters,
            newInstance=lambda arguments: self._rebuild(name, arguments, session_parameter),
        )
        fields = {"delegate": Field("delegate")} if delegate is not None else {}
        self.jclass = JClass(name, (PARSER,), fields=fields, constructors=[constructor])
        self.fabric = name.startswith("com.microsoft.azure.fabric.")

    def _rebuild(self, name: str, arguments: list[Any], session_parameter: bool) -> Layer:
        parser = arguments[-1]
        assert isinstance(parser, (Layer, driver.EncodingParser))
        layer = Layer(self.remote, name, parser, session_parameter)
        if session_parameter:
            layer.session = arguments[0]
            assert arguments[0] is self.remote.clones[-1]
        self.remote.rebuilt.append(name.rsplit(".", 1)[-1])
        return layer

    def getClass(self) -> JClass:  # noqa: N802
        return self.jclass

    def parsePlan(self, text: str) -> Plan:  # noqa: N802
        if self.fabric:
            self.remote.fabric_parsed.append(text)
            if text.upper().startswith("CREATE STREAMING"):
                raise JavaError("PARSE_SYNTAX_ERROR", "ParseException")
        if self.delegate is not None:
            return self.delegate.parsePlan(text)
        self.remote.parsed.append(text)
        if self.remote.wrong_plan:
            return Plan("DropTable")
        return Plan(_plan_class(text))

    def parsePlanWithParameters(self, text: str, context: Any) -> Plan:  # noqa: N802
        return self.parsePlan(text)

    def parseMultipartIdentifier(self, text: str) -> list[str]:  # noqa: N802
        if self.delegate is not None:
            return self.delegate.parseMultipartIdentifier(text)
        return [part.strip("`") for part in text.split(".")]


class Option:
    def __init__(self, value: Any = None) -> None:
        self.value = value

    def isDefined(self) -> bool:  # noqa: N802
        return self.value is not None

    def get(self) -> Any:
        return self.value


class ScalaSet(frozenset[Any]):
    def intersect(self, other: ScalaSet) -> ScalaSet:
        return ScalaSet(self & other)

    def isEmpty(self) -> bool:  # noqa: N802
        return not self


class JavaList(list[Any]):
    def add(self, value: Any) -> None:
        self.append(value)


class JavaSet(set[Any]):
    pass


class Builder:
    """A Java protobuf builder over the real Python Connect message."""

    def __init__(self, message: Any) -> None:
        self.message = message

    def setDefaultCatalog(self, value: str) -> Builder:  # noqa: N802
        self.message.default_catalog = value
        return self

    def setDefaultDatabase(self, value: str) -> Builder:  # noqa: N802
        self.message.default_database = value
        return self

    def putSqlConf(self, key: str, value: str) -> Builder:  # noqa: N802
        self.message.sql_conf[key] = value
        return self

    def setCreateDataflowGraph(self, value: Builder) -> Builder:  # noqa: N802
        self.message.create_dataflow_graph.CopyFrom(value.message)
        return self

    def getDefineOutputBuilder(self) -> Builder:  # noqa: N802
        return Builder(self.message.define_output)

    def getDefineFlowBuilder(self) -> Builder:  # noqa: N802
        return Builder(self.message.define_flow)

    def setDataflowGraphId(self, value: str) -> Builder:  # noqa: N802
        self.message.dataflow_graph_id = value
        return self

    def toBuilder(self) -> Builder:  # noqa: N802
        copy = type(self.message)()
        copy.CopyFrom(self.message)
        return Builder(copy)

    def build(self) -> Builder:
        return self.toBuilder()


class GraphContext:
    def __init__(self, remote: Remote, command: Any) -> None:
        self.remote = remote
        self.data: dict[str, Any] = {
            "catalog": command.default_catalog, "database": command.default_database,
            "conf": dict(command.sql_conf), "statements": [], "outputs": [], "flows": [],
        }
        remote.graphs.append(self.data)

    def defaultCatalog(self) -> str:  # noqa: N802
        return self.data["catalog"]

    def defaultDatabase(self) -> str:  # noqa: N802
        return self.data["database"]

    def toDataflowGraph(self) -> Any:  # noqa: N802
        return SimpleNamespace(context=self)


class Event:
    def __init__(self, kind: str, state: str, level: str, message: str, error: Any) -> None:
        self.kind, self.state, self.level_name, self.text, self.failure = (
            kind, state, level, message, error,
        )

    def timestamp(self) -> Any:
        return SimpleNamespace(getTime=lambda: 1_797_000_000_123, getNanos=lambda: 123_000_000)

    def details(self) -> Any:
        return SimpleNamespace(
            getClass=lambda: JClass(f"fake.{self.kind}"),
            toString=lambda: f"{self.kind}({self.state})",
        )

    def level(self) -> Any:
        return SimpleNamespace(toString=lambda: self.level_name)

    def message(self) -> str:
        return self.text

    def messageWithError(self) -> str:  # noqa: N802
        if self.failure is None:
            return self.text
        return f"{self.text}\nError: {self.failure.getMessage()}"

    def error(self) -> Option:
        return Option(self.failure)


class Execution:
    def __init__(self, remote: Remote, callback: Any, graph: dict[str, Any]) -> None:
        self.remote, self.callback, self.graph = remote, callback, graph

    def emit(self, batch: list[tuple[Any, ...]]) -> None:
        for kind, state, level, message, error in batch:
            self.callback.apply(Event(kind, state, level, message, error))

    def startPipeline(self) -> None:  # noqa: N802
        remote = self.remote
        if remote.start_error is not None:
            raise remote.start_error
        # The engine refreshes an existing table with SQL TRUNCATE on the active session.
        parser = remote.active.sessionState().sqlParser()
        for name in sorted(remote.tables):
            parser.parsePlan(f"TRUNCATE TABLE `spark_catalog`.`{DEFAULT}`.`{name}`")
        remote.tables.update({"mv", "st"})
        remote.executions.append(self)
        remote.polls = 0
        if remote.script:
            self.emit(remote.script.pop(0))

    def dryRunPipeline(self) -> None:  # noqa: N802
        self.emit([("RunProgress", "COMPLETED", "INFO", "Run is COMPLETED.", None)])

    def stopPipeline(self) -> None:  # noqa: N802
        # Like Spark 4.1: running flows stop, but no terminal run event follows.
        self.remote.stopped += 1
        self.emit([("FlowProgress", "STOPPED", "INFO", "Flow 'dbo.mv' has STOPPED.", None)])


class Session:
    """A JVM SparkSession; clones get their own extension parser chain."""

    def __init__(self, remote: Remote) -> None:
        self.remote = remote
        bottom = Layer(remote, "org.apache.spark.sql.execution.SparkSqlParser", None)
        gate = Layer(remote, "com.microsoft.azure.fabric.spark.sql.FeatureGatedParser", bottom)
        delta = Layer(remote, "io.delta.sql.parser.DeltaSqlParser", gate)
        top = Layer(remote, "com.microsoft.spark.PredictParser", delta, session_parameter=True)
        if getattr(remote, "broken_parser", False):
            delta.jclass.constructors = []
        self.state: Any = SimpleNamespace(
            sqlParser=lambda: self.state.parser, parser=top,
            getClass=lambda: JClass("SessionState", fields={"sqlParser": Field("parser")}),
        )

    def getClass(self) -> JClass:  # noqa: N802
        return CLASSIC

    def sessionState(self) -> Any:  # noqa: N802
        return self.state

    def catalog(self) -> Any:
        return SimpleNamespace(currentCatalog=lambda: "spark_catalog",
                               currentDatabase=lambda: DEFAULT)

    def cloneSession(self) -> Session:  # noqa: N802
        clone = Session(self.remote)
        self.remote.clones.append(clone)
        return clone


class Remote:
    """One persistent driver interpreter with the SDP engine surface it needs."""

    def __init__(self) -> None:
        self.parsed: list[str] = []
        self.fabric_parsed: list[str] = []
        self.rebuilt: list[str] = []
        self.graphs: list[dict[str, Any]] = []
        self.contexts: list[dict[str, Any]] = []
        self.planned: list[relations.Relation] = []
        self.clones: list[Session] = []
        self.tables: set[str] = set()
        self.script: list[list[tuple[Any, ...]]] = [[
            ("FlowProgress", "RUNNING", "INFO",
             f"Flow spark_catalog.{DEFAULT}.mv is RUNNING.", None),
            ("FlowProgress", "COMPLETED", "INFO",
             f"Flow `spark_catalog`.`{ENC['sales']}`.`st` has COMPLETED.", None),
            ("RunProgress", "COMPLETED", "INFO", "Run is COMPLETED.", None),
        ]]
        self.start_error: Exception | None = None
        self.register_error: Exception | None = None
        self.wrong_plan = False
        self.truncate_bug = True
        self.schema_enabled = True
        self.main = Session(self)
        self.active: Any = self.main
        self.active_history: list[Any] = []
        self.executions: list[Execution] = []
        self.stopped = 0
        self.gate: threading.Event | None = None
        self.polls = 0
        self.codes: list[str] = []
        self.errors: list[str] = []
        self.namespace: dict[str, Any] = {"spark": self.spark()}

    def encode(self, parts: list[str]) -> str:
        if len(parts) == 3 and parts[0] == "spark_catalog":
            return f"twice{parts[1]}" if self.truncate_bug else parts[1]
        space = ".".join(parts[:-1])
        if not self.schema_enabled or space in ENC.values():
            return space
        return ENC.get(space, "enc" + space.replace(".", "_"))

    def spark(self) -> Any:
        return SimpleNamespace(
            _jvm=self.jvm(), _jsparkSession=self.main,
            sparkContext=SimpleNamespace(_gateway=SimpleNamespace(
                new_array=lambda kind, size: [None] * size,
            )),
            _jsc=SimpleNamespace(hadoopConfiguration=lambda: "conf"),
            conf=SimpleNamespace(get=lambda key, default=None: "false"),
        )

    def jvm(self) -> Any:
        remote = self

        def helper(seq: list[str]) -> Any:
            return SimpleNamespace(asTableIdentifier=lambda: SimpleNamespace(
                database=lambda: Option(remote.encode(list(seq))),
            ))

        def handle(holder: Any, command: Builder, observer: Any, transform: Any) -> Any:
            message = command.message
            kind = message.WhichOneof("command_type")
            parser = holder.session.sessionState().sqlParser()
            if kind == "create_dataflow_graph":
                graph_id = str(uuid.uuid4())
                holder.graphs[graph_id] = GraphContext(remote, message.create_dataflow_graph)
                return SimpleNamespace(getCreateDataflowGraphResult=lambda: SimpleNamespace(
                    getDataflowGraphId=lambda: graph_id,
                ))
            if kind == "define_output":
                output = message.define_output
                context = holder.graphs[output.dataflow_graph_id]
                if remote.register_error is not None:
                    raise remote.register_error
                context.data["outputs"].append((
                    output.output_type, tuple(parser.parseMultipartIdentifier(output.output_name)),
                ))
                return None
            flow = message.define_flow
            context = holder.graphs[flow.dataflow_graph_id]
            planned = transform.apply(flow.relation_flow_details.relation)
            context.data["flows"].append((
                tuple(parser.parseMultipartIdentifier(flow.flow_name)),
                tuple(parser.parseMultipartIdentifier(flow.target_dataset_name)), planned,
            ))
            return None

        def holder(user: str, session_id: str, session: Session) -> Any:
            assert session is remote.clones[-1] and remote.active is session
            value = SimpleNamespace(session=session, graphs={})
            value.dataflowGraphRegistry = lambda: SimpleNamespace(
                getDataflowGraphOrThrow=lambda graph_id: value.graphs[graph_id],
            )
            return value

        def planner(holder: Any, option: Any) -> Any:
            def transform(relation: relations.Relation) -> Any:
                remote.planned.append(relation)
                return Plan("LogicalPlan")
            return SimpleNamespace(transformRelation=transform)

        class SqlRegistration:
            def __init__(self, context: GraphContext) -> None:
                self.context = context

            def getClass(self) -> Any:  # noqa: N802
                def invoke(target: Any, arguments: list[Any]) -> None:
                    if remote.register_error is not None:
                        raise remote.register_error
                    target.context.data["statements"].append(
                        (arguments[0].simple, arguments[1]),
                    )
                method = SimpleNamespace(setAccessible=lambda value: None, invoke=invoke)
                return SimpleNamespace(getDeclaredMethod=lambda name, kinds: (
                    method if name == "processSqlQuery" and len(kinds) == 2 else None
                ))

        def update(graph: Any, callback: Any, refresh: Any, full: Any, storage: str) -> Any:
            data = graph.context.data
            data.update(refresh=refresh, full=full, storage=storage, active=remote.active)
            execution = Execution(remote, callback, data)
            return SimpleNamespace(pipelineExecution=lambda: execution)

        def identifier(raw: tuple[str, ...], catalog: Any, database: Any) -> Any:
            parts = raw if len(raw) == 3 else (catalog[1], raw[0], raw[1]) if len(raw) == 2 else (
                catalog[1], database[1], raw[0]
            )
            return SimpleNamespace(identifier=lambda: parts)

        def for_name(name: str) -> JClass:
            if name.endswith("$"):
                return JClass(name, module=name.rsplit(".", 1)[-1].rstrip("$"))
            return CLASSES[name]

        def path(value: str) -> Any:
            return SimpleNamespace(getFileSystem=lambda conf: SimpleNamespace(
                makeQualified=lambda item: SimpleNamespace(toString=lambda: (
                    f"abfss://{WS}@onelake/{LH}/{value}" if value.startswith("Files/") else value
                )),
            ))

        def active(session: Any) -> None:
            remote.active = session
            remote.active_history.append(session)

        entries: dict[str, Any] = {
            "org.apache.spark.sql.pipelines.graph.SqlGraphRegistrationContext": SqlRegistration,
            "org.apache.spark.sql.pipelines.graph.QueryOrigin": lambda *values: values,
            "org.apache.spark.sql.pipelines.graph.PipelineUpdateContextImpl": update,
            "org.apache.spark.sql.pipelines.graph.SomeTables": lambda values: SimpleNamespace(
                tableNames=lambda: ScalaSet(values),
            ),
            "org.apache.spark.sql.pipelines.graph.GraphIdentifierManager": SimpleNamespace(
                parseTableIdentifier=lambda name, session: tuple(
                    session.sessionState().sqlParser().parseMultipartIdentifier(name),
                ),
                parseAndQualifyTableIdentifier=identifier,
            ),
            "org.apache.spark.sql.pipelines.Language$Sql": lambda: "Sql()",
            "org.apache.spark.sql.connector.catalog.CatalogV2Implicits$MultipartIdentifierHelper":
                helper,
            "org.apache.spark.sql.connect.service.SessionHolder": holder,
            "org.apache.spark.sql.connect.planner.SparkConnectPlanner": planner,
            "org.apache.spark.sql.connect.pipelines.PipelinesHandler": SimpleNamespace(
                handlePipelinesCommand=handle,
            ),
            "org.apache.spark.connect.proto.PipelineCommand": SimpleNamespace(
                newBuilder=lambda: Builder(pipelines.PipelineCommand()),
                parseFrom=lambda data: Builder(pipelines.PipelineCommand.FromString(data)),
            ),
            "org.apache.spark.connect.proto.PipelineCommand$CreateDataflowGraph":
                SimpleNamespace(newBuilder=lambda: Builder(
                    pipelines.PipelineCommand.CreateDataflowGraph(),
                )),
            "org.apache.spark.sql.classic.SparkSession": SimpleNamespace(
                getActiveSession=lambda: Option(remote.active), setActiveSession=active,
                clearActiveSession=lambda: active(None),
            ),
            "org.apache.hadoop.fs.Path": path,
            "java.lang.Class": SimpleNamespace(forName=for_name),
            "java.lang.Integer": SimpleNamespace(valueOf=int),
            "java.lang.Object": object,
            "java.util.ArrayList": JavaList,
            "java.util.HashSet": JavaSet,
            "scala.Option": SimpleNamespace(
                apply=lambda value: ("Some", value), empty=lambda: ("None",),
            ),
            "scala.jdk.javaapi.CollectionConverters": SimpleNamespace(
                asScala=lambda values: SimpleNamespace(
                    toList=lambda: list(values), toSet=lambda: ScalaSet(values),
                ),
                asJava=lambda values: list(values),
            ),
        }
        return Package(entries)

    # Livy statement execution ---------------------------------------------------------
    def execute(self, code: str) -> Response:
        self.codes.append(code)
        if "_fabric_sdp.poll(" in code and self.executions:
            self.polls += 1
            # Later batches appear only after the first poll was relayed to the client.
            if self.polls > 1 and self.script:
                if self.gate is not None:
                    assert self.gate.wait(10), "the client never received the streamed event"
                self.executions[-1].emit(self.script.pop(0))
        output = io.StringIO()
        try:
            with redirect_stdout(output):
                exec(compile(code, "<pipeline-remote>", "exec"), self.namespace)
        except Exception as error:
            self.errors.append(traceback.format_exc())
            return Response({
                "state": "available",
                "output": {"status": "error", "ename": type(error).__name__,
                           "evalue": str(error)},
            })
        return Response({
            "state": "available",
            "output": {"status": "ok", "data": {"text/plain": output.getvalue()}},
        })


class Package:
    def __init__(self, entries: dict[str, Any], prefix: str = "") -> None:
        self._entries, self._prefix = entries, prefix

    def __getattr__(self, name: str) -> Any:
        path = f"{self._prefix}.{name}" if self._prefix else name
        if path in self._entries:
            return self._entries[path]
        if any(key.startswith(path + ".") for key in self._entries):
            return Package(self._entries, path)
        raise AttributeError(path)


class Transport:
    def __init__(self, remote: Remote) -> None:
        self.remote = remote
        self.calls: list[tuple[str, str]] = []
        self.last_code = ""
        self.statement = 0
        self.trust_env = True

    def request(self, method: str, url: str, **kwargs: Any) -> Response:
        path = url.split("/livyapi/versions/2023-12-01", 1)[1]
        self.calls.append((method, path))
        if method == "POST" and path == "/sessions":
            return Response({"id": "owned"}, 202)
        if method == "GET" and path == "/sessions/owned":
            return Response({"state": "idle"})
        if method == "POST" and path == "/sessions/owned/statements":
            self.last_code = kwargs["json"]["code"]
            self.statement += 1
            return Response({"id": self.statement})
        if method == "GET" and path.startswith("/sessions/owned/statements/"):
            return self.remote.execute(self.last_code)
        if method == "DELETE" and path == "/sessions/owned":
            return Response({}, 200)
        raise AssertionError(f"Unexpected request: {method} {path}")

    def close(self) -> None:
        pass


@pytest.fixture
def remote(monkeypatch: pytest.MonkeyPatch) -> Iterator[SimpleNamespace]:
    fake = Remote()
    gateway = types.ModuleType("pyspark.java_gateway")
    started: list[Any] = []
    gateway.ensure_callback_server_started = started.append  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "pyspark.java_gateway", gateway)
    transport = Transport(fake)
    monkeypatch.setattr(livy.requests, "Session", lambda: transport)
    monkeypatch.setattr(SparkSession, "_default_session", None)
    monkeypatch.setattr(SparkSession, "_active_session", threading.local())
    monkeypatch.setattr(driver, "RUNS", {})
    monkeypatch.setattr(driver, "_TRUNCATE_BUG", {})
    bridges: list[LocalBridge] = []

    class Recording(LocalBridge):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, **kwargs)
            bridges.append(self)

    monkeypatch.setattr("fabric.spark.livy.connect.session.LocalBridge", Recording)
    monkeypatch.setattr(
        "fabric.spark.livy.connect.session.create_credential",
        lambda *args, **kwargs: SimpleNamespace(scopes=("scope",), close=lambda: None),
    )
    monkeypatch.setattr(
        "fabric.spark.livy.connect.session.LivyClient",
        lambda config, credential, **kwargs: LivyClient(
            config, Credential(), adapter_log=kwargs.get("adapter_log"),
        ),
    )
    yield SimpleNamespace(remote=fake, transport=transport, started=started, bridges=bridges)


def session(**options: Any) -> FabricSparkSession:
    settings: dict[str, Any] = {
        "workspace_id": WS, "lakehouse_id": LH, "livy_client": "custom",
        "allow_pipelines": True, "session_timeout": 10, "execution_timeout": 2,
        "request_timeout": 5, "poll_interval": 0.01,
    }
    settings.update(options)
    return FabricSparkSession(**settings)


def project(tmp_path: Path, sql: str, python: str | None = None, **extra: str) -> Path:
    (tmp_path / "transformations").mkdir(exist_ok=True)
    (tmp_path / "transformations" / "p.sql").write_text(sql, encoding="utf-8")
    if python is not None:
        (tmp_path / "transformations" / "defs.py").write_text(python, encoding="utf-8")
    lines = ["name: p", "storage: Files/sdp_storage", "database: dbo",
             *(f"{key}: {value}" for key, value in extra.items()),
             "libraries:", "  - glob:", "      include: transformations/**"]
    (tmp_path / "spark-pipeline.yml").write_text("\n".join(lines) + "\n", encoding="utf-8")
    return tmp_path / "spark-pipeline.yml"


SQL = """-- datasets in two schemas
USE SCHEMA sales;
CREATE STREAMING TABLE st AS SELECT * FROM STREAM(dbo.src);
CREATE FLOW f AS INSERT INTO st BY NAME SELECT id FROM STREAM(dbo.src2);
SET spark.sql.shuffle.partitions = 4;
CREATE MATERIALIZED VIEW gold.mv AS SELECT count(*) AS n FROM sales.st;
CREATE VIEW dbo.v AS SELECT n FROM gold.mv;
"""
PYTHON = """from pyspark import pipelines as dp
from pyspark.sql import SparkSession

spark = SparkSession.active()


@dp.materialized_view(name="gold.pmv")
def pmv():
    return spark.sql("SELECT * FROM gold.mv")


@dp.table
def pst():
    return spark.sql("SELECT id FROM STREAM(sales.st) WHERE id > 1")


dp.create_streaming_table("sales.st2")


@dp.append_flow(target="sales.st2")
def to_st2():
    return spark.readStream.table("dbo.src")


@dp.temporary_view
def tv():
    return spark.range(3)


dp.create_sink("snk", format="delta", options={"path": "Files/sink"})


@dp.append_flow(target="snk")
def to_sink():
    return spark.readStream.table("sales.st")
"""


# Driver runtime (unit) ------------------------------------------------------------


def test_fabric_layers_are_removed_and_upper_layers_rebuilt_on_the_clone() -> None:
    fake = Remote()
    clone = fake.main.cloneSession()
    parser, names = driver.fabric_free_parser(fake.jvm(), clone, fake.spark().sparkContext._gateway)
    assert names == ["PredictParser", "DeltaSqlParser", "SparkSqlParser"]
    assert fake.rebuilt == ["DeltaSqlParser", "PredictParser"] and parser.session is clone
    parser.parsePlan("CREATE STREAMING TABLE st AS SELECT * FROM STREAM(src)")
    assert fake.fabric_parsed == [] and fake.parsed[-1].startswith("CREATE STREAMING")
    plain = Layer(fake, "org.apache.spark.sql.execution.SparkSqlParser", None)
    fake.main.state.parser = plain
    assert driver.fabric_free_parser(fake.jvm(), fake.main, None) == (plain, ["SparkSqlParser"])
    stuck = Layer(fake, "org.example.Stuck", Layer(fake, "com.microsoft.azure.fabric.Gate",
                                                   plain))
    stuck.jclass.constructors = []
    fake.main.state.parser = stuck
    with pytest.raises(ValueError, match=driver.PARSER):
        driver.fabric_free_parser(fake.jvm(), fake.main, None)


def test_names_are_encoded_like_fabric_and_truncates_rewritten_only_while_needed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(driver, "_TRUNCATE_BUG", {})
    fake = Remote()
    jvm = fake.jvm()
    names = driver.Names(jvm)
    bottom = Layer(fake, "org.apache.spark.sql.execution.SparkSqlParser", None)
    parser = driver.EncodingParser(bottom, names, jvm, truncate=True)
    assert parser.parseMultipartIdentifier("dbo.mv") == [DEFAULT, "mv"]
    assert parser.parseMultipartIdentifier("`spark_catalog`.sales.mv") == [
        "spark_catalog", ENC["sales"], "mv",
    ]
    assert parser.parseMultipartIdentifier(f"{DEFAULT}.mv") == [DEFAULT, "mv"]
    assert parser.parseMultipartIdentifier("mv") == ["mv"]
    assert names.display == {DEFAULT: "dbo", ENC["sales"]: "sales"}
    parser.parsePlan(f"TRUNCATE TABLE `spark_catalog`.`{DEFAULT}`.`m``v`")
    parser.parsePlan("TRUNCATE TABLE `other`.`x`.`y`")
    assert fake.parsed[-2:] == [f"TRUNCATE TABLE `{DEFAULT}`.`m``v`",
                                "TRUNCATE TABLE `other`.`x`.`y`"]
    assert parser.rewrites == 1
    untouched = driver.EncodingParser(bottom, names, jvm, truncate=False)
    untouched.parsePlanWithParameters(f"TRUNCATE TABLE `spark_catalog`.`{DEFAULT}`.`mv`", None)
    assert fake.parsed[-1].startswith("TRUNCATE TABLE `spark_catalog`") and not untouched.rewrites
    assert driver.truncate_rewrite_needed(jvm, DEFAULT) is True
    fake.truncate_bug = False
    assert driver.truncate_rewrite_needed(jvm, DEFAULT) is True  # cached per session
    driver._TRUNCATE_BUG.clear()
    assert driver.truncate_rewrite_needed(jvm, DEFAULT) is False
    driver._TRUNCATE_BUG.clear()
    assert driver.truncate_rewrite_needed(SimpleNamespace(), DEFAULT) is False
    driver._TRUNCATE_BUG.clear()
    fake.encode = lambda parts: "not encoded!"  # type: ignore[method-assign]
    with pytest.raises(ValueError, match=driver.NAMESPACE):
        driver.Names(jvm).namespace(["x"])


def test_events_are_bounded_renamed_and_long_polled() -> None:
    names = driver.Names(Remote().jvm())
    names.namespace(["sales"])
    limits = {"events": 2, "message_bytes": 40, "full_bytes": 400}
    events = driver.Events(names, DEFAULT, "dbo", limits, full=False)
    driver.RUNS["r"] = {"events": events, "execution": None, "keep": [], "dry": False,
                        "parser": SimpleNamespace(rewrites=2)}
    try:
        events.apply(Event("FlowProgress", "RUNNING", "INFO",
                           f"Flow `spark_catalog`.`{ENC['sales']}`.`st` is RUNNING.", None))
        assert events.items[0]["message"] == "Flow `sales`.`st` is RUNNING."
        started = time.monotonic()
        result = driver.poll("r", 1, 1500, 0, 10_000)
        assert result["events"] == [] and not result["done"]
        assert time.monotonic() - started >= 1.4

        def later() -> None:
            time.sleep(0.2)
            events.apply(Event("FlowProgress", "COMPLETED", "INFO", "x" * 100, None))

        threading.Thread(target=later).start()
        started = time.monotonic()
        result = driver.poll("r", 1, 5000, 0, 10_000)
        assert time.monotonic() - started < 2 and result["events"][0]["message"] == "x" * 40
        events.apply(Event("FlowProgress", "RUNNING", "INFO", "dropped", None))
        events.failed(JavaError("DIVIDE_BY_ZERO"))
        events.apply(Event("FlowProgress", "RUNNING", "INFO", "after", None))
        result = driver.poll("r", 2, 0, 0, 10_000)
        assert result["done"] and result["state"] == "FAILED" and result["truncations"] == 2
        assert result["condition"] == "DIVIDE_BY_ZERO" and result["dropped"] == 2
        assert result["detail"] is None and "r" not in driver.RUNS
        assert driver.poll("r", 0, 0, 0, 1) == {"ok": False, "missing": True}
        full = driver.Events(names, DEFAULT, "", limits, full=True)
        full.apply(Event("RunProgress", "FAILED", "ERROR", f"Run {DEFAULT}.x failed",
                         Throwable("SparkException", "X", message=f"bad {DEFAULT}.x 4242")))
        assert full.items[0]["message"] == "Run x failed\nError: bad x 4242"
        assert full.detail == "bad x 4242"
    finally:
        driver.RUNS.clear()


def test_polls_fit_the_result_bound_with_worst_case_escaping() -> None:
    """Full detail: 32 KB messages and detail of control characters JSON-escape 6x."""
    worst = "\x01" * FULL_MESSAGE_BYTES
    names = driver.Names(Remote().jvm())
    limits = {"events": 10, "message_bytes": 4096, "full_bytes": FULL_MESSAGE_BYTES}
    events = driver.Events(names, DEFAULT, "dbo", limits, full=True)
    driver.RUNS["r"] = {"events": events, "execution": None, "keep": [], "dry": False,
                        "parser": SimpleNamespace(rewrites=0)}
    budget = control_budget(MIN_PIPELINE_RESULT_BYTES)
    try:
        for _ in range(3):
            events.apply(Event("FlowProgress", "FAILED", "ERROR", worst, Throwable(
                "SparkException", "X", message=worst,
            )))
        events.failed(JavaError("X"))
        events.detail = worst
        cursor, seen, done = 0, [], None
        for _ in range(8):
            result = driver.poll("r", cursor, 0, 0, budget)
            assert len(json.dumps(result, separators=(",", ":"))) <= budget
            assert result["next"] > cursor or result["done"]
            validate_poll(result, cursor, full=True)
            seen += result["events"]
            cursor = result["next"]
            if result["done"]:
                done = result
                break
        assert done is not None and done["state"] == "FAILED"
        assert len(seen) == 4 and all(worst.startswith(item["message"]) for item in seen[:3])
        assert done["detail"] and worst.startswith(done["detail"])
    finally:
        driver.RUNS.clear()


def test_stop_cancels_running_runs_and_skips_dry_runs() -> None:
    stops: list[str] = []
    names = driver.Names(Remote().jvm())
    limits = {"events": 10, "message_bytes": 40, "full_bytes": 400}
    running = driver.Events(names, DEFAULT, "", limits, full=False)
    silent = driver.Events(names, DEFAULT, "", limits, full=False)
    broken = driver.Events(names, DEFAULT, "", limits, full=False)

    def cancel() -> None:
        stops.append("running")
        running.apply(Event("RunProgress", "CANCELED", "WARN", "canceled", None))

    def fail() -> None:
        raise JavaError("FAILURE_STOPPING_FLOW", "RunTerminationException")

    driver.RUNS.update({
        "a": {"events": running, "execution": SimpleNamespace(stopPipeline=cancel),
              "dry": False},
        "b": {"events": driver.Events(names, DEFAULT, "", limits, full=False),
              "execution": SimpleNamespace(stopPipeline=lambda: stops.append("dry")),
              "dry": True},
        # Spark 4.1 emits no terminal run event after stop(); the driver records it.
        "c": {"events": silent, "execution": SimpleNamespace(stopPipeline=lambda: None),
              "dry": False},
    })
    try:
        assert driver.stop(None, 50) == {"ok": True, "stopped": False}
        assert stops == ["running"] and list(driver.RUNS) == ["b"]
        assert (silent.state, silent.items[-1]["message"]) == ("CANCELED", "Run is CANCELED.")
        driver.RUNS["d"] = {"events": broken, "dry": False,
                            "execution": SimpleNamespace(stopPipeline=fail)}
        assert driver.stop("d", 50) == {"ok": True, "stopped": False}
        assert broken.state == "CANCELED" and broken.condition == "FAILURE_STOPPING_FLOW"
        assert "d" not in driver.RUNS
        assert driver.stop("missing", 10) == {"ok": True, "stopped": True}
    finally:
        driver.RUNS.clear()


# End to end: real client, bridge and Livy client --------------------------------------


def test_sql_and_python_pipeline_registers_on_a_fabric_free_clone(
    remote: SimpleNamespace, tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    spec = project(tmp_path, SQL, PYTHON)
    fake = remote.remote
    with session() as spark:
        run_pipeline(spark, spec)
        diagnostics = remote.bridges[-1]._service.pipeline_diagnostics
    printed = capsys.readouterr().out
    assert "Flow dbo.mv is RUNNING." in printed and "Flow `sales`.`st` has COMPLETED." in printed
    assert "Run is COMPLETED." in printed and "enc" not in printed
    assert fake.fabric_parsed == []  # No pipeline SQL reached Fabric's parser layer.
    graph = fake.graphs[-1]
    assert (graph["catalog"], graph["database"]) == ("spark_catalog", DEFAULT)
    assert [kind for kind, _ in graph["statements"]] == [
        "SetNamespaceCommand", "CreateStreamingTableAsSelect", "CreateFlowCommand",
        "SetCommand", "CreateMaterializedViewAsSelect", "CreateView",
    ]
    texts = [origin[2][1] for _, origin in graph["statements"]]
    assert texts[0] == f"USE SCHEMA `{ENC['sales']}`"
    assert texts[4] == (f"CREATE MATERIALIZED VIEW `{ENC['gold']}`.mv AS SELECT count(*) AS n "
                        "FROM sales.st")
    assert texts[5] == f"CREATE VIEW `{DEFAULT}`.v AS SELECT n FROM gold.mv"
    origin = graph["statements"][2][1]
    assert origin[3:5] == (("Some", 4), ("Some", 105))
    assert graph["outputs"] == [
        (pipelines.OutputType.MATERIALIZED_VIEW, (ENC["gold"], "pmv")),
        (pipelines.OutputType.TABLE, ("pst",)),
        (pipelines.OutputType.TABLE, (ENC["sales"], "st2")),
        (pipelines.OutputType.TEMPORARY_VIEW, ("tv",)),
        (pipelines.OutputType.SINK, ("snk",)),
    ]
    assert [(flow[0], flow[1]) for flow in graph["flows"]] == [
        ((ENC["gold"], "pmv"), (ENC["gold"], "pmv")), (("pst",), ("pst",)),
        (("to_st2",), (ENC["sales"], "st2")), (("tv",), ("tv",)), (("to_sink",), ("snk",)),
    ]
    assert fake.planned[0].sql.query == "SELECT * FROM gold.mv"
    assert fake.planned[1].sql.query == "SELECT id FROM STREAM(sales.st) WHERE id > 1"
    assert fake.planned[2].read.named_table.unparsed_identifier == "dbo.src"
    assert graph["storage"] == f"abfss://{WS}@onelake/{LH}/Files/sdp_storage"
    assert (graph["refresh"], graph["full"]) == ("AllTables", "NoTables")
    assert graph["active"] is fake.clones[-1] and fake.active is fake.main
    assert fake.main.state.parser.jclass.name.endswith("PredictParser")
    assert type(fake.clones[-1].state.parser).__name__ == "EncodingParser"
    assert diagnostics[-1]["parsers"] == ["PredictParser", "DeltaSqlParser", "SparkSqlParser"]
    assert diagnostics[-1]["truncate"] is True and diagnostics[-1]["truncations"] == 0
    assert remote.started


def test_refresh_truncates_in_place_only_while_fabric_needs_the_rewrite(
    remote: SimpleNamespace, tmp_path: Path,
) -> None:
    spec = project(tmp_path, "CREATE MATERIALIZED VIEW mv AS SELECT 1 AS id;")
    fake = remote.remote
    with session() as spark:
        run_pipeline(spark, spec)
        fake.script = [[("RunProgress", "COMPLETED", "INFO", "Run is COMPLETED.", None)]]
        run_pipeline(spark, spec, full_refresh=["mv"], refresh=["dbo.st"])
        service = remote.bridges[-1]._service
        assert service.pipeline_diagnostics[-1]["truncations"] == 2
        truncates = [text for text in fake.parsed if text.startswith("TRUNCATE")]
        assert truncates == [f"TRUNCATE TABLE `{DEFAULT}`.`mv`", f"TRUNCATE TABLE `{DEFAULT}`.`st`"]
        graph = fake.graphs[-1]
        assert graph["full"].tableNames() == {("spark_catalog", DEFAULT, "mv")}
        assert graph["refresh"].tableNames() == {("spark_catalog", DEFAULT, "st")}
        with pytest.raises(PySparkException, match="cannot overlap"):
            run_pipeline(spark, spec, full_refresh=["mv"], refresh=["dbo.mv"])
        # A fixed runtime: the probe reports no re-encoding and nothing is rewritten.
        driver_module = fake.namespace["_fabric_sdp"]
        driver_module._TRUNCATE_BUG.clear()
        fake.truncate_bug = False
        fake.script = [[("RunProgress", "COMPLETED", "INFO", "Run is COMPLETED.", None)]]
        run_pipeline(spark, spec, full_refresh_all=True)
        assert service.pipeline_diagnostics[-1] | {"run": None} == {
            **service.pipeline_diagnostics[-1], "run": None, "truncate": False, "truncations": 0,
        }
        assert fake.parsed[-1] == f"TRUNCATE TABLE `spark_catalog`.`{DEFAULT}`.`st`"
        assert (fake.graphs[-1]["refresh"], fake.graphs[-1]["full"]) == ("NoTables", "AllTables")


def test_events_stream_before_the_run_completes(remote: SimpleNamespace) -> None:
    from pyspark.pipelines.spark_connect_graph_element_registry import (
        SparkConnectGraphElementRegistry,
    )
    from pyspark.pipelines.spark_connect_pipeline import create_dataflow_graph, start_run

    fake = remote.remote
    fake.script = [
        [("FlowProgress", "RUNNING", "INFO", "first", None)],
        [("RunProgress", "COMPLETED", "INFO", "Run is COMPLETED.", None)],
    ]
    fake.gate = threading.Event()
    with session() as spark:
        graph_id = create_dataflow_graph(spark, None, None, None)  # type: ignore[arg-type]
        SparkConnectGraphElementRegistry(spark, graph_id).register_sql(  # type: ignore[arg-type]
            "CREATE MATERIALIZED VIEW mv AS SELECT 1 AS id", Path("p.sql"),
        )
        results = start_run(spark, graph_id, None, False, None, False, "Files/x")  # type: ignore[arg-type]
        first = next(results)
        assert first["pipeline_event_result"].event.message == "first"
        fake.gate.set()
        rest = list(results)
    assert rest[0]["pipeline_event_result"].event.message == "Run is COMPLETED."
    assert "pipeline_command_result" in rest[-1]


def test_failures_are_sanitized_unless_full_detail_is_requested(
    remote: SimpleNamespace, tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    spec = project(tmp_path, "CREATE MATERIALIZED VIEW mv AS SELECT missing FROM dbo.src;")
    fake = remote.remote
    secret = Throwable("AnalysisException", "UNRESOLVED_COLUMN.WITH_SUGGESTION",
                       Throwable("SparkException", "lower-case not a condition"))
    script = [
        ("FlowProgress", "FAILED", "ERROR", "Failed to resolve flow: 'mv'.", secret),
        ("RunProgress", "FAILED", "ERROR", "Pipeline execution failed.", secret),
    ]
    fake.script = [list(script)]
    with session() as spark:
        with pytest.raises(PySparkException) as error:
            run_pipeline(spark, spec)
        assert "run failed (AnalysisException) [UNRESOLVED_COLUMN.WITH_SUGGESTION]" in str(
            error.value,
        )
        assert "pipeline_error_detail='full'" in str(error.value)
        printed = capsys.readouterr().out
        assert "Failed to resolve flow: 'mv'. (AnalysisException) " \
               "[UNRESOLVED_COLUMN.WITH_SUGGESTION]" in printed
        assert "4242" not in printed + str(error.value)
        fake.register_error = JavaError("TABLE_OR_VIEW_NOT_FOUND")
        with pytest.raises(PySparkException) as rejected:
            run_pipeline(spark, spec)
        assert "graph registration failed (AnalysisException) [TABLE_OR_VIEW_NOT_FOUND]" in str(
            rejected.value,
        )
        assert "secret" not in str(rejected.value)
        fake.register_error = None
        fake.wrong_plan = True
        with pytest.raises(PySparkException, match="did not parse to its validated"):
            run_pipeline(spark, spec)
        fake.wrong_plan = False
        fake.start_error = JavaError("TABLE_OR_VIEW_NOT_FOUND", "TableMaterializationException")
        with pytest.raises(PySparkException, match=r"\(TableMaterializationException\) "
                                                   r"\[TABLE_OR_VIEW_NOT_FOUND\]"):
            run_pipeline(spark, spec)
        fake.start_error = None
        run_pipeline(spark, spec, dry=True)  # The client stays usable after failures.
    fake.script = [list(script)]
    with session(pipeline_error_detail="full") as spark:
        with pytest.raises(PySparkException) as error:
            run_pipeline(spark, spec)
        printed = capsys.readouterr().out
        assert "Error: secret detail 4242" in printed and "secret detail 4242" in str(error.value)
        fake.register_error = JavaError("TABLE_OR_VIEW_NOT_FOUND")
        with pytest.raises(PySparkException, match="remote detail with secret literal|secret"):
            run_pipeline(spark, spec)


def test_worst_case_full_detail_fits_and_keeps_the_client_usable(
    remote: SimpleNamespace, tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    worst = "\x01" * FULL_MESSAGE_BYTES
    spec = project(tmp_path, "CREATE MATERIALIZED VIEW mv AS SELECT 1 AS id;")
    fake = remote.remote
    failure = Throwable("SparkException", "X", message=worst)
    fake.script = [[
        ("FlowProgress", "FAILED", "ERROR", worst, failure),
        ("FlowProgress", "FAILED", "ERROR", worst, failure),
        ("RunProgress", "FAILED", "ERROR", worst, failure),
    ]]
    with session(pipeline_error_detail="full", max_result_bytes=MIN_PIPELINE_RESULT_BYTES) as spark:
        with pytest.raises(PySparkException, match="run failed"):
            run_pipeline(spark, spec)
        rejected = JavaError("TABLE_OR_VIEW_NOT_FOUND")
        rejected.java_exception = Invocation(Throwable("AnalysisException", "X", message=worst))
        fake.register_error = rejected
        with pytest.raises(PySparkException, match="graph registration failed"):
            run_pipeline(spark, spec)
        fake.register_error = None
        run_pipeline(spark, spec, dry=True)  # Neither oversized result poisoned the client.
    capsys.readouterr()
    assert not [error for error in fake.errors if "byte limit" in error]
    with pytest.raises(ValueError, match="max_result_bytes of at least"):
        FabricConfig(WS, LH, allow_pipelines=True, max_result_bytes=MIN_PIPELINE_RESULT_BYTES - 1)


def test_start_rejections_are_typed_markers(remote: SimpleNamespace, tmp_path: Path) -> None:
    spec = project(tmp_path, "CREATE MATERIALIZED VIEW mv AS SELECT 1 AS id;")
    fake = remote.remote
    with session() as spark:
        fake.schema_enabled = False
        with pytest.raises(PySparkException, match="schema-enabled lakehouse"):
            run_pipeline(spark, spec)
        fake.schema_enabled = True
        fake.broken_parser = True
        with pytest.raises(PySparkException, match="parser extensions"):
            run_pipeline(spark, spec)
        fake.broken_parser = False
        (tmp_path / "spark-pipeline.yml").write_text(
            (tmp_path / "spark-pipeline.yml").read_text(encoding="utf-8").replace(
                "database: dbo", "database: missing",
            ), encoding="utf-8",
        )
        fake.encode = lambda parts: "bad name!"  # type: ignore[method-assign]
        with pytest.raises(PySparkException, match="schema name could not be resolved"):
            run_pipeline(spark, spec)
        assert fake.active is fake.main and fake.graphs == []


def test_python_definitions_follow_the_connector_policies(
    remote: SimpleNamespace, tmp_path: Path,
) -> None:
    udf = (
        "from pyspark import pipelines as dp\n"
        "from pyspark.sql import SparkSession, functions as F\n"
        "from pyspark.sql.types import LongType\n"
        "spark = SparkSession.active()\n"
        "plus_one = F.udf(lambda x: x + 1, LongType())\n"
        "@dp.materialized_view\n"
        "def with_udf():\n"
        "    return spark.range(3).select(plus_one('id').alias('y'))\n"
    )
    spec = project(tmp_path, "CREATE MATERIALIZED VIEW mv AS SELECT 1 AS id;", udf)
    fake = remote.remote
    with session() as spark:
        with pytest.raises(PySparkException, match="Python UDFs are unsupported"):
            run_pipeline(spark, spec)
    with session(allow_python_udfs=True) as spark:
        run_pipeline(spark, spec)
        assert fake.planned[-1].project.expressions[0].alias.expr.HasField(
            "common_inline_user_defined_function",
        )
    for body, message in (
        ("spark.sql('DROP TABLE dbo.src')", "only read queries"),
        ("spark.sql('INSERT INTO dbo.t SELECT 1')", "only read queries"),
    ):
        (tmp_path / "transformations" / "defs.py").write_text(
            "from pyspark import pipelines as dp\n"
            "from pyspark.sql import SparkSession\n"
            "spark = SparkSession.active()\n"
            "@dp.materialized_view\n"
            f"def bad():\n    return {body}\n",
            encoding="utf-8",
        )
        with session() as spark:
            with pytest.raises(PySparkException, match=message):
                run_pipeline(spark, spec)
    (tmp_path / "transformations" / "defs.py").write_text(
        "from pyspark.sql import SparkSession\n"
        "spark = SparkSession.active()\n"
        "spark.range(1).write.saveAsTable('dbo.side_effect')\n",
        encoding="utf-8",
    )
    with session() as spark:
        with pytest.raises(PySparkException, match="Pipeline definitions are declarative"):
            run_pipeline(spark, spec)
        assert spark.sql("SELECT 1 AS id") is not None  # Outside definitions, normal rules.


def test_interrupts_stop_the_run_on_the_driver_and_keep_the_session_usable(
    remote: SimpleNamespace, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    spec = project(tmp_path, "CREATE MATERIALIZED VIEW mv AS SELECT 1 AS id;")
    fake = remote.remote
    fake.script = [[("FlowProgress", "RUNNING", "INFO", "running", None)]]
    with session() as spark:
        done: list[BaseException] = []

        def run() -> None:
            try:
                run_pipeline(spark, spec)
            except BaseException as error:  # noqa: BLE001 - the test inspects it
                done.append(error)

        worker = threading.Thread(target=run)
        worker.start()
        deadline = time.monotonic() + 10
        while not fake.executions and time.monotonic() < deadline:
            time.sleep(0.02)
        assert spark.interruptAll() != []
        worker.join(10)
        assert fake.stopped == 1 and "interrupted and stopped on the Fabric driver" in str(done[0])
        fake.script = [[("FlowProgress", "RUNNING", "INFO", "running", None)]]
        import pyspark.pipelines.spark_connect_pipeline as client

        def interrupted(results: Iterator[Any]) -> None:
            next(iter(results))
            raise KeyboardInterrupt

        original = client.handle_pipeline_events
        monkeypatch.setattr(client, "handle_pipeline_events", interrupted)
        with pytest.raises(KeyboardInterrupt):
            run_pipeline(spark, spec)
        assert fake.stopped == 2 and not fake.namespace["_fabric_sdp"].RUNS
        monkeypatch.setattr(client, "handle_pipeline_events", original)
        run_pipeline(spark, spec, dry=True)


def test_pipelines_require_the_opt_in_before_any_livy_call(
    remote: SimpleNamespace, tmp_path: Path,
) -> None:
    spec = project(tmp_path, "CREATE MATERIALIZED VIEW mv AS SELECT 1 AS id;")
    with session(allow_pipelines=False) as spark:
        with pytest.raises(UnsupportedOperationError, match="allow_pipelines=True"):
            run_pipeline(spark, spec)
        from pyspark.pipelines.spark_connect_pipeline import create_dataflow_graph

        with pytest.raises(PySparkException, match="allow_pipelines=True on a dedicated"):
            create_dataflow_graph(spark, None, None, None)  # type: ignore[arg-type]
        with pytest.raises(PySparkException, match="Silent configuration"):
            spark.conf._set_all(  # type: ignore[attr-defined]
                configs={"spark.sql.connect.serverStacktrace.enabled": "false"}, silent=True,
            )
        with pytest.raises(PySparkException, match="malformed materialized lake view"):
            spark.sql("CREATE MATERIALIZED VIEW mv AS SELECT 1").collect()
    assert remote.transport.calls == []


def test_interrupt_stop_failure_is_reported_not_silently_swallowed(
    remote: SimpleNamespace, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import pyspark.pipelines.spark_connect_pipeline as client

    spec = project(tmp_path, "CREATE MATERIALIZED VIEW mv AS SELECT 1 AS id;")
    fake = remote.remote
    fake.script = [[("FlowProgress", "RUNNING", "INFO", "running", None)]]

    def interrupted(results: Iterator[Any]) -> None:
        next(iter(results))
        raise KeyboardInterrupt

    def failed_stop() -> list[str]:
        raise RuntimeError("driver stop request failed")

    with session() as spark:
        monkeypatch.setattr(client, "handle_pipeline_events", interrupted)
        monkeypatch.setattr(spark, "interruptAll", failed_stop)
        with pytest.raises(FabricSparkError, match="stop was not confirmed") as caught:
            run_pipeline(spark, spec)
        assert isinstance(caught.value.__cause__, RuntimeError)
        assert fake.stopped == 0


def test_checked_in_sdp_project_uses_real_client_registration(
    remote: SimpleNamespace, capsys: pytest.CaptureFixture[str],
) -> None:
    spec = Path(__file__).resolve().parents[1] / "examples" / "sdp_pipeline" / "spark-pipeline.yml"
    with session() as spark:
        run_pipeline(spark, spec, dry=True)
        assert remote.remote.planned
        assert remote.remote.stopped == 0
    capsys.readouterr()


def test_cli_session_bootstrap_gaps_are_closed_with_the_opt_in(remote: SimpleNamespace) -> None:
    with session() as spark:
        spark.conf._set_all(  # type: ignore[attr-defined]
            configs={"spark.sql.connect.serverStacktrace.enabled": "false"}, silent=True,
        )
        cases: tuple[dict[str, str | int | bool], ...] = (
            {"spark.sql.shuffle.partitions": "4"},
            {"spark.sql.connect.serverStacktrace.enabled": "maybe"},
        )
        for configs in cases:
            with pytest.raises(PySparkException, match="Silent configuration"):
                spark.conf._set_all(configs=configs, silent=True)  # type: ignore[attr-defined]
        with pytest.raises(PySparkException, match="run only inside a pipeline"):
            spark.sql("CREATE STREAMING TABLE st AS SELECT * FROM STREAM(src)").collect()
        with pytest.raises(UnsupportedOperationError, match="requires a FabricSparkSession"):
            run_pipeline(object())
        with pytest.raises(UnsupportedOperationError, match="cannot be combined"):
            run_pipeline(spark, full_refresh_all=True, refresh=["mv"])
    assert remote.transport.calls == []


def test_close_stops_an_active_owned_run_in_band(remote: SimpleNamespace) -> None:
    config = FabricConfig(WS, LH, livy_client="custom", allow_pipelines=True,
                          session_timeout=10, execution_timeout=10, request_timeout=4,
                          poll_interval=0.01)
    client = LivyClient(config, Credential())
    graphs, graph_id = _graph("CREATE MATERIALIZED VIEW mv AS SELECT 1 AS id")
    remote.remote.script = [[("FlowProgress", "RUNNING", "INFO", "running", None)]]
    run = client.start_pipeline(graphs.compile_start(
        pipelines.PipelineCommand.StartRun(dataflow_graph_id=graph_id, storage="Files/x"),
        default_schema=None,
    ))["run"]
    polled = client.pipeline_command(PipelineControl("poll", run, 0, 0))
    assert [item["message"] for item in polled["events"]] == ["running"] and not polled["done"]
    with pytest.raises(UnsupportedOperationError, match="Unknown pipeline run"):
        client.pipeline_command(PipelineControl("poll", "00000000-0000-4000-8000-000000000000"))
    client.close()
    assert any("_fabric_sdp.stop(None" in code for code in remote.remote.codes)
    assert client._pipeline_runs == set() and remote.remote.stopped == 1
    assert remote.transport.calls[-1] == ("DELETE", "/sessions/owned")


def test_one_active_run_per_session_and_a_bounded_run_count(remote: SimpleNamespace) -> None:
    config = FabricConfig(WS, LH, livy_client="custom", allow_pipelines=True,
                          session_timeout=10, execution_timeout=10, poll_interval=0.01)
    client = LivyClient(config, Credential())
    graphs, graph_id = _graph("CREATE MATERIALIZED VIEW mv AS SELECT 1 AS id")
    command = pipelines.PipelineCommand.StartRun(dataflow_graph_id=graph_id, storage="Files/x")
    remote.remote.script = [[("FlowProgress", "RUNNING", "INFO", "running", None)]]
    client.start_pipeline(graphs.compile_start(command, default_schema=None))
    with pytest.raises(FabricRemoteError, match="still active"):
        client.start_pipeline(graphs.compile_start(command, default_schema=None))
    installed = remote.remote.namespace["_fabric_sdp"]
    installed.RUNS.clear()
    installed.STARTED[0] = 32
    with pytest.raises(FabricRemoteError, match="limit of 32"):
        client.start_pipeline(graphs.compile_start(command, default_schema=None))
    sources = [code for code in remote.remote.codes if "exec(compile(" in code]
    assert len(sources) == 3 and len(remote.remote.codes) == 3
    client.close()


# spark-pipelines command ---------------------------------------------------------------


def test_console_script_runs_and_stops_its_own_session(
    remote: SimpleNamespace, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    spec = project(tmp_path, "CREATE MATERIALIZED VIEW mv AS SELECT 1 AS id;")
    created: list[dict[str, Any]] = []

    class Factory(FabricSparkSession):
        def __init__(self, **options: Any) -> None:
            created.append(options)
            super().__init__(**{
                **options, "livy_client": "custom", "session_timeout": 10,
                "execution_timeout": 2, "request_timeout": 5, "poll_interval": 0.01,
            })

    monkeypatch.setattr("fabric.spark.livy.connect.session.FabricSparkSession", Factory)
    monkeypatch.chdir(tmp_path)
    (tmp_path / ".env").write_text(f"FABRIC_WORKSPACE_ID={WS}\nFABRIC_LAKEHOUSE_ID={LH}\n",
                                   encoding="utf-8")
    monkeypatch.delenv("FABRIC_WORKSPACE_ID", raising=False)
    monkeypatch.delenv("FABRIC_LAKEHOUSE_ID", raising=False)
    arguments = ["run", "--full-refresh", "mv", "--pipeline-error-detail", "full"]
    assert pipeline_cli.main(arguments) == 0
    assert created[-1]["workspace_id"] == WS and created[-1]["allow_pipelines"] is True
    assert created[-1]["pipeline_error_detail"] == "full"
    assert created[-1]["authentication"] == "azure-cli"
    assert remote.transport.calls[-1] == ("DELETE", "/sessions/owned")
    assert "Run is COMPLETED." in capsys.readouterr().out
    assert pipeline_cli.main(["dry-run", "--spec", str(spec)]) == 0
    assert pipeline_cli.main(["run", "--full-refresh-all", "--refresh", "mv"]) == 1
    assert "cannot be combined with --refresh" in capsys.readouterr().err
    assert pipeline_cli.main(["run", "--spec", str(tmp_path / "missing.yml")]) == 1
    monkeypatch.setattr(pipeline_cli, "run_pipeline", lambda *a, **k: (_ for _ in ()).throw(
        KeyboardInterrupt(),
    ))
    assert pipeline_cli.main(["run"]) == 130
    (tmp_path / ".env").unlink()
    monkeypatch.delenv("FABRIC_WORKSPACE_ID", raising=False)
    assert pipeline_cli.main(["run"]) == 1
    assert "FABRIC_WORKSPACE_ID" in capsys.readouterr().err
    with pytest.raises(SystemExit):
        pipeline_cli.main(["run", "--authentication", "client-secret"])


def test_console_script_init_targets_lakehouse_storage(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.chdir(tmp_path)
    assert pipeline_cli.main(["init", "--name", "demo"]) == 0
    spec = (tmp_path / "demo" / "spark-pipeline.yml").read_text(encoding="utf-8")
    assert "storage: Files/spark-pipelines/demo" in spec and "file://" not in spec
    assert not (tmp_path / "demo" / "pipeline-storage").exists()
    assert (tmp_path / "demo" / "transformations").is_dir()
    assert "spark-pipelines run" in capsys.readouterr().out
    assert pipeline_cli.main(["init", "--name", "demo"]) == 1
    assert pipeline_cli.main(["init", "--name", "../escape"]) == 1
