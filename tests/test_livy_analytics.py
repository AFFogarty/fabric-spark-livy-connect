"""Run generated classic PySpark workloads locally with real Arrow and fake Livy."""

import base64
import io
import json
import re
from contextlib import redirect_stdout
from dataclasses import replace
from types import SimpleNamespace
from typing import Any

import pyarrow as pa
import pytest
import requests
from pyspark.errors import PySparkException
from pyspark.sql.connect.session import SparkSession
from pyspark.sql.pandas.types import to_arrow_schema
from pyspark.sql.types import IntegerType, NullType, StructField, StructType
from test_livy import Response, ready
from test_livy import setup as setup
from test_results import typed_fixture

from fabric.spark.livy.connect.bridge import LocalBridge
from fabric.spark.livy.connect.dataframe import DataFramePreview
from fabric.spark.livy.connect.errors import (
    FabricLivyError,
    FabricResultError,
    FabricUnknownOutcomeError,
)
from fabric.spark.livy.connect.livy import LivyClient

PLAN = DataFramePreview(("from math import floor", "_df0 = spark.table('example')"), "_df0")


class Frame:
    def __init__(self, schema: StructType, rows: list[dict[str, Any]]) -> None:
        self.schema = schema
        self.rows = rows
        self.limits: list[int] = []
        self.collected = False
        self.isStreaming = False
        self._jdf = SimpleNamespace(
            schema=lambda: SimpleNamespace(treeString=lambda: "root\n |-- x: integer\n"),
            queryExecution=lambda: "query-execution",
        )

    def limit(self, rows: int) -> "Frame":
        self.limits.append(rows)
        return self

    def _collect_as_arrow(self) -> Any:
        self.collected = True
        table = pa.Table.from_pylist(
            self.rows[:self.limits[-1]], schema=to_arrow_schema(self.schema),
        )
        return table.to_batches(max_chunksize=1)

    def isLocal(self) -> bool:
        return True

    def inputFiles(self) -> list[str]:
        return ["abfss://example/é.parquet"]


class RuntimeConfig:
    def __init__(self) -> None:
        self.values = {"zone": "UTC"}
        self.registered = {
            "spark.sql.session.timeZone": "Etc/UTC",
            "spark.sql.execution.arrow.pyspark.selfDestruct.enabled": "false",
            "spark.sql.execution.pandas.structHandlingMode": "legacy",
        }
        self.calls: list[tuple[str, tuple[str | None, ...]]] = []

    def get(self, key: str, *default: str | None) -> str | None:
        assert len(default) <= 1
        self.calls.append((key, default))
        if key in self.values:
            return self.values[key]
        if default:
            return default[0]
        if key in self.registered:
            return self.registered[key]
        raise KeyError("Unknown runtime configuration")


def fake_spark(frame: Frame) -> Any:
    return SimpleNamespace(
        table=lambda name: frame, version="3.5.5",
        _jvm=SimpleNamespace(PythonSQLUtils=SimpleNamespace(
            explainString=lambda qe, mode: f"{mode}: {qe}",
        )),
        conf=RuntimeConfig(),
    )


def remote(spark: Any) -> Any:
    def execute(transport: Any) -> Response:
        output = io.StringIO()
        namespace = {"spark": spark}
        with redirect_stdout(output):
            exec(compile(transport.last_code, "<remote>", "exec"), namespace)
        assert "_fabric_operation" not in namespace
        assert "_df0" not in namespace
        return Response({
            "state": "available",
            "output": {"status": "ok", "data": {"text/plain": output.getvalue()}},
        })
    return execute


def test_collect_uses_classic_arrow_with_bounded_rows(setup: Any) -> None:
    schema, rows = typed_fixture()
    frame = Frame(schema, rows)
    ready(setup, remote(fake_spark(frame)))
    result = setup.client.collect_dataframe(PLAN)
    assert frame.limits == [setup.config.max_result_rows + 1]
    assert result.schema == schema
    assert result.row_count == len(rows)
    assert pa.ipc.open_stream(result.arrow).read_all().to_pylist() == rows
    assert "pyspark.sql.connect" not in setup.transport.last_code
    assert setup.client._successful_preview


def test_generated_collection_supports_spark_35_arrow_helper_signature(
    setup: Any, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import pyspark.sql.pandas.types as arrow_types

    def spark_35_to_arrow_schema(schema: StructType) -> Any:
        return to_arrow_schema(schema)

    monkeypatch.setattr(arrow_types, "to_arrow_schema", spark_35_to_arrow_schema)
    frame = Frame(StructType([StructField("x", IntegerType())]), [{"x": 1}])
    ready(setup, remote(fake_spark(frame)))
    assert setup.client.collect_dataframe(PLAN).row_count == 1


@pytest.mark.parametrize("schema", [
    StructType([]), StructType([StructField("null", NullType())]),
    StructType([StructField("x", IntegerType(), False)]),
])
def test_collect_empty_result_uses_spark_schema(setup: Any, schema: StructType) -> None:
    frame = Frame(schema, [])
    ready(setup, remote(fake_spark(frame)))
    result = setup.client.collect_dataframe(PLAN)
    assert result.row_count == 0
    assert pa.ipc.open_stream(result.arrow).schema == to_arrow_schema(schema)
    batches = list(pa.ipc.open_stream(result.arrow))
    assert len(batches) == 1
    assert batches[0].num_rows == 0
    assert batches[0].schema == to_arrow_schema(schema)


def test_zero_column_result_preserves_nonzero_row_count(setup: Any) -> None:
    frame = Frame(StructType([]), [])
    frame._collect_as_arrow = lambda: [  # type: ignore[method-assign]
        pa.RecordBatch.from_struct_array(pa.array([{}, {}], type=pa.struct([]))),
    ]
    ready(setup, remote(fake_spark(frame)))
    result = setup.client.collect_dataframe(PLAN)
    assert result.schema == StructType([])
    assert result.row_count == 2
    assert pa.ipc.open_stream(result.arrow).read_all().num_rows == 2


def test_collection_normalizes_remote_timestamp_timezone_without_changing_values(
    setup: Any,
) -> None:
    from datetime import UTC, datetime

    from pyspark.sql.types import TimestampType

    schema = StructType([StructField("x", TimestampType())])
    instant = datetime(2020, 1, 1, 12, tzinfo=UTC)
    frame = Frame(schema, [])
    frame._collect_as_arrow = lambda: [  # type: ignore[method-assign]
        pa.RecordBatch.from_arrays(
            [pa.array([instant], type=pa.timestamp("us", tz="America/Los_Angeles"))],
            names=["x"],
        ),
    ]
    ready(setup, remote(fake_spark(frame)))
    result = setup.client.collect_dataframe(PLAN)
    table = pa.ipc.open_stream(result.arrow).read_all()
    assert table.schema.field("x").type == pa.timestamp("us", tz="UTC")
    assert table.to_pylist() == [{"x": instant}]


def test_case_sensitive_and_duplicate_field_names_are_preserved(setup: Any) -> None:
    schema = StructType([
        StructField("A", IntegerType()), StructField("a", IntegerType()),
        StructField("duplicate", IntegerType()), StructField("duplicate", IntegerType()),
        StructField("nested", StructType([
            StructField("X", IntegerType()), StructField("X", IntegerType()),
        ])),
    ])
    arrow_schema = to_arrow_schema(schema)
    arrays = [pa.array([i], type=pa.int32()) for i in range(4)]
    arrays.append(pa.StructArray.from_arrays(
        [pa.array([4], type=pa.int32()), pa.array([5], type=pa.int32())],
        fields=list(arrow_schema.field("nested").type),
    ))
    batch = pa.RecordBatch.from_arrays(arrays, schema=arrow_schema)
    frame = Frame(schema, [])
    frame._collect_as_arrow = lambda: [batch]  # type: ignore[method-assign]
    ready(setup, remote(fake_spark(frame)))
    result = setup.client.collect_dataframe(PLAN)
    assert result.schema == schema
    actual = next(iter(pa.ipc.open_stream(result.arrow)))
    assert actual.schema == arrow_schema
    for index in range(4):
        assert actual.column(index).to_pylist() == [index]
    assert actual.column(4).field(0).to_pylist() == [4]
    assert actual.column(4).field(1).to_pylist() == [5]


@pytest.mark.parametrize(("message", "limit"), [
    ("Fabric result exceeds the configured row limit", "max_result_rows"),
    ("Fabric result exceeds the configured byte limit", "max_result_bytes"),
    ("Fabric schema exceeds the configured byte limit", "max_result_bytes"),
    ("Fabric Arrow stream exceeds the configured byte limit", "max_result_bytes"),
])
@pytest.mark.parametrize("state", ["available", "error"])
def test_controlled_remote_overflow_has_explicit_safe_error(
    setup: Any, message: str, limit: str, state: str,
) -> None:
    ready(setup, Response({
        "state": state,
        "output": {
            "status": "error", "ename": "ValueError", "evalue": message,
            "traceback": ["private remote values must not appear"],
        },
    }))
    with pytest.raises(FabricResultError, match=limit) as error:
        setup.client.collect_dataframe(PLAN)
    assert "private" not in str(error.value)
    assert not setup.client._failed
    assert setup.transport.methods() == ["POST", "GET", "POST", "GET"]
    frame = Frame(StructType([StructField("x", IntegerType())]), [{"x": 1}])
    setup.transport.events.extend([
        Response({"state": "idle"}), Response({"id": 1}), remote(fake_spark(frame)),
    ])
    assert setup.client.collect_dataframe(PLAN).row_count == 1
    assert not setup.client._uncertain
    assert not setup.client._recovery_pending
    assert sum(url.endswith("/sessions") for _, url, _ in setup.transport.calls) == 1


def test_real_client_can_collect_after_read_limit_rejection(setup: Any) -> None:
    frame = Frame(StructType([StructField("x", IntegerType())]), [{"x": 1}])
    spark_runtime = fake_spark(frame)
    spark_runtime.sql = lambda query: frame
    ready(setup, Response({
        "state": "available",
        "output": {
            "status": "error", "ename": "ValueError",
            "evalue": "Fabric result exceeds the configured row limit",
        },
    }), Response({"state": "idle"}), Response({"id": 1}),
        remote(spark_runtime), Response({"state": "idle"}), Response({"id": 2}),
        remote(spark_runtime), Response({}))
    bridge = LocalBridge(setup.client, setup.config)
    spark = SparkSession(bridge.connection)
    try:
        with pytest.raises(PySparkException, match="max_result_rows"):
            spark.range(15000).collect()
        assert spark.sql("SELECT 1 AS x").collect()[0].x == 1
    finally:
        spark.stop()
        bridge.close()
    assert not setup.transport.events
    assert setup.transport.methods().count("POST") == 4


@pytest.mark.parametrize("bad", [
    "running", "missing-state", "statement-truncated", "output-truncated",
    "statement-isTruncated", "output-isTruncated", "metadata",
])
def test_incomplete_or_non_limit_errors_still_poison_client(setup: Any, bad: str) -> None:
    output: dict[str, Any] = {
        "status": "error", "ename": "ValueError",
        "evalue": "Fabric result exceeds the configured row limit",
    }
    statement: dict[str, Any] = {"state": "available", "output": output}
    if bad == "running":
        statement["state"] = "running"
    elif bad == "missing-state":
        statement.pop("state")
    elif bad == "metadata":
        output["evalue"] = "Fabric catalog metadata is invalid"
    else:
        container, key = bad.split("-")
        (statement if container == "statement" else output)[key] = True
    ready(setup, Response(statement))
    with pytest.raises(FabricResultError):
        setup.client.collect_dataframe(PLAN)
    assert setup.client._failed
    with pytest.raises(FabricLivyError, match="prior operation failed"):
        setup.client.collect_dataframe(PLAN)
    assert setup.transport.methods() == ["POST", "GET", "POST", "GET"]


@pytest.mark.parametrize("message", [
    "Fabric result exceeds the configured row limit",
    "Fabric result exceeds the configured byte limit",
    "Fabric schema exceeds the configured byte limit",
    "Fabric Arrow stream exceeds the configured byte limit",
])
def test_write_result_limit_remains_uncertain_and_never_replayed(
    setup: Any, message: str,
) -> None:
    ready(setup, Response({
        "state": "available",
        "output": {"status": "error", "ename": "ValueError", "evalue": message},
    }))
    with pytest.raises(FabricUnknownOutcomeError, match="write outcome"):
        setup.client.execute_sql_write("INSERT INTO target SELECT 1")
    with pytest.raises(FabricUnknownOutcomeError, match="prior operation"):
        setup.client.execute_sql_write("INSERT INTO target SELECT 1")
    assert setup.transport.methods() == ["POST", "GET", "POST", "GET"]


def test_remote_error_near_controlled_message_remains_redacted(setup: Any) -> None:
    ready(setup, Response({
        "state": "available",
        "output": {
            "status": "error", "ename": "ValueError",
            "evalue": "Fabric result exceeds the configured row limit: private values",
        },
    }))
    with pytest.raises(FabricLivyError) as error:
        setup.client.collect_dataframe(PLAN)
    assert "private" not in str(error.value)


def test_remote_collection_never_truncates_rows(setup: Any) -> None:
    setup.client._config = replace(setup.config, max_result_rows=1)
    frame = Frame(StructType([StructField("x", IntegerType())]), [{"x": 1}, {"x": 2}])
    output = io.StringIO()
    with redirect_stdout(output), pytest.raises(ValueError, match="row limit"):
        exec(setup.client._collect_code(PLAN, "nonce"), {"spark": fake_spark(frame)})
    assert frame.limits == [2]
    assert output.getvalue() == ""


@pytest.mark.parametrize("max_bytes", [1, 200, 500])
def test_remote_collection_enforces_stream_and_envelope_byte_limit(
    setup: Any, max_bytes: int,
) -> None:
    setup.client._config = replace(setup.config, max_result_bytes=max_bytes)
    frame = Frame(StructType([StructField("x", IntegerType())]), [{"x": 1}])
    output = io.StringIO()
    with redirect_stdout(output), pytest.raises(ValueError, match="byte limit"):
        exec(setup.client._collect_code(PLAN, "nonce"), {"spark": fake_spark(frame)})
    assert output.getvalue() == ""


@pytest.mark.parametrize(("kind", "expected"), [
    ("schema", '{"fields":[{"metadata":{},"name":"x","nullable":true,"type":"integer"}],'
               '"type":"struct"}'),
    ("tree_string", "root\n |-- x: integer\n"),
    ("is_local", "true"), ("is_streaming", "false"),
    ("input_files", '["abfss://example/\\u00e9.parquet"]'),
    ("spark_version", "3.5.5"),
])
def test_analysis_uses_remote_classic_dataframe_without_collecting(
    setup: Any, kind: str, expected: str,
) -> None:
    frame = Frame(StructType([StructField("x", IntegerType())]), [])
    ready(setup, remote(fake_spark(frame)))
    assert setup.client.analyze_dataframe(PLAN, kind) == expected
    assert not frame.collected


@pytest.mark.parametrize("level", [None, 0, 1, 3])
def test_schema_tree_level_is_passed_only_when_supplied(setup: Any, level: int | None) -> None:
    observed: list[tuple[int, ...]] = []

    def tree_string(*args: int) -> str:
        observed.append(args)
        return "root\n"

    frame = Frame(StructType([]), [])
    frame._jdf.schema = lambda: SimpleNamespace(treeString=tree_string)
    ready(setup, remote(fake_spark(frame)))
    assert setup.client.analyze_dataframe(PLAN, "tree_string", level=level) == "root\n"
    assert observed == [() if level is None else (level,)]


@pytest.mark.parametrize("level", [-1, True, 2**31, "1"])
def test_invalid_schema_tree_level_fails_before_network(setup: Any, level: Any) -> None:
    with pytest.raises(ValueError):
        setup.client.analyze_dataframe(PLAN, "tree_string", level=level)
    assert setup.transport.calls == []


@pytest.mark.parametrize("mode", ["simple", "extended", "codegen", "cost", "formatted"])
def test_explain_uses_python_sql_utils(setup: Any, mode: str) -> None:
    frame = Frame(StructType([]), [])
    ready(setup, remote(fake_spark(frame)))
    assert setup.client.analyze_dataframe(PLAN, "explain", mode) == f"{mode}: query-execution"


def test_configs_returns_remote_values_and_defaults(setup: Any) -> None:
    ready(setup, remote(fake_spark(Frame(StructType([]), []))))
    assert setup.client.get_configs((
        ("zone", "not-used"), ("unknown", "fallback"), ("missing", None),
    ), use_defaults=True) == ("UTC", "fallback", None)


def test_config_get_preserves_registered_sqlconf_defaults(setup: Any) -> None:
    spark = fake_spark(Frame(StructType([]), []))
    keys = tuple(spark.conf.registered)
    ready(setup, remote(spark))
    assert setup.client.get_configs(tuple((key, None) for key in keys)) == (
        "Etc/UTC", "false", "legacy",
    )
    assert spark.conf.calls == [(key, ()) for key in keys]


@pytest.mark.parametrize("fallback", [None, "false", "legacy", "Europe/Paris"])
def test_config_get_with_default_passes_explicit_default(
    setup: Any, fallback: str | None,
) -> None:
    spark = fake_spark(Frame(StructType([]), []))
    key = "spark.sql.session.timeZone"
    ready(setup, remote(spark))
    assert setup.client.get_configs(((key, fallback),), use_defaults=True) == (fallback,)
    assert spark.conf.calls == [(key, (fallback,))]


@pytest.mark.parametrize("use_defaults", [False, True])
def test_explicit_remote_config_wins_over_registered_default_and_fallback(
    setup: Any, use_defaults: bool,
) -> None:
    spark = fake_spark(Frame(StructType([]), []))
    key = "spark.sql.session.timeZone"
    spark.conf.values[key] = "America/Los_Angeles"
    ready(setup, remote(spark))
    assert setup.client.get_configs(((key, None),), use_defaults=use_defaults) == (
        "America/Los_Angeles",
    )
    assert spark.conf.calls == [(key, (None,) if use_defaults else ())]


def test_invalid_config_default_mode_fails_before_network(setup: Any) -> None:
    with pytest.raises(ValueError):
        setup.client.get_configs((), use_defaults=1)
    assert setup.transport.calls == []


@pytest.mark.parametrize("operation", ["collect", "analysis", "config"])
def test_new_operations_never_retry_ambiguous_submission(setup: Any, operation: str) -> None:
    setup.transport.events.extend([
        Response({"id": "owned-session"}), Response({"state": "idle"}),
        requests.ConnectionError("secret"),
    ])
    call = {
        "collect": lambda: setup.client.collect_dataframe(PLAN),
        "analysis": lambda: setup.client.analyze_dataframe(PLAN, "schema"),
        "config": lambda: setup.client.get_configs((("zone", None),)),
    }[operation]
    with pytest.raises(FabricUnknownOutcomeError):
        call()
    assert setup.transport.methods() == ["POST", "GET", "POST"]
    with pytest.raises(FabricUnknownOutcomeError):
        call()
    assert len(setup.transport.calls) == 3


@pytest.mark.parametrize("bad", ["nonce", "kind", "noncanonical", "truncated", "shape"])
def test_new_operations_reject_bad_envelopes_and_poison_client(setup: Any, bad: str) -> None:
    def malformed(transport: Any) -> Response:
        match = re.search(r"FABRIC_CONFIG_BEGIN_([a-f0-9]{32})", transport.last_code)
        assert match
        nonce = "wrong" if bad == "nonce" else match[1]
        kind = "RESULT" if bad == "kind" else "CONFIG"
        data = base64.b64encode(json.dumps([1] if bad == "shape" else ["UTC"]).encode())
        if bad == "noncanonical":
            data += b"\n"
        text = f"FABRIC_{kind}_BEGIN_{nonce}\n{data.decode()}\nFABRIC_{kind}_END_{nonce}\n"
        return Response({
            "state": "available", "truncated": bad == "truncated",
            "output": {"status": "ok", "data": {"text/plain": text}},
        })

    ready(setup, malformed)
    with pytest.raises(FabricResultError):
        setup.client.get_configs((("zone", None),))
    assert not setup.client._successful_preview
    with pytest.raises(FabricLivyError, match="prior operation failed"):
        setup.client.collect_dataframe(PLAN)


def test_invalid_analysis_and_config_requests_fail_before_network(setup: Any) -> None:
    with pytest.raises(ValueError):
        setup.client.analyze_dataframe(PLAN, "unknown")
    with pytest.raises(ValueError):
        setup.client.analyze_dataframe(PLAN, "explain", "unknown")
    with pytest.raises(ValueError):
        setup.client.get_configs((("", None),))
    assert setup.transport.calls == []


def test_typed_transport_budget_accounts_for_base64(setup: Any) -> None:
    config = replace(setup.config, max_result_bytes=12_000_000)
    client = LivyClient(config, setup.credential)
    assert client._response_limit >= 6_000_000 + 4 * ((config.max_result_bytes + 2) // 3)
