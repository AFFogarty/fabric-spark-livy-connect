import json
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal
from uuid import uuid4

import grpc
import pyarrow as pa
import pytest
from pyspark.errors import PySparkException
from pyspark.sql.connect.client.core import DefaultChannelBuilder
from pyspark.sql.connect.proto import base_pb2 as pb
from pyspark.sql.connect.proto import base_pb2_grpc as rpc
from pyspark.sql.connect.session import SparkSession
from pyspark.sql.types import (
    ArrayType,
    BinaryType,
    DateType,
    DecimalType,
    LongType,
    MapType,
    StringType,
    StructField,
    StructType,
    TimestampNTZType,
    TimestampType,
)
from test_bridge import LAKEHOUSE, WORKSPACE, FakeBackend

from fabric.spark.livy.connect.bridge import LocalBridge
from fabric.spark.livy.connect.config import FabricConfig
from fabric.spark.livy.connect.dataframe import DataFramePreview
from fabric.spark.livy.connect.results import DataFrameResult


@dataclass
class AnalyticsBackend(FakeBackend):
    table: pa.Table = field(default_factory=lambda: pa.table({"id": [1, 2]}))
    schema: StructType = field(default_factory=lambda: StructType([
        StructField("id", LongType(), False, {"description": "identity"}),
    ]))
    plans: list[DataFramePreview] = field(default_factory=list)
    analyses: list[tuple[str, str, int | None]] = field(default_factory=list)
    config_calls: list[tuple[tuple[str, str | None], ...]] = field(default_factory=list)
    config_defaults: list[bool] = field(default_factory=list)
    batch_rows: int | None = None

    def collect_dataframe(self, plan: DataFramePreview) -> DataFrameResult:
        self.plans.append(plan)
        sink = pa.BufferOutputStream()
        with pa.ipc.new_stream(sink, self.table.schema) as writer:
            batches = self.table.to_batches(max_chunksize=self.batch_rows)
            if not batches:
                batches = [pa.RecordBatch.from_arrays(
                    [pa.array([], type=f.type) for f in self.table.schema],
                    schema=self.table.schema,
                )]
            for batch in batches:
                writer.write_batch(batch)
        return DataFrameResult(self.schema, sink.getvalue().to_pybytes(), self.table.num_rows)

    def analyze_dataframe(
        self, plan: DataFramePreview, kind: str, mode: str = "simple", *,
        level: int | None = None,
    ) -> str:
        self.analyses.append((kind, mode, level))
        return {
            "schema": self.schema.json(),
            "explain": f"{mode} physical plan",
            "tree_string": "root\n |-- id: long (nullable = false)\n",
            "is_local": "false",
            "is_streaming": "false",
            "input_files": json.dumps(["abfss://example/file.parquet"]),
            "spark_version": "3.5.5",
        }[kind]

    def get_configs(
        self, items: tuple[tuple[str, str | None], ...], *, use_defaults: bool = False,
    ) -> tuple[str | None, ...]:
        self.config_calls.append(items)
        self.config_defaults.append(use_defaults)
        return tuple(
            "UTC" if k == "spark.sql.session.timeZone" and not use_defaults else d
            for k, d in items
        )


@pytest.fixture
def analytics() -> Iterator[tuple[SparkSession, AnalyticsBackend]]:
    backend = AnalyticsBackend()
    bridge = LocalBridge(backend, FabricConfig(WORKSPACE, LAKEHOUSE))
    spark = SparkSession(bridge.connection)
    try:
        yield spark, backend
    finally:
        spark.stop()
        bridge.close()
        assert backend.closed


def test_collect_arrow_and_iterator(analytics: tuple[SparkSession, AnalyticsBackend]) -> None:
    spark, backend = analytics
    df = spark.sql("SELECT id FROM t")
    assert [row.id for row in df.collect()] == [1, 2]
    assert df.toArrow().to_pydict() == {"id": [1, 2]}
    assert [row.id for row in df.toLocalIterator()] == [1, 2]
    assert len(backend.plans) == 3
    assert backend.calls == []


@pytest.mark.parametrize("batch_rows", [1, 2])
def test_multiple_arrow_batches_preserve_rows_and_schema(
    analytics: tuple[SparkSession, AnalyticsBackend], batch_rows: int,
) -> None:
    spark, backend = analytics
    backend.batch_rows = batch_rows
    backend.schema = StructType([StructField("id", LongType(), True, {"label": "identity"})])
    backend.table = pa.table({"id": pa.array([1, None, 3, 4], type=pa.int64())})
    frame = spark.sql("SELECT id FROM t")
    assert [row.id for row in frame.collect()] == [1, None, 3, 4]
    assert [row.id for row in frame.toLocalIterator()] == [1, None, 3, 4]
    assert frame.toArrow().to_pydict() == {"id": [1, None, 3, 4]}
    assert frame.schema == backend.schema


@pytest.mark.parametrize("setting,expected_type", [("true", bytes), ("false", bytearray)])
def test_binary_conversion_obeys_remote_setting(
    analytics: tuple[SparkSession, AnalyticsBackend], monkeypatch: pytest.MonkeyPatch,
    setting: str, expected_type: type,
) -> None:
    spark, backend = analytics
    backend.schema = StructType([StructField("binary", BinaryType())])
    backend.table = pa.table({"binary": pa.array([b"\x00\xff", None], type=pa.binary())})
    original = backend.get_configs
    key = "spark.sql.execution.pyspark.binaryAsBytes"

    def get_configs(
        items: tuple[tuple[str, str | None], ...], *, use_defaults: bool = False,
    ) -> tuple[str | None, ...]:
        values = original(items, use_defaults=use_defaults)
        return tuple(setting if k == key else v for (k, _), v in zip(items, values, strict=True))

    monkeypatch.setattr(backend, "get_configs", get_configs)
    frame = spark.sql("SELECT binary FROM t")
    for rows in (frame.collect(), list(frame.toLocalIterator())):
        assert type(rows[0].binary) is expected_type
        assert rows[0].binary == b"\x00\xff"
        assert rows[1].binary is None
    assert any((key, "true") in call for call in backend.config_calls)


def test_schema_columns_dtypes_and_metadata(
    analytics: tuple[SparkSession, AnalyticsBackend],
) -> None:
    spark, backend = analytics
    df = spark.sql("SELECT id FROM t")
    assert df.schema == backend.schema
    assert df.columns == ["id"]
    assert df.dtypes == [("id", "bigint")]
    assert not backend.plans
    assert all(kind == "schema" for kind, _, _ in backend.analyses)


def test_analysis_methods(
    analytics: tuple[SparkSession, AnalyticsBackend], capsys: pytest.CaptureFixture[str],
) -> None:
    spark, backend = analytics
    df = spark.sql("SELECT id FROM t")
    for mode in ("simple", "extended", "codegen", "cost", "formatted"):
        df.explain(mode=mode)
        assert f"{mode} physical plan" in capsys.readouterr().out
    df.printSchema(level=1)
    assert "id: long" in capsys.readouterr().out
    spark.client._analyze("tree_string", plan=df._plan.to_proto(spark.client), level=1)
    assert ("tree_string", "simple", 1) in backend.analyses
    assert df.isLocal() is False
    assert df.isStreaming is False
    assert df.inputFiles() == ["abfss://example/file.parquet"]
    assert spark.version == "3.5.5"
    assert not backend.plans


def test_count_and_small_row_actions(analytics: tuple[SparkSession, AnalyticsBackend]) -> None:
    spark, backend = analytics
    backend.table = pa.table({"count": [2]})
    backend.schema = StructType([StructField("count", LongType(), False)])
    df = spark.sql("SELECT id FROM t")
    assert df.count() == 2
    assert ".groupBy().agg(" in backend.plans[-1].statements[-1]
    backend.table = pa.table({"id": [1]})
    backend.schema = StructType([StructField("id", LongType(), False)])
    assert df.first().id == 1
    assert df.head(1)[0].id == 1
    assert df.take(1)[0].id == 1
    assert ".limit(1)" in backend.plans[-1].statements[-1]


@pytest.mark.parametrize("empty", [False, True])
def test_pandas_and_empty_results(
    analytics: tuple[SparkSession, AnalyticsBackend], empty: bool,
) -> None:
    spark, backend = analytics
    if empty:
        backend.table = pa.table({"id": pa.array([], type=pa.int64())})
    df = spark.sql("SELECT id FROM t")
    assert df.collect() == ([] if empty else [(1,), (2,)])
    result = df.toPandas()
    assert list(result.columns) == ["id"]
    assert result["id"].tolist() == ([] if empty else [1, 2])
    assert backend.config_calls == [
        (("spark.sql.execution.pyspark.binaryAsBytes", "true"),),
        (("spark.sql.execution.arrow.pyspark.selfDestruct.enabled", "false"),),
    ]


def test_nested_temporal_decimal_and_binary_results(
    analytics: tuple[SparkSession, AnalyticsBackend],
) -> None:
    spark, backend = analytics
    nested = StructType([StructField("value", StringType())])
    backend.schema = StructType([
        StructField("amount", DecimalType(12, 2)),
        StructField("day", DateType()),
        StructField("instant", TimestampType()),
        StructField("local", TimestampNTZType()),
        StructField("binary", BinaryType()),
        StructField("array", ArrayType(LongType())),
        StructField("mapping", MapType(StringType(), LongType())),
        StructField("nested", nested),
    ])
    backend.table = pa.table({
        "amount": pa.array([Decimal("123.45"), None], type=pa.decimal128(12, 2)),
        "day": pa.array([date(2026, 9, 20), None], type=pa.date32()),
        "instant": pa.array([datetime(2026, 9, 20, 1, 2), None], type=pa.timestamp("us")),
        "local": pa.array([datetime(2026, 9, 20, 1, 2), None], type=pa.timestamp("us")),
        "binary": pa.array([b"\x00\xff", None], type=pa.binary()),
        "array": pa.array([[1, None], None], type=pa.list_(pa.int64())),
        "mapping": pa.array([[("one", 1)], None], type=pa.map_(pa.string(), pa.int64())),
        "nested": pa.array([{"value": "text"}, None], type=pa.struct([("value", pa.string())])),
    })
    df = spark.sql("SELECT * FROM t")
    rows = df.collect()
    assert rows[0].amount == Decimal("123.45")
    assert rows[0].day == date(2026, 9, 20)
    assert rows[0].local == datetime(2026, 9, 20, 1, 2)
    assert rows[0].binary == b"\x00\xff"
    assert rows[0].array == [1, None]
    assert rows[0].mapping == {"one": 1}
    assert rows[0].nested.value == "text"
    assert all(value is None for value in rows[1])
    pdf = df.toPandas()
    assert pdf["amount"][0] == Decimal("123.45")
    assert any(("spark.sql.session.timeZone", None) in c for c in backend.config_calls)
    assert any(
        ("spark.sql.execution.pandas.structHandlingMode", "legacy") in c
        for c in backend.config_calls
    )


@pytest.mark.parametrize("settings", [{"max_result_rows": 1}, {"max_result_bytes": 1}])
def test_result_limits_fail_not_truncate(settings: dict[str, int]) -> None:
    backend = AnalyticsBackend()
    bridge = LocalBridge(backend, FabricConfig(WORKSPACE, LAKEHOUSE, **settings))
    spark = SparkSession(bridge.connection)
    try:
        with pytest.raises(PySparkException, match="exceeds the configured bounds"):
            spark.sql("SELECT id FROM t").collect()
    finally:
        spark.stop()
        bridge.close()


def test_configuration_restricts_non_allowlisted_settings(
    analytics: tuple[SparkSession, AnalyticsBackend],
) -> None:
    spark, backend = analytics
    assert spark.conf.get("spark.sql.session.timeZone") == "UTC"
    with pytest.raises(PySparkException, match="allowlisted"):
        spark.conf.set("spark.sql.execution.arrow.useLargeVarTypes", "true")
    with pytest.raises(PySparkException, match="conversion settings"):
        spark.conf.get("spark.secret")
    assert len(backend.config_calls) == 1
    assert backend.config_defaults == [False]
    assert spark.conf.get("spark.sql.session.timeZone", None) is None
    assert backend.config_defaults == [False, True]


def test_dataframe_repr_reads_configuration_and_schema_without_collecting(
    analytics: tuple[SparkSession, AnalyticsBackend],
) -> None:
    spark, backend = analytics
    df = spark.sql("SELECT id FROM t")
    assert repr(df) == "DataFrame[id: bigint]"
    assert backend.config_calls == [((
        "spark.sql.repl.eagerEval.enabled", None,
    ), (
        "spark.sql.repl.eagerEval.maxNumRows", None,
    ), (
        "spark.sql.repl.eagerEval.truncate", None,
    ))]
    assert backend.config_defaults == [False]
    assert backend.plans == []
    assert backend.calls == []
    assert backend.analyses == [("schema", "simple", None)]


def test_dataframe_repr_honors_remote_eager_display_settings(
    analytics: tuple[SparkSession, AnalyticsBackend], monkeypatch: pytest.MonkeyPatch,
) -> None:
    spark, backend = analytics
    monkeypatch.setattr(
        backend, "get_configs",
        lambda items, *, use_defaults=False: ("true", "2", "4"),
    )
    repr(spark.sql("SELECT id FROM t"))
    assert backend.calls == [("SELECT id FROM t", 2, 4, False)]
    assert backend.plans == []


def test_typed_response_replay_does_not_repeat_collection() -> None:
    backend = AnalyticsBackend()
    bridge = LocalBridge(backend, FabricConfig(WORKSPACE, LAKEHOUSE))
    session = SparkSession(bridge.connection)
    channel = DefaultChannelBuilder(bridge.connection).toChannel()
    stub = rpc.SparkConnectServiceStub(channel)
    try:
        request = pb.ExecutePlanRequest(
            session_id=session.session_id, operation_id=str(uuid4()),
        )
        request.plan.root.sql.query = "SELECT id FROM t"
        first = list(stub.ExecutePlan(request))
        assert first == list(stub.ExecutePlan(request))
        assert first[0].arrow_batch.row_count == 2
        assert first[0].schema.struct.fields[0].name == "id"
        assert len(backend.plans) == 1
        reattach = pb.ReattachExecuteRequest(
            session_id=session.session_id, operation_id=request.operation_id,
        )
        assert list(stub.ReattachExecute(reattach)) == first
        assert len(backend.plans) == 1
    finally:
        channel.close()
        session.stop()
        bridge.close()


@pytest.mark.parametrize("kind", ["analysis", "config"])
def test_new_rpcs_require_bridge_authentication(kind: str) -> None:
    backend = AnalyticsBackend()
    bridge = LocalBridge(backend, FabricConfig(WORKSPACE, LAKEHOUSE))
    wrong = bridge.connection.split(";token=")[0] + ";token=wrong"
    channel = DefaultChannelBuilder(wrong).toChannel()
    stub = rpc.SparkConnectServiceStub(channel)
    try:
        with pytest.raises(grpc.RpcError) as error:
            if kind == "analysis":
                request = pb.AnalyzePlanRequest(session_id=str(uuid4()))
                request.schema.plan.root.sql.query = "SELECT id FROM t"
                stub.AnalyzePlan(request)
            else:
                config = pb.ConfigRequest(session_id=str(uuid4()))
                config.operation.get.keys.append("spark.sql.session.timeZone")
                stub.Config(config)
        assert error.value.code() == grpc.StatusCode.UNAUTHENTICATED
        assert backend.analyses == []
        assert backend.config_calls == []
    finally:
        channel.close()
        bridge.close()
