"""Exercise write commands through the real OSS client and authenticated bridge."""

from collections.abc import Iterator
from dataclasses import dataclass, field
from uuid import uuid4

import grpc
import pytest
from pyspark.errors import PySparkException
from pyspark.sql.connect import functions as F
from pyspark.sql.connect.client.core import DefaultChannelBuilder
from pyspark.sql.connect.proto import base_pb2 as pb
from pyspark.sql.connect.proto import base_pb2_grpc as rpc
from pyspark.sql.connect.session import SparkSession
from pyspark.sql.types import DataType, LongType, StructField, StructType
from test_bridge import LAKEHOUSE, WORKSPACE
from test_bridge_analytics import AnalyticsBackend

from fabric.spark.livy.connect.bridge import LocalBridge
from fabric.spark.livy.connect.config import FabricConfig
from fabric.spark.livy.connect.dataframe import DataFramePreview
from fabric.spark.livy.connect.errors import FabricUnknownOutcomeError
from fabric.spark.livy.connect.results import DataFrameResult
from fabric.spark.livy.connect.writes import CompiledWrite


@dataclass
class WriteBackend(AnalyticsBackend):
    writes: list[CompiledWrite] = field(default_factory=list)
    sql_writes: list[str] = field(default_factory=list)
    write_error: FabricUnknownOutcomeError | None = None
    ddls: list[str] = field(default_factory=list)

    def execute_write(self, command: CompiledWrite) -> None:
        self.writes.append(command)
        if self.write_error is not None:
            raise self.write_error

    def execute_sql_write(self, query: str) -> DataFrameResult:
        self.sql_writes.append(query)
        return self.collect_dataframe(DataFramePreview((), "command_result"))

    def parse_ddl(self, ddl: str) -> DataType:
        self.ddls.append(ddl)
        return StructType([StructField("id", LongType())])


@pytest.fixture
def writer() -> Iterator[tuple[SparkSession, WriteBackend, LocalBridge]]:
    backend = WriteBackend()
    bridge = LocalBridge(backend, FabricConfig(WORKSPACE, LAKEHOUSE))
    spark = SparkSession(bridge.connection)
    try:
        yield spark, backend, bridge
    finally:
        spark.stop()
        bridge.close()


@pytest.mark.parametrize("mode", ["append", "overwrite", "error", "ignore"])
def test_real_v1_modes(writer: tuple[SparkSession, WriteBackend, LocalBridge], mode: str) -> None:
    spark, backend, _ = writer
    spark.range(3).write.format("delta").mode(mode).saveAsTable("target")
    assert len(backend.writes) == 1
    assert not backend.plans


@pytest.mark.parametrize("format", ["parquet", "orc", "csv", "json", "text", "xml"])
def test_real_file_writers(
    writer: tuple[SparkSession, WriteBackend, LocalBridge], format: str,
) -> None:
    spark, backend, _ = writer
    getattr(spark.range(3).write.mode("overwrite"), format)("Files/adapter-output")
    assert len(backend.writes) == 1


@pytest.mark.parametrize("overwrite", [False, True])
def test_real_insert_into(
    writer: tuple[SparkSession, WriteBackend, LocalBridge], overwrite: bool,
) -> None:
    spark, backend, _ = writer
    spark.range(3).write.insertInto("target", overwrite=overwrite)
    assert len(backend.writes) == 1


@pytest.mark.parametrize("method", [
    "create", "replace", "createOrReplace", "append", "overwritePartitions", "overwrite",
])
def test_real_v2_writer(
    writer: tuple[SparkSession, WriteBackend, LocalBridge], method: str,
) -> None:
    spark, backend, _ = writer
    output = spark.range(3).writeTo("target")
    if method == "overwrite":
        output.overwrite(F.col("id") >= 0)
    else:
        getattr(output, method)()
    assert len(backend.writes) == 1


def test_real_merge(writer: tuple[SparkSession, WriteBackend, LocalBridge]) -> None:
    spark, backend, _ = writer
    source = spark.range(3).alias("source")
    (
        source.mergeInto("target", F.col("target.id") == source["id"])
        .whenMatched().updateAll()
        .whenNotMatched().insertAll()
        .whenNotMatchedBySource().delete()
        .merge()
    )
    assert len(backend.writes) == 1


@pytest.mark.parametrize("query", [
    "INSERT INTO target SELECT 1 AS id",
    "/* write */ INSERT INTO target SELECT 1 AS id",
    "WITH c AS (SELECT 1 AS id) INSERT INTO target SELECT id FROM c",
    "INSERT OVERWRITE TABLE target SELECT 1 AS id",
    "CREATE TABLE target USING delta AS SELECT 1 AS id",
    "UPDATE target SET id = 2 WHERE id = 1",
    "DELETE FROM target WHERE id = 1",
    "MERGE INTO target t USING source s ON t.id = s.id "
    "WHEN MATCHED THEN UPDATE SET t.id = s.id WHEN NOT MATCHED THEN INSERT *",
])
def test_sql_writes_are_eager_and_return_materialized_relations(
    writer: tuple[SparkSession, WriteBackend, LocalBridge], query: str,
) -> None:
    spark, backend, _ = writer
    result = spark.sql(query)
    assert backend.sql_writes == [query]
    relation = result._plan.to_proto(spark.client).root
    assert relation.WhichOneof("rel_type") == "local_relation"
    result.collect()
    result.collect()
    assert backend.sql_writes == [query]
    assert all(query not in "\n".join(plan.statements) for plan in backend.plans)


@pytest.mark.parametrize("jdbc", [False, True])
def test_jdbc_rejected_before_backend(
    writer: tuple[SparkSession, WriteBackend, LocalBridge], jdbc: bool,
) -> None:
    spark, backend, _ = writer
    with pytest.raises(PySparkException):
        if jdbc:
            spark.range(1).write.jdbc("jdbc:example:test", "target")
        else:
            spark.range(1).write.format("jdbc").option("url", "jdbc:example:test").save()
    assert not backend.writes


def test_streaming_write_rejected_before_backend(
    writer: tuple[SparkSession, WriteBackend, LocalBridge],
) -> None:
    spark, backend, _ = writer
    with pytest.raises(PySparkException):
        spark.range(1).writeStream.format("delta").start("Files/adapter-output")
    assert not backend.writes


@pytest.mark.parametrize("query", [
    "CREATE TABLE target USING jdbc OPTIONS (url 'jdbc:example:test', dbtable 't')",
    "INSERT INTO target SELECT 1; DELETE FROM target",
    "DROP TABLE target",
])
def test_unsupported_sql_writes_rejected_before_backend(
    writer: tuple[SparkSession, WriteBackend, LocalBridge], query: str,
) -> None:
    spark, backend, _ = writer
    with pytest.raises(PySparkException):
        spark.sql(query)
    assert not backend.sql_writes


def test_write_replay_and_reattachment_do_not_repeat_side_effects(
    writer: tuple[SparkSession, WriteBackend, LocalBridge],
) -> None:
    spark, backend, bridge = writer
    request = pb.ExecutePlanRequest(session_id=spark.session_id, operation_id=str(uuid4()))
    command = request.plan.command.write_operation
    command.input.range.end = 1
    command.input.range.step = 1
    command.source = "parquet"
    command.path = "Files/adapter-output"
    channel = DefaultChannelBuilder(bridge.connection).toChannel()
    stub = rpc.SparkConnectServiceStub(channel)
    try:
        responses = list(stub.ExecutePlan(request))
        assert list(stub.ExecutePlan(request)) == responses
        reattach = pb.ReattachExecuteRequest(
            session_id=spark.session_id, operation_id=request.operation_id,
        )
        assert list(stub.ReattachExecute(reattach)) == responses
        assert len(backend.writes) == 1
        release = pb.ReleaseExecuteRequest(
            session_id=spark.session_id, operation_id=request.operation_id,
        )
        release.release_all.SetInParent()
        stub.ReleaseExecute(release)
        with pytest.raises(grpc.RpcError):
            list(stub.ExecutePlan(request))
        assert len(backend.writes) == 1
    finally:
        channel.close()


def test_unknown_write_outcome_is_not_resubmitted(
    writer: tuple[SparkSession, WriteBackend, LocalBridge],
) -> None:
    spark, backend, bridge = writer
    backend.write_error = FabricUnknownOutcomeError("Write outcome is unknown; do not retry.")
    request = pb.ExecutePlanRequest(session_id=spark.session_id, operation_id=str(uuid4()))
    command = request.plan.command.write_operation
    command.input.range.end = 1
    command.input.range.step = 1
    command.source = "parquet"
    command.path = "Files/adapter-output"
    channel = DefaultChannelBuilder(bridge.connection).toChannel()
    stub = rpc.SparkConnectServiceStub(channel)
    try:
        for _ in range(2):
            with pytest.raises(grpc.RpcError) as error:
                list(stub.ExecutePlan(request))
            assert error.value.code() == grpc.StatusCode.FAILED_PRECONDITION
        assert len(backend.writes) == 1
    finally:
        channel.close()


def test_ddl_analysis(writer: tuple[SparkSession, WriteBackend, LocalBridge]) -> None:
    spark, backend, _ = writer
    data_type = spark.client._analyze("ddl_parse", ddl_string="id BIGINT").parsed
    assert data_type == StructType([StructField("id", LongType())])
    assert backend.ddls == ["id BIGINT"]


def test_inline_threshold_is_local_and_immutable(
    writer: tuple[SparkSession, WriteBackend, LocalBridge],
) -> None:
    spark, backend, _ = writer
    key = "spark.sql.session.localRelationCacheThreshold"
    assert spark.conf.get(key) == str(2**63 - 1)
    assert spark.conf.get(key, "0") == str(2**63 - 1)
    assert not backend.config_calls
    with pytest.raises(PySparkException):
        spark.conf.set(key, "0")


def test_plan_compression_is_explicitly_disabled_and_immutable(
    writer: tuple[SparkSession, WriteBackend, LocalBridge],
) -> None:
    spark, backend, _ = writer
    threshold = "spark.connect.session.planCompression.threshold"
    algorithm = "spark.connect.session.planCompression.defaultAlgorithm"
    assert spark.client.get_configs(threshold, algorithm) == ("-1", "NONE")
    assert not backend.config_calls
    for key, value in ((threshold, "0"), (algorithm, "ZSTD")):
        with pytest.raises(PySparkException):
            spark.conf.set(key, value)
