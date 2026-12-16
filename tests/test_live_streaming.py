"""Opt-in finite-trigger Structured Streaming against Fabric.

Only UUID-named tables and one UUID-named ``Files/`` folder (holding checkpoints and
path sinks) are created; teardown removes exactly those names. The foreachBatch case
needs a client whose Python major.minor matches the Fabric runtime (Python 3.13 on
Fabric Runtime 2.0) and skips on a controlled mismatch.
"""

import os
from collections.abc import Iterator
from contextlib import ExitStack
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from dotenv import dotenv_values
from pyspark.errors import PySparkException, StreamingQueryException

from fabric.spark.livy.connect import FabricSparkSession
from fabric.spark.livy.connect.auth import create_credential
from fabric.spark.livy.connect.config import FabricConfig
from fabric.spark.livy.connect.livy import LivyClient
from fabric.spark.livy.connect.writes import CompiledWrite

pytestmark = pytest.mark.skipif(
    os.getenv("FABRIC_CONNECT_LIVE_STREAMING_TESTS") != "1",
    reason=(
        "Set FABRIC_CONNECT_LIVE_STREAMING_TESTS=1 to authorize disposable Fabric "
        "streaming queries."
    ),
)
SCHEMA = "id BIGINT, label STRING"


@dataclass
class StreamTarget:
    spark: FabricSparkSession
    folder: str = field(default_factory=lambda: "Files/fabric_connect_stream_" + uuid4().hex)
    tables: list[str] = field(default_factory=list)

    def table(self) -> str:
        name = "fabric_connect_stream_" + uuid4().hex
        self.tables.append(name)
        return name

    def path(self, label: str) -> str:
        return f"{self.folder}/{label}_{uuid4().hex}"


@pytest.fixture(scope="module")
def target() -> Iterator[StreamTarget]:
    settings = dotenv_values(Path(__file__).resolve().parents[1] / ".env")

    def setting(key: str) -> str | None:
        return os.getenv(key) or settings.get(key)

    workspace, lakehouse = setting("FABRIC_WORKSPACE_ID"), setting("FABRIC_LAKEHOUSE_ID")
    if not workspace or not lakehouse:
        pytest.fail("Live streaming requires FABRIC_WORKSPACE_ID and FABRIC_LAKEHOUSE_ID.")
    config = FabricConfig(
        livy_client=os.getenv("FABRIC_CONNECT_LIVE_LIVY_CLIENT", "sdk"),
        workspace_id=workspace, lakehouse_id=lakehouse,
        environment_id=setting("FABRIC_ENVIRONMENT_ID"), livy_session_reuse=False,
    )
    resource: StreamTarget | None = None
    try:
        # Closing the session stops owned queries before the session is deleted.
        with FabricSparkSession(
            livy_client=config.livy_client, workspace_id=workspace, lakehouse_id=lakehouse,
            environment_id=config.environment_id, authentication="azure-cli",
            livy_session_reuse=False, allow_streaming=True, allow_python_udfs=True,
        ) as spark:
            resource = StreamTarget(spark)
            yield resource
    finally:
        if resource is not None:
            # An independent client removes only exact test-generated names.
            with ExitStack() as stack:
                credential = create_credential("azure-cli", None, None)
                stack.callback(credential.close)
                backend = LivyClient(config, credential, scopes=credential.scopes)
                stack.callback(backend.close)
                cleanup = [
                    line for name in resource.tables for line in (
                        f"spark.sql('DROP TABLE IF EXISTS `{name}`').collect()",
                        f"if spark.catalog.tableExists({name!r}):",
                        "    raise RuntimeError('Test table cleanup did not complete')",
                    )
                ]
                cleanup.extend([
                    "from notebookutils import fs as _test_fs",
                    f"if _test_fs.exists({resource.folder!r}):",
                    f"    _test_fs.rm({resource.folder!r}, True)",
                    f"if _test_fs.exists({resource.folder!r}):",
                    "    raise RuntimeError('Test folder cleanup did not complete')",
                ])
                backend.execute_write(CompiledWrite(tuple(cleanup)))


def _source(target: StreamTarget, batches: int = 2) -> str:
    name = target.table()
    for batch in range(batches):
        target.spark.createDataFrame(
            [(batch * 10 + index, f"batch{batch}") for index in range(3)], SCHEMA,
        ).write.format("delta").mode("append").saveAsTable(name)
    return name


def test_live_delta_table_stream_controls_and_incremental_restart(
    target: StreamTarget, capsys: pytest.CaptureFixture[str],
) -> None:
    spark = target.spark
    source, sink, checkpoint = _source(target), target.table(), target.path("checkpoint")
    name = "fabric_connect_stream_q_" + uuid4().hex[:12]
    stream = spark.readStream.option("maxFilesPerTrigger", "1").table(source)
    assert stream.isStreaming is True
    assert stream.columns == ["id", "label"]
    stream.explain()
    assert "Plan" in capsys.readouterr().out
    query = (
        stream.writeStream.option("checkpointLocation", checkpoint).queryName(name)
        .trigger(availableNow=True).toTable(sink)
    )
    assert query.name == name
    assert set(query.status) == {"message", "isDataAvailable", "isTriggerActive"}
    if query.isActive:
        assert any(item.id == query.id for item in spark.streams.active)
        found = spark.streams.get(query.id)
        assert found is None or (found.id, found.runId) == (query.id, query.runId)
    assert query.awaitTermination(600) is True
    assert query.isActive is False
    assert query.exception() is None
    last = query.lastProgress
    assert last is not None and str(last.runId) == query.runId
    progress = query.recentProgress
    assert progress and progress[-1].batchId == last.batchId
    assert sum(item.numInputRows for item in progress) == 6
    query.explain(True)
    assert "Physical Plan" in capsys.readouterr().out
    assert spark.streams.get(query.id) is None
    query.stop()
    assert spark.table(sink).count() == 6

    spark.createDataFrame([(100, "late")], SCHEMA).write.mode("append").saveAsTable(source)
    restarted = (
        spark.readStream.table(source).writeStream.option("checkpointLocation", checkpoint)
        .trigger(availableNow=True).toTable(sink)
    )
    assert restarted.id == query.id and restarted.runId != query.runId
    assert restarted.awaitTermination() is None
    assert [item.numInputRows for item in restarted.recentProgress] == [1]
    assert sorted(row.id for row in spark.table(sink).collect())[-1] == 100
    assert spark.table(sink).count() == 7
    assert spark.streams.active == []


def test_live_file_source_and_path_sinks(target: StreamTarget) -> None:
    spark = target.spark
    source = _source(target, batches=1)
    parquet = target.path("parquet_sink")
    first = (
        spark.readStream.table(source).writeStream.format("parquet")
        .option("checkpointLocation", target.path("checkpoint"))
        .trigger(availableNow=True).start(parquet)
    )
    first.awaitTermination(600)
    assert spark.read.parquet(parquet).count() == 3
    delta = target.path("delta_sink")
    second = (
        spark.readStream.format("parquet").schema(SCHEMA).load(parquet)
        .writeStream.format("delta").option("checkpointLocation", target.path("checkpoint"))
        .trigger(availableNow=True).start(delta)
    )
    second.awaitTermination(600)
    counted = spark.sql(f"SELECT count(*) AS n FROM delta.`{delta}`").first()
    assert counted is not None and counted.n == 3


def test_live_failed_query_raises_without_poisoning_the_client(target: StreamTarget) -> None:
    spark = target.spark
    source, incompatible = _source(target, batches=1), target.table()
    spark.sql(f"CREATE TABLE `{incompatible}` (id STRING, other INT) USING delta")
    query = (
        spark.readStream.table(source).writeStream
        .option("checkpointLocation", target.path("checkpoint"))
        .trigger(availableNow=True).toTable(incompatible)
    )
    for _ in range(2):
        with pytest.raises(StreamingQueryException) as error:
            query.awaitTermination(600)
        assert "remote streaming query failed" in str(error.value)
    failure = query.exception()
    assert isinstance(failure, StreamingQueryException)
    assert spark.range(3).count() == 3
    assert spark.table(source).count() == 3


def test_live_spark_start_rejection_keeps_the_client_usable(target: StreamTarget) -> None:
    spark = target.spark
    source, rejected, sink = _source(target, batches=1), target.table(), target.table()
    with pytest.raises(PySparkException, match="Spark rejected it at start"):
        (
            spark.readStream.table(source).writeStream.outputMode("complete")
            .option("checkpointLocation", target.path("checkpoint"))
            .trigger(availableNow=True).toTable(rejected)
        )
    assert spark.streams.active == []
    query = (
        spark.readStream.table(source).writeStream
        .option("checkpointLocation", target.path("checkpoint"))
        .trigger(availableNow=True).toTable(sink)
    )
    assert query.awaitTermination(600) is True
    assert spark.table(sink).count() == 3


def test_live_foreach_batch_receives_classic_dataframes(target: StreamTarget) -> None:
    spark = target.spark
    source, sink = _source(target), target.table()
    spark.createDataFrame([], "id BIGINT, label STRING, frame STRING").write.format(
        "delta",
    ).saveAsTable(sink)
    application = "fabric-connect-stream-" + uuid4().hex

    def write_batch(frame: Any, batch_id: int) -> None:
        from pyspark.sql import functions as remote_functions

        # Delta transaction options make a replayed batch ID a no-op.
        frame.withColumn(
            "frame", remote_functions.lit(type(frame).__module__),
        ).write.format("delta").mode("append").option("txnAppId", application).option(
            "txnVersion", batch_id,
        ).saveAsTable(sink)

    try:
        query = (
            spark.readStream.table(source).writeStream
            .option("checkpointLocation", target.path("checkpoint"))
            .trigger(availableNow=True).foreachBatch(write_batch).start()
        )
    except PySparkException as error:
        if "No closure was deserialized" in str(error):
            pytest.skip("foreachBatch requires a client matching the remote Python runtime.")
        raise
    query.awaitTermination(600)
    rows = spark.table(sink).collect()
    assert sorted(row.id for row in rows) == [0, 1, 2, 10, 11, 12]
    assert {row.frame for row in rows} and all("connect" not in row.frame for row in rows)
    assert spark.streams.active == []
