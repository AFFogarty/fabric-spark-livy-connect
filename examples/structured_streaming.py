"""Run finite-trigger streaming examples with generated data and verified cleanup.

Requires --allow-writes, Fabric capacity, Azure CLI authentication and Fabric IDs
in the repository-root .env. No session is created on import or for --help.
"""

import argparse
import os
from contextlib import ExitStack
from pathlib import Path
from uuid import uuid4

from dotenv import load_dotenv
from pyspark.sql import DataFrame
from pyspark.sql.connect.streaming.query import StreamingQuery

from fabric.spark.livy.connect import FabricSparkSession
from fabric.spark.livy.connect.auth import create_credential
from fabric.spark.livy.connect.config import FabricConfig
from fabric.spark.livy.connect.livy import LivyClient
from fabric.spark.livy.connect.writes import CompiledWrite

SCHEMA = "id BIGINT, label STRING"
ROWS = [(1, "coffee"), (2, "tea")]


def verify_rows(frame: DataFrame, expected: list[tuple[int, str]]) -> None:
    actual = sorted(tuple(row) for row in frame.collect())
    if actual != expected:
        raise AssertionError(f"Streaming output mismatch: {actual!r} != {expected!r}")


def wait_for_query(query: StreamingQuery) -> None:
    if not query.awaitTermination(600):
        # A wait timeout alone does not stop the remote query.
        query.stop()
        raise TimeoutError("Streaming exceeded 600 seconds; the query was stopped.")
    progress = query.lastProgress
    print(
        f"Terminated query id={query.id}, runId={query.runId}; "
        f"last batch input rows={progress.numInputRows if progress is not None else 0}"
    )


def table_example(spark: FabricSparkSession, source: str, sink: str, folder: str) -> None:
    spark.createDataFrame(ROWS, SCHEMA).write.format("delta").mode("error").saveAsTable(source)
    checkpoint = f"{folder}/table_checkpoint"

    def start_copy() -> StreamingQuery:
        return (
            spark.readStream.table(source).writeStream.format("delta")
            .outputMode("append").option("checkpointLocation", checkpoint)
            .trigger(availableNow=True).toTable(sink)
        )

    first = start_copy()
    wait_for_query(first)
    verify_rows(spark.table(sink), ROWS)

    spark.createDataFrame([(3, "new")], SCHEMA).write.format("delta").mode(
        "append",
    ).saveAsTable(source)
    resumed = start_copy()
    wait_for_query(resumed)
    if resumed.id != first.id or resumed.runId == first.runId:
        raise AssertionError("Checkpoint restart did not preserve the query ID with a new run ID.")
    verify_rows(spark.table(sink), [*ROWS, (3, "new")])
    print("Delta table copy and checkpoint restart verified: three rows, no duplicates.")


def files_example(spark: FabricSparkSession, folder: str) -> None:
    source, sink = f"{folder}/input_parquet", f"{folder}/output_json"
    spark.createDataFrame(ROWS, SCHEMA).write.mode("error").parquet(source)
    query = (
        spark.readStream.format("parquet").schema(SCHEMA).load(source)
        .writeStream.format("json").outputMode("append")
        .option("checkpointLocation", f"{folder}/files_checkpoint")
        .trigger(availableNow=True).start(sink)
    )
    wait_for_query(query)
    verify_rows(spark.read.schema(SCHEMA).json(sink), ROWS)
    print("Explicit-schema Parquet stream to JSON path verified.")


def preflight(backend: LivyClient, tables: tuple[str, ...], folder: str) -> None:
    backend.execute_write(CompiledWrite((
        "from notebookutils import fs as _example_fs",
        f"for _example_table in {tables!r}:",
        "    if spark.catalog.tableExists(_example_table):",
        "        raise RuntimeError('Refusing to modify an existing example table')",
        f"if _example_fs.exists({folder!r}):",
        "    raise RuntimeError('Refusing to modify an existing example folder')",
    )))


def cleanup_generated(backend: LivyClient, tables: tuple[str, ...], folder: str) -> None:
    # Filesystem cleanup is a scoped internal Livy operation, not a streaming API.
    backend.execute_write(CompiledWrite((
        "from notebookutils import fs as _example_fs",
        f"for _example_table in {tables!r}:",
        "    spark.sql('DROP TABLE IF EXISTS `' + _example_table + '`').collect()",
        "    if spark.catalog.tableExists(_example_table):",
        "        raise RuntimeError('Generated table cleanup was not confirmed')",
        f"if _example_fs.exists({folder!r}):",
        f"    _example_fs.rm({folder!r}, True)",
        f"if _example_fs.exists({folder!r}):",
        "    raise RuntimeError('Generated folder cleanup was not confirmed')",
    )))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--allow-writes", action="store_true",
        help="Authorize billable Spark work and disposable table/file/checkpoint creation.",
    )
    parser.add_argument("--scenario", choices=("all", "table", "files"), default="all")
    parser.add_argument("--livy-client", choices=("sdk", "custom"), default="sdk")
    args = parser.parse_args()
    if not args.allow_writes:
        parser.error("Pass --allow-writes to authorize these generated-data streaming examples.")
    load_dotenv(Path(__file__).resolve().parents[1] / ".env")
    config = FabricConfig(
        workspace_id=os.environ["FABRIC_WORKSPACE_ID"],
        lakehouse_id=os.environ["FABRIC_LAKEHOUSE_ID"],
        environment_id=os.getenv("FABRIC_ENVIRONMENT_ID") or None,
        livy_client=args.livy_client, livy_session_reuse=False,
    )
    prefix = "fabric_connect_stream_example_" + uuid4().hex
    source, sink, folder = f"{prefix}_source", f"{prefix}_copy", f"Files/{prefix}"
    tables = (source, sink) if args.scenario in {"all", "table"} else ()
    print(f"Generated resources: tables={tables!r}; folder={folder!r}")

    with ExitStack() as stack:
        credential = create_credential("azure-cli", None, None)
        stack.callback(credential.close)
        backend = LivyClient(config, credential, scopes=credential.scopes)
        stack.callback(backend.close)
        preflight(backend, tables, folder)
        spark = FabricSparkSession(
            workspace_id=config.workspace_id, lakehouse_id=config.lakehouse_id,
            environment_id=config.environment_id, authentication="azure-cli",
            livy_client=config.livy_client, livy_session_reuse=False,
            high_concurrency=False, allow_streaming=True,
        )
        try:
            if args.scenario in {"all", "table"}:
                table_example(spark, source, sink, folder)
            if args.scenario in {"all", "files"}:
                files_example(spark, folder)
        finally:
            print("Closing the workload session before removing generated resources.")
            # Never remove a running query's checkpoint after an unconfirmed close.
            spark.stop()
            cleanup_generated(backend, tables, folder)
    print("Structured Streaming examples passed; generated resources and sessions cleaned up.")


if __name__ == "__main__":
    main()
