"""Bounded public-API HC checks using generated data; consumes Fabric capacity.

Three warm, same-tag clients encourage packing but do not prove physical packing,
remote overlap, or full isolation. Only the deliberate invalid-column query is an
expected failure; transport, ambiguous submission, authentication, and timeout
errors abort the workflow without retrying application work. No tables or writes,
arbitrary remote Python, or public cancellation API are used.
The expected failure accepts controlled missing-column analysis diagnostics and
the legacy generic preview failure, including their local Spark Connect wrappers.
"""

import argparse
import os
import re
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
from typing import cast
from uuid import uuid4

import pandas as pd
from dotenv import load_dotenv
from pyspark.errors import PySparkException
from pyspark.errors.exceptions.connect import SparkConnectGrpcException
from pyspark.sql.connect.session import SparkSession
from pyspark.sql.types import LongType, StringType, StructField, StructType

from fabric.spark.livy.connect import FabricSparkSession
from fabric.spark.livy.connect.errors import (
    FabricLivyError,
    FabricRemoteAnalysisError,
    FabricSparkError,
)

REMOTE_QUERY_FAILURE = "The remote Spark preview failed."
MISSING_COLUMN_CONDITIONS = (
    "UNRESOLVED_COLUMN.WITH_SUGGESTION",
    "UNRESOLVED_COLUMN.WITHOUT_SUGGESTION",
)
EXPECTED_QUERY_FAILURES = (
    REMOTE_QUERY_FAILURE,
    *(str(FabricRemoteAnalysisError(
        condition, "Check column names against the input schema.", terminal=False,
    )) for condition in MISSING_COLUMN_CONDITIONS),
)
INVALID_QUERY = "SELECT hc_deliberately_missing_column FROM range(1)"


class ValidationError(RuntimeError):
    """A generated-data check did not return its exact expected result."""


def require_equal(actual: object, expected: object, label: str) -> None:
    if actual != expected:
        raise ValidationError(f"{label}: expected {expected!r}, received {actual!r}.")


def bounded_integer(value: str, *, maximum: int) -> int:
    try:
        number = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError("Expected an integer.") from None
    if not 1 <= number <= maximum:
        raise argparse.ArgumentTypeError(f"Expected a value from 1 through {maximum}.")
    return number


def options(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--rounds", type=lambda value: bounded_integer(value, maximum=10), default=3,
        help="Concurrent generated-data rounds (1..10; default: 3).",
    )
    parser.add_argument(
        "--rows", type=lambda value: bounded_integer(value, maximum=1000), default=10,
        help="Rows per client range (1..1000; default: 10).",
    )
    parser.add_argument(
        "--debugger-safe", action="store_true", default=None,
        help="Opt into process-isolated bridges; otherwise honor FABRIC_DEBUGGER_SAFE_MODE.",
    )
    return parser.parse_args(argv)


def validate_client(spark: SparkSession, index: int, round_number: int, rows: int) -> str:
    label = f"client {'ABC'[index]}, round {round_number}"
    start = (round_number * 3 + index) * rows
    expected = list(range(start, start + rows))
    frame = spark.range(start, start + rows).orderBy("id")
    require_equal([row.id for row in frame.collect()], expected, f"{label} ordered range")
    require_equal(
        frame.schema, StructType([StructField("id", LongType(), False)]), f"{label} schema",
    )
    aggregate = spark.sql(
        f"SELECT COUNT(*) AS n, SUM(id) AS total, MIN(id) AS lo, MAX(id) AS hi "
        f"FROM range({start}, {start + rows})"
    ).collect()
    require_equal(
        [tuple(row) for row in aggregate],
        [(rows, sum(expected), expected[0], expected[-1])], f"{label} SQL aggregate",
    )
    local_rows = [(start + 1, f"{label}-one"), (start, f"{label}-zero")]
    local = spark.createDataFrame(
        local_rows,
        StructType([
            StructField("id", LongType(), False), StructField("label", StringType(), False),
        ]),
    ).orderBy("id")
    expected_local = [
        {"id": identifier, "label": text} for identifier, text in sorted(local_rows)
    ]
    require_equal(local.toArrow().to_pylist(), expected_local, f"{label} Arrow/local input")
    require_equal(
        cast(pd.DataFrame, local.toPandas()).to_dict(orient="records"),
        expected_local, f"{label} pandas/local input",
    )
    return f"{label}: ordered rows, schema, SQL aggregate, Arrow and pandas validated."


def run_round(clients: list[SparkSession], round_number: int, rows: int) -> None:
    failures: list[BaseException] = []
    with ThreadPoolExecutor(max_workers=len(clients)) as pool:
        futures = [
            pool.submit(validate_client, spark, index, round_number, rows)
            for index, spark in enumerate(clients)
        ]
        # Drain every future so concurrent failures are not hidden by the first result().
        for index, future in enumerate(futures):
            error = future.exception()
            if error is None:
                print(future.result())
            else:
                error.add_note(f"HC client {'ABC'[index]}, round {round_number}")
                failures.append(error)
    if failures:
        raise BaseExceptionGroup(f"HC round {round_number} failed; work was not retried.", failures)


def is_expected_query_failure(error: PySparkException | FabricSparkError) -> bool:
    if isinstance(error, FabricRemoteAnalysisError):
        return error.condition in MISSING_COLUMN_CONDITIONS
    if type(error) is FabricLivyError:
        return str(error) == REMOTE_QUERY_FAILURE
    if not isinstance(error, SparkConnectGrpcException):
        return False
    message = error.getMessage()
    if message in EXPECTED_QUERY_FAILURES:
        return True
    # PySpark wraps plain gRPC aborts in their RPC representation. Match the
    # exact INTERNAL/details pair, not a substring that could hide a transport error.
    expected_details = "(?:" + "|".join(re.escape(text) for text in EXPECTED_QUERY_FAILURES) + ")"
    return re.fullmatch(
        r"<_(?:MultiThreadedRendezvous|InactiveRpcError) of RPC that terminated with:\n"
        r"\s*status = StatusCode\.INTERNAL\n"
        r'\s*details = "' + expected_details + r'"\n'
        r'\s*debug_error_string = "[^\n]*"\n>',
        message,
    ) is not None


def deliberate_failure(spark: SparkSession) -> None:
    try:
        spark.sql(INVALID_QUERY).collect()
    except (PySparkException, FabricSparkError) as error:
        if not is_expected_query_failure(error):
            error.add_note("HC client A: invalid-column query had an unexpected failure.")
            raise
        print("Client A: expected remote query failure observed (not a transient-error pass).")
    else:
        raise ValidationError("Client A: deliberate invalid-column query unexpectedly succeeded.")


def probe(spark: SparkSession, index: int, phase: str) -> None:
    require_equal(
        [tuple(row) for row in spark.sql(f"SELECT {index + 101} AS value").collect()],
        [(index + 101,)], f"client {'ABC'[index]} {phase}",
    )
    print(f"Client {'ABC'[index]}: {phase} validated.")


def main(argv: list[str] | None = None) -> None:
    args = options(argv)
    load_dotenv(Path(__file__).resolve().parents[1] / ".env", override=False)
    workspace = os.environ["FABRIC_WORKSPACE_ID"]
    lakehouse = os.environ["FABRIC_LAKEHOUSE_ID"]
    environment = os.getenv("FABRIC_ENVIRONMENT_ID") or None
    tag = f"fabric-connect-hc-extended-{uuid4().hex}"
    print(f"Phase 1: sequentially warm three HC clients with tag {tag}.")
    with ExitStack() as resources:
        clients: list[SparkSession] = []
        for index in range(3):
            spark = resources.enter_context(FabricSparkSession(
                workspace_id=workspace, lakehouse_id=lakehouse, environment_id=environment,
                authentication="azure-cli", high_concurrency=True, session_tag=tag,
                livy_session_reuse=False, debugger_safe=args.debugger_safe,
            ))
            clients.append(spark)
            require_equal(spark.range(1).count(), 1, f"client {'ABC'[index]} warm-up")
        print(f"Phase 2: {args.rounds} concurrent rounds, {args.rows} range rows per client.")
        for round_number in range(1, args.rounds + 1):
            run_round(clients, round_number, args.rows)
        print("Phase 3: deliberately fail one query on client A; verify B and C.")
        deliberate_failure(clients[0])
        for index in (1, 2):
            probe(clients[index], index, "after A's query failure")
        clients[0].stop()
        for index in (1, 2):
            probe(clients[index], index, "after closing A")
        print("Phase 4: close healthy client B early; verify final survivor C.")
        clients[1].stop()
        probe(clients[2], 2, "after closing B")
        print("Phase 5: close all entered clients.")
    print("Extended HC checks passed; all three clients closed.")
    print("These calls do not prove physical packing, remote overlap, or full isolation.")


if __name__ == "__main__":
    main()
