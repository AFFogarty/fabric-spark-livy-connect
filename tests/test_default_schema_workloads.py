"""default_schema must apply before unqualified names resolve in every workload kind.

The SQL preview path had coverage; typed collection, analysis, and write workloads use
a separate generator. These tests execute the generated code against a fake Spark
object to verify ordering, not just generated text.
"""

from dataclasses import replace
from types import SimpleNamespace
from typing import Any

import pytest
from pyspark.sql.types import IntegerType, StructField, StructType
from test_livy import Response
from test_livy import ready as ready_classic
from test_livy import setup as setup
from test_livy_analytics import PLAN, Frame, fake_spark, remote
from test_livy_hc import HC_ID, idle

from fabric.spark.livy.connect.livy import LivyClient
from fabric.spark.livy.connect.writes import CompiledWrite

SCHEMAS = ["sales", "odd'name`db", "donn\u00e9es \"q\"", None]


def client_for(setup: Any, monkeypatch: pytest.MonkeyPatch, schema: str | None, hc: bool) -> Any:
    setup.config = replace(
        setup.config, default_schema=schema, high_concurrency=hc,
        session_tag="schema-tag" if hc else None,
    )
    setup.client = LivyClient(setup.config, setup.credential)
    monkeypatch.setattr(
        setup.client._closing, "wait",
        lambda timeout: setup.clock.sleep(timeout) or setup.client._closing.is_set(),
    )
    return setup.client


def ready(setup: Any, hc: bool, *events: Any) -> None:
    if hc:
        setup.transport.events.extend([
            Response({"id": HC_ID, "state": "NotStarted"}, 202), idle(), Response({"id": 0}),
            *events,
        ])
    else:
        ready_classic(setup, *events)


def recording_spark(events: list[tuple[str, ...]], schema: str | None) -> Any:
    frame = Frame(StructType([StructField("x", IntegerType())]), [{"x": 1}])
    spark = fake_spark(frame)

    def table(name: str) -> Frame:
        events.append(("table", name))
        return frame

    spark.table = table
    spark.write_once = lambda: events.append(("write",))
    if schema is not None:
        spark.catalog = SimpleNamespace(
            setCurrentDatabase=lambda name: events.append(("database", name)),
        )
    # With no default schema, any catalog access would raise AttributeError remotely.
    return spark


@pytest.mark.parametrize("hc", [False, True], ids=["classic", "hc"])
@pytest.mark.parametrize("schema", SCHEMAS, ids=["plain", "quotes", "unicode", "unset"])
@pytest.mark.parametrize("operation", ["collect", "schema", "explain", "write"])
def test_default_schema_is_selected_before_workload_statements(
    setup: Any, monkeypatch: pytest.MonkeyPatch, schema: str | None, hc: bool, operation: str,
) -> None:
    client = client_for(setup, monkeypatch, schema, hc)
    events: list[tuple[str, ...]] = []
    ready(setup, hc, remote(recording_spark(events, schema)), Response({}, 200))
    if operation == "collect":
        assert client.collect_dataframe(PLAN).row_count == 1
    elif operation == "write":
        client.execute_write(CompiledWrite(("spark.write_once()",)))
    else:
        assert client.analyze_dataframe(PLAN, operation)
    client.close()

    expected_work = [("write",)] if operation == "write" else [("table", "example")]
    database = [] if schema is None else [("database", schema)]
    assert events == database + expected_work
    code = setup.transport.last_code
    compile(code, "<generated>", "exec")
    assert ("setCurrentDatabase(" in code) is (schema is not None)
