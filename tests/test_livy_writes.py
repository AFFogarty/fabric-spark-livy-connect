"""Write acknowledgement, schema analysis, and non-retry behavior."""

from types import SimpleNamespace
from typing import Any

import pytest
import requests
from pyspark.sql.types import LongType, StructField, StructType
from test_livy import Response, ready
from test_livy import setup as setup
from test_livy_analytics import Frame, fake_spark, remote

from fabric.spark.livy.connect.errors import FabricResultError, FabricUnknownOutcomeError
from fabric.spark.livy.connect.writes import CompiledWrite


def test_generated_write_executes_once_without_collecting_input(setup: Any) -> None:
    calls: list[str] = []
    spark = SimpleNamespace(write_once=lambda: calls.append("write"))
    ready(setup, remote(spark))
    command = CompiledWrite(("spark.write_once()",))
    assert setup.client.execute_write(command) is None
    assert calls == ["write"]
    assert ".limit(" not in setup.transport.last_code
    assert setup.client._successful_preview


def test_sql_write_returns_result_not_executable_command(setup: Any) -> None:
    frame = Frame(StructType([StructField("affected", LongType())]), [{"affected": 1}])
    spark = fake_spark(frame)
    calls: list[str] = []

    def sql(query: str) -> Frame:
        calls.append(query)
        return frame

    spark.sql = sql
    ready(setup, remote(spark))
    query = "INSERT INTO target SELECT 1"
    result = setup.client.execute_sql_write(query)
    assert result.row_count == 1
    assert calls == [query]


def test_write_post_timeout_is_not_retried(setup: Any) -> None:
    setup.transport.events.extend([
        Response({"id": "owned-session"}, 202),
        Response({"state": "idle"}),
        requests.Timeout("sensitive-network-detail"),
    ])
    command = CompiledWrite(("spark.write_once()",))
    with pytest.raises(FabricUnknownOutcomeError, match="outcome is unknown"):
        setup.client.execute_write(command)
    assert len([
        url for method, url, _ in setup.transport.calls
        if method == "POST" and url.endswith("/statements")
    ]) == 1
    with pytest.raises(FabricUnknownOutcomeError, match="prior operation"):
        setup.client.execute_write(command)
    assert setup.transport.methods() == ["POST", "GET", "POST"]


def test_lost_write_acknowledgement_reports_unknown_outcome(setup: Any) -> None:
    ready(setup, Response({
        "state": "available",
        "output": {"status": "ok", "data": {"text/plain": "missing-acknowledgement"}},
    }))
    with pytest.raises(FabricUnknownOutcomeError, match="Data may have changed"):
        setup.client.execute_write(CompiledWrite(("spark.write_once()",)))
    assert setup.client._uncertain


def test_remote_write_failure_does_not_claim_rollback(setup: Any) -> None:
    from fabric.spark.livy.connect.errors import FabricLivyError

    ready(setup, Response({
        "state": "available", "output": {"status": "error", "evalue": "private details"},
    }))
    with pytest.raises(FabricLivyError, match="Data may have changed") as error:
        setup.client.execute_write(CompiledWrite(("spark.write_once()",)))
    assert "private details" not in str(error.value)
    assert setup.client._failed


@pytest.mark.parametrize("ddl", ["", " " * 2, "x" * 256_001], ids=["empty", "blank", "large"])
def test_invalid_ddl_does_not_reach_fabric(setup: Any, ddl: str) -> None:
    with pytest.raises(FabricResultError):
        setup.client.parse_ddl(ddl)
    assert not setup.transport.calls


def test_schema_ddl_round_trip(setup: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    import pyspark.sql.types as types

    schema = StructType([StructField("id", LongType())])
    monkeypatch.setattr(types, "_parse_datatype_string", lambda ddl: schema)
    ready(setup, remote(SimpleNamespace()))
    assert setup.client.parse_ddl("id BIGINT") == schema
