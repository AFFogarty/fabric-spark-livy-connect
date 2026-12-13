"""Namespace selection must survive subsequent actions without bypassing Livy safety."""

from contextlib import contextmanager
from dataclasses import replace
from typing import Any
from uuid import uuid4

import pytest
import sqlglot
from pyspark.errors import PySparkException
from pyspark.sql.connect.client.core import DefaultChannelBuilder
from pyspark.sql.connect.proto import base_pb2 as pb
from pyspark.sql.connect.proto import base_pb2_grpc as rpc
from pyspark.sql.connect.proto.relations_pb2 import Relation
from pyspark.sql.connect.session import SparkSession
from pyspark.sql.types import LongType, StructField, StructType
from test_catalog import (
    DATABASE,
    TABLES,
    MetadataFrame,
    RemoteSpark,
    identifier_name,
    identifier_parts,
)
from test_livy import Response, ready
from test_livy import setup as setup
from test_livy_analytics import Frame
from test_livy_hc import EXECUTION_PATH, HC_PATH
from test_livy_hc import hc as hc
from test_livy_hc import ready as hc_ready

from fabric.spark.livy.connect.bridge import LocalBridge
from fabric.spark.livy.connect.catalog import compile_catalog, compile_namespace_sql
from fabric.spark.livy.connect.errors import UnsupportedOperationError


class NamespaceSpark(RemoteSpark):
    def __init__(self) -> None:
        super().__init__([DATABASE], TABLES)
        self.database = "remote_initial"
        self.catalog.currentDatabase = lambda: self.database
        self.catalog.currentCatalog = lambda: "spark_catalog"
        self.catalog.setCurrentDatabase = self.set_database
        self.catalog.tableExists = self.table_exists
        self.fail_selection = False

    def set_database(self, name: str) -> None:
        self.calls.append(("set", name))
        if self.fail_selection:
            raise RuntimeError("database does not exist")
        self.database = name

    def table_exists(self, name: str, *, dbName: str | None) -> bool:
        self.calls.append(("exists", name, dbName))
        return name != "missing"

    def table(self, name: str) -> Frame:
        self.calls.append(("table", name, self.database))
        return Frame(StructType([StructField("id", LongType())]), [{"id": 1}])

    def sql(self, query: str) -> Frame | MetadataFrame:
        if query.startswith(("SHOW ", "DESCRIBE ")):
            return super().sql(query)
        self.calls.append(("sql", query))
        statement = sqlglot.parse_one(query, read="spark")
        if isinstance(statement, sqlglot.exp.Use):
            self.database = statement.this.sql(dialect="spark")
        return Frame(StructType([]), [])


@contextmanager
def connection(setup: Any, remote: NamespaceSpark, count: int, **options: Any) -> Any:
    setup.config = replace(setup.config, **options)
    setup.client._config = setup.config
    ready(setup, remote.execute)
    for index in range(1, count):
        setup.transport.events.extend([
            Response({"state": "idle"}), Response({"id": index}), remote.execute,
        ])
    setup.transport.events.append(Response({}))
    bridge = LocalBridge(setup.client, setup.config)
    spark = SparkSession(bridge.connection)
    try:
        yield spark
    finally:
        spark.stop()
        bridge.close()
    assert not setup.transport.events
    assert setup.transport.closed


@pytest.mark.parametrize("default", [None, "configured"])
def test_current_namespace_and_table_existence(setup: Any, default: str | None) -> None:
    remote = NamespaceSpark()
    with connection(setup, remote, 4, default_schema=default) as spark:
        assert spark.catalog.currentDatabase() == (default or "remote_initial")
        assert spark.catalog.currentCatalog() == "spark_catalog"
        assert spark.catalog.tableExists("lake.`sales`.`orders`") is True
        assert spark.catalog.tableExists("missing") is False
    assert ("exists", "lake.`sales`.`orders`", None) in remote.calls
    assert ("exists", "missing", None) in remote.calls


def test_explicit_table_exists_database_is_preserved(setup: Any) -> None:
    remote = NamespaceSpark()
    with connection(setup, remote, 1, default_schema="configured") as spark:
        with pytest.warns(FutureWarning):
            assert spark.catalog.tableExists("orders", "lake.sales") is True
    assert ("exists", "orders", "lake.sales") in remote.calls


@pytest.mark.parametrize("name", ["lake.sales", "`lake`.`quoted.name`", "`\u00e9'\\\n`"])
def test_selection_overrides_constructor_default_for_all_subsequent_operations(
    setup: Any, name: str,
) -> None:
    remote = NamespaceSpark()
    with connection(setup, remote, 6, default_schema="configured") as spark:
        assert spark.catalog.currentDatabase() == "configured"
        assert spark.catalog.setCurrentDatabase(name) is None
        assert spark.catalog.currentDatabase() == identifier_name(identifier_parts(name))
        assert spark.catalog.listTables() == TABLES
        assert spark.table("orders").collect()[0].id == 1
    assert ("tables", identifier_name(identifier_parts(name)), None) in remote.calls
    assert ("table", "orders", name) in remote.calls
    assert setup.client._default_schema == name
    assert remote.calls.count(("set", "configured")) == 1


@pytest.mark.parametrize("query,name", [
    ("USE lake.sales", "lake.sales"),
    ("USE DATABASE dbo", "dbo"),
    ("USE SCHEMA `lake`.`sales.with.dot`", "`lake`.`sales.with.dot`"),
])
def test_sql_use_is_immediate_and_preserves_new_namespace(
    setup: Any, query: str, name: str,
) -> None:
    remote = NamespaceSpark()
    with connection(setup, remote, 3, default_schema="configured") as spark:
        spark.sql(query)
        assert spark.catalog.currentDatabase() == identifier_name(identifier_parts(name))
        assert spark.catalog.listTables() == TABLES
    assert ("sql", query) in remote.calls
    assert ("set", "configured") not in remote.calls
    assert ("tables", identifier_name(identifier_parts(name)), None) in remote.calls


@pytest.mark.parametrize("query", [
    "CREATE SCHEMA lake.sales", "CREATE SCHEMA IF NOT EXISTS `lake`.`new.schema`",
    "CREATE DATABASE IF NOT EXISTS dbo",
])
def test_schema_creation_is_immediate_and_does_not_select_it(setup: Any, query: str) -> None:
    remote = NamespaceSpark()
    with connection(setup, remote, 2, default_schema="configured") as spark:
        spark.sql(query)
        assert spark.catalog.currentDatabase() == "configured"
    assert remote.calls[0] == ("sql", query)
    assert setup.client._selected_database is None


def test_failed_selection_is_not_adopted_or_retried(setup: Any) -> None:
    remote = NamespaceSpark()
    remote.fail_selection = True
    with connection(setup, remote, 1, default_schema="configured") as spark:
        with pytest.raises(PySparkException, match="remote Spark write failed"):
            spark.catalog.setCurrentDatabase("missing")
        assert setup.client._default_schema == "configured"
        with pytest.raises(PySparkException, match="prior operation failed"):
            spark.catalog.currentDatabase()
    assert remote.calls == [("set", "missing")]


def test_hc_namespace_selection_stays_in_owned_repl(hc: Any) -> None:
    remote = NamespaceSpark()
    hc_ready(hc, remote.execute, Response({"id": 1}), remote.execute, Response({}))
    bridge = LocalBridge(hc.client, hc.config)
    spark = SparkSession(bridge.connection)
    try:
        spark.sql("USE lake.sales")
        assert spark.catalog.currentDatabase() == "lake.sales"
    finally:
        spark.stop()
        bridge.close()
    paths = [(method, url.removeprefix(hc.config.livy_url))
             for method, url, _ in hc.transport.calls]
    assert paths.count(("POST", f"{EXECUTION_PATH}/statements")) == 2
    assert paths[-1] == ("DELETE", HC_PATH)
    assert hc.client._default_schema == "lake.sales"


def test_catalog_mutation_replays_response_not_remote_selection(setup: Any) -> None:
    remote = NamespaceSpark()
    ready(setup, remote.execute, Response({}))
    bridge = LocalBridge(setup.client, setup.config)
    channel = DefaultChannelBuilder(bridge.connection).toChannel()
    request = pb.ExecutePlanRequest(session_id=str(uuid4()), operation_id=str(uuid4()))
    request.plan.root.catalog.set_current_database.db_name = "lake.sales"
    try:
        stub = rpc.SparkConnectServiceStub(channel)
        first = list(stub.ExecutePlan(request, timeout=5))
        second = list(stub.ExecutePlan(request, timeout=5))
        assert first == second
        assert first[-1].HasField("result_complete")
        assert remote.calls == [("set", "lake.sales")]
    finally:
        channel.close()
        bridge.close()
    assert setup.transport.methods().count("POST") == 2


def test_uncertain_selection_does_not_replay_or_adopt_namespace(setup: Any) -> None:
    remote = NamespaceSpark()

    def execute(transport: Any) -> Response:
        RemoteSpark.execute(remote, transport)
        return Response({
            "state": "available",
            "output": {"status": "ok", "data": {"text/plain": "incomplete"}},
        })

    remote.execute = execute  # type: ignore[method-assign]
    with connection(setup, remote, 1, default_schema="configured") as spark:
        with pytest.raises(PySparkException, match="outcome could not be confirmed"):
            spark.catalog.setCurrentDatabase("new")
        assert remote.database == "new"
        assert setup.client._default_schema == "configured"
        with pytest.raises(PySparkException, match="unknown outcome"):
            spark.catalog.currentDatabase()
    assert remote.calls == [("set", "new")]


@pytest.mark.parametrize("query", [
    "USE CATALOG other", "USE x; USE y", "USE x; SELECT 1",
    "CREATE SCHEMA x LOCATION 'abfss://private'",
    "CREATE SCHEMA x COMMENT 'comment'", "CREATE SCHEMA x WITH DBPROPERTIES ('a'='b')",
    "CREATE SCHEMA x AS SELECT 1", "CREATE SCHEMA x; DROP TABLE y",
    "USE", "CREATE SCHEMA", "USE ``", "CREATE SCHEMA ``",
])
def test_namespace_sql_rejects_unsupported_options_and_multiple_statements(query: str) -> None:
    with pytest.raises(UnsupportedOperationError):
        compile_namespace_sql(query)


@pytest.mark.parametrize("query", [
    "SELECT 1", "INSERT INTO x SELECT 1", "CREATE TABLE x USING delta OPTIONS ('path' '/x')",
    "DROP TABLE x",
])
def test_other_sql_keeps_its_existing_validator(query: str) -> None:
    assert compile_namespace_sql(query) is None


@pytest.mark.parametrize("kind,field", [
    ("set_current_database", "db_name"), ("table_exists", "table_name"),
])
@pytest.mark.parametrize("name", ["", "a\x00b"])
def test_required_catalog_names_fail_before_execution(kind: str, field: str, name: str) -> None:
    relation = Relation()
    setattr(getattr(relation.catalog, kind), field, name)
    with pytest.raises(UnsupportedOperationError, match="non-empty"):
        compile_catalog(relation, default_schema=None, max_rows=10)
