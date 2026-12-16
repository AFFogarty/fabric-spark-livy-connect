"""Opt-in SQL pass-through runs unrecognized statements verbatim, eagerly and once."""

from dataclasses import replace
from typing import Any

import pytest
from pyspark.errors import PySparkException
from pyspark.sql.connect.session import SparkSession
from pyspark.sql.types import StringType, StructField, StructType
from test_catalog_namespace import NamespaceSpark, connection
from test_livy import setup as setup
from test_livy_analytics import Frame

from fabric.spark.livy.connect.bridge import LocalBridge
from fabric.spark.livy.connect.errors import UnsupportedOperationError
from fabric.spark.livy.connect.passthrough import compile_passthrough_sql

# Statements no local validator recognizes, including the MLV grammar.
UNRECOGNIZED = "OPTIMIZE MATERIALIZED LAKE VIEW silver.v"
SHOW = "SHOW MATERIALIZED LAKE VIEWS IN silver LIKE 'v*'"
SHOW_SCHEMA = StructType([
    StructField("namespace", StringType()), StructField("name", StringType()),
])
# Security-sensitive families stay local even with the opt-in, including variants
# where sqlglot fuses keywords into one token or folds the tail into one string.
DENIED = [
    "SET spark.sql.shuffle.partitions = 7", "/* c */ set a=b", "SET -v", "SET VAR v = 1",
    "SET TIME ZONE 'UTC'", "RESET", "RESET spark.sql.ansi.enabled",
    "CACHE TABLE t", "CACHE LAZY TABLE t AS SELECT 1", "UNCACHE TABLE t", "clear cache",
    "ADD JAR /tmp/x.jar", "add jars 'x.jar'", "ADD FILE 'x'", "ADD FILES 'x'", "ADD ARCHIVE 'x'",
    "-- note\nADD ARCHIVES 'x'", "EXECUTE IMMEDIATE 'SET a = b'", "execute immediate stmt USING 1",
    "BEGIN SELECT 1; END", "lbl: BEGIN SELECT 1; END", "OPTIMIZE t; SET a = b",
    "ADD JARS 'x'; SET a = b", "VACUUM t; RESET", "OPTIMIZE t WHERE c = ';'",
    "CREATE FUNCTION f AS 'com.example.Udf'", "CREATE TEMP FUNCTION f AS 'c' USING JAR 'j.jar'",
    "CREATE OR REPLACE TEMPORARY FUNCTION f AS 'c'", "create function f using jar 'j.jar'",
    # Spark ends comments differently from the local tokenizer (nested '/*+' does not
    # nest; a backslash-newline continues '--'), so comments are refused outright.
    "/* /*+ */ SET spark.sql.ansi.enabled=`false` --*/ OPTIMIZE t",
    "/* /*+ */ CREATE TEMPORARY FUNCTION f AS 'c' USING JAR 'abfss://x/j.jar' --*/ OPTIMIZE t",
    "/* /*+ */ CLEAR CACHE --*/ OPTIMIZE t",
    "-- note \\\nOPTIMIZE t\nSET spark.sql.ansi.enabled=false",
    "-- note \\\nVACUUM t\nADD JAR 'abfss://x/j.jar'", "OPTIMIZE t WHERE c = 'a--b'",
    # Class names in any literal form are refused: only `name (params) ... RETURN` passes.
    "CREATE FUNCTION f AS r'com.example.Udf'", 'CREATE FUNCTION f AS R"com.example.Udf"',
    'CREATE FUNCTION f AS "com.example.Udf"', "CREATE FUNCTION IF NOT EXISTS db.f AS 'c'",
    # IDENTIFIER(<expr>) can name the function; its parentheses are not a parameter list.
    "CREATE FUNCTION IDENTIFIER('f') AS 'com.example.Udf'",
    "create temporary function identifier ('f') as 'com.example.Udf'",
    "CREATE OR REPLACE FUNCTION IDENTIFIER('db.f') AS r'com.example.Udf'",
    "CREATE FUNCTION IF NOT EXISTS IDENTIFIER('db' || '.f') AS 'c'",
    "CREATE FUNCTION IDENTIFIER('f'", "CREATE FUNCTION IDENTIFIER('f') USING JAR 'j.jar'",
    # Streaming stays behind allow_streaming and spark.readStream, never pass-through.
    "SELECT * FROM STREAM(t)", "select * from stream t",
    "SELECT * FROM a JOIN STREAM(b) ON a.k = b.k", "CREATE TABLE x AS SELECT * FROM STREAM(t)",
    "CREATE MATERIALIZED LAKE VIEW v AS SELECT * FROM STREAM t",
    # sqlglot folds these commands' tails into one string token; they are rescanned.
    "EXPLAIN SELECT * FROM STREAM(s)", "explain extended select * from stream s",
    "OPTIMIZE t WHERE d IN (SELECT d FROM STREAM s)", "EXPLAIN EXPLAIN SELECT * FROM STREAM s",
    "CALL p((SELECT * FROM STREAM s))",
    # Pass-through has no parse tree, so STREAM is refused in any position.
    "SELECT delete FROM STREAM s", "SELECT a AS distinct FROM STREAM(lake.events)",
    "INSERT INTO lake.t SELECT x AS delete FROM STREAM(lake.events)",
    "SELECT * FROM lake.t AS limit, STREAM(lake.events)", "OPTIMIZE stream WHERE d = 1",
]
ALLOWED = [
    UNRECOGNIZED, "VACUUM silver.orders RETAIN 168 HOURS", "OPTIMIZE t ZORDER BY (c);",
    "REFRESH MATERIALIZED LAKE VIEW silver.v INCREMENTAL", "LIST JARS", "DECLARE VARIABLE v INT",
    "CREATE FUNCTION add_one(x INT) RETURNS INT RETURN x + 1", "MSCK REPAIR TABLE t",
    "CREATE FUNCTION IF NOT EXISTS db.add_one(x INT) RETURNS INT RETURN x + 1",
    "CREATE OR REPLACE TEMPORARY FUNCTION `my fn`() RETURNS INT RETURN 1",
    "CREATE FUNCTION IDENTIFIER('f')() RETURNS INT RETURN 1",
    "CREATE FUNCTION f () RETURNS INT RETURN 1",
    "CREATE FUNCTION f(t STRING) RETURNS TABLE (a INT) RETURN SELECT a FROM t2 JOIN t3 USING (a)",
    "CREATE FUNCTION g() RETURNS TABLE (a INT) RETURN SELECT a FROM stream",
    "MSCK REPAIR TABLE stream", "EXPLAIN SELECT * FROM stream", "OPTIMIZE `stream` WHERE d = 1",
    "SELECT 'stream x' AS c FROM t, stream",
]


class PassthroughSpark(NamespaceSpark):
    def __init__(self, failing: str | None = None) -> None:
        super().__init__()
        self.failing = failing

    def sql(self, query: str) -> Any:
        if query == self.failing:
            self.calls.append(("sql", query))
            raise ValueError("remote statement failed")
        if "MATERIALIZED" in query.upper() or query.startswith("VACUUM"):
            self.calls.append(("sql", query))
            if query.startswith("SHOW"):
                return Frame(SHOW_SCHEMA, [{"namespace": "lake.silver", "name": "v"}])
            return Frame(StructType([]), [])
        return super().sql(query)


def _local_rejection(setup: Any, query: str, message: str, passthrough: bool) -> None:
    bridge = LocalBridge(setup.client, replace(setup.config, sql_passthrough=passthrough))
    spark = SparkSession(bridge.connection)
    try:
        with pytest.raises(PySparkException, match=message):
            spark.sql(query)
        assert setup.transport.calls == []
    finally:
        spark.stop()
        bridge.close()


def test_passthrough_is_off_by_default(setup: Any) -> None:
    assert setup.config.sql_passthrough is False
    _local_rejection(setup, UNRECOGNIZED, "Unsupported SQL command", passthrough=False)


@pytest.mark.parametrize("query", [UNRECOGNIZED, "VACUUM silver.orders RETAIN 168 HOURS"])
def test_unrecognized_sql_runs_verbatim_once_when_enabled(setup: Any, query: str) -> None:
    remote = PassthroughSpark()
    with connection(setup, remote, 5, sql_passthrough=True) as spark:
        result = spark.sql(query)
        assert remote.calls.count(("sql", query)) == 1
        assert result.collect() == []
        assert result.collect() == []
    assert remote.calls.count(("sql", query)) == 1


def test_unrecognized_show_is_eager_and_returns_rows(setup: Any) -> None:
    remote = PassthroughSpark()
    with connection(setup, remote, 3, sql_passthrough=True) as spark:
        result = spark.sql(SHOW)
        assert remote.calls.count(("sql", SHOW)) == 1
        assert [row.asDict() for row in result.collect()] == [
            {"namespace": "lake.silver", "name": "v"},
        ]
    assert remote.calls.count(("sql", SHOW)) == 1


@pytest.mark.parametrize("query", [
    "INSERT INTO lake.t SELECT 1 AS id",
    "REFRESH MATERIALIZED LAKE VIEW silver.v",
    UNRECOGNIZED,
])
def test_execution_failure_is_reported_and_never_replayed(setup: Any, query: str) -> None:
    # Recognized writes, recognized MLV statements and pass-through all execute once.
    remote = PassthroughSpark(failing=query)
    with connection(setup, remote, 1, sql_passthrough=True) as spark:
        with pytest.raises(PySparkException, match="remote Spark"):
            spark.sql(query)
        with pytest.raises(PySparkException, match="prior operation failed"):
            spark.sql(query)
    assert remote.calls.count(("sql", query)) == 1


@pytest.mark.parametrize(("passthrough", "query", "message"), [
    (False, UNRECOGNIZED, "Unsupported SQL command"),
    (False, SHOW, "Unsupported SHOW syntax"),
    (False, "VACUUM t", "Unsupported SQL command"),
    (True, "OPTIMIZE t WHERE d = '${secret}'", "variable substitution"),
    (True, "OPTIMIZE t\x00", "variable substitution"),
    (True, "CREATE SCHEMA s LOCATION '/elsewhere'", "namespace SQL options"),
    (True, "SET spark.sql.shuffle.partitions = 7", "pass-through does not run SET"),
    (True, "ADD JAR /tmp/x.jar", "pass-through does not run ADD"),
    (True, "EXECUTE IMMEDIATE 'SET a = b'", "pass-through does not run EXECUTE"),
    (True, "OPTIMIZE t; SET a = b", "pass-through does not run multiple"),
    (True, "/* /*+ */ SET a = b --*/ OPTIMIZE t", "pass-through does not run SQL comments"),
    (True, "CREATE TABLE x AS SELECT * FROM STREAM t", "pass-through does not run SQL STREAM"),
])
def test_local_rejection_without_fabric_contact(
    setup: Any, passthrough: bool, query: str, message: str,
) -> None:
    _local_rejection(setup, query, message, passthrough)


@pytest.mark.parametrize(
    ("passthrough", "streaming"), [(False, False), (True, False), (True, True)],
)
@pytest.mark.parametrize("query", [
    "SELECT * FROM STREAM(lake.events)", "SELECT event AS delete FROM STREAM(lake.events)",
    "INSERT INTO lake.t SELECT x AS delete FROM STREAM(lake.events)",
    "CREATE OR REPLACE MATERIALIZED LAKE VIEW mv AS SELECT * FROM STREAM(src)",
    "SELECT event AS delete FROM LATERAL STREAM(lake.events) AS s",
    "CREATE OR REPLACE VIEW lake.v AS SELECT event AS delete FROM LATERAL STREAM(lake.events) AS s",
    "CREATE MATERIALIZED LAKE VIEW mv AS SELECT event AS delete FROM LATERAL STREAM(lake.events)",
])
def test_sql_stream_relations_never_reach_fabric(
    setup: Any, query: str, passthrough: bool, streaming: bool,
) -> None:
    bridge = LocalBridge(
        setup.client,
        replace(setup.config, sql_passthrough=passthrough, allow_streaming=streaming),
    )
    spark = SparkSession(bridge.connection)
    try:
        with pytest.raises(PySparkException, match="SQL STREAM relations"):
            spark.sql(query)
        assert setup.transport.calls == []
    finally:
        spark.stop()
        bridge.close()


def test_parameterized_sql_is_not_passed_through(setup: Any) -> None:
    bridge = LocalBridge(setup.client, replace(setup.config, sql_passthrough=True))
    spark = SparkSession(bridge.connection)
    try:
        with pytest.raises(PySparkException, match="non-parameterized"):
            spark.sql("REFRESH MATERIALIZED LAKE VIEW :name", args={"name": "silver.v"})
        assert setup.transport.calls == []
    finally:
        spark.stop()
        bridge.close()


@pytest.mark.parametrize("query", DENIED)
def test_security_sensitive_families_are_denied(query: str) -> None:
    with pytest.raises(UnsupportedOperationError, match="pass-through does not run"):
        compile_passthrough_sql(query)


@pytest.mark.parametrize("query", ALLOWED)
def test_other_statements_pass_through_verbatim(query: str) -> None:
    plan = compile_passthrough_sql(query)
    assert plan.result == f"spark.sql({query!r})"


def test_plan_preserves_text_and_bounds() -> None:
    query = "REFRESH MATERIALIZED LAKE VIEW silver.v FULL; "
    plan = compile_passthrough_sql(query)
    assert plan.statements == ()
    assert plan.result == f"spark.sql({query!r})"
    assert plan.write is True
    assert plan.apply_default_schema is True
    for invalid in ["", "   ", "SELECT '" + "x" * 256_000 + "'"]:
        with pytest.raises(UnsupportedOperationError):
            compile_passthrough_sql(invalid)
