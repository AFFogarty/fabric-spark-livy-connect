"""SQL metadata reads use the ordinary bounded SQL/DataFrame paths."""

import runpy
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pyarrow as pa
import pytest
from pyspark.errors import PySparkException
from pyspark.sql import Row
from pyspark.sql.connect.proto.relations_pb2 import Relation
from pyspark.sql.connect.session import SparkSession
from pyspark.sql.types import BooleanType, StringType, StructField, StructType
from test_bridge import connected as connected
from test_bridge_analytics import analytics as analytics
from test_livy import Response, ready
from test_livy import setup as setup
from test_livy_analytics import Frame, RuntimeConfig, remote

from fabric.spark.livy.connect.bridge import LocalBridge
from fabric.spark.livy.connect.dataframe import compile_dataframe
from fabric.spark.livy.connect.errors import UnsupportedOperationError
from fabric.spark.livy.connect.query import query_from_relation, validate_query, validate_read_query

EXAMPLE = Path(__file__).resolve().parents[1] / "examples" / "catalog_sql.py"
SUPPORTED = [
    "SHOW CATALOGS",
    "SHOW CATALOGS LIKE 'spark*'",
    "SHOW CATALOGS LIKE '';",
    "SHOW SCHEMAS",
    "SHOW DATABASES",
    "SHOW NAMESPACES",
    "SHOW NAMESPACES LIKE 'lake.*|other.*'",
    "/* metadata */ sHoW /* alias */ NaMeSpAcEs LIKE ''; -- end",
    "DESCRIBE TABLE dbo.some_table",
    "DESCRIBE dbo.some_table",
    "DESC dbo.some_table",
    "DESC TABLE t",
    "DESCRIBE TABLE `database`",
    "DESCRIBE `work.space`.`my lake`.`t``1`;",
    "/* metadata */ DeSc /* table */ TABLE `select`; -- end",
    "DESCRIBE HISTORY dbo.some_table",
    "DESC HISTORY `work.space`.`my lake`.`t``1` LIMIT 1;",
    "SHOW TABLES",
    "SHOW SCHEMAS LIKE '*sf100'",
    "SHOW DATABASES LIKE 'lake.*|other.*'",
    "SHOW TABLES LIKE 'orders*'",
    "SHOW TABLES IN lake.sf100",
    "SHOW TABLES IN default",
    "SHOW TABLES IN dbo",
    "SHOW TABLES FROM database.schema",
    "SHOW TABLES IN 123db",
    "SHOW TABLES FROM workspace.lake.sf100 LIKE '*'",
    "SHOW TABLES IN `work.space`.`my lake`.`sf``100` LIKE 'a;b';",
    "/* metadata */ sHoW /* target */ TaBlEs FrOm `select` -- namespace\n LIKE '*'; -- end",
    "SHOW SCHEMAS LIKE ''",
    "SHOW TABLES IN `\u8868`",
    "SHOW VIEWS",
    "SHOW VIEWS IN lake.sf100 LIKE 'v*'",
    "SHOW VIEWS FROM `work.space`.`my lake` LIKE 'a;b'",
    "SHOW COLUMNS IN t",
    "SHOW COLUMNS FROM lake.sf100.t",
    "SHOW COLUMNS IN `table` FROM `work.space`.`my lake`",
    "SHOW COLUMNS FROM t IN default",
    "SHOW CREATE TABLE t",
    "SHOW CREATE TABLE `work.space`.`my lake`.`t``1` AS SERDE;",
    "SHOW MATERIALIZED LAKE VIEWS",
    "SHOW MATERIALIZED LAKE VIEWS IN silver",
    "SHOW MATERIALIZED LAKE VIEWS FROM `work.space`.`my lake`.silver;",
    "show materialized lake views in gold",
    "SHOW CREATE MATERIALIZED LAKE VIEW products_with_sales",
    "SHOW CREATE MATERIALIZED LAKE VIEW `work.space`.`my lake`.silver.`v``1`;",
    "SHOW TBLPROPERTIES t",
    "SHOW TBLPROPERTIES lake.sf100.t ('comment')",
    "SHOW TBLPROPERTIES t ('a; DROP TABLE t')",
    "SHOW TBLPROPERTIES t (spark.sql.sources.provider)",
    "SHOW TBLPROPERTIES t (`property.with.dots`)",
    "SHOW PARTITIONS t",
    "SHOW PARTITIONS lake.sf100.t PARTITION (year=2025, month='09')",
    "SHOW PARTITIONS t PARTITION (`a.b`=-1, d=1.25, e=1e-3, b=true, n=NULL)",
    "SHOW PARTITIONS t PARTITION (d=DATE '2025-01-01', ts=TIMESTAMP '2025-01-01 00:00:00')",
    "SHOW PARTITIONS t PARTITION (ts=TIMESTAMP_NTZ '2025-01-01', a=FALSE)",
    "SHOW PARTITIONS t PARTITION (a=1L, b=-2S, c=3Y, d=4D, e=5F, f=6.0BD)",
    "SHOW PARTITIONS t PARTITION (a=X'ABCD', b=R'a\\b', c='a; DELETE FROM t')",
    "SHOW FUNCTIONS",
    "SHOW ALL FUNCTIONS",
    "SHOW SYSTEM FUNCTIONS",
    "SHOW USER FUNCTIONS",
    "SHOW FUNCTIONS IN lake.sf100",
    "SHOW SYSTEM FUNCTIONS FROM default LIKE 'abs'",
    "SHOW USER FUNCTIONS IN `work.space`.`my lake` 'f*'",
    "SHOW ALL FUNCTIONS LIKE abs",
    "SHOW FUNCTIONS abs",
    "SHOW FUNCTIONS lake.sf100.f",
    "SHOW FUNCTIONS `a.b`.`f``1`",
    "SHOW FUNCTIONS LIKE 'a*|b*'",
    "SHOW FUNCTIONS 'a*|b*'",
    "SHOW TABLE EXTENDED LIKE '*'",
    "SHOW TABLE EXTENDED IN lake.sf100 LIKE 'orders*'",
    "SHOW TABLE EXTENDED FROM `work.space`.`my lake` LIKE '*' PARTITION (year=2025)",
    "/* metadata */ show /* kind */ COLUMNS FROM `select`; -- end",
    "SHOW VIEWS LIKE R'v.*'",
    'SHOW TBLPROPERTIES t ("comment")',
]
UNSUPPORTED = [
    "SHOW", "SHOW TABLE EXTENDED",
    "SHOW NAMESPACES IN lake", "SHOW NAMESPACES FROM lake",
    "SHOW NAMESPACES LIKE", "SHOW NAMESPACES LIKE `pattern`",
    "SHOW NAMESPACES; DROP TABLE t",
    "DESC", "DESCRIBE TABLE", "DESC t extra", "DESC t;;",
    "DESCRIBE TABLE ''", "DESCRIBE TABLE ``", "DESCRIBE TABLE a..b",
    "DESCRIBE TABLE .t", "DESC t.", "DESC TABLE `unterminated",
    "DESCRIBE TABLE EXTENDED t", "DESCRIBE FORMATTED t",
    "DESCRIBE EXTENDED", "DESCRIBE FORMATTED",
    "DESCRIBE FUNCTION abs", "DESCRIBE DATABASE lake",
    "DESCRIBE SCHEMA lake", "DESCRIBE NAMESPACE lake",
    "DESCRIBE QUERY SELECT 1", "DESCRIBE TABLE t col",
    "DESCRIBE TABLE t PARTITION (day='2026-10-06')",
    "DESCRIBE TABLE t AS JSON", "DESC t; DROP TABLE t",
    "DESC `a\x00b`", "DESCRIBE TABLE `${table}`",
    "SHOW CATALOGS IN ns", "SHOW CATALOGS FROM ns", "SHOW CATALOGS LIKE",
    "SHOW CATALOGS LIKE `pattern`", "SHOW CATALOGS; DROP TABLE t",
    "SHOW 'TABLES'", "SHOW `TABLES`", "SHOW SCHEMAS FROM lake",
    "SHOW DATABASES IN lake", "SHOW TABLES IN", "SHOW TABLES IN .t",
    "SHOW TABLES IN t.", "SHOW TABLES IN a..b", "SHOW TABLES IN ''",
    "SHOW TABLES IN ``", "SHOW TABLES IN t other", "SHOW TABLES IN t FROM u",
    "SHOW TABLES LIKE", "SHOW TABLES LIKE '*', 'x'", "SHOW TABLES LIKE `pattern`",
    "SHOW TABLES LIKE '*' IN t", "SHOW TABLES LIKE '*' LIKE '*'",
    "SHOW TABLES LIMIT 5", "SHOW TABLES WHERE true", "SHOW TABLES;;",
    "SHOW TABLES; SELECT 1", "SHOW DATABASES; DROP TABLE t",
    "SHOW TABLES LIKE '*'; DELETE FROM t", "SHOW TABLES IN `${namespace}`",
    "SHOW SCHEMAS LIKE '${pattern}'", "SHOW TABLES\x00", "SHOW TABLES IN `a\x00b`",
    "SHOW TABLES LIKE 'unterminated", "SHOW TABLES IN `unterminated",
    "SHOW VIEWS IN", "SHOW VIEWS LIKE", "SHOW VIEWS WHERE true",
    "SHOW COLUMNS", "SHOW COLUMNS t", "SHOW COLUMNS IN",
    "SHOW COLUMNS IN t IN", "SHOW COLUMNS IN t LIKE '*'",
    "SHOW CREATE", "SHOW CREATE VIEW t", "SHOW CREATE TABLE",
    "SHOW CREATE TABLE t SERDE", "SHOW CREATE TABLE t AS",
    "SHOW CREATE TABLE t AS SELECT 1", "SHOW CREATE TABLE t AS `SERDE`",
    "SHOW MATERIALIZED", "SHOW MATERIALIZED LAKE", "SHOW MATERIALIZED VIEWS",
    "SHOW MATERIALIZED LAKE VIEW", "SHOW MATERIALIZED LAKE VIEWS IN",
    "SHOW MATERIALIZED LAKE VIEWS LIKE '*'", "SHOW MATERIALIZED LAKE VIEWS IN s LIKE '*'",
    "SHOW MATERIALIZED LAKE VIEWS IN s; DROP MATERIALIZED LAKE VIEW s.v",
    "SHOW CREATE MATERIALIZED LAKE VIEW", "SHOW CREATE MATERIALIZED VIEW v",
    "SHOW CREATE MATERIALIZED LAKE VIEWS v", "SHOW CREATE MATERIALIZED LAKE VIEW v AS SERDE",
    "SHOW CREATE MATERIALIZED LAKE VIEW `${view}`",
    "SHOW TBLPROPERTIES", "SHOW TBLPROPERTIES t ()",
    "SHOW TBLPROPERTIES t ('a', 'b')", "SHOW TBLPROPERTIES t ('a'='b')",
    "SHOW TBLPROPERTIES t (123)", "SHOW TBLPROPERTIES t 'a'",
    "SHOW TBLPROPERTIES t ('a') SET TBLPROPERTIES ('a'='b')",
    "SHOW PARTITIONS", "SHOW PARTITIONS t PARTITION",
    "SHOW PARTITIONS t PARTITION ()", "SHOW PARTITIONS t PARTITION (a)",
    "SHOW PARTITIONS t PARTITION (a=)", "SHOW PARTITIONS t PARTITION (a=1,)",
    "SHOW PARTITIONS t PARTITION (a=1 b=2)", "SHOW PARTITIONS t PARTITION (a.b=1)",
    "SHOW PARTITIONS t PARTITION ('a'=1)", "SHOW PARTITIONS t PARTITION (a=other)",
    "SHOW PARTITIONS t PARTITION (a=DEFAULT)", "SHOW PARTITIONS t PARTITION (a=abs(1))",
    "SHOW PARTITIONS t PARTITION (a=(SELECT 1))",
    "SHOW PARTITIONS t PARTITION (a=1+2)", "SHOW PARTITIONS t PARTITION (a=+1)",
    "SHOW PARTITIONS t PARTITION (a=1::INT)", "SHOW PARTITIONS t PARTITION (a=-TRUE)",
    "SHOW PARTITIONS t PARTITION (a=DATE now())",
    "SHOW PARTITIONS t PARTITION (a=INTERVAL 1 DAY)",
    "SHOW PARTITIONS t PARTITION (a=:value)", "SHOW PARTITIONS t PARTITION (a=?)",
    "SHOW PARTITIONS t PARTITION (a=1) PARTITION (b=2)",
    "SHOW EXTERNAL FUNCTIONS", "SHOW ALL SYSTEM FUNCTIONS",
    "SHOW 'ALL' FUNCTIONS", "SHOW `FUNCTIONS`", "SHOW FUNCTIONS LIKE",
    "SHOW FUNCTIONS IN", "SHOW FUNCTIONS LIKE '*' IN ns",
    "SHOW FUNCTIONS IN ns LIKE '*' LIKE 'x'", "SHOW FUNCTIONS LIKE *",
    "SHOW FUNCTIONS LIKE abs()", "SHOW FUNCTIONS WHERE true",
    "SHOW FUNCTIONS IN ns FROM ns", "SHOW FUNCTIONS LIKE '*' LIMIT 1",
    "SHOW TABLE EXTENDED IN ns", "SHOW TABLE EXTENDED '*'",
    "SHOW TABLE EXTENDED LIKE `x`", "SHOW TABLE EXTENDED LIKE '*' IN ns",
    "SHOW TABLE EXTENDED PARTITION (a=1) LIKE '*'",
    "SHOW TABLE EXTENDED LIKE '*' PARTITION (a=1) garbage",
    "SHOW CREATE TABLE IDENTIFIER('t')",
    "SHOW VIEWS IN 'ns'", "SHOW COLUMNS IN a..b", "SHOW PARTITIONS t.",
    "SHOW ALL FUNCTIONS; SELECT 1", "SHOW VIEWS; DROP VIEW v",
    "SHOW CREATE TABLE t; INSERT INTO t VALUES (1)",
    "SHOW TBLPROPERTIES t ('x'); DELETE FROM t",
    "SHOW PARTITIONS t PARTITION (a='x'); TRUNCATE TABLE t",
    "SHOW TABLE EXTENDED LIKE '*'; DROP TABLE t",
    "SHOW COLUMNS IN t;;", "SHOW FUNCTIONS LIKE '${pattern}'",
    "SHOW PARTITIONS t PARTITION (a='${value}')", "SHOW CREATE TABLE `a\x00b`",
]


def remote_response(spark: Any) -> Any:
    execute = remote(spark)

    def execute_response(transport: Any) -> Response:
        try:
            return execute(transport)
        except ValueError as error:
            return Response({
                "state": "available",
                "output": {
                    "status": "error", "ename": "ValueError", "evalue": str(error),
                },
            })

    return execute_response


@pytest.mark.parametrize("query", SUPPORTED)
def test_show_read_validation_preserves_text(query: str) -> None:
    validate_read_query(query)
    relation = Relation()
    relation.sql.query = query
    assert query_from_relation(relation) == query
    assert compile_dataframe(relation).statements == (f"_df0 = spark.sql({query!r})",)
    with pytest.raises(UnsupportedOperationError):
        validate_query(query)  # The separate SELECT-only validator stays SELECT-only.


@pytest.mark.parametrize("query", UNSUPPORTED + [
    pytest.param("SHOW TABLES " + "x" * 256_000, id="oversized"),
])
def test_unsupported_show_validation(query: str) -> None:
    with pytest.raises(UnsupportedOperationError):
        validate_read_query(query)


@pytest.mark.parametrize("query", SUPPORTED)
@pytest.mark.parametrize("suffix", ["; SELECT 1", "; DROP TABLE t", "\x00", " -- ${value}"])
def test_each_show_form_rejects_extra_statements_and_unsafe_text(
    query: str, suffix: str,
) -> None:
    with pytest.raises(UnsupportedOperationError):
        validate_read_query(query + "\n" + suffix)


def test_show_limit_counts_utf8_bytes() -> None:
    with pytest.raises(UnsupportedOperationError, match="256 KB"):
        validate_read_query("SHOW VIEWS LIKE '" + "\u8868" * 86_000 + "'")


@pytest.mark.parametrize("query", SUPPORTED)
def test_show_with_real_client(connected: Any, query: str) -> None:
    spark, backend, _ = connected
    frame = spark.sql(query)
    assert backend.calls == []
    frame.show(n=5, truncate=False)
    assert backend.calls == [(query, 5, 0, False)]
    frame.limit(3).show(n=3, truncate=20)
    plan, n, truncate, vertical = backend.dataframe_calls[-1]
    assert plan.statements[0] == f"_df0 = spark.sql({query!r})"
    assert plan.statements[-1].endswith(".limit(3)")
    assert (n, truncate, vertical) == (3, 20, False)


@pytest.mark.parametrize("query", UNSUPPORTED)
def test_unsupported_show_fails_before_backend(connected: Any, query: str) -> None:
    spark, backend, _ = connected
    with pytest.raises(PySparkException):
        spark.sql(query)
    assert backend.calls == []
    assert backend.dataframe_calls == []


@pytest.mark.parametrize(("query", "message"), [
    ("SHOW NAMESPACES LIKE", "Unsupported SHOW syntax"),
    ("SHOW TABLES WHERE true", "Unsupported SHOW syntax"),
    ("DESCRIBE FUNCTION abs", "Unsupported DESCRIBE syntax"),
    ("DESC TABLE t extra", "Unsupported DESCRIBE syntax"),
    ("SELECT (", "SELECT"),
    ("VACUUM t", "Unsupported SQL command"),
    ("EXPLAIN SELECT 1", "Unsupported SQL command"),
])
def test_read_errors_are_not_replaced_by_write_errors(
    connected: Any, query: str, message: str,
) -> None:
    spark, backend, _ = connected
    with pytest.raises(PySparkException, match=message) as error:
        spark.sql(query)
    assert "Only one INSERT" not in str(error.value)
    assert backend.calls == []
    assert backend.dataframe_calls == []


def test_parameterized_show_is_not_enabled(connected: Any) -> None:
    spark, backend, _ = connected
    with pytest.raises(PySparkException):
        spark.sql("SHOW TABLES LIKE :pattern", args={"pattern": "*"})
    assert backend.calls == []


@pytest.mark.parametrize("tables", [False, True])
@pytest.mark.parametrize("empty", [False, True])
def test_typed_metadata_schema_actions_and_transforms(
    analytics: Any, tables: bool, empty: bool,
) -> None:
    spark, backend = analytics
    if tables:
        backend.schema = StructType([
            StructField("namespace", StringType()),
            StructField("tableName", StringType()),
            StructField("isTemporary", BooleanType()),
        ])
        data = {"namespace": ["lake.sf100"], "tableName": ["orders"], "isTemporary": [False]}
        query = "SHOW TABLES IN lake.sf100"
    else:
        backend.schema = StructType([StructField("namespace", StringType())])
        data = {"namespace": ["lake.sf100"]}
        query = "SHOW DATABASES"
    backend.table = pa.table(data).slice(0, 0 if empty else 1)
    frame = spark.sql(query)
    assert frame.schema == backend.schema
    assert [row.asDict() for row in frame.collect()] == backend.table.to_pylist()
    assert frame.toArrow().to_pydict() == backend.table.to_pydict()
    assert frame.toPandas().to_dict("list") == backend.table.to_pydict()
    frame.select("namespace").filter("namespace IS NOT NULL").limit(2).collect()
    assert backend.plans[-1].statements[0] == f"_df0 = spark.sql({query!r})"
    assert len(backend.plans[-1].statements) == 4


@pytest.mark.parametrize("query", [
    "SHOW CATALOGS", "SHOW SCHEMAS", "SHOW DATABASES", "SHOW TABLES IN lake.sf100",
    "SHOW NAMESPACES", "DESCRIBE TABLE lake.sf100.t", "DESC lake.sf100.t",
    "DESCRIBE HISTORY lake.sf100.t", "DESC HISTORY lake.sf100.t LIMIT 1",
    "SHOW VIEWS IN lake.sf100", "SHOW COLUMNS IN lake.sf100.t",
    "SHOW CREATE TABLE lake.sf100.t AS SERDE", "SHOW TBLPROPERTIES lake.sf100.t ('comment')",
    "SHOW PARTITIONS lake.sf100.t PARTITION (year=2025)", "SHOW SYSTEM FUNCTIONS LIKE 'abs'",
    "SHOW TABLE EXTENDED IN lake.sf100 LIKE '*' PARTITION (year=2025)",
])
@pytest.mark.parametrize("overflow", [None, "rows", "bytes"])
def test_real_client_through_generated_livy_code(
    setup: Any, query: str, overflow: str | None,
) -> None:
    setup.config = replace(
        setup.config, max_result_rows=1 if overflow == "rows" else 10,
        max_result_bytes=1024 if overflow == "bytes" else 1_000_000,
    )
    setup.client._config = setup.config
    schema = StructType([StructField("namespace", StringType())])
    data: list[dict[str, Any]] = [{"namespace": "lake.sf100"}, {"namespace": "lake.dbo"}]
    if "TABLES" in query:
        schema.add("tableName", StringType()).add("isTemporary", BooleanType())
        data = [
            {"namespace": "lake.sf100", "tableName": "orders", "isTemporary": False},
            {"namespace": "", "tableName": "temp_view", "isTemporary": True},
        ]
    if overflow == "bytes":
        data[0]["namespace"] = "x" * 2048
    frame = Frame(schema, data)
    calls = []

    def sql(text: str) -> Frame:
        calls.append(text)
        return frame

    respond = remote_response(SimpleNamespace(sql=sql, conf=RuntimeConfig()))
    ready(setup, respond)
    if overflow is None:
        setup.transport.events.extend([
            Response({"state": "idle"}), Response({"id": 1}), respond,
        ])
    setup.transport.events.append(Response({}))
    bridge = LocalBridge(setup.client, setup.config)
    spark = SparkSession(bridge.connection)
    try:
        result = spark.sql(query)
        assert setup.transport.calls == []
        if overflow:
            with pytest.raises(PySparkException, match=f"max_result_{overflow}"):
                result.collect()
        else:
            assert [row.asDict() for row in result.collect()] == data
        assert calls == [query]
        assert frame.limits == [setup.config.max_result_rows + 1]
    finally:
        spark.stop()
        bridge.close()
    assert setup.transport.methods().count("DELETE") == 1


@pytest.mark.parametrize("failure", ["table not found", "permission denied"])
def test_describe_remote_failure_is_not_empty_success_or_retried(setup: Any, failure: str) -> None:
    calls = []

    def sql(query: str) -> Frame:
        calls.append(query)
        raise ValueError(failure)

    ready(setup, remote_response(SimpleNamespace(sql=sql)), Response({}))
    bridge = LocalBridge(setup.client, setup.config)
    spark = SparkSession(bridge.connection)
    query = "DESCRIBE TABLE lake.dbo.missing"
    try:
        frame = spark.sql(query)
        assert setup.transport.calls == []
        with pytest.raises(PySparkException, match="failed"):
            frame.collect()
        with pytest.raises(PySparkException, match="prior operation failed"):
            spark.sql(query).collect()
        assert calls == [query]
    finally:
        spark.stop()
        bridge.close()
    assert setup.transport.methods().count("DELETE") == 1


@pytest.mark.parametrize(("query", "data"), [
    ("SHOW CATALOGS", {"catalog": ["spark_catalog"]}),
    ("SHOW VIEWS", {"namespace": ["lake.sf100"], "viewName": ["v"], "isTemporary": [False]}),
    ("SHOW COLUMNS IN t", {"col_name": ["id"]}),
    ("SHOW NAMESPACES", {"namespace": ["lake.sf100"]}),
    ("DESCRIBE TABLE t", {
        "col_name": ["id", "note", "", "# Partition Information", "# col_name", "day"],
        "data_type": ["bigint", "string", "", "", "data_type", "string"],
        "comment": [None, "Note comment", "", "", "comment", None],
    }),
    ("SHOW CREATE TABLE t", {"createtab_stmt": ["CREATE TABLE t (id INT) USING delta"]}),
    ("SHOW TBLPROPERTIES t", {"key": ["comment"], "value": ["example"]}),
    ("SHOW PARTITIONS t", {"partition": ["year=2025/month=09"]}),
    ("SHOW FUNCTIONS", {"function": ["abs"]}),
    ("SHOW TABLE EXTENDED LIKE '*'", {
        "namespace": ["lake.sf100"], "tableName": ["t"], "isTemporary": [False],
        "information": ["Catalog: spark_catalog\nDatabase: sf100\n"],
    }),
])
@pytest.mark.parametrize("empty", [False, True])
def test_additional_metadata_typed_actions(
    analytics: Any, query: str, data: dict[str, list[Any]], empty: bool,
) -> None:
    spark, backend = analytics
    backend.schema = StructType([
        StructField(name, BooleanType() if isinstance(values[0], bool) else StringType())
        for name, values in data.items()
    ])
    backend.table = pa.table(data).slice(0, 0 if empty else len(next(iter(data.values()))))
    result = spark.sql(query)
    assert result.schema == backend.schema
    assert [row.asDict() for row in result.collect()] == backend.table.to_pylist()
    assert result.toArrow().to_pydict() == backend.table.to_pydict()
    pandas = result.toPandas()
    assert pandas.astype(object).where(pandas.notna(), None).to_dict("list") == (
        backend.table.to_pydict()
    )
    result.select(*data).limit(1).collect()
    assert backend.plans[-1].statements[0] == f"_df0 = spark.sql({query!r})"


@pytest.mark.parametrize("selected", [None, "lake.selected"])
@pytest.mark.parametrize("too_large", [False, True])
def test_generated_show_honors_namespace_and_display_bounds(
    setup: Any, selected: str | None, too_large: bool, capsys: pytest.CaptureFixture[str],
) -> None:
    setup.config = replace(setup.config, default_schema="lake.initial")
    setup.client._config = setup.config
    setup.client._selected_database = selected
    events = []
    display = "x" * (setup.config.max_display_bytes + 1) if too_large else "namespace\nlake.sf100"
    frame = SimpleNamespace(_jdf=SimpleNamespace(
        showString=lambda n, truncate, vertical: events.append(
            ("show", n, truncate, vertical),
        ) or display,
    ))
    runtime = SimpleNamespace(
        catalog=SimpleNamespace(
            setCurrentDatabase=lambda name: events.append(("database", name)),
        ),
        sql=lambda query: events.append(("sql", query)) or frame,
    )
    ready(setup, remote_response(runtime), Response({}))
    bridge = LocalBridge(setup.client, setup.config)
    spark = SparkSession(bridge.connection)
    try:
        if too_large:
            with pytest.raises(PySparkException):
                spark.sql("SHOW TABLES").show(n=5, truncate=False)
        else:
            spark.sql("SHOW TABLES").show(n=5, truncate=False)
            assert capsys.readouterr().out == display + "\n"
        assert events == [
            ("database", selected or "lake.initial"), ("sql", "SHOW TABLES"),
            ("show", 5, 0, False),
        ]
        assert setup.client._selected_database == selected
    finally:
        spark.stop()
        bridge.close()


def test_example_sql_and_typed_collection(
    analytics: Any, capsys: pytest.CaptureFixture[str],
) -> None:
    spark, backend = analytics
    backend.schema = StructType([StructField("namespace", StringType())])
    backend.table = pa.table({"namespace": ["workspace.lake.sf100"]})
    namespace = "`work.space`.`my lake`.`sf100`"
    runpy.run_path(str(EXAMPLE))["show_catalog"](spark, namespace)
    assert [call[0] for call in backend.calls] == [
        "SHOW SCHEMAS", "SHOW DATABASES", "SHOW NAMESPACES",
        "SHOW SCHEMAS LIKE '*sf100'", "SHOW TABLES",
        f"SHOW TABLES IN {namespace}", f"SHOW TABLES FROM {namespace} LIKE '*'",
    ]
    assert backend.plans[-1].statements == ("_df0 = spark.sql('SHOW SCHEMAS')",)
    assert "Collected 1 schema rows" in capsys.readouterr().out


@pytest.mark.parametrize("fail", [False, True])
def test_example_main_cleanup(monkeypatch: pytest.MonkeyPatch, fail: bool) -> None:
    import fabric.spark.livy.connect as package

    events = []

    def sql(query: str) -> Any:
        events.append(query)
        if fail:
            raise RuntimeError("metadata unavailable")
        return SimpleNamespace(
            show=lambda **kwargs: None, collect=lambda: [Row(namespace="lake.sf100")],
        )

    @contextmanager
    def session(**options: Any) -> Any:
        assert options["authentication"] == "azure-cli"
        assert options["livy_session_reuse"] is False
        try:
            yield SimpleNamespace(sql=sql)
        finally:
            events.append("closed")

    monkeypatch.setattr(package, "FabricSparkSession", session)
    monkeypatch.setenv("FABRIC_WORKSPACE_ID", "workspace")
    monkeypatch.setenv("FABRIC_LAKEHOUSE_ID", "lakehouse")
    if fail:
        with pytest.raises(RuntimeError, match="metadata unavailable"):
            runpy.run_path(str(EXAMPLE), run_name="__main__")
        assert events == ["SHOW SCHEMAS", "closed"]
    else:
        runpy.run_path(str(EXAMPLE), run_name="__main__")
        assert events[-1] == "closed"
