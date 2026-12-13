"""Offline lifecycle contracts, including real pinned-client view commands."""

import ast
from collections.abc import Callable, Iterator
from typing import Any

import pytest
from pyspark.sql.connect import functions as F
from pyspark.sql.connect.proto import commands_pb2 as commands
from pyspark.sql.connect.session import SparkSession
from pyspark.sql.types import LongType, StructField, StructType

from fabric.spark.livy.connect.errors import UnsupportedOperationError
from fabric.spark.livy.connect.lifecycle import compile_lifecycle_sql, compile_view_command


@pytest.mark.parametrize(
    "query",
    [
        "CREATE VIEW v AS SELECT 1 AS a",
        "CREATE OR REPLACE VIEW db.v (a, b) AS SELECT 1, 2",
        "CREATE VIEW IF NOT EXISTS db.v AS SELECT * FROM db.t",
        "CREATE TEMPORARY VIEW v AS SELECT 1",
        "CREATE OR REPLACE TEMPORARY VIEW `odd``name` (a) AS SELECT 1",
        "/* retained */ CREATE VIEW v AS WITH x AS (SELECT 1 AS a) SELECT a FROM x;",
        "CREATE VIEW v AS SELECT ';DROP TABLE t' AS a",
        "DROP VIEW v",
        "DROP VIEW IF EXISTS `db`.`v`",
        "DROP TABLE t",
        "DROP TABLE IF EXISTS catalog.db.t;",
        "ALTER TABLE db.t RENAME TO db.u",
        "ALTER TABLE db.t RENAME COLUMN old_name TO new_name",
        "ALTER TABLE `lake`.`schema`.`t` RENAME COLUMN `old.name` TO `new``name`",
        "ALTER TABLE t DROP COLUMN old_name",
        "ALTER TABLE t DROP COLUMNS a, b",
        "ALTER TABLE t DROP COLUMNS (`a.b`, `c``d`);",
        "ALTER TABLE t ADD COLUMNS (a INT, b STRING COMMENT 'text')",
        "ALTER TABLE t ADD COLUMNS (a ARRAY<INT>, b MAP<STRING, ARRAY<DOUBLE>>)",
        "ALTER TABLE t ADD COLUMNS (a STRUCT<x:INT,y:DECIMAL(10,2)>)",
        "ALTER TABLE t ADD COLUMNS (a TIMESTAMP_NTZ, b CHAR(2), c VARCHAR(64))",
        "ALTER TABLE t ADD COLUMNS (a DECIMAL, b NUMERIC(38), c BINARY)",
        "ALTER TABLE t SET TBLPROPERTIES ('comment'='retained', 'enabled'=true, 'n'=-1.5)",
        "ALTER TABLE t SET TBLPROPERTIES (delta.appendOnly='true')",
        "ALTER TABLE t UNSET TBLPROPERTIES ('comment')",
        "ALTER TABLE t UNSET TBLPROPERTIES IF EXISTS ('a', 'b')",
        "TRUNCATE TABLE db.t;",
    ],
)
def test_sql_preserved_and_replayed(query: str) -> None:
    preview = compile_lifecycle_sql(query)
    assert preview is not None
    assert preview.statements == ()
    assert preview.result == f"spark.sql({query!r})"
    calls: list[str] = []

    class RecordingSpark:
        def sql(self, value: str) -> str:
            calls.append(value)
            return "mutation-result"

    ast.parse(preview.result)
    assert eval(preview.result, {"spark": RecordingSpark()}) == "mutation-result"
    assert calls == [query]


@pytest.mark.parametrize("namespace", ["`lakehouse`.`schema`", "`workspace`.`lakehouse`.`schema`"])
def test_persistent_example_with_qualified_names(namespace: str) -> None:
    table = f"{namespace}.`example_table`"
    view = f"{namespace}.`example_view`"
    renamed = f"{namespace}.`renamed_table`"
    queries = [
        f"CREATE VIEW {view} AS SELECT id,note FROM {table}",
        f"ALTER TABLE {table} SET TBLPROPERTIES ('fabric.example'='milestone23')",
        f"ALTER TABLE {table} UNSET TBLPROPERTIES ('fabric.example')",
        f"ALTER TABLE {table} ADD COLUMNS (quantity INT)",
        f"DROP VIEW {view}",
        f"ALTER TABLE {table} RENAME TO {renamed}",
        f"TRUNCATE TABLE {renamed}",
        f"DROP TABLE {renamed}",
    ]
    for query in queries:
        preview = compile_lifecycle_sql(query)
        assert preview is not None
        assert preview.result == f"spark.sql({query!r})"


@pytest.mark.parametrize(
    "query",
    [
        "",
        "SELECT 1",
        "SELECT 'unterminated",
        "SHOW VIEWS",
        "CREATE TABLE t (a INT) USING delta",
        "CREATE TABLE t AS SELECT 1",
        "CREATE TABLE view AS SELECT 1",
        "INSERT INTO t SELECT 1",
        "CREATE DATABASE d",
        "DROP DATABASE d",
        "ALTER VIEW v AS SELECT 1",
        "CACHE TABLE t",
    ],
)
def test_unrelated_sql_is_not_claimed(query: str) -> None:
    assert compile_lifecycle_sql(query) is None


@pytest.mark.parametrize(
    "query",
    [
        "CREATE VIEW",
        "CREATE VIEW v",
        "CREATE VIEW v AS",
        "CREATE /* split */ VIEW v AS SELECT 'unterminated",
        "CREATE OR VIEW v AS SELECT 1",
        "CREATE OR REPLACE VIEW IF NOT EXISTS v AS SELECT 1",
        "CREATE TEMPORARY VIEW IF NOT EXISTS v AS SELECT 1",
        "CREATE TEMPORARY VIEW db.v AS SELECT 1",
        "CREATE TEMP VIEW v AS SELECT 1",
        "CREATE GLOBAL TEMPORARY VIEW v AS SELECT 1",
        "CREATE VIEW global_temp.v AS SELECT 1",
        "CREATE VIEW v USING parquet",
        "CREATE VIEW v LOCATION '/somewhere' AS SELECT 1",
        "CREATE VIEW v TBLPROPERTIES ('a'='b') AS SELECT 1",
        "CREATE VIEW v COMMENT 'x' AS SELECT 1",
        "CREATE VIEW v (a, A) AS SELECT 1, 2",
        "CREATE VIEW v (a,) AS SELECT 1",
        "CREATE VIEW v AS SHOW TABLES",
        "CREATE VIEW v AS DROP TABLE t",
        "CREATE VIEW v AS SELECT 1; DROP TABLE t",
        "CREATE VIEW v AS SELECT * INTO t FROM s",
        "CREATE VIEW v AS SELECT '${secret}'",
        "CREATE VIEW v AS SELECT '\x00'",
        "DROP VIEW v CASCADE",
        "DROP TABLE t PURGE",
        "DROP TABLE t; SELECT 1",
        "DROP TABLE t;;",
        "DROP TABLE IF NOT EXISTS t",
        "DROP TABLE global_temp.v",
        "DROP TABLE",
        "DROP VIEW",
        "ALTER TABLE t RENAME COLUMN a",
        "ALTER TABLE t RENAME COLUMN a TO b CASCADE",
        "ALTER TABLE t RENAME COLUMN a.b TO c",
        "ALTER TABLE t RENAME COLUMN a TO b.c",
        "ALTER TABLE t RENAME COLUMNS a TO b",
        "ALTER TABLE t DROP COLUMN",
        "ALTER TABLE t DROP COLUMNS ()",
        "ALTER TABLE t DROP COLUMNS (a,)",
        "ALTER TABLE t DROP COLUMNS (a, A)",
        "ALTER TABLE t DROP COLUMN a.b",
        "ALTER TABLE t DROP COLUMN a CASCADE",
        "ALTER TABLE t DROP COLUMN a PURGE",
        "ALTER TABLE t DROP COLUMN IF EXISTS a",
        "ALTER TABLE t DROP COLUMNS a; DROP TABLE t",
        "ALTER TABLE t RENAME TO u CASCADE",
        "ALTER TABLE t SET LOCATION '/somewhere'",
        "ALTER TABLE t ADD COLUMN a INT",
        "ALTER TABLE t ADD COLUMNS ()",
        "ALTER TABLE t ADD COLUMNS (a INT, A STRING)",
        "ALTER TABLE t ADD COLUMNS (a INT NOT NULL)",
        "ALTER TABLE t ADD COLUMNS (a INT DEFAULT 1)",
        "ALTER TABLE t ADD COLUMNS (a INT FIRST)",
        "ALTER TABLE t ADD COLUMNS (a UNSUPPORTED)",
        "ALTER TABLE t ADD COLUMNS (a DECIMAL(39,2))",
        "ALTER TABLE t ADD COLUMNS (a DECIMAL(0))",
        "ALTER TABLE t ADD COLUMNS (a DECIMAL(10,11))",
        "ALTER TABLE t ADD COLUMNS (a CHAR(0))",
        "ALTER TABLE t ADD COLUMNS (a VARCHAR(999999))",
        "ALTER TABLE t SET TBLPROPERTIES ()",
        "ALTER TABLE t SET TBLPROPERTIES ('a')",
        "ALTER TABLE t SET TBLPROPERTIES ('a'='b',)",
        "ALTER TABLE t SET TBLPROPERTIES ('a'='b', 'A'='c')",
        "ALTER TABLE t SET TBLPROPERTIES ('location'='other')",
        "ALTER TABLE t SET TBLPROPERTIES ('provider'='jdbc')",
        "ALTER TABLE t SET TBLPROPERTIES ('spark.sql.sources.provider'='jdbc')",
        "ALTER TABLE t SET TBLPROPERTIES ('option.path'='/other')",
        "ALTER TABLE t SET TBLPROPERTIES ('a'=concat('b','c'))",
        "ALTER TABLE t SET TBLPROPERTIES ('a'=NULL)",
        "ALTER TABLE t SET TBLPROPERTIES ('a'=1L)",
        "ALTER TABLE t UNSET TBLPROPERTIES ('a'='b')",
        "ALTER TABLE t UNSET TBLPROPERTIES IF NOT EXISTS ('a')",
        "TRUNCATE TABLE t PARTITION (a=1)",
        "TRUNCATE TABLE",
    ],
)
def test_malformed_or_unapproved_sql_rejected(query: str) -> None:
    with pytest.raises(UnsupportedOperationError):
        compile_lifecycle_sql(query)


def test_sql_bounds() -> None:
    for query in [
        "CREATE VIEW v AS SELECT '" + "x" * 256_000 + "'",
        "ALTER TABLE t SET TBLPROPERTIES ('a'='" + "x" * 4097 + "')",
        "ALTER TABLE t SET TBLPROPERTIES ('" + "a" * 257 + "'='x')",
        "ALTER TABLE t ADD COLUMNS (" + ",".join(f"a{i} INT" for i in range(101)) + ")",
        "ALTER TABLE t DROP COLUMNS (" + ",".join(f"a{i}" for i in range(101)) + ")",
        "ALTER TABLE t ADD COLUMNS (a " + "ARRAY<" * 10 + "INT" + ">" * 10 + ")",
    ]:
        with pytest.raises(UnsupportedOperationError):
            compile_lifecycle_sql(query)


@pytest.fixture
def spark(
    monkeypatch: pytest.MonkeyPatch, offline_plan_client: Callable[[SparkSession], None],
) -> Iterator[SparkSession]:
    session = SparkSession("sc://localhost:1")
    offline_plan_client(session)
    monkeypatch.setattr(session, "is_mock_session", True, raising=False)
    monkeypatch.setattr(
        session.client, "_analyze",
        lambda *a, **k: pytest.fail("Offline lifecycle tests must not contact a server"),
    )
    try:
        yield session
    finally:
        session.client.close()


def capture(
    spark: SparkSession, monkeypatch: pytest.MonkeyPatch, operation: Callable[[], Any]
) -> commands.Command:
    calls: list[commands.Command] = []

    def execute(command: commands.Command, *args: Any, **kwargs: Any) -> tuple:
        calls.append(command)
        return None, None, None

    monkeypatch.setattr(spark.client, "execute_command", execute)
    operation()
    assert len(calls) == 1
    return calls[0]


@pytest.mark.parametrize("replace", [False, True])
@pytest.mark.parametrize("name", ["v", "`odd.name`", "`quote'and``tick`"])
def test_pinned_view_command_roundtrip(
    spark: SparkSession, monkeypatch: pytest.MonkeyPatch, replace: bool, name: str
) -> None:
    method = "createOrReplaceTempView" if replace else "createTempView"
    df = spark.range(3).select((F.col("id") + 1).alias("value"))
    command = capture(spark, monkeypatch, lambda: getattr(df, method)(name))
    assert command.WhichOneof("command_type") == "create_dataframe_view"
    program = compile_view_command(command)
    assert program is not None
    source = "\n".join(program.statements)
    ast.parse(source)
    replay = capture(spark, monkeypatch, lambda: exec(source, {"spark": spark, "_f": F}))
    assert replay.create_dataframe_view.name == name
    assert replay.create_dataframe_view.replace == replace
    assert not replay.create_dataframe_view.is_global
    assert compile_view_command(replay) is not None


@pytest.mark.parametrize("method", ["createGlobalTempView", "createOrReplaceGlobalTempView"])
def test_global_command_rejected(
    spark: SparkSession, monkeypatch: pytest.MonkeyPatch, method: str
) -> None:
    command = capture(spark, monkeypatch, lambda: getattr(spark.range(1), method)("v"))
    with pytest.raises(UnsupportedOperationError, match="Global"):
        compile_view_command(command)


@pytest.mark.parametrize("name", ["", "db.v", "a; DROP TABLE t", "a\x00", "${name}", "`broken"])
def test_bad_view_name(name: str) -> None:
    command = commands.Command()
    command.create_dataframe_view.name = name
    command.create_dataframe_view.input.range.end = 1
    with pytest.raises(UnsupportedOperationError):
        compile_view_command(command)


def test_unknown_and_unrelated_commands() -> None:
    assert compile_view_command(commands.Command()) is None
    command = commands.Command()
    command.write_operation.path = "target"
    assert compile_view_command(command) is None
    command.create_dataframe_view.name = "v"
    command.create_dataframe_view.input.range.end = 1
    command.MergeFromString(b"\xf8\x07\x01")
    with pytest.raises(UnsupportedOperationError, match="Unknown"):
        compile_view_command(command)


@pytest.mark.parametrize("query", ["SHOW TABLES", "DROP TABLE t", "SELECT 1; SELECT 2"])
def test_view_sql_source_is_select_only(query: str) -> None:
    command = commands.Command()
    command.create_dataframe_view.name = "v"
    command.create_dataframe_view.input.sql.query = query
    with pytest.raises(UnsupportedOperationError):
        compile_view_command(command)


def test_missing_view_input() -> None:
    command = commands.Command()
    command.create_dataframe_view.name = "v"
    with pytest.raises(UnsupportedOperationError, match="input"):
        compile_view_command(command)


def test_bounded_local_view(
    spark: SparkSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = {
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.timestampType": "TIMESTAMP_LTZ",
        "spark.sql.session.localRelationCacheThreshold": "1048576",
        "spark.sql.session.localRelationChunkSizeRows": "10000",
        "spark.sql.session.localRelationChunkSizeBytes": "1048576",
        "spark.sql.session.localRelationBatchOfChunksSizeBytes": "1048576",
    }
    monkeypatch.setattr(
        spark.client, "get_config_dict",
        lambda *keys: {key: config.get(key, "false") for key in keys},
    )
    df = spark.createDataFrame([(1,), (2,)], StructType([StructField("value", LongType())]))
    command = capture(spark, monkeypatch, lambda: df.createTempView("v"))
    program = compile_view_command(command)
    assert program is not None
    source = "\n".join(program.statements)
    ast.parse(source)
    replay = capture(spark, monkeypatch, lambda: exec(source, {"spark": spark, "_f": F}))
    assert compile_view_command(replay) is not None
    with pytest.raises(UnsupportedOperationError):
        compile_view_command(command, max_local_rows=1)
    with pytest.raises(UnsupportedOperationError):
        compile_view_command(command, max_local_bytes=1)
