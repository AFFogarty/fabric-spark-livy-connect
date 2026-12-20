"""Batch write contracts produced and replayed by the real OSS 4.1.1 client."""

import ast
from collections.abc import Callable, Iterator
from typing import Any

import pyarrow as pa
import pytest
from pyspark.sql.connect import functions as F
from pyspark.sql.connect.proto import commands_pb2 as commands
from pyspark.sql.connect.proto import expressions_pb2 as expressions
from pyspark.sql.connect.session import SparkSession

from fabric.spark.livy.connect.errors import UnsupportedOperationError
from fabric.spark.livy.connect.query import compile_sql_write, validate_query
from fabric.spark.livy.connect.writes import CompiledWrite, compile_write, validate_sql_write


@pytest.fixture
def spark(
    monkeypatch: pytest.MonkeyPatch, offline_plan_client: Callable[[SparkSession], None],
) -> Iterator[SparkSession]:
    session = SparkSession("sc://localhost:1")
    offline_plan_client(session)
    monkeypatch.setattr(session, "is_mock_session", True, raising=False)
    monkeypatch.setattr(
        session.client,
        "_analyze",
        lambda *a, **k: pytest.fail("Offline write tests must not contact a Spark server"),
    )
    try:
        yield session
    finally:
        session.client.close()


def capture(
    spark: SparkSession, monkeypatch: pytest.MonkeyPatch, operation: Callable[[], Any]
) -> commands.Command:
    captured = []

    def execute(command: commands.Command, *args: Any, **kwargs: Any) -> tuple:
        captured.append(command)
        return None, None, None

    monkeypatch.setattr(spark.client, "execute_command", execute)
    operation()
    assert len(captured) == 1
    return captured[0]


def replay(
    spark: SparkSession, monkeypatch: pytest.MonkeyPatch, command: commands.Command
) -> tuple[CompiledWrite, commands.Command]:
    program = compile_write(command)
    source = "\n".join(program.statements)
    ast.parse(source)
    result = capture(spark, monkeypatch, lambda: exec(source, {"spark": spark, "_f": F}))
    compile_write(result)
    return program, result


@pytest.mark.parametrize("mode", ["append", "overwrite", "error", "ignore"])
@pytest.mark.parametrize("method", ["save", "saveAsTable", "insertInto"])
def test_v1_modes(
    spark: SparkSession, monkeypatch: pytest.MonkeyPatch, mode: str, method: str
) -> None:
    writer = spark.range(3).write.format("delta").mode(mode).option("mergeSchema", "true")
    command = capture(spark, monkeypatch, lambda: getattr(writer, method)("target"))
    program, result = replay(spark, monkeypatch, command)
    assert result.write_operation.mode == command.write_operation.mode
    assert result.write_operation.options == command.write_operation.options
    assert result.write_operation.source == "delta"
    assert f".{method}('target')" in program.statements[-1]
    assert result.write_operation.table == command.write_operation.table


@pytest.mark.parametrize("provider", ["delta", "parquet", "orc", "csv", "json", "text", "xml"])
def test_v1_formats(spark: SparkSession, monkeypatch: pytest.MonkeyPatch, provider: str) -> None:
    writer = spark.range(2).selectExpr("cast(id as string) AS value").write
    command = capture(
        spark, monkeypatch, lambda: writer.format(provider).mode("overwrite").save("lake/path")
    )
    _, result = replay(spark, monkeypatch, command)
    assert result.write_operation.source == provider
    assert result.write_operation.path == "lake/path"


def test_v1_layout_and_escaping(spark: SparkSession, monkeypatch: pytest.MonkeyPatch) -> None:
    writer = (
        spark.table("s")
        .write.format("parquet")
        .partitionBy("p", "q")
        .bucketBy(8, "b", "a")
        .sortBy("b", "a")
        .option("compression", "snappy")
        .mode("append")
    )
    command = capture(
        spark, monkeypatch, lambda: writer.saveAsTable("`odd'namespace`.`odd``table`")
    )
    _, result = replay(spark, monkeypatch, command)
    original, output = command.write_operation, result.write_operation
    assert output.bucket_by == original.bucket_by
    assert output.partitioning_columns == original.partitioning_columns
    assert output.sort_column_names == original.sort_column_names
    assert output.table == original.table


def test_v1_cluster_and_path_option(spark: SparkSession, monkeypatch: pytest.MonkeyPatch) -> None:
    command = capture(
        spark,
        monkeypatch,
        lambda: spark.table("s").write.clusterBy("b", "a").option("path", "x").save(),
    )
    _, result = replay(spark, monkeypatch, command)
    assert list(result.write_operation.clustering_columns) == ["b", "a"]
    assert not result.write_operation.HasField("path")
    assert result.write_operation.mode == 0


@pytest.mark.parametrize(
    "method", ["create", "replace", "createOrReplace", "append", "overwrite", "overwritePartitions"]
)
def test_v2_modes(spark: SparkSession, monkeypatch: pytest.MonkeyPatch, method: str) -> None:
    df = spark.table("s")
    writer = (
        df.writeTo("`db`.`target`")
        .using("delta")
        .option("mergeSchema", "true")
        .tableProperty("comment", "customer data")
    )
    command = capture(
        spark,
        monkeypatch,
        lambda: (
            getattr(writer, method)(df["id"] > 2)
            if method == "overwrite"
            else getattr(writer, method)()
        ),
    )
    program, result = replay(spark, monkeypatch, command)
    assert result.write_operation_v2.mode == command.write_operation_v2.mode
    assert result.write_operation_v2.options == command.write_operation_v2.options
    assert result.write_operation_v2.table_properties == command.write_operation_v2.table_properties
    assert f"_writer.{method}(" in program.statements[-1]


def test_v2_partition_transforms(spark: SparkSession, monkeypatch: pytest.MonkeyPatch) -> None:
    writer = (
        spark.table("s")
        .writeTo("t")
        .using("parquet")
        .partitionedBy(
            "region",
            F.partitioning.years("dt"),
            F.partitioning.months("dt"),
            F.partitioning.days("dt"),
            F.partitioning.hours("dt"),
            F.partitioning.bucket(4, "id"),
        )
    )
    command = capture(spark, monkeypatch, writer.create)
    with pytest.warns(FutureWarning):
        _, result = replay(spark, monkeypatch, command)
    assert len(result.write_operation_v2.partitioning_columns) == 6


def test_v2_clustering(spark: SparkSession, monkeypatch: pytest.MonkeyPatch) -> None:
    command = capture(spark, monkeypatch, spark.table("s").writeTo("t").clusterBy("b", "a").create)
    _, result = replay(spark, monkeypatch, command)
    assert list(result.write_operation_v2.clustering_columns) == ["b", "a"]


def test_merge_all_actions(spark: SparkSession, monkeypatch: pytest.MonkeyPatch) -> None:
    source = spark.table("s").alias("source")
    writer = (
        source.mergeInto("target", source["id"] == F.col("target.id"))
        .withSchemaEvolution()
        .whenMatched(source["gone"])
        .delete()
        .whenMatched(source["changed"])
        .update({"value": source["value"]})
        .whenMatched()
        .updateAll()
        .whenNotMatched(source["valid"])
        .insert({"id": source["id"], "value": source["value"]})
        .whenNotMatched()
        .insertAll()
        .whenNotMatchedBySource(F.col("target.gone"))
        .delete()
        .whenNotMatchedBySource(F.col("target.changed"))
        .update({"value": F.lit("expired")})
        .whenNotMatchedBySource()
        .updateAll()
    )
    command = capture(spark, monkeypatch, writer.merge)
    program, result = replay(spark, monkeypatch, command)
    output = result.merge_into_table_command
    assert output.with_schema_evolution
    assert [a.merge_action.action_type for a in output.match_actions] == [1, 4, 5]
    assert [a.merge_action.action_type for a in output.not_matched_actions] == [2, 3]
    assert [a.merge_action.action_type for a in output.not_matched_by_source_actions] == [1, 4, 5]
    assert ".mergeInto('target'," in "\n".join(program.statements)
    assert program.statements[-1] == "_merge.merge()"


def test_merge_sql_conditions_and_quoted_keys(
    spark: SparkSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    writer = (
        spark.table("s")
        .alias("source")
        .mergeInto("target", F.expr("source.id = target.id"))
        .whenMatched(F.expr("source.value IS NOT NULL"))
        .update({"`odd``column`": F.col("source.value")})
    )
    command = capture(spark, monkeypatch, writer.merge)
    _, result = replay(spark, monkeypatch, command)
    key = result.merge_into_table_command.match_actions[0].merge_action.assignments[0].key
    assert key.expression_string.expression == "`odd``column`"


def v1() -> commands.Command:
    result = commands.Command()
    result.write_operation.input.range.end = 2
    result.write_operation.input.range.step = 1
    result.write_operation.path = "x"
    return result


@pytest.mark.parametrize(
    "mutate",
    [
        lambda c: setattr(c.write_operation, "mode", 99),
        lambda c: setattr(c.write_operation, "source", "jdbc"),
        lambda c: setattr(c.write_operation, "source", "org.apache.spark.sql.jdbc"),
        lambda c: c.write_operation.options.update({"url": "jdbc:sqlserver://server"}),
        lambda c: c.write_operation.options.update({"checkpointLocation": "x"}),
        lambda c: c.write_operation.partitioning_columns.extend(["p", "p"]),
        lambda c: c.write_operation.sort_column_names.append("id"),
        lambda c: setattr(c.write_operation.bucket_by, "num_buckets", -1),
        lambda c: c.write_operation.input.read.SetInParent(),
        lambda c: c.write_operation.input.read.__setattr__("is_streaming", True),
        lambda c: setattr(c.write_operation.table, "save_method", 99),
        lambda c: c.write_operation.ClearField("path"),
        lambda c: setattr(c.write_operation, "path", ""),
    ],
)
def test_v1_protocol_rejected(mutate: Callable[[commands.Command], Any]) -> None:
    command = v1()
    mutate(command)
    with pytest.raises(UnsupportedOperationError):
        compile_write(command)


@pytest.mark.parametrize(
    "field", ["register_function", "write_stream_operation_start", "extension"]
)
def test_other_commands_rejected(field: str) -> None:
    command = commands.Command()
    getattr(command, field).SetInParent()
    with pytest.raises(UnsupportedOperationError):
        compile_write(command)


def test_unknown_fields_rejected_recursively() -> None:
    command = v1()
    command.write_operation.input.MergeFromString(b"\xf8\x07\x01")
    with pytest.raises(UnsupportedOperationError, match="Unknown fields"):
        compile_write(command)


@pytest.mark.parametrize(
    "query",
    [
        "SELECT * FROM jdbc.`jdbc:sqlserver://server`",
        "SELECT java_method('java.lang.System', 'exit', '0')",
        "SELECT * FROM stream(source)",
        "SELECT * FROM read_files('path')",
    ],
)
def test_dataframe_sql_write_sources_are_validated(query: str) -> None:
    command = v1()
    command.write_operation.input.sql.query = query
    with pytest.raises(UnsupportedOperationError):
        compile_write(command)
    if "stream(" in query:
        # Spark parses STREAM(...) as a streaming relation; reads reject it too.
        with pytest.raises(UnsupportedOperationError, match="SQL STREAM relations"):
            validate_query(query)
    else:
        validate_query(query)


def test_dataframe_sql_write_source_is_preserved() -> None:
    command = v1()
    command.write_operation.input.sql.query = "SELECT id FROM source WHERE id > 2"
    assert "spark.sql('SELECT id FROM source WHERE id > 2')" in compile_write(command).statements[0]


def test_nonlocal_command_size_bound() -> None:
    command = v1()
    command.write_operation.options["userMetadata"] = "x" * 256_000
    with pytest.raises(UnsupportedOperationError, match="nonlocal write"):
        compile_write(command)


def test_local_write_limits_are_forwarded() -> None:
    sink = pa.BufferOutputStream()
    table = pa.table({"id": [1, 2]})
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    command = v1()
    command.write_operation.input.local_relation.data = sink.getvalue().to_pybytes()
    program = compile_write(command, max_local_rows=2)
    ast.parse("\n".join(program.statements))
    assert program.statements[-1] == "_writer.save('x')"
    with pytest.raises(UnsupportedOperationError, match="max_local_rows"):
        compile_write(command, max_local_rows=1)
    with pytest.raises(UnsupportedOperationError, match="max_local_bytes"):
        compile_write(command, max_local_bytes=16)


def test_jdbc_named_read_cannot_bypass_write_source_policy() -> None:
    command = v1()
    command.write_operation.input.read.named_table.unparsed_identifier = "jdbc.`jdbc:sqlserver://x`"
    with pytest.raises(UnsupportedOperationError, match="JDBC"):
        compile_write(command)


def test_runtime_capability_errors_propagate_without_fallback() -> None:
    class UnsupportedWriter:
        calls: list[str] = []

        def mode(self, mode: str) -> "UnsupportedWriter":
            self.calls.append(mode)
            return self

        def save(self, path: str) -> None:
            self.calls.append(path)
            raise RuntimeError("provider does not support overwrite")

    class Frame:
        write = UnsupportedWriter()

        def select(self, column: str) -> "Frame":
            return self

    class Session:
        def range(self, *args: Any) -> Frame:
            return Frame()

    command = v1()
    command.write_operation.mode = 2
    source = "\n".join(compile_write(command).statements)
    with pytest.raises(RuntimeError, match="provider does not support overwrite"):
        exec(source, {"spark": Session()})
    assert UnsupportedWriter.calls == ["overwrite", "x"]


@pytest.mark.parametrize(
    "mutate",
    [
        lambda v: setattr(v, "mode", 0),
        lambda v: setattr(v, "mode", 99),
        lambda v: setattr(v, "provider", "jdbc"),
        lambda v: setattr(v, "table_name", ""),
        lambda v: v.overwrite_condition.literal.__setattr__("boolean", True),
        lambda v: setattr(v, "mode", 2),
        lambda v: v.partitioning_columns.add().unresolved_function.__setattr__(
            "function_name", "java_method"
        ),
    ],
)
def test_v2_protocol_rejected(mutate: Callable[[Any], Any]) -> None:
    command = commands.Command()
    value = command.write_operation_v2
    value.input.CopyFrom(v1().write_operation.input)
    value.table_name = "t"
    value.mode = 1
    mutate(value)
    with pytest.raises(UnsupportedOperationError):
        compile_write(command)


@pytest.mark.parametrize("malformation", ["action", "key", "bound", "unconditional", "assignments"])
def test_merge_protocol_rejected(
    spark: SparkSession, monkeypatch: pytest.MonkeyPatch, malformation: str
) -> None:
    writer = (
        spark.table("s")
        .mergeInto("t", F.col("s.id") == F.col("t.id"))
        .whenMatched()
        .update({"v": F.col("s.v")})
    )
    command = capture(spark, monkeypatch, writer.merge)
    merge = command.merge_into_table_command
    action = merge.match_actions[0].merge_action
    if malformation == "action":
        action.action_type = 2
    elif malformation == "key":
        action.assignments[0].key.expression_string.expression = "x + 1"
    elif malformation == "bound":
        merge.merge_condition.CopyFrom(
            expressions.Expression(
                unresolved_attribute=expressions.Expression.UnresolvedAttribute(
                    unparsed_identifier="id", plan_id=999999
                )
            )
        )
    elif malformation == "unconditional":
        merge.match_actions.add().CopyFrom(merge.match_actions[0])
    else:
        action.action_type = 1
    with pytest.raises(UnsupportedOperationError):
        compile_write(command)


@pytest.mark.parametrize(
    "sql",
    [
        "INSERT INTO t (b,a) SELECT b,a FROM s",
        "INSERT OVERWRITE TABLE t PARTITION (p=1) SELECT id FROM s",
        "INSERT INTO t VALUES (1, 'x'), (2, 'y')",
        "CREATE TABLE IF NOT EXISTS t (id BIGINT, p STRING) USING DELTA PARTITIONED BY (p)",
        "CREATE TABLE t USING parquet AS SELECT * FROM s",
        "CREATE OR REPLACE TABLE t USING delta AS SELECT * FROM s",
        "REPLACE TABLE t USING delta AS SELECT * FROM s",
        "CREATE TABLE t USING parquet OPTIONS ('path'='abfss://container/path')",
        "CREATE TABLE t USING csv OPTIONS (header 'true', delimiter=',')",
        "CREATE TABLE t USING xml OPTIONS (rowTag 'item')",
        "CREATE TABLE t (id INT NOT NULL COMMENT 'key') USING delta CLUSTER BY (id)",
        "CREATE TABLE t USING parquet CLUSTERED BY (id) SORTED BY (id) INTO 4 BUCKETS "
        "AS SELECT * FROM s",
        "CREATE TABLE t USING delta LOCATION 'abfss://x' TBLPROPERTIES ('delta.appendOnly'='true')",
        "MERGE INTO t USING s ON t.id=s.id WHEN MATCHED THEN UPDATE SET value=s.value "
        "WHEN NOT MATCHED THEN INSERT (id,value) VALUES (s.id,s.value)",
        "MERGE WITH SCHEMA EVOLUTION INTO t USING s ON t.id=s.id "
        "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *",
        "MERGE INTO t USING s ON t.id=s.id WHEN NOT MATCHED BY SOURCE THEN DELETE",
        "UPDATE t SET value = upper(value) WHERE id = 1",
        "DELETE FROM t WHERE id IN (SELECT id FROM s)",
        "-- preserve this comment\nINSERT INTO `odd``t` SELECT * FROM s;",
        # Three- and four-part names reach other lakehouses and workspaces.
        "CREATE TABLE lake.dbo.t (id INT) USING delta",
        "CREATE TABLE `My Workspace`.`raw-lake`.dbo.t (id INT) USING delta "
        "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')",
        "INSERT INTO `My Workspace`.lake.dbo.t SELECT * FROM ws.other_lake.bronze.s",
        "UPDATE ws.lake.dbo.t SET value = 1 WHERE id = 2",
        "DELETE FROM ws.lake.dbo.t WHERE id = 2",
        "MERGE INTO ws.lake.dbo.t t USING ws.lake.dbo.s s ON t.id = s.id "
        "WHEN MATCHED THEN DELETE",
    ],
)
def test_sql_writes_preserve_original(sql: str) -> None:
    assert compile_sql_write(sql) == sql


@pytest.mark.parametrize(
    "sql",
    [
        "",
        "SELECT 1",
        "DROP TABLE t",
        "ALTER TABLE t ADD COLUMNS (x INT)",
        "TRUNCATE TABLE t",
        "CREATE VIEW t AS SELECT 1",
        "CREATE TEMPORARY TABLE t USING parquet",
        "SET x=1",
        "INSERT INTO t SELECT 1; DROP TABLE s",
        "INSERT INTO t SELECT 1;;",
        "CREATE TABLE t USING jdbc OPTIONS (url 'jdbc:x', dbtable 's')",
        "CREATE TABLE t USING org.apache.spark.sql.jdbc",
        "CREATE TABLE t USING parquet OPTIONS (provider 'jdbc')",
        "CREATE TABLE t USING parquet TBLPROPERTIES ('provider'='jdbc')",
        "CREATE TABLE t USING parquet OPTIONS (checkpointLocation 'x')",
        "INSERT INTO t SELECT * FROM jdbc.`jdbc:sqlserver://x`",
        "INSERT INTO t SELECT * FROM stream(s)",
        "INSERT INTO t SELECT java_method('java.lang.System', 'exit', '0')",
        "INSERT INTO t SELECT reflect('java.lang.Runtime', 'exec', 'x')",
        "CREATE TABLE t USING parquet AS SELECT * FROM read_files('x')",
        "CREATE TABLE t USING parquet OPTIONS (path 'x',)",
        "CREATE TABLE t USING parquet OPTIONS (path 'x' path 'y')",
        "INSERT INTO a.b.c.d.e SELECT 1",
        "INSERT INTO t SELECT * FROM a.b.c.d.e",
        "INSERT INTO ws.jdbc.dbo.t SELECT 1",
        "INSERT INTO t SELECT * FROM ws.stream.dbo.s",
    ],
)
def test_sql_writes_reject_unsupported(sql: str) -> None:
    with pytest.raises(UnsupportedOperationError):
        compile_sql_write(sql)


def test_select_contract_remains_unchanged() -> None:
    validate_query("SELECT custom_function(value) FROM t")
    with pytest.raises(UnsupportedOperationError):
        validate_query("INSERT INTO t SELECT 1")


def test_validation_only_public_contract() -> None:
    assert validate_sql_write("INSERT INTO t SELECT 1") is None
    with pytest.raises(UnsupportedOperationError):
        validate_sql_write("SELECT 1")


def test_program_is_immutable() -> None:
    program = CompiledWrite(("pass",))
    with pytest.raises(AttributeError):
        program.statements = ()  # type: ignore[misc]


@pytest.mark.parametrize("sql", [
    "CREATE TABLE `OPTIONS` USING delta",
    "CREATE TABLE t USING delta LOCATION 'OPTIONS'",
    "CREATE TABLE t USING delta LOCATION '(' OPTIONS (header 'true')",
    "CREATE TABLE t USING delta LOCATION ')' OPTIONS (header 'true')",
    "CREATE TABLE `(` USING delta OPTIONS (path 'x')",
    "CREATE TABLE t USING delta OPTIONS (')' 'value', delimiter '=')",
])
def test_sql_write_grammar_ignores_quoted_keywords_and_parentheses(sql: str) -> None:
    assert compile_sql_write(sql) == sql


def test_sql_write_byte_limit_counts_utf8_and_preserves_original() -> None:
    prefix = "INSERT INTO t SELECT 1 -- "
    sql = prefix + "é" * ((256_000 - len(prefix)) // 2)
    sql += "x" * (256_000 - len(sql.encode("utf-8")))
    assert len(sql.encode("utf-8")) == 256_000
    assert compile_sql_write(sql) == sql
    with pytest.raises(UnsupportedOperationError, match="SQL write exceeds the 256 KB limit"):
        compile_sql_write(sql + "x")


def test_compile_local_write_does_not_mutate_or_consume_command() -> None:
    table = pa.table({"id": [1, 2]})
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    command = v1()
    command.write_operation.input.local_relation.data = sink.getvalue().to_pybytes()
    before = command.SerializeToString(deterministic=True)
    first = compile_write(command)
    assert command.SerializeToString(deterministic=True) == before
    assert compile_write(command) == first
    assert first.statements[-1] == "_writer.save('x')"
    with pytest.raises(UnsupportedOperationError, match="max_local_rows=1"):
        compile_write(command, max_local_rows=1)
    assert command.SerializeToString(deterministic=True) == before


def test_merge_assignments_and_predicates_survive_replay(
    spark: SparkSession, monkeypatch: pytest.MonkeyPatch,
) -> None:
    writer = (
        spark.table("source").alias("s")
        .mergeInto("target", F.col("s.id") == F.col("target.id"))
        .whenMatched(F.col("s.changed"))
        .update({"`odd``key`": F.col("s.value") + F.lit(7)})
        .whenNotMatched(F.col("s.valid"))
        .insert({"id": F.col("s.id"), "value": F.lit("new\n'row")})
    )
    command = capture(spark, monkeypatch, writer.merge)
    program, result = replay(spark, monkeypatch, command)
    original, output = command.merge_into_table_command, result.merge_into_table_command
    assert output.merge_condition == original.merge_condition
    before, after = original.match_actions[0].merge_action, output.match_actions[0].merge_action
    assert after.action_type == before.action_type
    assert after.condition == before.condition
    assert after.assignments[0].key == before.assignments[0].key
    addition = after.assignments[0].value.unresolved_function
    assert addition.function_name == "+"
    assert addition.arguments[0] == before.assignments[0].value.unresolved_function.arguments[0]
    assert addition.arguments[1].cast.type_str == "int"
    assert addition.arguments[1].cast.expr.literal.integer == 7
    assert len(after.assignments) == len(before.assignments) == 1
    assert output.not_matched_actions == original.not_matched_actions
    assert output.target_table_name == "target"
    assert sum(line == "_merge.merge()" for line in program.statements) == 1


def test_duplicate_merge_assignment_rejected_before_dictionary_collapse(
    spark: SparkSession, monkeypatch: pytest.MonkeyPatch,
) -> None:
    writer = (
        spark.table("s").mergeInto("t", F.col("s.id") == F.col("t.id"))
        .whenMatched().update({"v": F.lit(1)})
    )
    command = capture(spark, monkeypatch, writer.merge)
    assignments = command.merge_into_table_command.match_actions[0].merge_action.assignments
    assignments.add().CopyFrom(assignments[0])
    assignments[1].value.literal.integer = 2
    with pytest.raises(UnsupportedOperationError, match="Duplicate merge assignment key"):
        compile_write(command)


@pytest.mark.parametrize("family", ["v2", "merge"])
def test_runtime_terminal_failure_is_not_retried_or_downgraded(
    spark: SparkSession, monkeypatch: pytest.MonkeyPatch, family: str,
) -> None:
    from unittest.mock import Mock

    if family == "v2":
        operation = spark.table("s").writeTo("t").overwritePartitions
    else:
        operation = (
            spark.table("s").mergeInto("t", F.lit(True)).whenMatched().delete().merge
        )
    command = capture(spark, monkeypatch, operation)
    source = "\n".join(compile_write(command).statements)
    runtime = Mock()
    frame = runtime.table.return_value
    error = RuntimeError("unsupported terminal capability")
    if family == "v2":
        terminal = frame.writeTo.return_value.overwritePartitions
    else:
        terminal = frame.mergeInto.return_value.whenMatched.return_value.delete.return_value.merge
    terminal.side_effect = error
    with pytest.raises(RuntimeError) as caught:
        exec(source, {"spark": runtime, "_f": F})
    assert caught.value is error
    terminal.assert_called_once_with()
    frame.write.assert_not_called()
    assert len(runtime.mock_calls) == (3 if family == "v2" else 5)
