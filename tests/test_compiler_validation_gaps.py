import ast
import base64
import datetime
import json
from collections.abc import Callable
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

import pyarrow as pa
import pytest
from pyspark.sql.connect.proto import commands_pb2 as commands
from pyspark.sql.connect.proto import expressions_pb2 as expressions
from pyspark.sql.connect.proto import relations_pb2 as relations
from pyspark.sql.connect.proto import types_pb2 as types
from pyspark.sql.types import IntegerType, LongType, StructField, StructType
from test_dataframe import filtered, table
from test_local_data import local
from test_results import payload as result_payload
from test_results import stream as result_stream
from test_write_compiler import v1

from fabric.spark.livy.connect.dataframe import compile_dataframe
from fabric.spark.livy.connect.errors import FabricResultError, UnsupportedOperationError
from fabric.spark.livy.connect.local_data import validate_local_relation
from fabric.spark.livy.connect.query import compile_sql_write, query_from_relation
from fabric.spark.livy.connect.results import decode_dataframe_result, parse_schema
from fabric.spark.livy.connect.writes import compile_write


def assert_unsupported(call: Callable[[], object], message: str) -> None:
    with pytest.raises(UnsupportedOperationError) as raised:
        call()
    assert str(raised.value) == message


def assert_result_error(call: Callable[[], object], message: str) -> None:
    with pytest.raises(FabricResultError) as raised:
        call()
    assert str(raised.value) == message


def alias(name: str, value: int = 1) -> expressions.Expression.Alias:
    result = expressions.Expression.Alias()
    result.name.append(name)
    result.expr.literal.integer = value
    return result


def relation_with_expression(expr: expressions.Expression) -> relations.Relation:
    return filtered(expr)


def cast_expression(type_: types.DataType | None = None, type_str: str | None = None) -> (
    expressions.Expression
):
    expr = expressions.Expression()
    expr.cast.expr.unresolved_attribute.unparsed_identifier = "amount"
    if type_ is not None:
        expr.cast.type.CopyFrom(type_)
    if type_str is not None:
        expr.cast.type_str = type_str
    return expr


def merge_command() -> commands.Command:
    command = commands.Command()
    merge = command.merge_into_table_command
    merge.target_table_name = "target"
    merge.source_table_plan.range.end = 1
    merge.source_table_plan.range.step = 1
    merge.merge_condition.literal.boolean = True
    return command


@dataclass
class FakeColumn:
    value: object
    casts: list[str] = field(default_factory=list)

    def cast(self, type_name: str) -> "FakeColumn":
        self.casts.append(type_name)
        return self


class FakeFunctions:
    def __init__(self) -> None:
        self.literals: list[FakeColumn] = []
        self.columns: list[FakeColumn] = []

    def lit(self, value: object) -> FakeColumn:
        column = FakeColumn(value)
        self.literals.append(column)
        return column

    def col(self, name: str) -> FakeColumn:
        column = FakeColumn(("column", name))
        self.columns.append(column)
        return column


class FakeFrame:
    def __init__(self) -> None:
        self.condition: object = None

    def filter(self, condition: object) -> "FakeFrame":
        self.condition = condition
        return self


class FakeSpark:
    def __init__(self) -> None:
        self.frame = FakeFrame()
        self.tables: list[str] = []

    def table(self, name: str) -> FakeFrame:
        self.tables.append(name)
        return self.frame


def execute_filter(statements: tuple[str, ...]) -> FakeFunctions:
    functions = FakeFunctions()
    namespace = {"spark": FakeSpark(), "_f": functions}
    exec("\n".join(statements), namespace)
    return functions


def test_dataframe_total_plan_budget_counts_local_bytes_separately() -> None:
    relation = local(pa.table({"text": ["x" * 300_000]}))
    assert_unsupported(
        lambda: compile_dataframe(relation, max_local_bytes=1),
        "The DataFrame plan exceeds the nonlocal 256 KB budget plus max_local_bytes=1.",
    )


def test_dataframe_with_columns_rejects_duplicate_aliases() -> None:
    relation = relations.Relation()
    relation.with_columns.input.CopyFrom(table())
    relation.with_columns.aliases.add().CopyFrom(alias("x", 1))
    relation.with_columns.aliases.add().CopyFrom(alias("x", 2))
    assert_unsupported(
        lambda: compile_dataframe(relation),
        "Duplicate with_columns alias.",
    )


@pytest.mark.parametrize("shape", ["conflicting-options", "duplicate-source"])
def test_dataframe_with_columns_renamed_rejects_conflicts(shape: str) -> None:
    relation = relations.Relation()
    value = relation.with_columns_renamed
    value.input.CopyFrom(table())
    value.rename_columns_map["a"] = "b"
    if shape == "conflicting-options":
        value.renames.add(col_name="c", new_col_name="d")
        message = "Conflicting with_columns_renamed options."
    else:
        value.ClearField("rename_columns_map")
        value.renames.add(col_name="a", new_col_name="b")
        value.renames.add(col_name="a", new_col_name="c")
        message = "Duplicate with_columns_renamed source."
    assert_unsupported(lambda: compile_dataframe(relation), message)


@pytest.mark.parametrize("kind", ["limit", "offset"])
def test_dataframe_rejects_negative_limit_and_offset(kind: str) -> None:
    relation = relations.Relation()
    value = getattr(relation, kind)
    value.input.CopyFrom(table())
    setattr(value, kind, -1)
    assert_unsupported(
        lambda: compile_dataframe(relation),
        f"Unsupported negative {kind}.",
    )


def test_dataframe_rejects_empty_subquery_alias() -> None:
    relation = relations.Relation()
    relation.subquery_alias.input.CopyFrom(table())
    assert_unsupported(
        lambda: compile_dataframe(relation),
        "An empty subquery_alias is unsupported.",
    )


@pytest.mark.parametrize("columns", [["id", "id"], [""]])
def test_dataframe_join_rejects_invalid_using_columns(columns: list[str]) -> None:
    relation = relations.Relation()
    relation.join.left.CopyFrom(table())
    relation.join.right.CopyFrom(table())
    relation.join.join_type = relations.Join.JOIN_TYPE_INNER
    relation.join.using_columns.extend(columns)
    assert_unsupported(
        lambda: compile_dataframe(relation),
        "Unsupported join using_columns.",
    )


def test_dataframe_rejects_unknown_set_operation_type() -> None:
    relation = relations.Relation()
    relation.set_op.left_input.CopyFrom(table())
    relation.set_op.right_input.CopyFrom(table())
    relation.set_op.set_op_type = 0
    assert_unsupported(lambda: compile_dataframe(relation), "Unsupported set_op type.")


def test_dataframe_rejects_pivot_on_non_pivot_aggregate() -> None:
    relation = relations.Relation()
    relation.aggregate.input.CopyFrom(table())
    relation.aggregate.group_type = relations.Aggregate.GROUP_TYPE_GROUPBY
    relation.aggregate.pivot.col.unresolved_attribute.unparsed_identifier = "category"
    relation.aggregate.pivot.values.add().string = "a"
    relation.aggregate.aggregate_expressions.add().unresolved_function.function_name = "count"
    assert_unsupported(
        lambda: compile_dataframe(relation),
        "Unsupported pivot on a non-pivot aggregate.",
    )


@pytest.mark.parametrize("kind", ["fill_na", "replace"])
def test_dataframe_null_operations_reject_duplicate_columns(kind: str) -> None:
    relation = relations.Relation()
    value = getattr(relation, kind)
    value.input.CopyFrom(table())
    value.cols.extend(["x", "x"])
    if kind == "fill_na":
        value.values.add().integer = 1
    else:
        value.replacements.add().old_value.string = "old"
    assert_unsupported(lambda: compile_dataframe(relation), f"Duplicate {kind} columns.")


@pytest.mark.parametrize("mutation", ["empty", "null", "unsupported-scalar"])
def test_dataframe_fill_na_rejects_unsupported_values(mutation: str) -> None:
    relation = relations.Relation()
    relation.fill_na.input.CopyFrom(table())
    relation.fill_na.cols.append("x")
    if mutation == "null":
        relation.fill_na.values.add().null.integer.SetInParent()
    elif mutation == "unsupported-scalar":
        relation.fill_na.values.add().binary = b"x"
    message = (
        "Unsupported scalar literal: binary."
        if mutation == "unsupported-scalar"
        else "Unsupported fill_na values."
    )
    assert_unsupported(lambda: compile_dataframe(relation), message)


@pytest.mark.parametrize("mutation", ["null-old", "duplicate-old"])
def test_dataframe_replace_rejects_null_and_duplicate_old_values(mutation: str) -> None:
    relation = relations.Relation()
    relation.replace.input.CopyFrom(table())
    relation.replace.cols.append("x")
    first = relation.replace.replacements.add()
    if mutation == "null-old":
        first.old_value.null.integer.SetInParent()
    else:
        first.old_value.string = "old"
        second = relation.replace.replacements.add()
        second.old_value.string = "old"
        second.new_value.string = "newer"
    first.new_value.string = "new"
    assert_unsupported(
        lambda: compile_dataframe(relation),
        "Unsupported replace: null/duplicate old value.",
    )


def test_dataframe_expression_string_reports_sql_parse_failures() -> None:
    expr = expressions.Expression()
    expr.expression_string.expression = "("
    assert_unsupported(
        lambda: compile_dataframe(relation_with_expression(expr)),
        "Unsupported SQL expression syntax.",
    )


def test_dataframe_cast_rejects_missing_type() -> None:
    expr = cast_expression()
    assert_unsupported(
        lambda: compile_dataframe(relation_with_expression(expr)),
        "Unsupported cast: missing type.",
    )


@pytest.mark.parametrize(
    ("mutation", "message"),
    [
        ("bound-qualified", "Unsupported bound qualified unresolved_star."),
        ("bad-target", "Unsupported unresolved_star target."),
    ],
)
def test_dataframe_rejects_unsupported_unresolved_star_targets(
    mutation: str, message: str,
) -> None:
    relation = relations.Relation()
    relation.project.input.CopyFrom(table())
    star = relation.project.expressions.add().unresolved_star
    if mutation == "bound-qualified":
        star.plan_id = 1
        star.unparsed_target = "t.*"
    else:
        star.unparsed_target = "t"
    assert_unsupported(lambda: compile_dataframe(relation), message)


def test_dataframe_rejects_unsupported_expression_kind() -> None:
    expr = expressions.Expression()
    expr.sort_order.child.unresolved_attribute.unparsed_identifier = "x"
    expr.sort_order.direction = 1
    expr.sort_order.null_ordering = 1
    assert_unsupported(
        lambda: compile_dataframe(relation_with_expression(expr)),
        "Unsupported DataFrame expression: sort_order.",
    )


def test_dataframe_rejects_bitwise_function_arity() -> None:
    expr = expressions.Expression()
    expr.unresolved_function.function_name = "&"
    expr.unresolved_function.arguments.add().literal.integer = 1
    assert_unsupported(
        lambda: compile_dataframe(relation_with_expression(expr)),
        "Unsupported function argument count: &.",
    )


@pytest.mark.parametrize(
    ("mutation", "message"),
    [
        ("frame-type", "Unsupported window frame_type."),
        ("boundary", "Unsupported window frame boundary; use integer offsets."),
    ],
)
def test_dataframe_window_frame_rejects_unsupported_frame_and_boundary(
    mutation: str, message: str,
) -> None:
    relation = relations.Relation()
    relation.project.input.CopyFrom(table())
    window = relation.project.expressions.add().alias
    window.name.append("rn")
    value = window.expr.window
    value.window_function.unresolved_function.function_name = "row_number"
    value.frame_spec.frame_type = 99 if mutation == "frame-type" else 1
    value.frame_spec.lower.current_row = True
    if mutation == "boundary":
        value.frame_spec.upper.value.literal.string = "not an integer"
    else:
        value.frame_spec.upper.current_row = True
    assert_unsupported(lambda: compile_dataframe(relation), message)


def test_dataframe_date_literal_rejects_overflow() -> None:
    expr = expressions.Expression()
    expr.literal.date = 2_147_483_647
    assert_unsupported(
        lambda: compile_dataframe(relation_with_expression(expr)),
        "Unsupported date literal range.",
    )


def test_dataframe_timestamp_ntz_literal_rejects_overflow() -> None:
    expr = expressions.Expression()
    expr.literal.timestamp_ntz = 9_223_372_036_854_775_807
    assert_unsupported(
        lambda: compile_dataframe(relation_with_expression(expr)),
        "Unsupported timestamp_ntz literal range.",
    )


def test_dataframe_timestamp_ntz_literal_success_preserves_wall_clock_semantics() -> None:
    timestamp = datetime.datetime(2024, 1, 2, 3, 4, 5, 123456)
    micros = int((timestamp - datetime.datetime(1970, 1, 1)).total_seconds() * 1_000_000)
    expr = expressions.Expression()
    expr.literal.timestamp_ntz = micros
    program = compile_dataframe(relation_with_expression(expr))
    assert program.statements == (
        "_df0 = spark.table('sf1.store_sales')",
        "_df1 = _df0.filter(_f.lit('2024-01-02 03:04:05.123456').cast('timestamp_ntz'))",
    )
    ast.parse("\n".join(program.statements))
    literal = execute_filter(program.statements).literals[0]
    assert datetime.datetime.fromisoformat(str(literal.value)) == timestamp
    assert literal.casts == ["timestamp_ntz"]


@pytest.mark.parametrize(
    ("mutation", "message"),
    [
        ("invalid-number", "Unsupported decimal literal."),
        ("scale-over-precision", "Unsupported decimal literal precision/scale."),
        ("zero-precision", "Unsupported decimal literal precision."),
    ],
)
def test_dataframe_decimal_literal_rejects_invalid_precision_and_scale(
    mutation: str, message: str,
) -> None:
    expr = expressions.Expression()
    decimal = expr.literal.decimal
    decimal.value = "not-a-decimal" if mutation == "invalid-number" else "1"
    decimal.precision = 0 if mutation == "zero-precision" else 2
    decimal.scale = 3 if mutation == "scale-over-precision" else 0
    assert_unsupported(lambda: compile_dataframe(relation_with_expression(expr)), message)


def test_dataframe_decimal_literal_success_preserves_text_precision() -> None:
    expr = expressions.Expression()
    expr.literal.decimal.value = "123.4500"
    expr.literal.decimal.precision = 9
    expr.literal.decimal.scale = 4
    program = compile_dataframe(relation_with_expression(expr))
    assert program.statements == (
        "_df0 = spark.table('sf1.store_sales')",
        "_df1 = _df0.filter(_f.lit('123.4500').cast('decimal(9,4)'))",
    )
    ast.parse("\n".join(program.statements))
    literal = execute_filter(program.statements).literals[0]
    assert literal.value == "123.4500"
    assert Decimal(str(literal.value)).as_tuple().exponent == -4
    assert literal.casts == ["decimal(9,4)"]


def test_dataframe_decimal_literal_widens_a_declared_type_too_narrow_for_its_value() -> None:
    expr = expressions.Expression()
    expr.literal.decimal.value = "12345.5"
    expr.literal.decimal.precision = 5
    expr.literal.decimal.scale = 2
    program = compile_dataframe(relation_with_expression(expr))
    assert program.statements[-1] == "_df1 = _df0.filter(_f.lit('12345.5').cast('decimal(7,2)'))"


def test_dataframe_rejects_unsupported_literal_kind() -> None:
    expr = expressions.Expression()
    expr.literal.calendar_interval.SetInParent()
    assert_unsupported(
        lambda: compile_dataframe(relation_with_expression(expr)),
        "Unsupported DataFrame literal: calendar_interval.",
    )


def test_dataframe_decimal_cast_datatype_success_preserves_precision_and_scale() -> None:
    datatype = types.DataType()
    datatype.decimal.precision = 18
    datatype.decimal.scale = 6
    program = compile_dataframe(relation_with_expression(cast_expression(type_=datatype)))
    assert program.statements == (
        "_df0 = spark.table('sf1.store_sales')",
        "_df1 = _df0.filter((_f.col('amount')).cast('decimal(18,6)'))",
    )
    ast.parse("\n".join(program.statements))
    functions = execute_filter(program.statements)
    assert functions.columns[0].value == ("column", "amount")
    assert functions.columns[0].casts == ["decimal(18,6)"]


def test_dataframe_decimal_cast_datatype_rejects_invalid_precision() -> None:
    datatype = types.DataType()
    datatype.decimal.precision = 0
    datatype.decimal.scale = 0
    assert_unsupported(
        lambda: compile_dataframe(relation_with_expression(cast_expression(type_=datatype))),
        "Unsupported decimal datatype.",
    )


def test_dataframe_map_cast_rejects_non_nullable_values() -> None:
    datatype = types.DataType()
    datatype.map.key_type.string.SetInParent()
    datatype.map.value_type.integer.SetInParent()
    datatype.map.value_contains_null = False
    assert_unsupported(
        lambda: compile_dataframe(relation_with_expression(cast_expression(type_=datatype))),
        "Unsupported non-nullable map cast datatype.",
    )


def test_dataframe_type_string_rejects_unsupported_sql_datatype() -> None:
    assert_unsupported(
        lambda: compile_dataframe(
            relation_with_expression(cast_expression(type_str="variant"))
        ),
        "Unsupported SQL datatype: VARIANT.",
    )


def test_dataframe_qualified_sql_function_remains_rejected() -> None:
    expr = expressions.Expression()
    expr.expression_string.expression = "db.func(x)"
    assert_unsupported(
        lambda: compile_dataframe(relation_with_expression(expr)),
        "Unsupported SQL expression node: Dot.",
    )


def test_write_options_reject_nul_values() -> None:
    command = v1()
    command.write_operation.options["comment"] = "bad\x00value"
    assert_unsupported(lambda: compile_write(command), "NUL in writer option.")


def test_write_rejects_invalid_table_identifier() -> None:
    command = v1()
    command.write_operation.ClearField("path")
    command.write_operation.table.table_name = "a("
    command.write_operation.table.save_method = 1
    assert_unsupported(lambda: compile_write(command), "Invalid table identifier.")


def test_write_rejects_non_named_table_identifier() -> None:
    command = v1()
    command.write_operation.ClearField("path")
    command.write_operation.table.table_name = "func(1)"
    command.write_operation.table.save_method = 1
    assert_unsupported(
        lambda: compile_write(command),
        "Only named table identifiers are supported.",
    )


def test_write_rejects_non_command_input() -> None:
    assert_unsupported(
        lambda: compile_write(object()),  # type: ignore[arg-type]
        "An OSS Connect Command is required.",
    )


def test_write_total_plan_size_limit_counts_local_bytes_separately() -> None:
    command = v1()
    command.write_operation.input.local_relation.data = b"x" * 256_002
    assert_unsupported(
        lambda: compile_write(command, max_local_bytes=1),
        "The batch write plan exceeds the size limit.",
    )


def test_v1_cluster_by_rejects_partition_and_bucket_layouts() -> None:
    command = v1()
    command.write_operation.clustering_columns.append("c")
    command.write_operation.partitioning_columns.append("p")
    command.write_operation.bucket_by.num_buckets = 4
    command.write_operation.bucket_by.bucket_column_names.append("b")
    assert_unsupported(
        lambda: compile_write(command),
        "clusterBy cannot be combined with partitionBy/bucketBy.",
    )


def test_v1_rejects_unknown_table_save_method() -> None:
    command = v1()
    command.write_operation.ClearField("path")
    command.write_operation.table.table_name = "target"
    command.write_operation.table.save_method = 99
    assert_unsupported(lambda: compile_write(command), "Unknown table save method.")


def v2_with_partition(function_name: str = "years") -> commands.Command:
    command = commands.Command()
    value = command.write_operation_v2
    value.input.CopyFrom(v1().write_operation.input)
    value.table_name = "target"
    value.mode = 1
    partition = value.partitioning_columns.add().unresolved_function
    partition.function_name = function_name
    return command


@pytest.mark.parametrize(
    ("mutation", "message"),
    [
        ("flags", "Unsupported partition transform flags."),
        ("bucket-count", "Partition bucket count must be a positive integer."),
        ("column-ref", "Partition transforms require column references."),
    ],
)
def test_v2_partition_transforms_reject_invalid_shapes(
    mutation: str, message: str,
) -> None:
    command = v2_with_partition("bucket" if mutation == "bucket-count" else "years")
    function = command.write_operation_v2.partitioning_columns[0].unresolved_function
    if mutation == "flags":
        function.is_distinct = True
        function.arguments.add().unresolved_attribute.unparsed_identifier = "dt"
    elif mutation == "bucket-count":
        function.arguments.add().literal.integer = 0
        function.arguments.add().unresolved_attribute.unparsed_identifier = "id"
    else:
        function.arguments.add().literal.string = "dt"
    assert_unsupported(lambda: compile_write(command), message)


def test_v2_cluster_by_rejects_partitioned_by() -> None:
    command = v2_with_partition()
    command.write_operation_v2.partitioning_columns[0].unresolved_function.arguments.add(
    ).unresolved_attribute.unparsed_identifier = "dt"
    command.write_operation_v2.clustering_columns.append("c")
    assert_unsupported(
        lambda: compile_write(command),
        "clusterBy cannot be combined with partitionedBy.",
    )


def test_merge_assignment_key_accepts_unresolved_attribute_column_name() -> None:
    command = merge_command()
    action = command.merge_into_table_command.match_actions.add().merge_action
    action.action_type = 4
    assignment = action.assignments.add()
    assignment.key.unresolved_attribute.unparsed_identifier = "value"
    assignment.value.literal.integer = 7
    program = compile_write(command)
    assert program.statements == (
        "_df0 = spark.range(0, 1, 1).select('*')",
        "_merge = _df0.mergeInto('target', _f.lit(True))",
        "_merge = _merge.whenMatched().update({'value': _f.lit(7).cast('int')})",
        "_merge.merge()",
    )
    ast.parse("\n".join(program.statements))


def test_merge_assignment_key_reports_sql_parse_failure_as_column_error() -> None:
    command = merge_command()
    action = command.merge_into_table_command.match_actions.add().merge_action
    action.action_type = 4
    assignment = action.assignments.add()
    assignment.key.expression_string.expression = "("
    assignment.value.literal.integer = 7
    assert_unsupported(
        lambda: compile_write(command),
        "Merge assignment keys must be column names.",
    )


def test_merge_rejects_missing_action_expression() -> None:
    command = merge_command()
    command.merge_into_table_command.match_actions.add()
    assert_unsupported(lambda: compile_write(command), "Expected a merge action expression.")


def test_merge_requires_at_least_one_action() -> None:
    assert_unsupported(
        lambda: compile_write(merge_command()),
        "mergeInto requires at least one action.",
    )


def test_query_from_relation_requires_sql_relation() -> None:
    assert_unsupported(lambda: query_from_relation(table()), "A SQL read relation is required.")


@pytest.mark.parametrize(
    ("sql", "message"),
    [
        ("CREATE TABLE t USING delta OPTIONS (path 'x',)", "Invalid SQL writer OPTIONS."),
        ("CREATE TABLE t USING delta OPTIONS (1 'x')", "Invalid SQL writer option name."),
        (
            "CREATE TABLE t USING delta OPTIONS (path array(1))",
            "SQL writer options require scalar values.",
        ),
        (
            "CREATE TABLE t USING delta OPTIONS (path 'x', path 'y')",
            "Duplicate SQL writer option.",
        ),
        (
            "INSERT INTO t REPLACE WHERE id=1 SELECT * FROM s",
            "Unsupported SQL write modifiers.",
        ),
        ("INSERT INTO (SELECT 1) SELECT 2", "A named target table is required."),
        (
            "INSERT INTO t WITH c AS (INSERT INTO u SELECT 1) SELECT * FROM c",
            "Nested SQL writes are not supported.",
        ),
    ],
)
def test_sql_write_validation_gap_errors(sql: str, message: str) -> None:
    assert_unsupported(lambda: compile_sql_write(sql), message)


def test_local_relation_rejects_trailing_ipc_content_after_first_stream() -> None:
    first = local(pa.table({"id": [1]})).local_relation.data
    second = local(pa.table({"id": [2]})).local_relation.data
    relation = relations.LocalRelation(data=first + second)
    assert_unsupported(
        lambda: validate_local_relation(relation),
        "Local data contains invalid Arrow IPC, an incompatible schema, or unsupported types.",
    )


@pytest.mark.parametrize(
    "schema",
    [
        {"type": "struct", "fields": [{"name": "x", "type": 1, "nullable": True,
                                        "metadata": {}}]},
        {"type": "struct", "fields": "x"},
        {"type": "struct", "fields": [{"name": "x", "type": "integer"}]},
        {"type": "struct", "fields": [{"name": "x", "type": {
            "type": "array", "elementType": "integer", "containsNull": 1,
        }, "nullable": True, "metadata": {}}]},
        {"type": "struct", "fields": [{"name": "x", "type": {
            "type": "map", "keyType": "string", "valueType": "integer",
            "valueContainsNull": 1,
        }, "nullable": True, "metadata": {}}]},
    ],
)
def test_result_schema_json_rejects_invalid_nested_shapes(schema: dict[str, Any]) -> None:
    assert_result_error(
        lambda: parse_schema(json.dumps(schema)),
        "The remote Spark schema is invalid or unsupported.",
    )


def test_result_arrow_byte_limit_uses_encoded_length_before_decoding() -> None:
    schema = StructType([StructField("x", LongType())])
    encoded = base64.b64encode(b"x" * 19).decode("ascii")
    text = json.dumps({"schema": schema.json(), "arrow": encoded, "row_count": 0})
    assert_result_error(
        lambda: decode_dataframe_result(text, max_rows=1, max_bytes=10),
        "The remote typed result is invalid or exceeds its limits.",
    )


def test_result_rejects_decoded_arrow_bytes_over_limit_after_base64_precheck() -> None:
    schema = StructType([StructField("x", IntegerType())])
    arrow = result_stream(schema, [{"x": 1}])
    encoded = base64.b64encode(arrow).decode("ascii")
    assert len(encoded) <= 4 * (((len(arrow) - 1) + 2) // 3)
    text = json.dumps({"schema": schema.json(), "arrow": encoded, "row_count": 1})
    assert_result_error(
        lambda: decode_dataframe_result(text, max_rows=1, max_bytes=len(arrow) - 1),
        "The remote typed result is invalid or exceeds its limits.",
    )


def test_dataframe_with_columns_renamed_rejects_overlapping_source_and_target() -> None:
    relation = relations.Relation()
    relation.with_columns_renamed.input.CopyFrom(table())
    relation.with_columns_renamed.rename_columns_map["a"] = "b"
    relation.with_columns_renamed.rename_columns_map["b"] = "c"
    assert_unsupported(
        lambda: compile_dataframe(relation),
        "Unsupported overlapping with_columns_renamed sources/targets.",
    )


def test_dataframe_deduplicate_rejects_conflicting_options() -> None:
    relation = relations.Relation()
    relation.deduplicate.input.CopyFrom(table())
    relation.deduplicate.all_columns_as_keys = True
    relation.deduplicate.column_names.append("id")
    assert_unsupported(lambda: compile_dataframe(relation), "Unsupported deduplicate options.")


def test_dataframe_set_operation_rejects_by_name_on_non_union() -> None:
    relation = relations.Relation()
    relation.set_op.left_input.CopyFrom(table())
    relation.set_op.right_input.CopyFrom(table())
    relation.set_op.set_op_type = relations.SetOperation.SET_OP_TYPE_INTERSECT
    relation.set_op.by_name = True
    assert_unsupported(
        lambda: compile_dataframe(relation),
        "Only union supports by_name set_op options.",
    )


def test_dataframe_except_set_operation_success_uses_subtract() -> None:
    relation = relations.Relation()
    relation.set_op.left_input.CopyFrom(table())
    relation.set_op.right_input.CopyFrom(table())
    relation.set_op.set_op_type = relations.SetOperation.SET_OP_TYPE_EXCEPT
    program = compile_dataframe(relation)
    assert program.statements == (
        "_df0 = spark.table('sf1.store_sales')",
        "_df1 = spark.table('sf1.store_sales')",
        "_df2 = _df0.subtract(_df1)",
    )
    ast.parse("\n".join(program.statements))


def test_dataframe_project_unqualified_star_success() -> None:
    relation = relations.Relation()
    relation.project.input.CopyFrom(table())
    relation.project.expressions.add().unresolved_star.SetInParent()
    program = compile_dataframe(relation)
    assert program.statements == (
        "_df0 = spark.table('sf1.store_sales')",
        "_df1 = _df0.select('*')",
    )
    ast.parse("\n".join(program.statements))


def test_dataframe_join_condition_accepts_unique_qualified_alias() -> None:
    left = relations.Relation()
    left.subquery_alias.input.CopyFrom(table())
    left.subquery_alias.alias = "left_side"
    right = relations.Relation()
    right.subquery_alias.input.CopyFrom(table())
    right.subquery_alias.alias = "right_side"
    relation = relations.Relation()
    relation.join.left.CopyFrom(left)
    relation.join.right.CopyFrom(right)
    relation.join.join_type = relations.Join.JOIN_TYPE_INNER
    relation.join.join_condition.unresolved_function.function_name = "=="
    relation.join.join_condition.unresolved_function.arguments.add(
    ).unresolved_attribute.unparsed_identifier = "left_side.id"
    relation.join.join_condition.unresolved_function.arguments.add(
    ).unresolved_attribute.unparsed_identifier = "right_side.id"
    program = compile_dataframe(relation)
    assert program.statements[-1] == (
        "_df4 = _df1.join(_df3, on=(_f.col('left_side.id') == _f.col('right_side.id')), "
        "how='inner')"
    )
    ast.parse("\n".join(program.statements))


@pytest.mark.parametrize(
    ("name", "distinct", "expected"),
    [
        ("count", True, "_f.count_distinct(_f.col('id'))"),
        ("sum", True, "_f.sum_distinct(_f.col('id'))"),
        ("count", False, "_f.count('*')"),
    ],
)
def test_dataframe_distinct_and_count_star_function_directions(
    name: str, distinct: bool, expected: str,
) -> None:
    expr = expressions.Expression()
    function = expr.unresolved_function
    function.function_name = name
    function.is_distinct = distinct
    if name == "count" and not distinct:
        function.arguments.add().unresolved_star.SetInParent()
    else:
        function.arguments.add().unresolved_attribute.unparsed_identifier = "id"
    program = compile_dataframe(relation_with_expression(expr))
    assert program.statements[-1] == f"_df1 = _df0.filter({expected})"
    ast.parse("\n".join(program.statements))


def test_dataframe_distinct_rejects_unsupported_function() -> None:
    expr = expressions.Expression()
    expr.unresolved_function.function_name = "avg"
    expr.unresolved_function.is_distinct = True
    expr.unresolved_function.arguments.add().unresolved_attribute.unparsed_identifier = "id"
    assert_unsupported(
        lambda: compile_dataframe(relation_with_expression(expr)),
        "Unsupported distinct function: avg.",
    )


def test_dataframe_call_function_compiles_through_function_allowlist() -> None:
    expr = expressions.Expression()
    expr.call_function.function_name = "abs"
    expr.call_function.arguments.add().literal.integer = -1
    program = compile_dataframe(relation_with_expression(expr))
    assert program.statements == (
        "_df0 = spark.table('sf1.store_sales')",
        "_df1 = _df0.filter(_f.call_function('abs', _f.lit(-1).cast('int')))",
    )
    ast.parse("\n".join(program.statements))


@pytest.mark.parametrize(
    ("arguments", "expected"),
    [
        ([True, 1], "_f.when(_f.lit(True), _f.lit(1).cast('int'))"),
        (
            [True, 1, 2],
            "_f.when(_f.lit(True), _f.lit(1).cast('int')).otherwise(_f.lit(2).cast('int'))",
        ),
    ],
)
def test_dataframe_when_compiles_with_and_without_otherwise(
    arguments: list[bool | int], expected: str,
) -> None:
    expr = expressions.Expression()
    expr.unresolved_function.function_name = "when"
    for value in arguments:
        argument = expr.unresolved_function.arguments.add().literal
        if type(value) is bool:
            argument.boolean = value
        else:
            argument.integer = value
    program = compile_dataframe(relation_with_expression(expr))
    assert program.statements[-1] == f"_df1 = _df0.filter({expected})"
    ast.parse("\n".join(program.statements))


@pytest.mark.parametrize(
    ("datatype", "expected"),
    [
        (types.DataType(null=types.DataType.NULL()), "_f.lit(None)"),
        (types.DataType(integer=types.DataType.Integer()), "_f.lit(None).cast('int')"),
    ],
)
def test_dataframe_null_literal_compiles_void_and_typed_casts(
    datatype: types.DataType, expected: str,
) -> None:
    expr = expressions.Expression()
    expr.literal.null.CopyFrom(datatype)
    program = compile_dataframe(relation_with_expression(expr))
    assert program.statements[-1] == f"_df1 = _df0.filter({expected})"
    ast.parse("\n".join(program.statements))


def test_dataframe_type_string_cast_success_path() -> None:
    program = compile_dataframe(relation_with_expression(cast_expression(type_str="decimal(8,2)")))
    assert program.statements == (
        "_df0 = spark.table('sf1.store_sales')",
        "_df1 = _df0.filter((_f.col('amount')).cast('decimal(8,2)'))",
    )
    ast.parse("\n".join(program.statements))


def test_dataframe_nullable_map_cast_datatype_success_path() -> None:
    datatype = types.DataType()
    datatype.map.key_type.string.SetInParent()
    datatype.map.value_type.integer.SetInParent()
    datatype.map.value_contains_null = True
    program = compile_dataframe(relation_with_expression(cast_expression(type_=datatype)))
    assert program.statements == (
        "_df0 = spark.table('sf1.store_sales')",
        "_df1 = _df0.filter((_f.col('amount')).cast('map<string,int>'))",
    )
    ast.parse("\n".join(program.statements))


def test_dataframe_window_frame_success_uses_integer_and_current_boundaries() -> None:
    relation = relations.Relation()
    relation.project.input.CopyFrom(table())
    alias_expr = relation.project.expressions.add().alias
    alias_expr.name.append("rn")
    window = alias_expr.expr.window
    window.window_function.unresolved_function.function_name = "row_number"
    order = window.order_spec.add()
    order.child.unresolved_attribute.unparsed_identifier = "id"
    order.direction = 1
    order.null_ordering = 1
    window.frame_spec.frame_type = 1
    window.frame_spec.lower.value.literal.integer = -1
    window.frame_spec.upper.current_row = True
    program = compile_dataframe(relation)
    assert program.statements == (
        "_df0 = spark.table('sf1.store_sales')",
        "from pyspark.sql import Window as _w",
        "_df2 = _df0.select(((_f.call_function('row_number')).over("
        "_w.partitionBy().orderBy((_f.col('id')).asc_nulls_first()).rowsBetween("
        "-1, _w.currentRow))).alias('rn'))",
    )
    ast.parse("\n".join(program.statements))


def test_write_rejects_empty_writer_option_key() -> None:
    command = v1()
    command.write_operation.options[""] = "value"
    assert_unsupported(
        lambda: compile_write(command),
        "A non-empty writer option without NUL is required.",
    )


def test_v2_bucket_partition_rejects_non_integer_bucket_count() -> None:
    command = v2_with_partition("bucket")
    function = command.write_operation_v2.partitioning_columns[0].unresolved_function
    function.arguments.add().literal.long = 4
    function.arguments.add().unresolved_attribute.unparsed_identifier = "id"
    assert_unsupported(
        lambda: compile_write(command),
        "Partition bucket count must be a positive integer.",
    )


def test_merge_assignment_key_rejects_star_column() -> None:
    command = merge_command()
    action = command.merge_into_table_command.match_actions.add().merge_action
    action.action_type = 4
    assignment = action.assignments.add()
    assignment.key.expression_string.expression = "*"
    assignment.value.literal.integer = 7
    assert_unsupported(
        lambda: compile_write(command),
        "Merge assignment keys must be column names.",
    )


@pytest.mark.parametrize(
    "sql",
    [
        "CREATE TABLE t USING delta OPTIONS",
        "CREATE TABLE t USING delta OPTIONS ()",
    ],
)
def test_sql_write_options_reject_missing_or_empty_option_list(sql: str) -> None:
    assert_unsupported(lambda: compile_sql_write(sql), "Invalid SQL writer OPTIONS.")


def test_sql_write_allows_exists_function_without_function_allowlist_check() -> None:
    sql = "DELETE FROM t WHERE EXISTS (SELECT 1 FROM s WHERE s.id = t.id)"
    assert compile_sql_write(sql) == sql


def test_result_schema_accepts_decimal_and_ordered_interval_types() -> None:
    schema = {
        "type": "struct",
        "fields": [
            {"name": "amount", "type": "decimal(18,4)", "nullable": True, "metadata": {}},
            {
                "name": "duration",
                "type": "interval day to second",
                "nullable": True,
                "metadata": {},
            },
        ],
    }
    parsed = parse_schema(json.dumps(schema))
    assert parsed["amount"].dataType.simpleString() == "decimal(18,4)"
    assert parsed["duration"].dataType.simpleString() == "interval day to second"


def test_result_schema_rejects_reversed_interval_bounds() -> None:
    schema = {
        "type": "struct",
        "fields": [
            {
                "name": "duration",
                "type": "interval second to day",
                "nullable": True,
                "metadata": {},
            },
        ],
    }
    assert_result_error(
        lambda: parse_schema(json.dumps(schema)),
        "The remote Spark schema is invalid or unsupported.",
    )


def test_result_valid_payload_still_decodes_after_gap_error_cases() -> None:
    schema = StructType([StructField("x", IntegerType())])
    arrow = result_stream(schema, [{"x": 1}])
    result = decode_dataframe_result(result_payload(schema, arrow, 1), 1, 10_000)
    assert result.row_count == 1
