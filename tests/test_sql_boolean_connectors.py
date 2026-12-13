"""Boolean connectors in SQL strings are operators, not allowlisted function calls.

The pinned sqlglot release models AND/OR as Func subclasses. The validators must still
allow them as explicitly listed operator nodes while applying the function allowlist
to their operands.
"""

import pytest
from pyspark.sql.connect import functions as F
from pyspark.sql.connect.session import SparkSession
from test_dataframe_analytics import compile_plan, replay
from test_dataframe_analytics import spark as spark

from fabric.spark.livy.connect.errors import UnsupportedOperationError
from fabric.spark.livy.connect.query import compile_sql_write

CONDITIONS = [
    "x > 1 AND y < 2", "x > 1 OR y < 2", "x > 1 and (y < 2 or z IS NULL)",
    "NOT (x > 1 AND y < 2)", "x BETWEEN 1 AND 5 AND y IN (1, 2)",
]


@pytest.mark.parametrize("condition", CONDITIONS)
def test_filter_strings_with_connectors_compile_and_replay(
    spark: SparkSession, condition: str,
) -> None:
    program, _ = replay(spark.table("t").filter(condition))
    assert program.statements[-1].endswith(f"filter(_f.expr({condition!r}))")


@pytest.mark.parametrize("condition", CONDITIONS)
def test_select_expressions_with_connectors_compile(spark: SparkSession, condition: str) -> None:
    replay(spark.table("t").selectExpr(f"({condition}) AS flag"))
    replay(spark.table("t").select(F.expr(condition).alias("flag")))


def test_composite_sql_join_condition_is_supported_and_still_checks_names(
    spark: SparkSession,
) -> None:
    left, right = spark.table("t").alias("l"), spark.table("u").alias("r")
    program, _ = replay(left.join(right, F.expr("l.id = r.id AND l.k = r.k")))
    assert "on=_f.expr('l.id = r.id AND l.k = r.k')" in program.statements[-1]
    with pytest.raises(UnsupportedOperationError, match="Ambiguous or unresolvable"):
        compile_plan(left.join(right, F.expr("l.id = r.id AND k = k")))


@pytest.mark.parametrize("text", [
    "x > 1 AND unknown_function(y)", "x > 1 OR reflect('java.lang.Runtime', 'x')",
    "x > 1 AND java_method('a', 'b')",
])
def test_function_allowlist_still_applies_inside_connectors(
    spark: SparkSession, text: str,
) -> None:
    with pytest.raises(UnsupportedOperationError, match="Unsupported SQL expression function"):
        compile_plan(spark.table("t").filter(text))


def test_regexp_like_operator_remains_supported(spark: SparkSession) -> None:
    replay(spark.table("t").filter("name RLIKE '^a' AND x > 1"))


@pytest.mark.parametrize("sql", [
    "UPDATE t SET x = 1 WHERE a > 1 AND b < 2",
    "DELETE FROM t WHERE a = 1 OR b = 2",
    "DELETE FROM t WHERE (a = 1 OR b = 2) AND c IS NOT NULL",
    "MERGE INTO t USING s ON t.id = s.id AND t.k = s.k WHEN MATCHED THEN UPDATE SET *",
    "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED AND s.deleted = true OR s.x IS NULL "
    "THEN DELETE WHEN NOT MATCHED THEN INSERT *",
    "INSERT INTO t SELECT * FROM s WHERE a > 1 AND b < 2",
])
def test_sql_writes_with_connectors_are_accepted_unchanged(sql: str) -> None:
    assert compile_sql_write(sql) == sql


@pytest.mark.parametrize("sql", [
    "UPDATE t SET x = 1 WHERE a > 1 AND unknown_function(b)",
    "DELETE FROM t WHERE a = 1 OR reflect('java.lang.Runtime', 'x') IS NULL",
])
def test_sql_write_function_allowlist_still_applies_inside_connectors(sql: str) -> None:
    with pytest.raises(UnsupportedOperationError, match="Unsupported SQL expression function"):
        compile_sql_write(sql)
