"""SQL-string join conditions use the same name-resolution rules as Column conditions.

Coverage measurement showed column references inside `F.expr(...)` join conditions,
and qualified stars there, were never checked by any test.
"""

from typing import Any

import pytest
from pyspark.sql.connect import functions as F
from pyspark.sql.connect.session import SparkSession
from test_dataframe_analytics import compile_plan, replay
from test_dataframe_analytics import spark as spark

from fabric.spark.livy.connect.errors import UnsupportedOperationError


def aliased(spark: SparkSession) -> tuple[Any, Any]:
    return spark.table("t").alias("l"), spark.table("u").alias("r")


@pytest.mark.parametrize("condition", [
    "l.id = r.id", "l.id = r.id AND l.x > 1", "L.id = R.id", "coalesce(l.id, 0) = r.id",
])
def test_uniquely_qualified_sql_join_conditions_compile_and_replay(
    spark: SparkSession, condition: str,
) -> None:
    left, right = aliased(spark)
    program, _ = replay(left.join(right, F.expr(condition)))
    assert f"on=_f.expr({condition!r})" in program.statements[-1]


@pytest.mark.parametrize("condition", [
    "id = id", "l.id = id", "l.id = missing.id", "catalog.l.id = r.id", "l.id + 1 = r..id",
])
def test_ambiguous_unknown_or_malformed_sql_join_references_are_rejected(
    spark: SparkSession, condition: str,
) -> None:
    left, right = aliased(spark)
    with pytest.raises(UnsupportedOperationError, match="Ambiguous or unresolvable|Unsupported"):
        compile_plan(left.join(right, F.expr(condition)))


def test_duplicate_aliases_make_sql_join_references_ambiguous(spark: SparkSession) -> None:
    base = spark.table("t")
    joined = base.alias("same").join(base.alias("same"), F.expr("same.id = same.id"))
    with pytest.raises(UnsupportedOperationError, match="Ambiguous or unresolvable"):
        compile_plan(joined)


def test_sql_condition_outside_a_join_does_not_require_qualification(
    spark: SparkSession,
) -> None:
    program, _ = replay(spark.table("t").filter(F.expr("id = 1")))
    assert program.statements[-1].endswith("filter(_f.expr('id = 1'))")
