"""Bounded Delta metadata reads and eager, non-replayed restores."""

from typing import Any

import pytest
from pyspark.errors import PySparkException
from pyspark.sql.connect.session import SparkSession
from pyspark.sql.types import StructType
from test_catalog_namespace import NamespaceSpark, connection
from test_livy import Response, ready
from test_livy import setup as setup
from test_livy_analytics import Frame

from fabric.spark.livy.connect.bridge import LocalBridge
from fabric.spark.livy.connect.errors import UnsupportedOperationError
from fabric.spark.livy.connect.lifecycle import compile_lifecycle_sql
from fabric.spark.livy.connect.query import validate_query, validate_read_query

HISTORY = [
    "DESCRIBE HISTORY dbo.t",
    "DESC HISTORY `work.space`.`lake`.`dbo`.`t``1`;",
    "/* metadata */ describe /* mode */ history t LIMIT 0; -- end",
    "DESCRIBE HISTORY t LIMIT 2147483647",
]
RESTORE = [
    "RESTORE TABLE dbo.t TO VERSION AS OF 0",
    "restore table `work.space`.`lake`.`dbo`.`t``1` to version as of 9223372036854775807;",
    "/* mutation */ RESTORE TABLE t TO VERSION  AS\nOF 2; -- end",
    "RESTORE TABLE t TO VERSION/**/AS/**/OF 1",
]
INVALID = [
    "DESCRIBE HISTORY", "DESC HISTORY ''", "DESCRIBE HISTORY a..b",
    "DESCRIBE HISTORY t LIMIT", "DESCRIBE HISTORY t LIMIT -1",
    "DESCRIBE HISTORY t LIMIT 1.0", "DESCRIBE HISTORY t LIMIT '1'",
    "DESCRIBE HISTORY t LIMIT 2147483648", "DESCRIBE HISTORY t LIMIT 1 + 1",
    "DESCRIBE HISTORY t LIMIT 1 LIMIT 2", "DESCRIBE HISTORY t VERSION AS OF 0",
    "DESCRIBE HISTORY t; DROP TABLE t", "DESCRIBE HISTORY t extra",
    "DESCRIBE HISTORY `${table}`", "DESCRIBE HISTORY `a\x00b`",
    "RESTORE TABLE", "RESTORE TABLE t", "RESTORE TABLE '' TO VERSION AS OF 1",
    "RESTORE TABLE a..b TO VERSION AS OF 1",
    "RESTORE TABLE t TO VERSION AS OF -1", "RESTORE TABLE t TO VERSION AS OF 1.0",
    "RESTORE TABLE t TO VERSION AS OF '1'", "RESTORE TABLE t TO VERSION AS OF 1e1",
    "RESTORE TABLE t TO VERSION AS OF 9223372036854775808",
    "RESTORE TABLE t TO VERSION AS OF 1 + 1",
    "RESTORE TABLE t TO VERSION_AS_OF 1", "RESTORE TABLE t TO VERSION ASOF 1",
    "RESTORE TABLE t TO TIMESTAMP AS OF '2026-01-01'",
    "RESTORE TABLE t TO VERSION AS OF 0; DELETE FROM t",
    "RESTORE TABLE t TO VERSION AS OF 0;;",
    "RESTORE TABLE `${table}` TO VERSION AS OF 0",
    "RESTORE TABLE `a\x00b` TO VERSION AS OF 0",
]


@pytest.mark.parametrize("query", HISTORY)
def test_history_is_a_lazy_metadata_relation(query: str) -> None:
    validate_read_query(query)
    with pytest.raises(UnsupportedOperationError):
        validate_query(query)
    assert compile_lifecycle_sql(query) is None


@pytest.mark.parametrize("query", RESTORE)
def test_restore_compiles_without_changing_sql(query: str) -> None:
    plan = compile_lifecycle_sql(query)
    assert plan is not None
    assert plan.statements == ()
    assert plan.result == f"spark.sql({query!r})"
    with pytest.raises(UnsupportedOperationError):
        validate_read_query(query)


@pytest.mark.parametrize("query", INVALID)
def test_invalid_delta_sql_rejected_before_livy(setup: Any, query: str) -> None:
    bridge = LocalBridge(setup.client, setup.config)
    spark = SparkSession(bridge.connection)
    try:
        with pytest.raises(PySparkException):
            spark.sql(query)
        assert setup.transport.calls == []
    finally:
        spark.stop()
        bridge.close()


def test_restore_is_eager_and_actions_do_not_repeat_it(setup: Any) -> None:
    query = RESTORE[0]

    class RestoreSpark(NamespaceSpark):
        def sql(self, text: str) -> Frame:
            self.calls.append(("sql", text))
            return Frame(StructType([]), [])

    remote = RestoreSpark()
    with connection(setup, remote, 5) as spark:
        result = spark.sql(query)
        assert remote.calls.count(("sql", query)) == 1
        assert result.collect() == []
        assert result.collect() == []
    assert remote.calls.count(("sql", query)) == 1


def test_restore_result_overflow_is_uncertain_not_replayed(setup: Any) -> None:
    ready(setup, Response({
        "state": "available",
        "output": {
            "status": "error", "ename": "ValueError",
            "evalue": "Fabric result exceeds the configured row limit",
        },
    }), Response({}))
    bridge = LocalBridge(setup.client, setup.config)
    spark = SparkSession(bridge.connection)
    try:
        with pytest.raises(PySparkException, match="write outcome"):
            spark.sql(RESTORE[0])
        with pytest.raises(PySparkException, match="prior operation has an unknown outcome"):
            spark.sql(RESTORE[0])
    finally:
        spark.stop()
        bridge.close()
    assert setup.transport.methods().count("POST") == 2
