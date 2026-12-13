"""Views and persistent lifecycle commands execute eagerly through the owned Livy session."""

import runpy
from pathlib import Path
from typing import Any

import pytest
from pyspark.errors import PySparkException
from pyspark.sql.connect.session import SparkSession
from pyspark.sql.types import LongType, StructField, StructType
from test_catalog import identifier_parts
from test_catalog_namespace import NamespaceSpark, connection
from test_livy import Response
from test_livy import setup as setup
from test_livy_analytics import Frame
from test_livy_hc import EXECUTION_PATH, HC_PATH
from test_livy_hc import hc as hc
from test_livy_hc import ready as hc_ready

from fabric.spark.livy.connect.bridge import LocalBridge


class ViewFrame(Frame):
    def __init__(self, runtime: "ViewRuntime", rows: list[dict[str, Any]]) -> None:
        super().__init__(StructType([StructField("id", LongType())]), rows)
        self.runtime = runtime

    def createTempView(self, name: str) -> None:
        if name in self.runtime.views:
            raise ValueError("View already exists")
        self.runtime.views[name] = self
        self.runtime.calls.append(("create_view", name))

    def select(self, *columns: str) -> "ViewFrame":
        assert columns == ("*",)
        return self

    def createOrReplaceTempView(self, name: str) -> None:
        self.runtime.views[name] = self
        self.runtime.calls.append(("replace_view", name))

    def groupBy(self) -> "ViewFrame":
        return self

    def agg(self, *expressions: Any) -> Frame:
        return Frame(StructType([StructField("count", LongType())]), [{"count": len(self.rows)}])


class ViewRuntime(NamespaceSpark):
    def __init__(self) -> None:
        super().__init__()
        self.views: dict[str, ViewFrame] = {}
        self.catalog.dropTempView = self.drop_view
        self.catalog.tableExists = lambda name, dbName=None: name in self.views

    def range(
        self, start: int, end: int | None = None, step: int = 1,
        numPartitions: int | None = None,
    ) -> ViewFrame:
        if end is None:
            start, end = 0, start
        return ViewFrame(self, [{"id": value} for value in range(start, end, step)])

    def drop_view(self, name: str) -> bool:
        self.calls.append(("drop_view", name))
        return self.views.pop(name, None) is not None

    def table(self, name: str) -> ViewFrame:
        return self.views[identifier_parts(name)[-1]]

    def sql(self, query: str) -> Any:
        if query.startswith("SELECT id FROM "):
            name = query.split("`")[1]
            self.calls.append(("select_view", name))
            return self.views[name]
        return super().sql(query)


def test_native_view_create_read_replace_drop(setup: Any) -> None:
    remote = ViewRuntime()
    with connection(setup, remote, 10) as spark:
        assert spark.range(3).createTempView("view_one") is None
        assert len(spark.table("view_one").collect()) == 3
        assert spark.range(2).createOrReplaceTempView("view_one") is None
        rows = spark.sql("SELECT id FROM `view_one` ORDER BY id").collect()
        assert [row.id for row in rows] == [0, 1]
        assert spark.catalog.tableExists("view_one") is True
        assert spark.catalog.dropTempView("view_one") is True
        assert spark.catalog.dropTempView("view_one") is False
        assert spark.catalog.tableExists("view_one") is False
    assert not remote.views


def test_create_temp_view_does_not_replace_existing_view(setup: Any) -> None:
    remote = ViewRuntime()
    with connection(setup, remote, 2) as spark:
        spark.range(3).createTempView("view_one")
        with pytest.raises(PySparkException, match="write failed"):
            spark.range(5).createTempView("view_one")
        with pytest.raises(PySparkException, match="prior operation failed"):
            spark.catalog.dropTempView("view_one")
    assert len(remote.views["view_one"].rows) == 3


@pytest.mark.parametrize("replace", [False, True])
def test_global_views_are_rejected_before_livy(setup: Any, replace: bool) -> None:
    bridge = LocalBridge(setup.client, setup.config)
    spark = SparkSession(bridge.connection)
    try:
        frame = spark.range(1)
        with pytest.raises(PySparkException, match="[Gg]lobal"):
            if replace:
                frame.createOrReplaceGlobalTempView("not_owned")
            else:
                frame.createGlobalTempView("not_owned")
        assert setup.transport.calls == []
    finally:
        spark.stop()
        bridge.close()


def test_unconfirmed_sql_lifecycle_is_not_replayed(setup: Any) -> None:
    class UnconfirmedRuntime(NamespaceSpark):
        def execute(self, transport: Any) -> Response:
            super().execute(transport)
            return Response({
                "state": "available",
                "output": {"status": "ok", "data": {"text/plain": "incomplete"}},
            })

    remote = UnconfirmedRuntime()
    query = "DROP TABLE IF EXISTS lake.owned_table"
    with connection(setup, remote, 1) as spark:
        with pytest.raises(PySparkException, match="outcome could not be confirmed"):
            spark.sql(query)
        with pytest.raises(PySparkException, match="unknown outcome"):
            spark.sql(query)
    assert remote.calls.count(("sql", query)) == 1
    assert setup.transport.methods().count("POST") == 2


def test_view_creation_uses_owned_hc_repl(hc: Any) -> None:
    remote = ViewRuntime()
    hc_ready(hc, remote.execute, Response({}))
    bridge = LocalBridge(hc.client, hc.config)
    spark = SparkSession(bridge.connection)
    try:
        spark.range(2).createTempView("owned_view")
        assert len(remote.views["owned_view"].rows) == 2
    finally:
        spark.stop()
        bridge.close()
    requests = [(method, url.removeprefix(hc.config.livy_url))
                for method, url, _ in hc.transport.calls]
    assert ("POST", f"{EXECUTION_PATH}/statements") in requests
    assert requests[-1] == ("DELETE", HC_PATH)


def test_session_view_example_through_real_client_and_livy(setup: Any) -> None:
    remote = ViewRuntime()
    module = runpy.run_path(str(
        Path(__file__).resolve().parents[1] / "examples" / "milestone2_3_analytics.py",
    ))
    with connection(setup, remote, 7) as spark:
        module["run_session_views"](spark)
    assert not remote.views


@pytest.mark.parametrize("query", [
    "CREATE VIEW lake.v AS SELECT 1 AS id",
    "CREATE OR REPLACE VIEW lake.v AS SELECT 2 AS id",
    "CREATE TEMPORARY VIEW v AS SELECT 1 AS id",
    "DROP VIEW IF EXISTS lake.v",
    "DROP TABLE IF EXISTS lake.t",
    "ALTER TABLE lake.t RENAME TO lake.renamed",
    "ALTER TABLE lake.t ADD COLUMNS (quantity INT)",
    "ALTER TABLE lake.t RENAME COLUMN quantity TO amount",
    "ALTER TABLE lake.t DROP COLUMN amount",
    "ALTER TABLE lake.t DROP COLUMNS (amount, note)",
    "ALTER TABLE lake.t SET TBLPROPERTIES ('test.key'='value')",
    "ALTER TABLE lake.t UNSET TBLPROPERTIES ('test.key')",
    "TRUNCATE TABLE lake.t",
])
def test_sql_lifecycle_executes_once_not_on_result_actions(setup: Any, query: str) -> None:
    remote = NamespaceSpark()
    with connection(setup, remote, 5) as spark:
        result = spark.sql(query)
        assert remote.calls.count(("sql", query)) == 1
        assert result.collect() == []
        assert result.collect() == []
    assert remote.calls.count(("sql", query)) == 1
