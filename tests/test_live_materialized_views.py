"""Opt-in Fabric materialized lake view (MLV) checks on disposable UUID-named objects.

Run with FABRIC_CONNECT_LIVE_MLV_TESTS=1 against a dedicated schema-enabled lakehouse
whose runtime supports materialized lake views:
  .\\.venv\\Scripts\\python.exe -m pytest tests\\test_live_materialized_views.py -v
Uses azure-cli and FABRIC_WORKSPACE_ID/LAKEHOUSE_ID/ENVIRONMENT_ID settings. Creates
source tables and views in the ``dbo`` schema, one generated schema, and CSV/Parquet/JSON
folders under ``Files``; teardown removes only those exact generated names. Two optional
settings name other lakehouses in the same workspace: a schema-enabled
FABRIC_CONNECT_LIVE_MLV_SECOND_LAKEHOUSE for cross-lakehouse sources, and
FABRIC_CONNECT_LIVE_MLV_SCHEMALESS_LAKEHOUSE for a lakehouse without schemas; each
receives only generated source tables.
"""

import os
import re
from collections.abc import Iterator
from contextlib import ExitStack
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from dotenv import dotenv_values
from pyspark.errors import PySparkException

from fabric.spark.livy.connect import FabricSparkSession
from fabric.spark.livy.connect.auth import create_credential
from fabric.spark.livy.connect.config import FabricConfig
from fabric.spark.livy.connect.livy import LivyClient
from fabric.spark.livy.connect.writes import CompiledWrite

_AUTHORIZATION = "FABRIC_CONNECT_LIVE_MLV_TESTS"
_SCHEMA = "dbo"
_REFRESH_HINT_SETTING = "spark.materialized.lake.views.dv.auto.create.enabled"
pytestmark = pytest.mark.skipif(
    os.getenv(_AUTHORIZATION) != "1",
    reason=f"Set {_AUTHORIZATION}=1 to authorize disposable materialized lake views.",
)


@dataclass
class ViewTarget:
    spark: FabricSparkSession
    options: dict[str, Any] = field(default_factory=dict)
    tables: list[str] = field(default_factory=list)
    views: list[str] = field(default_factory=list)
    paths: list[str] = field(default_factory=list)
    schemas: list[str] = field(default_factory=list)

    def table(self, schema: str = _SCHEMA) -> str:
        name = f"{schema}.fabric_connect_mlv_source_{uuid4().hex}"
        self.tables.append(name)
        return name

    def view(self, schema: str = _SCHEMA, leaf: str | None = None) -> str:
        name = f"{schema}.{leaf or f'fabric_connect_mlv_{uuid4().hex}'}"
        self.views.append(name)
        return name

    def path(self) -> str:
        path = f"Files/fabric_connect_mlv_{uuid4().hex}"
        self.paths.append(path)
        return path

    def schema(self) -> str:
        name = f"fabric_connect_mlv_schema_{uuid4().hex}"
        self.schemas.append(name)
        return name

    def session(self, **options: Any) -> FabricSparkSession:
        """A separate client: a failed write ends its client by design."""
        return FabricSparkSession(**{**self.options, **options})


@pytest.fixture
def target(request: pytest.FixtureRequest) -> Iterator[ViewTarget]:
    # Indirect parametrization can pass session options such as sql_passthrough.
    options: dict[str, Any] = getattr(request, "param", {})
    settings = dotenv_values(Path(__file__).resolve().parents[1] / ".env")

    def setting(key: str) -> str | None:
        return os.getenv(key) or settings.get(key)

    workspace, lakehouse = setting("FABRIC_WORKSPACE_ID"), setting("FABRIC_LAKEHOUSE_ID")
    if not workspace or not lakehouse:
        pytest.fail("Live MLV checks require FABRIC_WORKSPACE_ID and FABRIC_LAKEHOUSE_ID.")
    config = FabricConfig(
        livy_client=os.getenv("FABRIC_CONNECT_LIVE_LIVY_CLIENT", "sdk"),
        workspace_id=workspace, lakehouse_id=lakehouse,
        environment_id=setting("FABRIC_ENVIRONMENT_ID"),
        livy_session_reuse=False,
    )
    resource: ViewTarget | None = None
    session_options: dict[str, Any] = {
        "livy_client": config.livy_client, "workspace_id": workspace, "lakehouse_id": lakehouse,
        "environment_id": config.environment_id, "authentication": "azure-cli",
        "livy_session_reuse": config.livy_session_reuse, **options,
    }
    try:
        with FabricSparkSession(**session_options) as spark:
            resource = ViewTarget(spark, session_options)
            yield resource
    finally:
        if resource is not None and (
            resource.tables or resource.views or resource.paths or resource.schemas
        ):
            # Clean only exact generated names, even if a Spark error closed the client.
            with ExitStack() as stack:
                credential = create_credential("azure-cli", None, None)
                stack.callback(credential.close)
                backend = LivyClient(config, credential, scopes=credential.scopes)
                stack.callback(backend.close)
                # Views depend on tables and earlier views, so drop the newest first.
                # repr() keeps each generated statement a single Python string literal.
                cleanup = [
                    f"spark.sql({'DROP MATERIALIZED LAKE VIEW IF EXISTS ' + name!r}).collect()"
                    for name in reversed(resource.views)
                ] + [
                    f"spark.sql({'DROP TABLE IF EXISTS ' + name!r}).collect()"
                    for name in resource.tables
                ] + [
                    f"spark.sql({'DROP SCHEMA IF EXISTS ' + name + ' CASCADE'!r}).collect()"
                    for name in resource.schemas
                ]
                if resource.paths:
                    cleanup.append("from notebookutils import fs as _test_fs")
                for path in resource.paths:
                    cleanup.extend([
                        f"if _test_fs.exists({path!r}):",
                        f"    _test_fs.rm({path!r}, True)",
                        f"if _test_fs.exists({path!r}):",
                        "    raise RuntimeError('Test file cleanup did not complete')",
                    ])
                backend.execute_write(CompiledWrite(tuple(cleanup)))


def rows(spark: FabricSparkSession, query: str) -> list[tuple[Any, ...]]:
    return [tuple(row) for row in spark.sql(query).collect()]


def listed(spark: FabricSparkSession) -> set[str]:
    return {
        str(value).casefold()
        for row in spark.sql(f"SHOW MATERIALIZED LAKE VIEWS IN {_SCHEMA}").collect()
        for value in row
    }


def leaf(name: str) -> str:
    return name.rsplit(".", 1)[-1]


def test_live_table_based_view_lifecycle(target: ViewTarget) -> None:
    spark, source = target.spark, target.table()
    spark.sql(
        f"CREATE TABLE {source} (order_id INT, product_id INT, quantity INT) USING DELTA "
        "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    )
    spark.sql(f"INSERT INTO {source} VALUES (1, 10, 2), (2, 11, -1), (3, 10, 1)")
    valid = target.view()
    spark.sql(f"""
        CREATE OR REPLACE MATERIALIZED LAKE VIEW {valid}
        (CONSTRAINT positive_quantity CHECK (quantity > 0) ON MISMATCH DROP)
        PARTITIONED BY (product_id)
        COMMENT 'Orders with a positive quantity'
        TBLPROPERTIES ('fabric.connect.test' = 'mlv')
        AS SELECT order_id, product_id, quantity FROM {source}
    """)
    assert rows(spark, f"SELECT order_id FROM {valid} ORDER BY order_id") == [(1,), (3,)]
    assert leaf(valid) in listed(spark)
    definition = " ".join(
        str(value) for row in spark.sql(
            f"SHOW CREATE MATERIALIZED LAKE VIEW {valid}"
        ).collect() for value in row
    )
    assert "positive_quantity" in definition and leaf(source) in definition
    assert "mlv" in {
        str(value) for row in spark.sql(
            f"SHOW TBLPROPERTIES {valid} ('fabric.connect.test')"
        ).collect() for value in row
    }

    summary = target.view()
    spark.sql(
        f"CREATE MATERIALIZED LAKE VIEW IF NOT EXISTS {summary} AS "
        f"SELECT product_id, SUM(quantity) AS total FROM {valid} GROUP BY product_id;"
    )
    spark.sql(f"INSERT INTO {source} VALUES (4, 11, 5), (5, 10, 4)")
    spark.sql(f"REFRESH MATERIALIZED LAKE VIEW {valid}")
    spark.sql(f"REFRESH MATERIALIZED LAKE VIEW {summary} FULL")
    assert rows(spark, f"SELECT product_id, total FROM {summary} ORDER BY product_id") == [
        (10, 7), (11, 5),
    ]

    renamed = target.view()
    spark.sql(f"ALTER MATERIALIZED LAKE VIEW {summary} RENAME TO {renamed}")
    names = listed(spark)
    assert leaf(renamed) in names and leaf(summary) not in names
    spark.sql(f"DROP MATERIALIZED LAKE VIEW {renamed}")
    spark.sql(f"DROP MATERIALIZED LAKE VIEW IF EXISTS {renamed}")
    assert leaf(renamed) not in listed(spark)


def test_live_refresh_hint_applies_source_updates_and_deletes(target: ViewTarget) -> None:
    spark, source, view = target.spark, target.table(), target.view()
    spark.conf.set(_REFRESH_HINT_SETTING, "true")
    assert spark.conf.get(_REFRESH_HINT_SETTING) == "true"
    spark.sql(
        f"CREATE TABLE {source} (order_id INT, item_id INT, quantity INT, unit_price DOUBLE) "
        "USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    )
    spark.sql(f"INSERT INTO {source} VALUES (1, 1, 2, 5.0), (1, 2, 1, 7.5), (2, 1, 4, 5.0)")
    spark.sql(f"""
        CREATE MATERIALIZED LAKE VIEW {view}
        (CONSTRAINT positive_quantity CHECK (quantity > 0) ON MISMATCH DROP)
        (REFRESH_HINT line_key UNIQUE (order_id, item_id))
        AS SELECT order_id, item_id, quantity, quantity * unit_price AS line_total
        FROM {source}
    """)
    spark.sql(f"UPDATE {source} SET quantity = 10 WHERE order_id = 1 AND item_id = 1")
    spark.sql(f"DELETE FROM {source} WHERE order_id = 2")
    spark.sql(f"REFRESH MATERIALIZED LAKE VIEW {view}")
    assert rows(
        spark, f"SELECT order_id, item_id, line_total FROM {view} ORDER BY order_id, item_id",
    ) == [(1, 1, 50.0), (1, 2, 7.5)]


def onelake_folder(spark: FabricSparkSession, path: str, format: str) -> str:
    """Fabric requires an absolute OneLake URI for OneLake_Files, not a Files/ path."""
    file = spark.sql(
        f"SELECT _metadata.file_path AS file FROM {format}.`{path}` LIMIT 1"
    ).collect()[0].file
    folder = str(file).rsplit("/", 1)[0] + "/"
    # The URI is embedded in a SQL string literal; accept only the generated folder.
    assert re.fullmatch(rf"abfss://[\w.-]+@[\w.-]+/[\w.-]+/{re.escape(path)}/", folder), folder
    return folder


def test_live_file_ingesting_views(target: ViewTarget) -> None:
    spark = target.spark
    schema = "order_id INT, region STRING, amount DOUBLE"
    orders, sales = target.path(), target.path()
    spark.createDataFrame(
        [(1, "east", 10.0), (2, "west", 20.0)], schema,
    ).write.mode("error").option("header", True).csv(orders)
    raw = target.view()
    spark.sql(f"""
        CREATE MATERIALIZED LAKE VIEW {raw}
        USING OneLake_Files
        OPTIONS ('format' = 'csv', 'path' = '{onelake_folder(spark, orders, "csv")}',
                 'header' = 'true')
        TBLPROPERTIES ('schema_mode' = 'DYNAMIC', 'refresh_mode' = 'APPEND_ONLY')
    """)
    assert rows(spark, f"SELECT COUNT(*) FROM {raw}") == [(2,)]
    spark.createDataFrame([(3, "north", 5.0)], schema).write.mode("append").option(
        "header", True,
    ).csv(orders)
    # Fabric documents FULL refresh for views over files.
    spark.sql(f"REFRESH MATERIALIZED LAKE VIEW {raw} FULL")
    assert rows(spark, f"SELECT COUNT(*) FROM {raw}") == [(3,)]

    spark.createDataFrame(
        [(1, "east", 100.0), (2, "east", 50.0), (3, "west", -10.0)], schema,
    ).write.mode("error").parquet(sales)
    by_region = target.view()
    spark.sql(f"""
        CREATE MATERIALIZED LAKE VIEW {by_region}
        USING OneLake_Files
        OPTIONS ('format' = 'parquet', 'path' = '{onelake_folder(spark, sales, "parquet")}')
        TBLPROPERTIES ('schema_mode' = 'DYNAMIC', 'refresh_mode' = 'FULL')
        AS SELECT region, COUNT(*) AS orders, SUM(amount) AS total
        GROUP BY region HAVING SUM(amount) > 0
    """)
    assert rows(spark, f"SELECT region, orders, total FROM {by_region}") == [("east", 2, 150.0)]


def test_live_strict_default_rejects_undocumented_syntax_locally(target: ViewTarget) -> None:
    spark, never_created = target.spark, target.view()
    with pytest.raises(PySparkException, match="OneLake_Files option"):
        spark.sql(
            f"CREATE MATERIALIZED LAKE VIEW {never_created} USING OneLake_Files "
            "OPTIONS ('format' = 'csv', 'path' = 'Files/unused', 'mode' = 'PERMISSIVE')"
        ).collect()
    with pytest.raises(PySparkException, match="materialized lake view"):
        spark.sql(f"REFRESH MATERIALIZED LAKE VIEW {never_created} INCREMENTAL").collect()
    assert rows(spark, "SELECT 1 AS usable") == [(1,)]
    assert leaf(never_created) not in listed(spark)


@pytest.mark.parametrize("target", [{"sql_passthrough": True}], indirect=True)
def test_live_opt_in_passthrough_lets_fabric_judge_unrecognized_syntax(
    target: ViewTarget,
) -> None:
    spark, never_created = target.spark, target.view()
    assert leaf(never_created) not in listed(spark)
    # Denied families stay local even with the opt-in, and the client stays usable.
    with pytest.raises(PySparkException, match="pass-through does not run"):
        spark.sql("SET spark.sql.shuffle.partitions=7").collect()
    assert rows(spark, "SELECT 1 AS usable") == [(1,)]
    # The grammar does not recognize INCREMENTAL; Fabric, not the connector, rejects it.
    with pytest.raises(PySparkException, match="remote Spark") as caught:
        spark.sql(f"REFRESH MATERIALIZED LAKE VIEW {never_created} INCREMENTAL").collect()
    assert "materialized lake view SQL" not in str(caught.value)


def metrics(result: Any) -> dict[str, str]:
    """Fabric returns CREATE and REFRESH outcomes as metric_name/metric_value rows."""
    return {str(row.metric_name): str(row.metric_value) for row in result.collect()}


def sorted_rows(spark: FabricSparkSession, query: str) -> list[tuple[Any, ...]]:
    return sorted(rows(spark, query), key=repr)


def qualified_names(spark: FabricSparkSession, view: str) -> tuple[str, str]:
    """Workspace and lakehouse names from Fabric's own namespace for a created view."""
    for namespace, name, *_ in rows(spark, f"SHOW MATERIALIZED LAKE VIEWS IN {_SCHEMA}"):
        if str(name).casefold() == leaf(view).casefold():
            workspace, lakehouse, _schema = str(namespace).rsplit(".", 2)
            return workspace, lakehouse
    raise AssertionError("The created view is not listed.")


def test_live_medallion_diamond_matches_a_fresh_query_after_changes(target: ViewTarget) -> None:
    spark, customers, orders = target.spark, target.table(), target.table()
    for name, columns in [(customers, "id INT, name STRING, region STRING"),
                          (orders, "id INT, customer_id INT, amount INT")]:
        spark.sql(
            f"CREATE TABLE {name} ({columns}) USING DELTA "
            "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
        )
    spark.sql(
        f"INSERT INTO {customers} VALUES (1, 'a', 'east'), (2, 'b', 'west'), (3, 'c', 'east')"
    )
    spark.sql(f"INSERT INTO {orders} VALUES (1, 1, 10), (2, 1, 20), (3, 2, 5), (4, 3, -1)")
    # Two silver views over the same bronze table and a gold view that joins both: a diamond.
    silver_orders, silver_customers, gold = target.view(), target.view(), target.view()
    silver_orders_query = (
        f"SELECT o.id AS order_id, o.customer_id, o.amount, c.region FROM {orders} o "
        f"JOIN {customers} c ON c.id = o.customer_id"
    )
    spark.sql(
        f"CREATE MATERIALIZED LAKE VIEW {silver_orders} "
        "(CONSTRAINT positive_amount CHECK (amount > 0) ON MISMATCH DROP) "
        f"PARTITIONED BY (region) AS {silver_orders_query}"
    )
    spark.sql(
        f"CREATE MATERIALIZED LAKE VIEW {silver_customers} AS "
        f"SELECT id AS customer_id, name FROM {customers} WHERE region IS NOT NULL"
    )
    gold_query = (
        "SELECT o.region, COUNT(*) AS orders, SUM(o.amount) AS total, "
        "COUNT(DISTINCT c.customer_id) AS customers FROM {orders} o "
        "JOIN {customers} c ON c.customer_id = o.customer_id GROUP BY o.region"
    )
    spark.sql(
        f"CREATE MATERIALIZED LAKE VIEW {gold} AS "
        + gold_query.format(orders=silver_orders, customers=silver_customers)
    )
    fresh_gold = gold_query.format(
        orders=f"({silver_orders_query} WHERE o.amount > 0)",
        customers=f"(SELECT id AS customer_id, name FROM {customers} WHERE region IS NOT NULL)",
    )
    assert sorted_rows(spark, f"SELECT * FROM {gold}") == sorted_rows(spark, fresh_gold) == [
        ("east", 2, 30, 1), ("west", 1, 5, 1),
    ]

    spark.sql(f"INSERT INTO {orders} VALUES (5, 3, 7), (6, 2, 4)")
    spark.sql(f"UPDATE {orders} SET amount = 25 WHERE id = 2")
    spark.sql(f"DELETE FROM {orders} WHERE id = 3")
    spark.sql(
        f"MERGE INTO {customers} t USING (SELECT 2 AS id, 'east' AS region) s ON t.id = s.id "
        "WHEN MATCHED THEN UPDATE SET t.region = s.region"
    )
    for view in (silver_orders, silver_customers, gold):
        policy = metrics(spark.sql(f"REFRESH MATERIALIZED LAKE VIEW {view}"))["RefreshPolicy"]
        assert policy in {"IncrementalRefresh", "FullRefresh"}
    assert sorted_rows(spark, f"SELECT * FROM {silver_orders}") == sorted_rows(
        spark, f"{silver_orders_query} WHERE o.amount > 0",
    )
    assert sorted_rows(spark, f"SELECT * FROM {gold}") == sorted_rows(spark, fresh_gold) == [
        ("east", 4, 46, 3),
    ]


def test_live_refresh_reports_incremental_full_and_skipped_policies(target: ViewTarget) -> None:
    spark, source = target.spark, target.table()
    spark.sql(
        f"CREATE TABLE {source} (id INT, k INT, v INT) USING DELTA "
        "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    )
    spark.sql(f"INSERT INTO {source} VALUES (1, 1, 10), (2, 1, 20), (3, 2, 5)")
    incremental = target.view()
    created = metrics(spark.sql(
        f"CREATE MATERIALIZED LAKE VIEW {incremental} PARTITIONED BY (k) AS "
        f"SELECT k, SUM(v) AS total, COUNT(*) AS n FROM {source} GROUP BY k"
    ))
    assert created["RefreshPolicy"] == "FullRefresh"
    assert created["TotalRowsProcessed"] == "2"
    skipped = metrics(spark.sql(f"REFRESH MATERIALIZED LAKE VIEW {incremental}"))
    assert skipped["RefreshPolicy"] == "NoRefresh"
    # Fabric falls back to a full refresh for query shapes it cannot maintain incrementally.
    fallbacks = [
        f"SELECT id, ROW_NUMBER() OVER (PARTITION BY k ORDER BY id) AS rn FROM {source}",
        f"SELECT k, AVG(v) AS average FROM {source} GROUP BY k",
        f"SELECT k, COLLECT_LIST(v) AS vs FROM {source} GROUP BY k",
        f"SELECT id, rand() AS sample FROM {source}",
        f"SELECT s.id, t.k FROM {source} s RIGHT JOIN {source} t ON s.id = t.id",
        f"SELECT s.id, t.k FROM {source} s FULL OUTER JOIN {source} t ON s.id = t.id",
    ]
    full_views = [target.view() for _ in fallbacks]
    for view, query in zip(full_views, fallbacks, strict=True):
        spark.sql(f"CREATE MATERIALIZED LAKE VIEW {view} AS {query}")

    spark.sql(f"INSERT INTO {source} VALUES (4, 2, 7)")
    refreshed = metrics(spark.sql(f"REFRESH MATERIALIZED LAKE VIEW {incremental}"))
    assert refreshed["RefreshPolicy"] == "IncrementalRefresh"
    assert rows(spark, f"SELECT k, total, n FROM {incremental} ORDER BY k") == [
        (1, 30, 2), (2, 12, 2),
    ]
    for view in full_views:
        assert metrics(spark.sql(f"REFRESH MATERIALIZED LAKE VIEW {view}"))[
            "RefreshPolicy"
        ] == "FullRefresh", view
    forced = metrics(spark.sql(f"REFRESH MATERIALIZED LAKE VIEW {incremental} FULL"))
    assert forced["RefreshPolicy"] == "FullRefresh"


def test_live_cross_schema_and_cross_lakehouse_names(target: ViewTarget) -> None:
    spark, source = target.spark, target.table()
    spark.sql(
        f"CREATE TABLE {source} (id INT, v INT) USING DELTA "
        "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    )
    spark.sql(f"INSERT INTO {source} VALUES (1, 10), (2, 20)")
    # The same view name in two schemas resolves to two different views.
    other = target.schema()
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {other}")
    name = f"fabric_connect_mlv_{uuid4().hex}"
    here, there = target.view(leaf=name), target.view(other, name)
    spark.sql(f"CREATE MATERIALIZED LAKE VIEW {here} AS SELECT id, v FROM {source}")
    spark.sql(f"CREATE MATERIALIZED LAKE VIEW {there} AS SELECT id, v * 2 AS v FROM {here}")
    assert rows(spark, f"SELECT v FROM {there} ORDER BY id") == [(20,), (40,)]

    workspace, lakehouse = qualified_names(spark, here)
    four_part = f"`{workspace}`.`{lakehouse}`"
    remote_view = target.view(f"{four_part}.{_SCHEMA}")
    second = os.getenv("FABRIC_CONNECT_LIVE_MLV_SECOND_LAKEHOUSE")
    remote_source = (
        target.table(f"`{second}`.{_SCHEMA}") if second else f"{four_part}.{source}"
    )
    if second:
        spark.sql(
            f"CREATE TABLE {remote_source} (id INT, v INT) USING DELTA "
            "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
        )
        spark.sql(f"INSERT INTO {remote_source} VALUES (1, 10), (2, 20)")
    spark.sql(
        f"CREATE MATERIALIZED LAKE VIEW {remote_view} AS SELECT r.id, r.v, t.v AS doubled "
        f"FROM {remote_source} r JOIN {four_part}.{there} t ON t.id = r.id"
    )
    if second:
        spark.sql(f"INSERT INTO {remote_source} VALUES (3, 30)")
    spark.sql(f"INSERT INTO {source} VALUES (3, 30)")
    for view in (here, there, remote_view):
        spark.sql(f"REFRESH MATERIALIZED LAKE VIEW {view}")
    assert rows(spark, f"SELECT id, v, doubled FROM {remote_view} ORDER BY id") == [
        (1, 10, 20), (2, 20, 40), (3, 30, 60),
    ]
    assert leaf(remote_view) in {
        str(value).casefold() for row in spark.sql(
            f"SHOW MATERIALIZED LAKE VIEWS IN {four_part}.{_SCHEMA}"
        ).collect() for value in row
    }


def test_live_failed_refresh_keeps_last_good_data_and_names_the_condition(
    target: ViewTarget,
) -> None:
    spark, source, lookup, view = target.spark, target.table(), target.table(), target.view()
    for name in (source, lookup):
        spark.sql(f"CREATE TABLE {name} (id INT, v INT) USING DELTA")
    spark.sql(f"INSERT INTO {source} VALUES (1, 10), (2, 20)")
    spark.sql(f"INSERT INTO {lookup} VALUES (1, 1), (2, 2)")
    spark.sql(
        f"CREATE MATERIALIZED LAKE VIEW {view} AS SELECT s.id, s.v FROM {source} s "
        f"JOIN {lookup} l ON l.id = s.id"
    )
    spark.sql(f"DROP TABLE {lookup}")
    with target.session() as failing:
        with pytest.raises(
            PySparkException, match=r"\[MLV_SOURCE_ENTITY_NOT_FOUND\]",
        ) as caught:
            failing.sql(f"REFRESH MATERIALIZED LAKE VIEW {view}")
        assert leaf(lookup) not in str(caught.value)
        assert "missing or inaccessible" in str(caught.value)
    # Fabric keeps the view's last refreshed rows readable.
    assert rows(spark, f"SELECT id, v FROM {view} ORDER BY id") == [(1, 10), (2, 20)]
    with target.session() as failing:
        with pytest.raises(PySparkException, match=r"\[MLV_NOT_FOUND\]"):
            failing.sql(f"REFRESH MATERIALIZED LAKE VIEW {view}_missing")
    assert rows(spark, "SELECT 1 AS usable") == [(1,)]


def test_live_on_mismatch_fail_rejects_violations_at_create_and_refresh(
    target: ViewTarget,
) -> None:
    spark, source = target.spark, target.table()
    spark.sql(
        f"CREATE TABLE {source} (id INT, amount INT) USING DELTA "
        "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    )
    spark.sql(f"INSERT INTO {source} VALUES (1, 10), (2, 20)")
    strict, lenient, rejected = target.view(), target.view(), target.view()
    spark.sql(
        f"CREATE MATERIALIZED LAKE VIEW {strict} "
        "(CONSTRAINT positive CHECK (amount > 0) ON MISMATCH FAIL) "
        f"AS SELECT id, amount FROM {source}"
    )
    spark.sql(
        f"CREATE MATERIALIZED LAKE VIEW {lenient} "
        "(CONSTRAINT positive CHECK (amount > 0) ON MISMATCH DROP) "
        f"AS SELECT id, amount FROM {source}"
    )
    spark.sql(f"INSERT INTO {source} VALUES (3, -5), (4, 40)")
    dropped = metrics(spark.sql(f"REFRESH MATERIALIZED LAKE VIEW {lenient}"))
    assert (dropped["TotalRowsDropped"], dropped["TotalViolations"]) == ("1", "1")
    assert rows(spark, f"SELECT id FROM {lenient} ORDER BY id") == [(1,), (2,), (4,)]
    with target.session() as failing:
        with pytest.raises(PySparkException, match=r"\[MLV_CONSTRAINT_VIOLATION\]") as caught:
            failing.sql(f"REFRESH MATERIALIZED LAKE VIEW {strict}")
        assert leaf(strict) not in str(caught.value)
    assert rows(spark, f"SELECT id FROM {strict} ORDER BY id") == [(1,), (2,)]
    with target.session() as failing:
        with pytest.raises(PySparkException, match=r"\[MLV_CONSTRAINT_VIOLATION\]"):
            failing.sql(
                f"CREATE MATERIALIZED LAKE VIEW {rejected} "
                "(CONSTRAINT positive CHECK (amount > 0) ON MISMATCH FAIL) "
                f"AS SELECT id, amount FROM {source}"
            )
    assert leaf(rejected) not in listed(spark)


def test_live_create_or_replace_changes_the_definition_then_refreshes(
    target: ViewTarget,
) -> None:
    spark, source, view = target.spark, target.table(), target.view()
    spark.sql(
        f"CREATE TABLE {source} (id INT) USING DELTA "
        "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    )
    spark.sql(f"INSERT INTO {source} VALUES (1), (2)")
    spark.sql(f"CREATE MATERIALIZED LAKE VIEW {view} AS SELECT id FROM {source}")
    spark.sql(
        f"CREATE OR REPLACE MATERIALIZED LAKE VIEW {view} AS SELECT id * 10 AS id FROM {source}"
    )
    assert rows(spark, f"SELECT id FROM {view} ORDER BY id") == [(10,), (20,)]
    spark.sql(f"INSERT INTO {source} VALUES (3)")
    spark.sql(f"REFRESH MATERIALIZED LAKE VIEW {view}")
    assert rows(spark, f"SELECT id FROM {view} ORDER BY id") == [(10,), (20,), (30,)]
    definition = " ".join(
        str(value) for row in spark.sql(f"SHOW CREATE MATERIALIZED LAKE VIEW {view}").collect()
        for value in row
    )
    assert "10" in definition
    # Replacement cannot change the output columns; Fabric's condition reaches the client.
    with target.session() as failing:
        with pytest.raises(PySparkException, match=r"\[MLV_SCHEMA_MISMATCH\]"):
            failing.sql(
                f"CREATE OR REPLACE MATERIALIZED LAKE VIEW {view} AS "
                f"SELECT id, id + 1 AS next_id FROM {source}"
            )
    assert rows(spark, f"SELECT id FROM {view} ORDER BY id") == [(10,), (20,), (30,)]

def test_live_file_views_overwrite_drift_and_refresh_modes(target: ViewTarget) -> None:
    spark = target.spark
    schema, drifted = "id INT, name STRING", "id INT, name STRING, region STRING"

    def write(path: str, data: list[tuple[Any, ...]], columns: str, mode: str) -> None:
        spark.createDataFrame(data, columns).write.mode(mode).option("header", True).csv(path)

    def file_view(view: str, path: str, schema_mode: str, refresh_mode: str) -> Any:
        return spark.sql(
            f"CREATE MATERIALIZED LAKE VIEW {view} USING OneLake_Files "
            f"OPTIONS ('format' = 'csv', 'path' = '{onelake_folder(spark, path, 'csv')}', "
            "'header' = 'true') "
            f"TBLPROPERTIES ('schema_mode' = '{schema_mode}', 'refresh_mode' = '{refresh_mode}')"
        )

    snapshot, appended, fixed = target.path(), target.path(), target.path()
    write(snapshot, [(1, "a"), (2, "b")], schema, "error")
    write(appended, [(1, "a")], schema, "error")
    write(fixed, [(1, "a")], schema, "error")
    full_view, append_view, fixed_view = target.view(), target.view(), target.view()
    file_view(full_view, snapshot, "DYNAMIC", "FULL")
    file_view(append_view, appended, "DYNAMIC", "APPEND_ONLY")
    file_view(fixed_view, fixed, "FIXED", "FULL")

    # A FULL-mode view refreshes as a snapshot: unchanged files, then overwritten files.
    unchanged = metrics(spark.sql(f"REFRESH MATERIALIZED LAKE VIEW {full_view}"))
    assert unchanged["RefreshPolicy"] == "FullRefresh"
    assert rows(spark, f"SELECT CAST(id AS INT) FROM {full_view} ORDER BY 1") == [(1,), (2,)]
    write(snapshot, [(10, "x")], schema, "overwrite")
    spark.sql(f"REFRESH MATERIALIZED LAKE VIEW {full_view}")
    assert rows(spark, f"SELECT CAST(id AS INT), name FROM {full_view}") == [(10, "x")]
    # DYNAMIC adds a newly discovered column; earlier rows read it as NULL.
    write(snapshot, [(11, "y", "east")], drifted, "append")
    spark.sql(f"REFRESH MATERIALIZED LAKE VIEW {full_view}")
    assert rows(
        spark, f"SELECT CAST(id AS INT), region FROM {full_view} ORDER BY 1",
    ) == [(10, None), (11, "east")]

    # From a session, APPEND_ONLY views need FULL; Fabric's managed refresh supplies changes.
    write(appended, [(2, "b")], schema, "append")
    with target.session() as failing:
        with pytest.raises(PySparkException, match=r"\[MLV_INGEST_CHANGES_REQUIRED\]") as caught:
            failing.sql(f"REFRESH MATERIALIZED LAKE VIEW {append_view}")
        assert "REFRESH ... FULL" in str(caught.value)
    spark.sql(f"REFRESH MATERIALIZED LAKE VIEW {append_view} FULL")
    assert rows(spark, f"SELECT COUNT(*) FROM {append_view}") == [(2,)]

    # FIXED rejects drift and keeps its data.
    write(fixed, [(2, "b", "west")], drifted, "append")
    with target.session() as failing:
        with pytest.raises(PySparkException, match=r"\[MLV_INGEST_SCHEMA_DRIFT\]") as caught:
            failing.sql(f"REFRESH MATERIALIZED LAKE VIEW {fixed_view} FULL")
        assert fixed not in str(caught.value)
    assert rows(spark, f"SELECT CAST(id AS INT) FROM {fixed_view}") == [(1,)]


@pytest.mark.parametrize("target", [{"sql_passthrough": True}], indirect=True)
def test_live_json_file_view_is_left_for_fabric_to_judge(target: ViewTarget) -> None:
    # JSON is not in the public OneLake_Files reference: the strict grammar rejects it
    # locally, and the pass-through opt-in lets Fabric decide whether it is enabled.
    spark, events, view = target.spark, target.path(), target.view()
    spark.createDataFrame([(1, "open"), (2, "close")], "id INT, kind STRING").write.mode(
        "error",
    ).json(events)
    folder = onelake_folder(spark, events, "json")
    with target.session() as attempt:
        try:
            attempt.sql(
                f"CREATE MATERIALIZED LAKE VIEW {view} USING OneLake_Files "
                f"OPTIONS ('format' = 'json', 'path' = '{folder}') "
                "TBLPROPERTIES ('schema_mode' = 'DYNAMIC', 'refresh_mode' = 'FULL')"
            )
        except PySparkException as error:
            assert "[MLV_INGEST_JSON_NOT_ENABLED]" in str(error)
            assert folder not in str(error)
            return
    assert rows(spark, f"SELECT CAST(id AS INT), kind FROM {view} ORDER BY 1") == [
        (1, "open"), (2, "close"),
    ]

def test_live_view_over_a_schema_less_lakehouse(target: ViewTarget) -> None:
    lakehouse = os.getenv("FABRIC_CONNECT_LIVE_MLV_SCHEMALESS_LAKEHOUSE")
    if not lakehouse:
        pytest.skip(
            "Set FABRIC_CONNECT_LIVE_MLV_SCHEMALESS_LAKEHOUSE to the name of a lakehouse "
            "without schemas in the same workspace."
        )
    spark, bands_source = target.spark, target.table()
    spark.sql(f"CREATE TABLE {bands_source} (age INT, band STRING) USING DELTA")
    spark.sql(f"INSERT INTO {bands_source} VALUES (20, 'young'), (40, 'middle')")
    bands = target.view()
    spark.sql(f"CREATE MATERIALIZED LAKE VIEW {bands} AS SELECT age, band FROM {bands_source}")
    workspace, _ = qualified_names(spark, bands)
    # Schema-enabled lakehouses name a schema-less lakehouse's tables under dbo.
    people = target.table(f"`{workspace}`.`{lakehouse}`.dbo")
    spark.sql(
        f"CREATE TABLE {people} (id INT, age INT) USING DELTA "
        "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    )
    spark.sql(f"INSERT INTO {people} VALUES (1, 40), (2, 20)")
    view = target.view()
    spark.sql(
        f"CREATE MATERIALIZED LAKE VIEW {view} AS SELECT p.age, b.band, COUNT(*) AS people "
        f"FROM {people} p JOIN {bands} b ON b.age = p.age GROUP BY p.age, b.band"
    )
    spark.sql(f"INSERT INTO {people} VALUES (3, 40)")
    spark.sql(f"REFRESH MATERIALIZED LAKE VIEW {view}")
    assert rows(spark, f"SELECT age, band, people FROM {view} ORDER BY age") == [
        (20, "young", 1), (40, "middle", 2),
    ]