"""Opt-in Fabric materialized lake view (MLV) checks on disposable UUID-named objects.

Run with FABRIC_CONNECT_LIVE_MLV_TESTS=1 against a dedicated schema-enabled lakehouse
whose runtime supports materialized lake views:
  .\\.venv\\Scripts\\python.exe -m pytest tests\\test_live_materialized_views.py -v
Uses azure-cli and FABRIC_WORKSPACE_ID/LAKEHOUSE_ID/ENVIRONMENT_ID settings. Creates
source tables and views in the ``dbo`` schema and CSV/Parquet folders under ``Files``;
teardown removes only those exact generated names.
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
    tables: list[str] = field(default_factory=list)
    views: list[str] = field(default_factory=list)
    paths: list[str] = field(default_factory=list)

    def table(self) -> str:
        name = f"{_SCHEMA}.fabric_connect_mlv_source_{uuid4().hex}"
        self.tables.append(name)
        return name

    def view(self) -> str:
        name = f"{_SCHEMA}.fabric_connect_mlv_{uuid4().hex}"
        self.views.append(name)
        return name

    def path(self) -> str:
        path = f"Files/fabric_connect_mlv_{uuid4().hex}"
        self.paths.append(path)
        return path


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
    try:
        with FabricSparkSession(
            livy_client=config.livy_client,
            workspace_id=workspace, lakehouse_id=lakehouse,
            environment_id=config.environment_id, authentication="azure-cli",
            livy_session_reuse=config.livy_session_reuse, **options,
        ) as spark:
            resource = ViewTarget(spark)
            yield resource
    finally:
        if resource is not None and (resource.tables or resource.views or resource.paths):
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
