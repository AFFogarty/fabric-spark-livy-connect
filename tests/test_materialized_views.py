"""Fabric materialized lake view SQL is validated locally, then executed verbatim and once."""

import ast
import time
from typing import Any

import pytest
from pyspark.errors import PySparkException
from pyspark.sql.connect.session import SparkSession
from pyspark.sql.types import StructType
from test_catalog_namespace import NamespaceSpark, connection
from test_livy import setup as setup
from test_livy_analytics import Frame

from fabric.spark.livy.connect.bridge import LocalBridge
from fabric.spark.livy.connect.errors import UnsupportedOperationError
from fabric.spark.livy.connect.lifecycle import compile_lifecycle_sql
from fabric.spark.livy.connect.materialized_views import compile_materialized_view_sql

FILES = "abfss://SalesWorkspace@onelake.dfs.fabric.microsoft.com/SalesLake.Lakehouse/Files"

# Statements from the Fabric materialized lake view documentation, plus syntax variants.
SUPPORTED = [
    """CREATE OR REPLACE MATERIALIZED LAKE VIEW silver.cleaned_order_data
(
    CONSTRAINT valid_quantity CHECK (quantity > 0) ON MISMATCH DROP
)
PARTITIONED BY (category)
COMMENT "Cleaned order data joined from products and orders"
AS SELECT
    p.productID, p.productName, p.category, o.orderDate, o.quantity, o.totalAmount
FROM bronze.products p INNER JOIN bronze.orders o
ON p.productID = o.productID""",
    """CREATE MATERIALIZED LAKE VIEW IF NOT EXISTS silver.products_with_sales AS
SELECT p.productID, p.productName, p.category,
    CASE WHEN COUNT(o.orderID) OVER (PARTITION BY p.productID) > 0 THEN TRUE
    ELSE FALSE END AS has_sales
FROM bronze.products p LEFT JOIN bronze.orders o ON p.productID = o.productID""",
    f"""CREATE MATERIALIZED LAKE VIEW bronze.raw_orders
USING OneLake_Files
OPTIONS (
    'format' = 'csv',
    'path'   = '{FILES}/orders/',
    'header' = 'true'
)
TBLPROPERTIES (
    'schema_mode'  = 'DYNAMIC',
    'refresh_mode' = 'APPEND_ONLY'
);""",
    f"""CREATE MATERIALIZED LAKE VIEW silver.valid_orders
(
    CONSTRAINT positive_amount
        CHECK (order_amount > 0) ON MISMATCH DROP
)
USING OneLake_Files
OPTIONS (
    'format' = 'csv',
    'path' = '{FILES}/orders/',
    'header' = 'true',
    'multiLine' = 'true',
    'dateFormat' = 'MM/dd/yyyy',
    'timestampFormat' = 'MM/dd/yyyy HH:mm:ss',
    'encoding' = 'ISO-8859-1',
    'comment' = '#',
    'columnNameOfCorruptRecord' = '_corrupt_record'
)
PARTITIONED BY (region)
COMMENT "Valid orders ingested from CSV"
TBLPROPERTIES (
    'schema_mode' = 'DYNAMIC',
    'refresh_mode' = 'FULL'
)
AS SELECT
    order_id,
    region,
    CAST(amount AS DECIMAL(18,2)) AS order_amount,
    CASE WHEN amount >= 1000 THEN 'high' ELSE 'standard' END AS order_band,
    _corrupt_record,
    __filepath__,
    current_timestamp() AS ingested_at;""",
    f"""CREATE MATERIALIZED LAKE VIEW gold.sales_by_region
USING OneLake_Files
OPTIONS (
    'format' = 'parquet',
    'path' = '{FILES}/sales/'
)
TBLPROPERTIES ('schema_mode' = 'DYNAMIC', 'refresh_mode' = 'FULL')
AS SELECT
    region, COUNT(*) AS order_count, SUM(amount) AS total_amount, AVG(amount) AS average_amount
GROUP BY region
HAVING SUM(amount) > 0;""",
    f"""CREATE MATERIALIZED LAKE VIEW bronze.monthly_snapshot
USING OneLake_Files
OPTIONS (
    'format' = 'parquet',
    'path' = '{FILES}/snapshots/2026-08.parquet'
)
TBLPROPERTIES (
    'schema_mode' = 'FIXED',
    'refresh_mode' = 'FULL'
);""",
    "CREATE MATERIALIZED LAKE VIEW bronze.mirror USING OneLake_Files OPTIONS "
    f"(format 'csv', path '{FILES}/m/', sep '|', quote '\"', escape '\\\\', "
    "nullValue 'NA', ignoreLeadingWhiteSpace true, ignoreTrailingWhiteSpace false, "
    "inferSchema 'false') TBLPROPERTIES ('schema_mode'='FIXED', 'refresh_mode'='MIRROR')",
    """CREATE OR REPLACE MATERIALIZED LAKE VIEW gold.customer_360
(
    REFRESH_HINT pk UNIQUE (customer_id)
)
PARTITIONED BY (region)
AS
SELECT c.customer_id, c.name, c.email, c.region, o.last_order_date, o.total_orders
FROM silver.customers c
INNER JOIN silver.order_summary o
    ON c.customer_id = o.customer_id;""",
    """CREATE OR REPLACE MATERIALIZED LAKE VIEW gold.order_items
(
    REFRESH_HINT composite_key UNIQUE (order_id, item_id)
)
PARTITIONED BY (order_date)
AS
SELECT order_id, item_id, order_date, quantity, unit_price, quantity * unit_price AS line_total
FROM silver.order_line_items;""",
    """CREATE MATERIALIZED LAKE VIEW gold.checked_items
(
    CONSTRAINT positive_quantity CHECK (quantity > 0) ON MISMATCH DROP,
    CONSTRAINT known_item CHECK (item_id IS NOT NULL) ON MISMATCH FAIL
)
(
    REFRESH_HINT line_key UNIQUE (order_id, item_id)
)
PARTITIONED BY (order_date)
TBLPROPERTIES ('quality.owner' = 'sales')
AS SELECT order_id, item_id, order_date, quantity FROM silver.order_line_items""",
    """CREATE OR REPLACE MATERIALIZED LAKE VIEW silver.cleaned_order_data
TBLPROPERTIES (delta.enableChangeDataFeed=true)
AS
SELECT o.order_id, o.order_date, o.product_id, p.product_name, o.quantity, p.price,
    o.quantity * p.price AS revenue
FROM bronze.orders o
INNER JOIN bronze.products p
ON o.product_id = p.product_id""",
    """CREATE OR REPLACE MATERIALIZED LAKE VIEW IF NOT EXISTS silver.customers_enriched
(CONSTRAINT cust_blank CHECK (customerName is not null) on MISMATCH DROP)
AS
SELECT c.customerID, c.customerName, c.contact,
    CASE WHEN COUNT(o.orderID) OVER (PARTITION BY c.customerID) > 0 THEN TRUE
    ELSE FALSE END AS has_orders
FROM bronze.customers c LEFT JOIN bronze.orders o
ON c.customerID = o.customerID;""",
    """CREATE MATERIALIZED LAKE VIEW sample_lakehouse.silver.names (
CONSTRAINT substring_check
CHECK (SUBSTRING(name, 1, 2) = 'Al') ON MISMATCH drop
) AS
SELECT id, name
FROM (VALUES (1, 'Alice'), (2, 'Bob'), (3, 'Ann')) AS t(id, name)""",
    "CREATE MATERIALIZED LAKE VIEW `My Workspace`.lakehouse.dbo.`v``1` "
    "(CONSTRAINT c CHECK (a > 0)) AS SELECT 1 AS a",
    "CREATE MATERIALIZED LAKE VIEW v TBLPROPERTIES (\"key1\"=\"val1\", \"key2\"=\"val2\") "
    "AS SELECT 1 AS a",
    "CREATE MATERIALIZED LAKE VIEW v partitioned /* split */ by (a) AS SELECT 1 AS a",
    "CREATE MATERIALIZED LAKE VIEW v AS SELECT a FROM t UNION ALL SELECT a FROM u",
    "CREATE MATERIALIZED LAKE VIEW v AS WITH x AS (SELECT 1 AS a) SELECT a FROM x",
    "CREATE MATERIALIZED LAKE VIEW v AS SELECT ';DROP TABLE t' AS a",
    "/* layer */ create or replace materialized lake view v -- gold\n as select 1;",
    "REFRESH MATERIALIZED LAKE VIEW silver.valid_orders FULL;",
    "REFRESH MATERIALIZED LAKE VIEW `ws`.`lake`.`silver`.`orders`",
    "ALTER MATERIALIZED LAKE VIEW products_with_sales RENAME TO products_with_sales_v2",
    "ALTER MATERIALIZED LAKE VIEW lake.silver.a RENAME TO lake.silver.b;",
    "DROP MATERIALIZED LAKE VIEW products_with_sales",
    "DROP MATERIALIZED LAKE VIEW IF EXISTS silver.products_with_sales;",
]

# Shapes from end-to-end MLV scenarios: medallion and diamond pipelines, query forms
# that Fabric refreshes incrementally or fully, cross-schema and cross-lakehouse names,
# schema-less one-part names and schema-compatible replacement.
SCENARIOS = [
    """CREATE MATERIALIZED LAKE VIEW silver.customer_orders
(CONSTRAINT known_customer CHECK (customer_id <= 1000) ON MISMATCH DROP)
PARTITIONED BY (customer_id)
AS SELECT c.id AS customer_id, c.name AS customer_name, o.id AS order_id, o.amount
FROM bronze.customers c JOIN bronze.orders o ON c.id = o.customer_id""",
    """CREATE MATERIALIZED LAKE VIEW gold.customer_value AS
WITH totals AS (
    SELECT customer_id, COUNT(*) AS orders, SUM(amount) AS total
    FROM silver.customer_orders GROUP BY customer_id HAVING SUM(amount) > 0
)
SELECT t.customer_id, t.orders, t.total, r.region
FROM totals t
JOIN silver.customer_regions r ON r.customer_id = t.customer_id
LEFT SEMI JOIN silver.active_customers a ON a.customer_id = t.customer_id
WHERE t.customer_id IN (SELECT customer_id FROM silver.customer_orders)""",
    """CREATE MATERIALIZED LAKE VIEW gold.refresh_fallbacks AS
SELECT o.customer_id, AVG(o.amount) AS average_amount, COLLECT_LIST(o.id) AS order_ids,
    ROW_NUMBER() OVER (ORDER BY o.customer_id) AS position, rand() AS sample
FROM bronze.orders o
RIGHT JOIN bronze.customers c ON c.id = o.customer_id
FULL OUTER JOIN bronze.regions r ON r.customer_id = c.id
GROUP BY o.customer_id""",
    """CREATE MATERIALIZED LAKE VIEW `Sales Workspace`.`sales-lake`.silver.orders_by_region AS
SELECT r.region, SUM(o.amount) AS total
FROM `Sales Workspace`.`raw-lake`.bronze.orders o
JOIN reference_lake.dbo.regions r ON r.customer_id = o.customer_id
GROUP BY r.region""",
    "CREATE MATERIALIZED LAKE VIEW customer_mlv AS "
    "SELECT id, name, age FROM customer WHERE age >= 30",
    "CREATE MATERIALIZED LAKE VIEW dbo.customer_ages AS SELECT age, COUNT(*) AS customers "
    "FROM `Sales Workspace`.`schema-less-lake`.dbo.customer_mlv GROUP BY age",
    "CREATE OR REPLACE MATERIALIZED LAKE VIEW dbo.scaled AS SELECT id * 10 AS id FROM dbo.src",
    "REFRESH MATERIALIZED LAKE VIEW customer_mlv",
    "REFRESH MATERIALIZED LAKE VIEW `Sales Workspace`.`sales-lake`.silver.orders_by_region",
]

OPTIONS = f"OPTIONS ('format'='csv', 'path'='{FILES}/o/')"
UNSUPPORTED = [
    "CREATE MATERIALIZED LAKE VIEW",
    "CREATE MATERIALIZED LAKE VIEW v",
    "CREATE MATERIALIZED LAKE VIEW v AS",
    "CREATE MATERIALIZED VIEW v AS SELECT 1",
    "CREATE MATERIALIZED LAKE v AS SELECT 1",
    "CREATE OR REPLACE MATERIALIZED LAKE VIEW IF EXISTS v AS SELECT 1",
    "CREATE MATERIALIZED LAKE VIEW v AS SELECT 1; DROP TABLE t",
    "CREATE MATERIALIZED LAKE VIEW v AS DROP TABLE t",
    "CREATE MATERIALIZED LAKE VIEW v AS INSERT INTO t SELECT 1",
    "CREATE MATERIALIZED LAKE VIEW v AS SELECT * INTO t FROM s",
    "CREATE MATERIALIZED LAKE VIEW v AS SHOW TABLES",
    "CREATE MATERIALIZED LAKE VIEW v AS SELECT '${secret}'",
    "CREATE MATERIALIZED LAKE VIEW v AS SELECT '\x00'",
    "CREATE MATERIALIZED LAKE VIEW global_temp.v AS SELECT 1",
    "CREATE MATERIALIZED LAKE VIEW v (a, b) AS SELECT 1, 2",
    "CREATE MATERIALIZED LAKE VIEW v () AS SELECT 1",
    "CREATE MATERIALIZED LAKE VIEW v (CONSTRAINT c CHECK () ) AS SELECT 1",
    "CREATE MATERIALIZED LAKE VIEW v (CONSTRAINT c CHECK a > 0) AS SELECT 1",
    "CREATE MATERIALIZED LAKE VIEW v (CONSTRAINT c (a > 0)) AS SELECT 1",
    "CREATE MATERIALIZED LAKE VIEW v (CONSTRAINT CHECK (a > 0)) AS SELECT 1",
    "CREATE MATERIALIZED LAKE VIEW v (CONSTRAINT c CHECK (a > 0) ON MISMATCH IGNORE) AS SELECT 1",
    "CREATE MATERIALIZED LAKE VIEW v (CONSTRAINT c CHECK (a > 0) ON DROP) AS SELECT 1",
    "CREATE MATERIALIZED LAKE VIEW v (CONSTRAINT c CHECK (a > 0),) AS SELECT 1",
    "CREATE MATERIALIZED LAKE VIEW v "
    "(CONSTRAINT c CHECK (a > 0), CONSTRAINT C CHECK (b > 0)) AS SELECT 1",
    "CREATE MATERIALIZED LAKE VIEW v (CONSTRAINT c CHECK ((SELECT 1); DROP TABLE t)) "
    "AS SELECT 1",
    "CREATE MATERIALIZED LAKE VIEW v (CONSTRAINT c CHECK (a > 0); DROP TABLE t) AS SELECT 1",
    "CREATE MATERIALIZED LAKE VIEW v (CONSTRAINT c CHECK (a > (0)) AS SELECT 1",
    "CREATE MATERIALIZED LAKE VIEW v (REFRESH_HINT pk UNIQUE ()) AS SELECT 1",
    "CREATE MATERIALIZED LAKE VIEW v (REFRESH_HINT pk (a)) AS SELECT 1",
    "CREATE MATERIALIZED LAKE VIEW v (REFRESH_HINT UNIQUE (a)) AS SELECT 1",
    "CREATE MATERIALIZED LAKE VIEW v (REFRESH_HINT pk UNIQUE (a, A)) AS SELECT 1",
    "CREATE MATERIALIZED LAKE VIEW v (REFRESH_HINT pk UNIQUE (a.b)) AS SELECT 1",
    "CREATE MATERIALIZED LAKE VIEW v "
    "(REFRESH_HINT a UNIQUE (x)) (REFRESH_HINT b UNIQUE (y)) AS SELECT 1",
    "CREATE MATERIALIZED LAKE VIEW v PARTITIONED BY (a) PARTITIONED BY (b) AS SELECT 1",
    "CREATE MATERIALIZED LAKE VIEW v PARTITIONED BY (a) partitioned /* x */ by (b) "
    "AS SELECT 1",
    "CREATE MATERIALIZED LAKE VIEW v PARTITIONED BY (a, A) AS SELECT 1",
    "CREATE MATERIALIZED LAKE VIEW v PARTITIONED BY a AS SELECT 1",
    "CREATE MATERIALIZED LAKE VIEW v PARTITIONED (a) AS SELECT 1",
    "CREATE MATERIALIZED LAKE VIEW v PARTITION BY (a) AS SELECT 1",
    "CREATE MATERIALIZED LAKE VIEW v PARTITIONED_BY (a) AS SELECT 1",
    "CREATE MATERIALIZED LAKE VIEW v COMMENT 'x' COMMENT 'y' AS SELECT 1",
    "CREATE MATERIALIZED LAKE VIEW v COMMENT x AS SELECT 1",
    "CREATE MATERIALIZED LAKE VIEW v TBLPROPERTIES ('a'='b') TBLPROPERTIES ('c'='d') "
    "AS SELECT 1",
    "CREATE MATERIALIZED LAKE VIEW v TBLPROPERTIES ('location'='/x') AS SELECT 1",
    "CREATE MATERIALIZED LAKE VIEW v TBLPROPERTIES ('provider'='jdbc') AS SELECT 1",
    "CREATE MATERIALIZED LAKE VIEW v TBLPROPERTIES ('a'=concat('b','c')) AS SELECT 1",
    "CREATE MATERIALIZED LAKE VIEW v TBLPROPERTIES () AS SELECT 1",
    "CREATE MATERIALIZED LAKE VIEW v LOCATION '/somewhere' AS SELECT 1",
    "CREATE MATERIALIZED LAKE VIEW v USING delta AS SELECT 1",
    "CREATE MATERIALIZED LAKE VIEW v USING OneLake_Files",
    "CREATE MATERIALIZED LAKE VIEW v USING OneLake_Files AS SELECT a",
    f"CREATE MATERIALIZED LAKE VIEW v {OPTIONS} AS SELECT 1",
    f"CREATE MATERIALIZED LAKE VIEW v USING OneLake_Files USING OneLake_Files {OPTIONS}",
    f"CREATE MATERIALIZED LAKE VIEW v USING OneLake_Files {OPTIONS} {OPTIONS}",
    "CREATE MATERIALIZED LAKE VIEW v USING OneLake_Files "
    f"OPTIONS ('format'='json', 'path'='{FILES}/o/')",
    "CREATE MATERIALIZED LAKE VIEW v USING OneLake_Files OPTIONS ('format'='csv')",
    "CREATE MATERIALIZED LAKE VIEW v USING OneLake_Files OPTIONS ('path'='/x')",
    "CREATE MATERIALIZED LAKE VIEW v USING OneLake_Files "
    f"OPTIONS ('format'='csv', 'path'='{FILES}/o/', 'mode'='PERMISSIVE')",
    "CREATE MATERIALIZED LAKE VIEW v USING OneLake_Files "
    f"OPTIONS ('format'='csv', 'FORMAT'='parquet', 'path'='{FILES}/o/')",
    "CREATE MATERIALIZED LAKE VIEW v USING OneLake_Files OPTIONS (format=csv, path='/x')",
    "CREATE MATERIALIZED LAKE VIEW v USING OneLake_Files OPTIONS ()",
    "CREATE MATERIALIZED LAKE VIEW v USING OneLake_Files "
    f"OPTIONS ('format'='csv', 'path'='{FILES}/o/',)",
    f"CREATE MATERIALIZED LAKE VIEW v USING OneLake_Files {OPTIONS} AS DELETE FROM t",
    "REFRESH MATERIALIZED LAKE VIEW",
    "REFRESH MATERIALIZED LAKE VIEW v INCREMENTAL",
    "REFRESH MATERIALIZED LAKE VIEW v FULL FULL",
    "REFRESH MATERIALIZED LAKE VIEW v FULL; DROP TABLE t",
    "REFRESH MATERIALIZED VIEW v",
    "ALTER MATERIALIZED LAKE VIEW v AS SELECT 1",
    "ALTER MATERIALIZED LAKE VIEW v SET TBLPROPERTIES ('a'='b')",
    "ALTER MATERIALIZED LAKE VIEW v RENAME TO",
    "ALTER MATERIALIZED LAKE VIEW v RENAME v2",
    "DROP MATERIALIZED LAKE VIEW",
    "DROP MATERIALIZED LAKE VIEW v CASCADE",
    "DROP MATERIALIZED LAKE VIEW IF NOT EXISTS v",
    "DROP MATERIALIZED LAKE VIEW v;;",
    "DROP MATERIALIZED VIEW v",
    "DROP MATERIALIZED LAKE VIEW global_temp.v",
]


class MaterializedViewSpark(NamespaceSpark):
    def sql(self, query: str) -> Any:
        if "MATERIALIZED" in query.upper():
            self.calls.append(("sql", query))
            return Frame(StructType([]), [])
        return super().sql(query)


@pytest.mark.parametrize("query", SUPPORTED + SCENARIOS)
def test_documented_sql_preserved_and_replayed(query: str) -> None:
    preview = compile_materialized_view_sql(query)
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
    assert compile_lifecycle_sql(query) is None


@pytest.mark.parametrize("query", UNSUPPORTED)
def test_malformed_or_undocumented_sql_rejected(query: str) -> None:
    with pytest.raises(UnsupportedOperationError):
        compile_materialized_view_sql(query)


@pytest.mark.parametrize("query", [
    "CREATE MATERIALIZED LAKE VIEW v AS SELECT * FROM STREAM(src)",
    "CREATE OR REPLACE MATERIALIZED LAKE VIEW v AS SELECT * FROM STREAM lake.src",
    "CREATE MATERIALIZED LAKE VIEW v AS SELECT * FROM a JOIN STREAM(s) ON a.k = s.k",
    "CREATE MATERIALIZED LAKE VIEW v AS WITH c AS (SELECT * FROM STREAM(s)) SELECT * FROM c",
    "CREATE MATERIALIZED LAKE VIEW v AS SELECT x AS delete FROM STREAM(s)",
])
def test_stream_relations_are_rejected_in_view_queries(query: str) -> None:
    with pytest.raises(UnsupportedOperationError, match="SQL STREAM relations"):
        compile_materialized_view_sql(query)


@pytest.mark.parametrize("query", [
    "",
    "SELECT 1",
    "SHOW MATERIALIZED LAKE VIEWS IN silver",
    "CREATE VIEW v AS SELECT 1",
    "CREATE TABLE materialized AS SELECT 1",
    "CREATE OR REPLACE TABLE t AS SELECT 1",
    "DROP TABLE materialized",
    "ALTER TABLE t RENAME TO u",
    "REFRESH TABLE t",
    "CREATE OR MATERIALIZED LAKE VIEW v AS SELECT 1",
])
def test_unrelated_sql_is_not_claimed(query: str) -> None:
    assert compile_materialized_view_sql(query) is None


def test_bounds() -> None:
    for query in [
        "CREATE MATERIALIZED LAKE VIEW v AS SELECT '" + "x" * 256_000 + "'",
        "CREATE MATERIALIZED LAKE VIEW v COMMENT '" + "x" * 4097 + "' AS SELECT 1",
        "CREATE MATERIALIZED LAKE VIEW v PARTITIONED BY ("
        + ",".join(f"a{i}" for i in range(101)) + ") AS SELECT 1",
        "CREATE MATERIALIZED LAKE VIEW v ("
        + ",".join(f"CONSTRAINT c{i} CHECK (a > {i})" for i in range(101)) + ") AS SELECT 1",
        "CREATE MATERIALIZED LAKE VIEW v (CONSTRAINT c CHECK ("
        + "(" * 3000 + "a > 0" + ")" * 3000 + ")) AS SELECT 1",
    ]:
        with pytest.raises(UnsupportedOperationError):
            compile_materialized_view_sql(query)


@pytest.mark.parametrize("comments", [26, 5000])
def test_comment_prefix_matching_is_linear(comments: int) -> None:
    # Overlapping block-comment matches once made these prefixes backtrack exponentially.
    query = "/**/ " * comments + "X"
    started = time.perf_counter()
    assert compile_materialized_view_sql(query) is None
    assert compile_lifecycle_sql(query) is None
    assert time.perf_counter() - started < 2


@pytest.mark.parametrize("query", [
    "/* a */ CREATE MATERIALIZED LAKE VIEW v AS SELECT 1",
    "/* a */ /* b */ -- c\nCREATE MATERIALIZED LAKE VIEW v AS SELECT 1",
    "/** a **/ REFRESH MATERIALIZED LAKE VIEW v",
])
def test_leading_comments_are_still_recognized(query: str) -> None:
    assert compile_materialized_view_sql(query) is not None


@pytest.mark.parametrize("query", [
    SUPPORTED[0],
    SUPPORTED[2],
    SUPPORTED[9],
    "REFRESH MATERIALIZED LAKE VIEW lake.silver.orders FULL",
    "ALTER MATERIALIZED LAKE VIEW lake.silver.a RENAME TO lake.silver.b",
    "DROP MATERIALIZED LAKE VIEW IF EXISTS lake.silver.b",
])
def test_sql_executes_once_not_on_result_actions(setup: Any, query: str) -> None:
    remote = MaterializedViewSpark()
    with connection(setup, remote, 5) as spark:
        result = spark.sql(query)
        assert remote.calls.count(("sql", query)) == 1
        assert result.collect() == []
        assert result.collect() == []
    assert remote.calls.count(("sql", query)) == 1


GRAMMAR_REJECTED = [
    "CREATE MATERIALIZED LAKE VIEW v",
    "REFRESH MATERIALIZED LAKE VIEW v INCREMENTAL",
    "DROP MATERIALIZED LAKE VIEW v CASCADE",
    "CREATE MATERIALIZED LAKE VIEW v SCHEDULE EVERY 5 MINUTES AS SELECT 1 AS a",
    "CREATE MATERIALIZED LAKE VIEW v USING OneLake_Files "
    f"OPTIONS ('format'='csv', 'path'='{FILES}/o/', 'mode'='PERMISSIVE')",
    # Not in the public OneLake_Files reference; Fabric decides when pass-through is on.
    "CREATE MATERIALIZED LAKE VIEW v USING OneLake_Files "
    f"OPTIONS ('format'='json', 'path'='{FILES}/events/')",
    "CREATE MATERIALIZED LAKE VIEW v USING OneLake_Files "
    f"OPTIONS ('format'='csv', 'path'='{FILES}/o/', 'samplingRatio'='0.5')",
]


METRICS = StructType.fromJson({"type": "struct", "fields": [
    {"name": "metric_name", "type": "string", "nullable": True, "metadata": {}},
    {"name": "metric_value", "type": "string", "nullable": True, "metadata": {}},
]})


class RefreshMetricsSpark(MaterializedViewSpark):
    def sql(self, query: str) -> Any:
        if query.upper().startswith(("REFRESH", "CREATE")) and "MATERIALIZED" in query.upper():
            self.calls.append(("sql", query))
            return Frame(METRICS, [
                {"metric_name": "RefreshPolicy", "metric_value": "IncrementalRefresh"},
                {"metric_name": "TotalRowsProcessed", "metric_value": "1"},
                {"metric_name": "TotalRowsDropped", "metric_value": "0"},
            ])
        return super().sql(query)


@pytest.mark.parametrize("query", [
    "REFRESH MATERIALIZED LAKE VIEW silver.orders",
    SCENARIOS[0],
])
def test_fabric_refresh_metrics_reach_the_client_once(setup: Any, query: str) -> None:
    remote = RefreshMetricsSpark()
    with connection(setup, remote, 5) as spark:
        result = spark.sql(query)
        rows = result.collect()
        assert [sorted(row.asDict()) for row in rows] == [["metric_name", "metric_value"]] * 3
        metrics = {row.metric_name: row.metric_value for row in rows}
        assert metrics["RefreshPolicy"] == "IncrementalRefresh"
        assert result.collect() == rows
    assert remote.calls.count(("sql", query)) == 1


@pytest.mark.parametrize("query", GRAMMAR_REJECTED)
def test_strict_default_rejects_before_livy_with_specific_error(setup: Any, query: str) -> None:
    assert setup.config.sql_passthrough is False
    bridge = LocalBridge(setup.client, setup.config)
    spark = SparkSession(bridge.connection)
    try:
        with pytest.raises(PySparkException, match="materialized lake view|OneLake_Files"):
            spark.sql(query)
        assert setup.transport.calls == []
    finally:
        spark.stop()
        bridge.close()


@pytest.mark.parametrize("query", GRAMMAR_REJECTED)
def test_grammar_rejections_pass_through_once_when_enabled(setup: Any, query: str) -> None:
    # With the opt-in, undocumented or newer MLV syntax is left for Fabric to judge.
    remote = MaterializedViewSpark()
    with connection(setup, remote, 5, sql_passthrough=True) as spark:
        result = spark.sql(query)
        assert remote.calls.count(("sql", query)) == 1
        assert result.collect() == []
        assert result.collect() == []
    assert remote.calls.count(("sql", query)) == 1
