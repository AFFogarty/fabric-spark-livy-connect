"""Validate a generated-data MLV lifecycle; requires explicit writes and Fabric capacity."""

import argparse
import os
from functools import partial
from pathlib import Path
from uuid import uuid4

from dotenv import load_dotenv

from fabric.spark.livy.connect import FabricSparkSession


def verify_rows(
    spark: FabricSparkSession, view: str, expected: list[tuple[str, int, int]],
) -> None:
    actual = [
        tuple(row) for row in spark.sql(
            f"SELECT product, row_count, quantity FROM {view} ORDER BY product"
        ).collect()
    ]
    if actual != expected:
        raise AssertionError(f"Materialized lake view mismatch: {actual!r} != {expected!r}")


def listed(spark: FabricSparkSession, view: str) -> bool:
    leaf = view.rsplit(".", 1)[-1].casefold()
    return any(
        str(value).casefold() == leaf
        for row in spark.sql("SHOW MATERIALIZED LAKE VIEWS IN dbo").collect()
        for value in row
    )


def run_validation(spark: FabricSparkSession, source: str, view: str) -> None:
    spark.sql(
        f"CREATE TABLE {source} (order_id INT, product STRING, quantity INT) USING delta "
        "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    )
    spark.sql(f"INSERT INTO {source} VALUES (1, 'coffee', 2), (2, 'tea', 1), (3, 'coffee', 3)")
    spark.sql(
        f"CREATE MATERIALIZED LAKE VIEW {view} AS "
        f"SELECT product, COUNT(*) AS row_count, SUM(quantity) AS quantity FROM {source} "
        "GROUP BY product"
    )
    verify_rows(spark, view, [("coffee", 2, 5), ("tea", 1, 1)])
    if not listed(spark, view):
        raise AssertionError("The generated materialized lake view was not listed.")
    spark.sql(f"SHOW CREATE MATERIALIZED LAKE VIEW {view}").show(truncate=False)
    print("Initial aggregation and materialized lake view metadata verified.")

    spark.sql(f"INSERT INTO {source} VALUES (4, 'coffee', 4), (5, 'tea', 2)")
    spark.sql(f"REFRESH MATERIALIZED LAKE VIEW {view}")
    verify_rows(spark, view, [("coffee", 3, 9), ("tea", 2, 3)])
    print("Refresh after generated inserts verified.")

    spark.sql(f"UPDATE {source} SET quantity = 4 WHERE order_id = 2")
    spark.sql(f"REFRESH MATERIALIZED LAKE VIEW {view} FULL")
    verify_rows(spark, view, [("coffee", 3, 9), ("tea", 2, 6)])
    print("Full refresh after a generated source update verified.")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--allow-writes", action="store_true",
        help="Authorize billable Spark work and disposable dbo table/view creation.",
    )
    parser.add_argument("--livy-client", choices=("sdk", "custom"), default="sdk")
    args = parser.parse_args()
    if not args.allow_writes:
        parser.error("Pass --allow-writes to authorize this generated-data validation.")
    load_dotenv(Path(__file__).resolve().parents[1] / ".env")
    open_session = partial(
        FabricSparkSession,
        workspace_id=os.environ["FABRIC_WORKSPACE_ID"],
        lakehouse_id=os.environ["FABRIC_LAKEHOUSE_ID"],
        environment_id=os.getenv("FABRIC_ENVIRONMENT_ID") or None,
        authentication="azure-cli", livy_client=args.livy_client,
        livy_session_reuse=False,
    )
    suffix = uuid4().hex
    source = f"dbo.fabric_connect_mlv_example_source_{suffix}"
    view = f"dbo.fabric_connect_mlv_example_{suffix}"
    print(f"Generated validation objects: source={source}, view={view}")
    cleanup_required = False
    try:
        with open_session() as spark:
            for name in (source, view):
                if spark.catalog.tableExists(name):
                    raise RuntimeError(f"Refusing to modify an existing object: {name}")
            cleanup_required = True
            run_validation(spark, source, view)
    finally:
        if cleanup_required:
            # A failed mutation can poison its client; cleanup uses a fresh owned session.
            with open_session() as cleanup:
                cleanup.sql(f"DROP MATERIALIZED LAKE VIEW IF EXISTS {view}")
                cleanup.sql(f"DROP TABLE IF EXISTS {source}")
                if listed(cleanup, view) or cleanup.catalog.tableExists(source):
                    raise RuntimeError(
                        f"Generated object cleanup was not confirmed: {source}, {view}"
                    )
    print("Materialized lake view validation passed; generated objects and sessions cleaned up.")


if __name__ == "__main__":
    main()
