"""Create (if absent), refresh, and inspect a grouped Fabric materialized lake view."""

import argparse
import os
from pathlib import Path

from dotenv import load_dotenv

from fabric.spark.livy.connect import FabricSparkSession


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", required=True, help="Existing source table, e.g. dbo.orders.")
    parser.add_argument(
        "--view", required=True, help="Materialized lake view to create, e.g. dbo.order_counts.",
    )
    parser.add_argument("--key", required=True, help="Source column to group by.")
    parser.add_argument(
        "--full", action="store_true", help="Run a full refresh instead of an optimal one.",
    )
    args = parser.parse_args()
    load_dotenv(Path(__file__).resolve().parents[1] / ".env")
    with FabricSparkSession(
        workspace_id=os.environ["FABRIC_WORKSPACE_ID"],
        lakehouse_id=os.environ["FABRIC_LAKEHOUSE_ID"],
        environment_id=os.getenv("FABRIC_ENVIRONMENT_ID") or None,
        authentication="azure-cli",
    ) as spark:
        # The connector validates these statements locally; Fabric owns refresh semantics.
        spark.sql(
            f"CREATE MATERIALIZED LAKE VIEW IF NOT EXISTS {args.view} AS "
            f"SELECT {args.key}, COUNT(*) AS row_count FROM {args.source} GROUP BY {args.key}"
        )
        spark.sql(f"REFRESH MATERIALIZED LAKE VIEW {args.view}" + (" FULL" if args.full else ""))
        spark.sql(f"SHOW CREATE MATERIALIZED LAKE VIEW {args.view}").show(truncate=False)
        spark.table(args.view).orderBy(args.key).show(20)


if __name__ == "__main__":
    main()
