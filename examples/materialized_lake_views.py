"""Create (if absent), refresh, and inspect a grouped Fabric materialized lake view."""

import argparse
import os
import re
from collections.abc import Callable
from pathlib import Path

from dotenv import load_dotenv

from fabric.spark.livy.connect import FabricSparkSession

_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def identifier(parts: int) -> Callable[[str], str]:
    """Accept only plain dot-separated names, so arguments can never become SQL syntax."""
    def parse(value: str) -> str:
        names = value.split(".")
        if not 1 <= len(names) <= parts or not all(_NAME.fullmatch(name) for name in names):
            raise argparse.ArgumentTypeError(
                f"expected up to {parts} dot-separated letters/digits/underscore names"
            )
        return value
    return parse


def quoted(name: str) -> str:
    return ".".join(f"`{part}`" for part in name.split("."))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--source", required=True, type=identifier(4),
        help="Existing source table, e.g. dbo.orders.",
    )
    parser.add_argument(
        "--view", required=True, type=identifier(4),
        help="Materialized lake view to create, e.g. dbo.order_counts.",
    )
    parser.add_argument(
        "--key", required=True, type=identifier(1), help="Source column to group by.",
    )
    parser.add_argument(
        "--full", action="store_true", help="Run a full refresh instead of an optimal one.",
    )
    args = parser.parse_args()
    load_dotenv(Path(__file__).resolve().parents[1] / ".env")
    view, source, key = quoted(args.view), quoted(args.source), quoted(args.key)
    with FabricSparkSession(
        workspace_id=os.environ["FABRIC_WORKSPACE_ID"],
        lakehouse_id=os.environ["FABRIC_LAKEHOUSE_ID"],
        environment_id=os.getenv("FABRIC_ENVIRONMENT_ID") or None,
        authentication="azure-cli",
    ) as spark:
        # The connector validates these statements locally; Fabric owns refresh semantics.
        spark.sql(
            f"CREATE MATERIALIZED LAKE VIEW IF NOT EXISTS {view} AS "
            f"SELECT {key}, COUNT(*) AS row_count FROM {source} GROUP BY {key}"
        )
        spark.sql(f"REFRESH MATERIALIZED LAKE VIEW {view}" + (" FULL" if args.full else ""))
        spark.sql(f"SHOW CREATE MATERIALIZED LAKE VIEW {view}").show(truncate=False)
        spark.table(args.view).orderBy(args.key).show(20)


if __name__ == "__main__":
    main()
