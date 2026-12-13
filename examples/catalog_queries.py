"""Discover a table, then preview it with SQL and DataFrame APIs; consumes capacity."""

import os
from pathlib import Path

from dotenv import load_dotenv
from pyspark.sql.connect.session import SparkSession

from fabric.spark.livy.connect import FabricSparkSession


def query_discovered_table(spark: SparkSession, pattern: str | None = None) -> None:
    for database in spark.catalog.listDatabases(pattern=pattern):
        for table in spark.catalog.listTables(database.name):
            if table.isTemporary:
                continue
            if not table.namespace:
                raise RuntimeError("The discovered table has no logical namespace.")
            parts = [*table.namespace, table.name]
            if any(
                not isinstance(part, str) or not part or "\x00" in part or "${" in part
                for part in parts
            ):
                raise RuntimeError("The discovered table has an invalid identifier.")
            # Namespace components are already parsed; quote each, not the whole path.
            name = ".".join("`" + part.replace("`", "``") + "`" for part in parts)

            print(f"Discovered table: {name}")
            query = f"SELECT * FROM {name} LIMIT 5"
            print(f"\nSQL:\n{query}")
            spark.sql(query).show(n=5, truncate=40)

            print(f"\nDataFrame:\nspark.table({name!r}).limit(5)")
            spark.table(name).limit(5).show(n=5, truncate=40)
            print("\nBoth previews completed; no data or namespace was changed.")
            print("Without ORDER BY, the two previews need not return the same rows.")
            return
    print("No non-temporary tables or views found; no data queries were run.")


def main() -> None:
    load_dotenv(Path(__file__).resolve().parents[1] / ".env")
    with FabricSparkSession(
        workspace_id=os.environ["FABRIC_WORKSPACE_ID"],
        lakehouse_id=os.environ["FABRIC_LAKEHOUSE_ID"],
        environment_id=os.getenv("FABRIC_ENVIRONMENT_ID") or None,
        authentication="azure-cli",
        livy_session_reuse=False,
    ) as spark:
        query_discovered_table(spark)


if __name__ == "__main__":
    main()
