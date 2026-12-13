"""Explore Spark metadata using SQL SHOW commands; read-only, consumes Fabric capacity."""

import os
from pathlib import Path

from dotenv import load_dotenv
from pyspark.sql.connect.session import SparkSession

from fabric.spark.livy.connect import FabricSparkSession


def show_catalog(spark: SparkSession, namespace: str | None = None) -> None:
    queries = [
        "SHOW SCHEMAS",
        "SHOW DATABASES",
        "SHOW NAMESPACES",
        "SHOW SCHEMAS LIKE '*sf100'",
        "SHOW TABLES",
    ]
    if namespace is not None:
        # Supply SQL identifier syntax, quoting each component if necessary.
        queries.extend([
            f"SHOW TABLES IN {namespace}",
            f"SHOW TABLES FROM {namespace} LIKE '*'",
        ])
    for query in queries:
        print(f"\n{query}")
        spark.sql(query).show(n=100, truncate=False)

    rows = spark.sql("SHOW SCHEMAS").collect()
    print(f"\nCollected {len(rows)} schema rows (complete bounded result).")
    for row in rows:
        print(row.asDict())
    print("\nMetadata only: no business rows read and no namespace or data changed.")


def main() -> None:
    load_dotenv(Path(__file__).resolve().parents[1] / ".env")
    with FabricSparkSession(
        workspace_id=os.environ["FABRIC_WORKSPACE_ID"],
        lakehouse_id=os.environ["FABRIC_LAKEHOUSE_ID"],
        environment_id=os.getenv("FABRIC_ENVIRONMENT_ID") or None,
        authentication="azure-cli",
        livy_session_reuse=False,
    ) as spark:
        # Set namespace to a logical SQL name to also demonstrate IN/FROM.
        show_catalog(spark, namespace=None)


if __name__ == "__main__":
    main()
