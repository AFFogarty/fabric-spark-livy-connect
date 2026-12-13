"""List Spark-visible schemas and tables; read-only, but consumes Fabric capacity."""

import os
from pathlib import Path

import pandas as pd
import sqlglot
from dotenv import load_dotenv
from pyspark.sql.connect.session import SparkSession
from sqlglot import exp

from fabric.spark.livy.connect import FabricSparkSession


def discover(spark: SparkSession, pattern: str | None = None) -> None:
    databases = spark.catalog.listDatabases(pattern=pattern)
    print(f"Schemas visible to Spark: {len(databases)}")
    for database in databases:
        if not isinstance(database.name, str) or not database.name:
            raise RuntimeError("Catalog returned an invalid schema name.")
        schema_name = sqlglot.parse_one(database.name, read="spark", into=exp.Table).name
        print(f"\nSchema: {schema_name} (catalog={database.catalog!r})")
        print(f"  Namespace: {database.name}")
        print(f"  Location: {database.locationUri}")
        tables = spark.catalog.listTables(database.name)
        print(f"  Tables/views: {len(tables)}")
        rows = []
        for table in tables:
            if not table.name or not table.tableType or type(table.isTemporary) is not bool:
                raise RuntimeError("Catalog returned invalid table metadata.")
            rows.append({
                "Table": table.name,
                "Type": table.tableType,
                "Temporary": "Yes" if table.isTemporary else "No",
                "Catalog": table.catalog,
                "Namespace": repr(table.namespace) if table.namespace is not None else None,
            })
        if rows:
            print(pd.DataFrame(rows).to_string(index=False, na_rep="-"))
        else:
            print("  (No tables or views)")
    print("\nCatalog discovery completed. Empty schemas/listings are valid.")


def main() -> None:
    load_dotenv(Path(__file__).resolve().parents[1] / ".env")
    with FabricSparkSession(
        workspace_id=os.environ["FABRIC_WORKSPACE_ID"],
        lakehouse_id=os.environ["FABRIC_LAKEHOUSE_ID"],
        environment_id=os.getenv("FABRIC_ENVIRONMENT_ID") or None,
        authentication="azure-cli",
        livy_session_reuse=False,
    ) as spark:
        discover(spark)


if __name__ == "__main__":
    main()
