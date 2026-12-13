"""Inspect metadata with catalog APIs and Spark SQL; no business rows or writes."""

import os
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv
from pyspark.sql.connect.session import SparkSession

from fabric.spark.livy.connect import FabricSparkSession


def _display(title: str, rows: list[dict[str, object]]) -> None:
    print(f"\n{title}")
    print(pd.DataFrame(rows).to_string(index=False, na_rep="-") if rows else "(No results)")


def _quote(parts: list[str]) -> str:
    if not parts or any(
        not isinstance(part, str) or not part or "${" in part or "\x00" in part
        for part in parts
    ):
        raise RuntimeError("Catalog returned an invalid logical identifier.")
    return ".".join("`" + part.replace("`", "``") + "`" for part in parts)


def inspect_metadata(spark: SparkSession, pattern: str | None = None) -> None:
    catalog = spark.catalog
    _display("Catalogs", [item._asdict() for item in catalog.listCatalogs()])
    databases = catalog.listDatabases(pattern=pattern)
    _display("Schemas", [item._asdict() for item in databases])
    _display("Functions matching abs", [
        item._asdict() for item in catalog.listFunctions(pattern="abs")
    ])
    print(f"\nFunction abs exists: {catalog.functionExists('abs')}")
    _display("Function abs", [catalog.getFunction("abs")._asdict()])
    for query in ["SHOW CATALOGS", "SHOW FUNCTIONS LIKE 'abs'"]:
        print(f"\n{query}")
        spark.sql(query).show(n=100, truncate=False)

    for database in databases:
        print(f"\nSchema {database.name} exists: {catalog.databaseExists(database.name)}")
        _display("Schema metadata", [catalog.getDatabase(database.name)._asdict()])
        tables = catalog.listTables(database.name)
        _display("Tables and views", [item._asdict() for item in tables])
        for table in tables:
            if table.isTemporary or table.tableType not in {"MANAGED", "EXTERNAL"}:
                continue
            if not table.namespace:
                raise RuntimeError("Catalog returned a table without a logical namespace.")
            namespace = _quote(table.namespace)
            name = _quote([*table.namespace, table.name])
            print(f"\nTable {name} exists: {catalog.tableExists(name)}")
            _display("Table metadata", [catalog.getTable(name)._asdict()])
            columns = catalog.listColumns(name)
            _display("Columns", [item._asdict() for item in columns])
            queries = [
                f"SHOW VIEWS IN {namespace}",
                f"SHOW COLUMNS IN {name}",
                f"SHOW CREATE TABLE {name}",
                f"SHOW TBLPROPERTIES {name}",
                f"SHOW TABLE EXTENDED IN {namespace} LIKE '*'",
            ]
            if any(column.isPartition for column in columns):
                queries.append(f"SHOW PARTITIONS {name}")
            else:
                print("\nSkipping SHOW PARTITIONS: no partition columns reported.")
            for query in queries:
                print(f"\n{query}")
                spark.sql(query).show(n=100, truncate=False)
            print("\nMetadata inspection completed; no business rows read or changed.")
            return
    print("\nNo managed/external table found; table-specific SQL was not run.")


def main() -> None:
    load_dotenv(Path(__file__).resolve().parents[1] / ".env")
    with FabricSparkSession(
        workspace_id=os.environ["FABRIC_WORKSPACE_ID"],
        lakehouse_id=os.environ["FABRIC_LAKEHOUSE_ID"],
        environment_id=os.getenv("FABRIC_ENVIRONMENT_ID") or None,
        authentication="azure-cli",
        livy_session_reuse=False,
    ) as spark:
        inspect_metadata(spark)  # Optionally pass pattern="*sf100".


if __name__ == "__main__":
    main()
