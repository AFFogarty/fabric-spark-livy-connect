"""Generated analytics and session views; persistent Delta lifecycle is explicit opt-in."""

import os
from hashlib import sha256
from pathlib import Path
from uuid import uuid4

import sqlglot
from dotenv import load_dotenv
from pyspark.sql import functions as F
from pyspark.sql.connect.session import SparkSession
from sqlglot import exp

from fabric.spark.livy.connect import FabricSparkSession


def run_expressions(spark: SparkSession) -> None:
    rows = spark.range(1).select(
        F.sequence(F.lit(1), F.lit(3)).alias("numbers"),
        F.element_at(F.create_map(F.lit("coffee"), F.lit(3)), F.lit("coffee")).alias("amount"),
        F.sha2(F.lit("coffee"), 256).alias("digest"),
        F.rand(7).alias("sample"),
    ).collect()
    if (
        len(rows) != 1 or rows[0].numbers != [1, 2, 3] or rows[0].amount != 3
        or rows[0].digest != sha256(b"coffee").hexdigest()
        or not 0 <= rows[0].sample < 1
    ):
        raise AssertionError(f"Expression validation failed: {rows!r}")
    print("Sequence, map lookup, SHA-256, and seeded random range verified.")


def run_analytics(spark: SparkSession) -> None:
    key = "spark.sql.shuffle.partitions"
    previous = spark.conf.get(key, None)
    spark.conf.set(key, 4)
    products = spark.range(1).select(
        F.posexplode(F.array(F.lit("coffee"), F.lit("tea"))).alias("position", "product"),
    )
    prices = spark.createDataFrame(
        [("coffee", 3.5), ("tea", 2.0)], "product STRING, price DOUBLE",
    )
    result = (
        products.join(F.broadcast(prices), "product")
        .select("position", "product", "price").orderBy("position")
    )
    actual = [tuple(row) for row in result.collect()]
    expected = [(0, "coffee", 3.5), (1, "tea", 2.0)]
    if actual != expected:
        raise AssertionError(f"Analytics mismatch: {actual!r} != {expected!r}")
    print(f"Broadcast and generator aliases verified: {actual}")
    if previous is None:
        spark.conf.unset(key)
    else:
        spark.conf.set(key, previous)


def run_session_views(spark: SparkSession) -> None:
    name = "fabric_m23_" + uuid4().hex
    spark.range(3).createTempView(name)
    if spark.table(name).count() != 3:
        raise AssertionError("Temporary view did not preserve its source rows.")
    spark.range(2).createOrReplaceTempView(name)
    actual = [row.id for row in spark.sql(f"SELECT id FROM `{name}` ORDER BY id").collect()]
    if actual != [0, 1]:
        raise AssertionError(f"Replaced temporary view returned unexpected rows: {actual!r}")
    if not spark.catalog.dropTempView(name) or spark.catalog.tableExists(name):
        raise AssertionError("Temporary view cleanup was not confirmed.")
    print("Temporary view create, query, replace, and drop verified.")


def run_persistent_lifecycle(
    spark: SparkSession, output_namespace: str, *, allow_writes: bool = False,
    column_mapping: bool = False,
) -> None:
    """Test owned objects; optional name mapping applies only to the new Delta table.

    Mapping requires compatible reader 2/writer 5 protocols and runtime support.
    Existing tables are never upgraded; failures stop without speculative cleanup.
    """
    if not allow_writes:
        raise ValueError("Persistent lifecycle requires allow_writes=True and an output namespace.")
    parsed = sqlglot.parse_one(output_namespace, read="spark", into=exp.Table)
    if (
        not parsed.parts or any(not isinstance(part, exp.Identifier) for part in parsed.parts)
        or any(value for key, value in parsed.args.items() if key not in {"this", "db", "catalog"})
        or "${" in output_namespace or "\x00" in output_namespace
    ):
        raise ValueError("Supply a named output namespace.")
    namespace = ".".join("`" + part.name.replace("`", "``") + "`" for part in parsed.parts)
    suffix = uuid4().hex
    table = f"{namespace}.`fabric_m23_{suffix}`"
    renamed = f"{namespace}.`fabric_m23_renamed_{suffix}`"
    view = f"{namespace}.`fabric_m23_view_{suffix}`"
    print(f"Owned validation objects: {table}, {renamed}, {view}")
    for name in (table, renamed, view):
        if spark.catalog.tableExists(name):
            raise RuntimeError(f"Refusing to modify an existing object: {name}")
    properties = (
        " TBLPROPERTIES ('delta.columnMapping.mode'='name', "
        "'delta.minReaderVersion'='2', 'delta.minWriterVersion'='5')"
        if column_mapping else ""
    )
    spark.sql(f"CREATE TABLE {table} (id BIGINT, note STRING) USING DELTA{properties}")
    spark.sql(f"INSERT INTO {table} SELECT 1 AS id, 'coffee' AS note")
    spark.sql(f"CREATE VIEW {view} AS SELECT id, note FROM {table}")
    actual = [tuple(row) for row in spark.table(view).collect()]
    if actual != [(1, "coffee")]:
        raise AssertionError(f"Persistent view returned unexpected rows: {actual!r}")
    spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('example.milestone'='milestone23')")
    spark.sql(f"ALTER TABLE {table} UNSET TBLPROPERTIES ('example.milestone')")
    spark.sql(f"ALTER TABLE {table} ADD COLUMNS (quantity INT)")
    if "quantity" not in spark.table(table).columns:
        raise AssertionError("Added column was not visible.")
    if column_mapping:
        spark.sql(f"ALTER TABLE {table} RENAME COLUMN quantity TO amount")
        columns = spark.table(table).columns
        if "quantity" in columns or "amount" not in columns:
            raise AssertionError("Column rename was not visible.")
        spark.sql(f"ALTER TABLE {table} DROP COLUMN amount")
        if spark.table(table).columns != ["id", "note"]:
            raise AssertionError("Column drop did not preserve the original schema.")
    spark.sql(f"DROP VIEW {view}")
    spark.sql(f"ALTER TABLE {table} RENAME TO {renamed}")
    if spark.table(renamed).count() != 1:
        raise AssertionError("Rename did not preserve the table rows.")
    spark.sql(f"TRUNCATE TABLE {renamed}")
    if spark.table(renamed).count() != 0:
        raise AssertionError("Truncate did not produce an empty table.")
    spark.sql(f"DROP TABLE {renamed}")
    if spark.catalog.tableExists(renamed) or spark.catalog.tableExists(view):
        raise AssertionError("Persistent object cleanup was not confirmed.")
    print("Persistent view and Delta table lifecycle verified.")


def main() -> None:
    load_dotenv(Path(__file__).resolve().parents[1] / ".env")
    with FabricSparkSession(
        workspace_id=os.environ["FABRIC_WORKSPACE_ID"],
        lakehouse_id=os.environ["FABRIC_LAKEHOUSE_ID"],
        environment_id=os.getenv("FABRIC_ENVIRONMENT_ID") or None,
        authentication="azure-cli",
        livy_session_reuse=False,
    ) as spark:
        run_expressions(spark)
        run_analytics(spark)
        run_session_views(spark)
        # Optional in a dedicated, existing namespace:
        # run_persistent_lifecycle(spark, "lakehouse.validation", allow_writes=True)
        # To also test column rename/drop, opt into column_mapping=True on this new table.


if __name__ == "__main__":
    main()
