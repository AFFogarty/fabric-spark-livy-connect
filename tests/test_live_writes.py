"""Opt-in Fabric writes; only UUID-named test tables are created and cleaned up."""

import os
from collections.abc import Iterator
from contextlib import ExitStack
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import pyarrow as pa
import pytest
from dotenv import dotenv_values
from pyspark.errors import PySparkException
from pyspark.sql.connect import functions as F

from fabric.spark.livy.connect import FabricSparkSession
from fabric.spark.livy.connect.auth import create_credential
from fabric.spark.livy.connect.config import FabricConfig
from fabric.spark.livy.connect.errors import FabricSparkError
from fabric.spark.livy.connect.livy import LivyClient
from fabric.spark.livy.connect.writes import CompiledWrite

pytestmark = pytest.mark.skipif(
    os.getenv("FABRIC_CONNECT_LIVE_WRITE_TESTS") != "1",
    reason="Set FABRIC_CONNECT_LIVE_WRITE_TESTS=1 to authorize disposable Fabric writes.",
)


@dataclass
class WriteTarget:
    spark: FabricSparkSession
    tables: list[str] = field(default_factory=list)
    views: list[str] = field(default_factory=list)
    paths: list[tuple[str, str]] = field(default_factory=list)

    def table(self) -> str:
        name = "fabric_connect_write_" + uuid4().hex
        self.tables.append(name)
        return name

    def path(self, format: str) -> str:
        path = "Files/fabric_connect_write_" + uuid4().hex
        self.paths.append((path, format))
        return path

    def view(self) -> str:
        name = "fabric_connect_view_" + uuid4().hex
        self.views.append(name)
        return name


@pytest.fixture
def target() -> Iterator[WriteTarget]:
    settings = dotenv_values(Path(__file__).resolve().parents[1] / ".env")

    def setting(key: str) -> str | None:
        return os.getenv(key) or settings.get(key)

    workspace, lakehouse = setting("FABRIC_WORKSPACE_ID"), setting("FABRIC_LAKEHOUSE_ID")
    if not workspace or not lakehouse:
        pytest.fail("Live writes require FABRIC_WORKSPACE_ID and FABRIC_LAKEHOUSE_ID.")
    config = FabricConfig(
        livy_client=os.getenv("FABRIC_CONNECT_LIVE_LIVY_CLIENT", "sdk"),
        workspace_id=workspace, lakehouse_id=lakehouse,
        environment_id=setting("FABRIC_ENVIRONMENT_ID"),
        livy_session_reuse=False,
    )
    resource: WriteTarget | None = None
    try:
        with FabricSparkSession(
            livy_client=config.livy_client,
            workspace_id=workspace, lakehouse_id=lakehouse,
            environment_id=config.environment_id, authentication="azure-cli",
            livy_session_reuse=config.livy_session_reuse,
        ) as spark:
            resource = WriteTarget(spark)
            yield resource
    finally:
        if resource is not None and (resource.tables or resource.views or resource.paths):
            # Clean only exact test-generated identifiers, even if a Spark error closed the client.
            with ExitStack() as stack:
                credential = create_credential("azure-cli", None, None)
                stack.callback(credential.close)
                backend = LivyClient(config, credential, scopes=credential.scopes)
                stack.callback(backend.close)
                cleanup = [
                    f"spark.sql('DROP VIEW IF EXISTS `{name}`').collect()"
                    for name in resource.views
                ] + [
                    f"spark.sql('DROP TABLE IF EXISTS `{name}`').collect()"
                    for name in resource.tables
                ]
                if resource.paths:
                    cleanup.append("from notebookutils import fs as _test_fs")
                for path, format in resource.paths:
                    removal = [
                        f"if _test_fs.exists({path!r}):",
                        f"    _test_fs.rm({path!r}, True)",
                        f"if _test_fs.exists({path!r}):",
                        "    raise RuntimeError('Test file cleanup did not complete')",
                    ]
                    if format == "xml":
                        cleanup.extend([
                            "try:",
                            "    assert spark.read.format('xml').option('rowTag', 'ROW')"
                            f".load({path!r}).count() == 2",
                            "finally:",
                            *("    " + line for line in removal),
                        ])
                    else:
                        cleanup.extend(removal)
                backend.execute_write(CompiledWrite(tuple(cleanup)))


def test_live_local_types_and_limits(target: WriteTarget) -> None:
    spark = target.spark
    schema = (
        "id BIGINT, amount DECIMAL(10,2), day DATE, instant TIMESTAMP, "
        "raw BINARY, label STRING, arr ARRAY<BIGINT>, nested STRUCT<x: BIGINT>"
    )
    instant = datetime(2026, 9, 21, 12, 34, 56, tzinfo=UTC)
    rows = [(1, Decimal("12.30"), date(2026, 9, 21), instant, b"\x00\xff", None,
             [1, None, 3], (7,))]
    df = spark.createDataFrame(rows, schema)
    actual = df.first()
    assert actual.id == 1 and actual.amount == Decimal("12.30")
    assert actual.day == date(2026, 9, 21)
    assert int(actual.instant.timestamp()) == int(instant.timestamp())
    assert actual.raw == b"\x00\xff" and actual.label is None
    assert actual.arr == [1, None, 3] and actual.nested.x == 7
    assert spark.createDataFrame([], "id BIGINT").collect() == []
    arrow = pa.table({"id": [1, 2], "label": ["a", "b"]})
    assert [tuple(r) for r in spark.createDataFrame(arrow).orderBy("id").collect()] == [
        (1, "a"), (2, "b"),
    ]
    assert spark.createDataFrame(arrow.to_pandas()).count() == 2
    local = spark.createDataFrame([(1, "one"), (2, "two")], ["id", "label"])
    assert local.join(spark.range(1, 3), "id").count() == 2
    with pytest.raises(FabricSparkError):
        spark.createDataFrame([(i,) for i in range(10_001)], ["id"])
    with pytest.raises(FabricSparkError):
        spark.createDataFrame([("x" * 1_048_576,)], ["value"])
    assert spark.createDataFrame([(i,) for i in range(10_000)], ["id"]).count() == 10_000


def test_live_read_limit_rejection_keeps_session_usable(target: WriteTarget) -> None:
    spark = target.spark
    with pytest.raises(PySparkException, match="max_result_rows"):
        spark.range(15_000).collect()
    assert spark.sql("SELECT 1 AS usable").collect()[0].usable == 1
    assert spark.range(2).count() == 2


def test_live_delta_history_and_restore(target: WriteTarget) -> None:
    spark, name = target.spark, target.table()
    spark.sql(f"CREATE TABLE {name} (id INT, label STRING) USING delta")
    spark.sql(f"INSERT INTO {name} VALUES (1, 'a'), (2, 'b')")
    original = spark.sql(f"DESCRIBE HISTORY {name} LIMIT 1").collect()[0]
    assert isinstance(original.timestamp, datetime)
    assert isinstance(original.operationParameters, dict)
    spark.sql(f"DELETE FROM {name} WHERE id = 2")
    assert [row.id for row in spark.table(name).collect()] == [1]
    result = spark.sql(f"RESTORE TABLE {name} TO VERSION AS OF {original.version}")
    expected = [(1, "a"), (2, "b")]
    assert [tuple(row) for row in spark.table(name).orderBy("id").collect()] == expected
    assert len(result.collect()) == 1
    assert len(result.collect()) == 1
    history = spark.sql(f"DESC HISTORY {name}").collect()
    assert sum(row.operation == "RESTORE" for row in history) == 1
    assert [tuple(row) for row in spark.table(name).orderBy("id").collect()] == expected


def test_live_dynamic_and_static_partition_overwrite(target: WriteTarget) -> None:
    spark, name = target.spark, target.table()
    key = "spark.sql.sources.partitionOverwriteMode"
    spark.sql(
        f"CREATE TABLE {name} (id INT, name STRING, amount DOUBLE) "
        "USING delta PARTITIONED BY (name)"
    )
    spark.sql(f"INSERT INTO {name} VALUES (1, 'a', 10.0), (2, 'b', 20.0)")
    assert spark.conf.isModifiable(key)
    spark.conf.set(key, "dynamic")
    assert spark.conf.get(key).casefold() == "dynamic"
    spark.sql(f"INSERT OVERWRITE TABLE {name} SELECT 22, 'b', 220.0")
    assert [tuple(row) for row in spark.table(name).orderBy("name").collect()] == [
        (1, "a", 10.0), (22, "b", 220.0),
    ]
    spark.conf.set(key, "static")
    spark.sql(f"INSERT OVERWRITE TABLE {name} SELECT 33, 'c', 330.0")
    assert [tuple(row) for row in spark.table(name).collect()] == [(33, "c", 330.0)]
    spark.conf.unset(key)
    assert spark.conf.get(key).casefold() in {"static", "dynamic"}


def test_live_v1_modes_and_insert(target: WriteTarget) -> None:
    spark, name = target.spark, target.table()
    spark.createDataFrame([(1, "a"), (2, "b")], "id BIGINT, label STRING").write.format(
        "delta",
    ).mode("error").saveAsTable(name)
    spark.createDataFrame([(3, "c")], "id BIGINT, label STRING").write.mode(
        "append",
    ).saveAsTable(name)
    spark.createDataFrame([(999, "ignored")], "id BIGINT, label STRING").write.mode(
        "ignore",
    ).saveAsTable(name)
    assert [r.id for r in spark.table(name).orderBy("id").collect()] == [1, 2, 3]
    positional = spark.createDataFrame([(4, "d")], "different_id BIGINT, different_label STRING")
    positional.write.insertInto(name)
    assert spark.table(name).count() == 4
    spark.createDataFrame([(5, "e")], "id BIGINT, label STRING").write.mode(
        "overwrite",
    ).saveAsTable(name)
    assert [tuple(r) for r in spark.table(name).collect()] == [(5, "e")]


def test_live_generated_columns_and_table_snapshots(target: WriteTarget) -> None:
    spark, name = target.spark, target.table()
    current = spark.catalog.currentDatabase()
    assert current in [database.name for database in spark.catalog.listDatabases()]
    assert spark.catalog.getDatabase(current).name == current
    spark.catalog.setCurrentDatabase(current)
    assert spark.catalog.currentDatabase() == current
    spark.sql(
        f"CREATE TABLE {name} (id INT, dt DATE, "
        "m INT GENERATED ALWAYS AS (MONTH(dt))) USING delta PARTITIONED BY (m)"
    )
    spark.sql(
        f"INSERT INTO {name} (id, dt) VALUES "
        "(1, DATE '2026-01-15'), (2, DATE '2026-07-22')"
    )
    expected = [(1, date(2026, 1, 15), 1), (2, date(2026, 7, 22), 7)]
    assert [tuple(row) for row in spark.table(name).orderBy("id").collect()] == expected
    generated = next(column for column in spark.catalog.listColumns(name) if column.name == "m")
    assert generated.isPartition
    assert spark.table(name).schema["m"].dataType.simpleString() == "int"
    timestamp = spark.sql("SELECT CAST(current_timestamp() AS STRING) AS stamp").first().stamp
    spark.sql(f"INSERT INTO {name} (id, dt) VALUES (3, DATE '2026-12-01')")
    historical = spark.read.option("versionAsOf", 1).table(name)
    assert [tuple(row) for row in historical.orderBy("id").collect()] == expected
    assert historical.orderBy("id").collect() == spark.sql(
        f"SELECT * FROM {name} VERSION AS OF 1 ORDER BY id"
    ).collect()
    latest = spark.table(name)
    assert historical.join(latest, historical.id == latest.id).count() == 2
    assert spark.read.option("VERSIONASOF", 0).table(name).count() == 0
    by_time = spark.read.option("timestampAsOf", timestamp).table(name).orderBy("id").collect()
    by_sql = spark.sql(
        f"SELECT * FROM {name} TIMESTAMP AS OF '{timestamp}' ORDER BY id"
    ).collect()
    assert by_time == by_sql
    assert [tuple(row) for row in by_time] == expected


def test_live_sql_writes_do_not_replay(target: WriteTarget) -> None:
    spark, name = target.spark, target.table()
    spark.sql(f"CREATE TABLE {name} USING delta AS SELECT 1L AS id, 'a' AS label")
    result = spark.sql(f"INSERT INTO {name} SELECT 2L, 'b'")
    result.collect()
    result.collect()
    assert spark.table(name).count() == 2
    spark.sql(f"UPDATE {name} SET label = 'updated' WHERE id = 1")
    spark.sql(f"DELETE FROM {name} WHERE id = 2")
    spark.sql(
        f"MERGE INTO {name} t USING (SELECT 1L AS id, 'merged' AS label) s ON t.id = s.id "
        "WHEN MATCHED THEN UPDATE SET label = s.label WHEN NOT MATCHED THEN INSERT *"
    )
    assert [tuple(r) for r in spark.table(name).collect()] == [(1, "merged")]
    spark.sql(f"INSERT OVERWRITE TABLE {name} SELECT 4L AS id, 'replaced' AS label")
    assert [tuple(r) for r in spark.table(name).collect()] == [(4, "replaced")]
    spark.sql(f"CREATE OR REPLACE TABLE {name} USING delta AS SELECT 5L AS id, 'new' AS label")
    assert [tuple(r) for r in spark.table(name).collect()] == [(5, "new")]


def test_live_v2_and_merge_builder(target: WriteTarget) -> None:
    spark, name = target.spark, target.table()
    spark.createDataFrame([(1, "a")], "id BIGINT, label STRING").writeTo(name).using(
        "delta",
    ).create()
    spark.createDataFrame([(2, "b")], "id BIGINT, label STRING").writeTo(name).append()
    source = spark.createDataFrame([(1, "updated"), (3, "new")], "id BIGINT, label STRING").alias(
        "source",
    )
    (
        source.mergeInto(name, F.col(f"{name}.id") == source["id"])
        .whenMatched().updateAll()
        .whenNotMatched().insertAll()
        .whenNotMatchedBySource().delete()
        .merge()
    )
    assert [tuple(r) for r in spark.table(name).orderBy("id").collect()] == [
        (1, "updated"), (3, "new"),
    ]
    spark.createDataFrame([(1, "overwritten")], "id BIGINT, label STRING").writeTo(name).overwrite(
        F.col("id") == 1,
    )
    assert [tuple(r) for r in spark.table(name).orderBy("id").collect()] == [
        (1, "overwritten"), (3, "new"),
    ]
    spark.createDataFrame([(4, "partition")], "id BIGINT, label STRING").writeTo(
        name,
    ).overwritePartitions()
    assert [tuple(r) for r in spark.table(name).collect()] == [(4, "partition")]
    spark.createDataFrame([(5, "replacement")], "id BIGINT, label STRING").writeTo(name).using(
        "delta",
    ).replace()
    assert [tuple(r) for r in spark.table(name).collect()] == [(5, "replacement")]
    spark.createDataFrame([(6, "created-or-replaced")], "id BIGINT, label STRING").writeTo(
        name,
    ).using("delta").createOrReplace()
    assert [tuple(r) for r in spark.table(name).collect()] == [(6, "created-or-replaced")]


def test_live_decimal_merge_and_overwrite_predicate(target: WriteTarget) -> None:
    spark, merged, overwritten = target.spark, target.table(), target.table()
    spark.createDataFrame(
        [(1, Decimal("20.00"))], "id BIGINT, price DECIMAL(10,2)",
    ).writeTo(merged).using("delta").create()
    source = spark.range(1, 2).alias("source")
    (
        source.mergeInto(merged, F.col(f"{merged}.id") == source["id"])
        .whenMatched().update({"price": F.lit(Decimal("19.99"))}).merge()
    )
    assert spark.table(merged).first().price == Decimal("19.99")
    spark.createDataFrame(
        [(1, Decimal("0.25")), (2, Decimal("0.75")), (3, Decimal("3.00"))],
        "id BIGINT, price DECIMAL(10,2)",
    ).writeTo(overwritten).using("delta").create()
    spark.createDataFrame(
        [(2, Decimal("9.99"))], "id BIGINT, price DECIMAL(10,2)",
    ).writeTo(overwritten).overwrite(F.col("price") >= Decimal("0.50"))
    assert [tuple(row) for row in spark.table(overwritten).orderBy("id").collect()] == [
        (1, Decimal("0.25")), (2, Decimal("9.99")),
    ]


def test_live_file_writers(target: WriteTarget) -> None:
    spark = target.spark
    source = spark.createDataFrame([("a",), ("b",)], ["value"])
    for format in ("delta", "parquet", "orc", "csv", "json", "text", "xml"):
        path = target.path(format)
        writer = source.write.format(format).mode("error")
        if format == "xml":
            writer = writer.option("rowTag", "ROW")
        writer.save(path)
        if format == "xml":
            # Teardown verifies XML with the native reader's required rowTag option.
            continue
        assert spark.sql(f"SELECT count(*) AS n FROM {format}.`{path}`").first().n == 2


def test_live_reader_roundtrips(target: WriteTarget) -> None:
    spark = target.spark
    source = spark.createDataFrame([(1, "a"), (2, "b")], "id BIGINT, value STRING")
    for format in ("csv", "json", "parquet"):
        path = target.path(format)
        writer = source.write.format(format).mode("error")
        reader = spark.read.format(format)
        if format == "csv":
            writer = writer.option("header", True)
            reader = reader.option("header", True).option("inferSchema", True)
        writer.save(path)
        assert [tuple(row) for row in reader.load(path).select(
            "id", "value",
        ).orderBy("id").collect()] == [(1, "a"), (2, "b")]
        explicit = spark.read.format(format).schema("id BIGINT, value STRING")
        if format == "csv":
            explicit = explicit.option("header", True)
        assert explicit.load(path).count() == 2
        if format == "json":
            second = target.path(format)
            source.write.json(second, mode="error")
            assert spark.read.json([path, second]).count() == 4
    text_path = target.path("text")
    source.select("value").write.text(text_path)
    assert [row.value for row in spark.read.text(text_path).orderBy("value").collect()] == [
        "a", "b",
    ]


def test_live_metadata_and_persistent_lifecycle(target: WriteTarget) -> None:
    spark, table, renamed, view = (
        target.spark, target.table(), target.table(), target.view(),
    )
    spark.sql(
        f"CREATE TABLE `{table}` (id BIGINT, note STRING) USING DELTA "
        "TBLPROPERTIES ('delta.columnMapping.mode'='name', "
        "'delta.minReaderVersion'='2', 'delta.minWriterVersion'='5')"
    )
    spark.sql(f"INSERT INTO `{table}` SELECT 1L, 'coffee'")
    assert spark.sql("SHOW NAMESPACES").count() >= 1
    assert [
        row.col_name for row in spark.sql(f"DESCRIBE TABLE `{table}`").collect()
    ][:2] == ["id", "note"]
    assert spark.catalog.tableExists(table)
    assert [column.name for column in spark.catalog.listColumns(table)] == ["id", "note"]
    spark.sql(f"CREATE VIEW `{view}` AS SELECT id, note FROM `{table}`")
    assert [tuple(row) for row in spark.table(view).collect()] == [(1, "coffee")]
    spark.sql(f"ALTER TABLE `{table}` SET TBLPROPERTIES ('example.validation'='true')")
    spark.sql(f"ALTER TABLE `{table}` UNSET TBLPROPERTIES ('example.validation')")
    spark.sql(f"ALTER TABLE `{table}` ADD COLUMNS (quantity INT)")
    assert spark.table(table).columns == ["id", "note", "quantity"]
    spark.sql(f"ALTER TABLE `{table}` RENAME COLUMN quantity TO amount")
    assert spark.table(table).columns == ["id", "note", "amount"]
    spark.sql(f"ALTER TABLE `{table}` DROP COLUMN amount")
    assert spark.table(table).columns == ["id", "note"]
    spark.sql(f"DROP VIEW `{view}`")
    spark.sql(f"ALTER TABLE `{table}` RENAME TO `{renamed}`")
    assert spark.table(renamed).count() == 1
    spark.sql(f"TRUNCATE TABLE `{renamed}`")
    assert spark.table(renamed).count() == 0
    spark.sql(f"DROP TABLE `{renamed}`")
    assert not spark.catalog.tableExists(renamed)
    assert not spark.catalog.tableExists(view)
