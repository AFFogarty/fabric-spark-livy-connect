import runpy
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from pyspark.sql.catalog import CatalogMetadata
from test_bridge import connected as connected
from test_catalog import DATABASE, TABLES
from test_catalog_metadata import COLUMNS, FUNCTIONS

EXAMPLE = Path(__file__).resolve().parents[1] / "examples" / "catalog_metadata.py"


def fake_spark(*, partitioned: bool, empty: bool = False) -> Any:
    queries: list[str] = []
    calls: list[Any] = []

    def record(name: str, result: Any) -> Any:
        def call(*args: Any, **kwargs: Any) -> Any:
            calls.append((name, args, kwargs))
            return result
        return call

    table = TABLES[0]._replace(namespace=["work.space", "my lake", "sf`100"], name="order.items")
    columns = COLUMNS if partitioned else [COLUMNS[0]]
    catalog = SimpleNamespace(
        listCatalogs=record("listCatalogs", [CatalogMetadata("spark_catalog", None)]),
        listDatabases=record("listDatabases", [] if empty else [DATABASE]),
        listTables=record("listTables", [TABLES[3], table]),
        getDatabase=record("getDatabase", DATABASE),
        databaseExists=record("databaseExists", True),
        tableExists=record("tableExists", True),
        getTable=record("getTable", table),
        listColumns=record("listColumns", columns),
        listFunctions=record("listFunctions", [FUNCTIONS[0]]),
        getFunction=record("getFunction", FUNCTIONS[0]),
        functionExists=record("functionExists", True),
    )
    return SimpleNamespace(
        catalog=catalog, queries=queries, calls=calls,
        sql=lambda query: queries.append(query) or SimpleNamespace(show=lambda **kwargs: None),
    )


@pytest.mark.parametrize("partitioned", [False, True])
def test_example_pairs_catalog_and_sql_without_business_reads(
    partitioned: bool, capsys: pytest.CaptureFixture[str],
) -> None:
    spark = fake_spark(partitioned=partitioned)
    runpy.run_path(str(EXAMPLE))["inspect_metadata"](spark, "*sf100")
    namespace = "`work.space`.`my lake`.`sf``100`"
    table = namespace + ".`order.items`"
    assert spark.queries == [
        "SHOW CATALOGS", "SHOW FUNCTIONS LIKE 'abs'", f"SHOW VIEWS IN {namespace}",
        f"SHOW COLUMNS IN {table}", f"SHOW CREATE TABLE {table}",
        f"SHOW TBLPROPERTIES {table}", f"SHOW TABLE EXTENDED IN {namespace} LIKE '*'",
    ] + ([f"SHOW PARTITIONS {table}"] if partitioned else [])
    assert ("listDatabases", (), {"pattern": "*sf100"}) in spark.calls
    assert ("getTable", (table,), {}) in spark.calls
    output = capsys.readouterr().out
    assert "isPartition" in output
    assert "isCluster" in output
    assert ("Skipping SHOW PARTITIONS" in output) is not partitioned


def test_empty_catalog_still_shows_function_metadata(capsys: pytest.CaptureFixture[str]) -> None:
    spark = fake_spark(partitioned=False, empty=True)
    runpy.run_path(str(EXAMPLE))["inspect_metadata"](spark)
    assert spark.queries == ["SHOW CATALOGS", "SHOW FUNCTIONS LIKE 'abs'"]
    assert "No managed/external table found" in capsys.readouterr().out


def test_example_sql_is_accepted_by_real_connect_client(
    connected: Any, monkeypatch: pytest.MonkeyPatch,
) -> None:
    spark, backend, _ = connected
    fake = fake_spark(partitioned=True)
    monkeypatch.setattr(type(spark), "catalog", property(lambda self: fake.catalog))
    runpy.run_path(str(EXAMPLE))["inspect_metadata"](spark)
    assert len(backend.calls) == 8
    assert all(query.startswith("SHOW ") for query, *_ in backend.calls)
    assert backend.calls[-1][0].startswith("SHOW PARTITIONS ")


@pytest.mark.parametrize("parts", [[], [""], ["${namespace}"], ["bad\x00name"]])
def test_example_rejects_invalid_discovered_names(parts: list[str]) -> None:
    with pytest.raises(RuntimeError, match="invalid logical identifier"):
        runpy.run_path(str(EXAMPLE))["_quote"](parts)


@pytest.mark.parametrize("fail", [False, True])
def test_example_main_cleanup(monkeypatch: pytest.MonkeyPatch, fail: bool) -> None:
    import fabric.spark.livy.connect as package

    closed = []
    spark = fake_spark(partitioned=False)
    if fail:
        def fail_sql(query: str) -> Any:
            raise RuntimeError("metadata query failed")
        spark.sql = fail_sql

    @contextmanager
    def session(**options: Any) -> Any:
        assert options["authentication"] == "azure-cli"
        assert options["livy_session_reuse"] is False
        try:
            yield spark
        finally:
            closed.append(True)

    monkeypatch.setattr(package, "FabricSparkSession", session)
    monkeypatch.setenv("FABRIC_WORKSPACE_ID", "workspace")
    monkeypatch.setenv("FABRIC_LAKEHOUSE_ID", "lakehouse")
    if fail:
        with pytest.raises(RuntimeError, match="metadata query failed"):
            runpy.run_path(str(EXAMPLE), run_name="__main__")
    else:
        runpy.run_path(str(EXAMPLE), run_name="__main__")
    assert closed == [True]
