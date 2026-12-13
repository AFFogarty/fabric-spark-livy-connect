import runpy
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from pyspark.sql.catalog import Database, Table
from test_bridge import connected as connected

EXAMPLE = Path(__file__).resolve().parents[1] / "examples" / "catalog_queries.py"
DATABASE = Database("workspace.lake.sf100", "spark_catalog", None, "/not-used")
TABLE = Table("orders", "spark_catalog", ["workspace", "lake", "sf100"], None, "MANAGED", False)


def catalog(tables: list[Table]) -> Any:
    return SimpleNamespace(
        listDatabases=lambda pattern: [DATABASE],
        listTables=lambda name: tables,
    )


def test_queries_compile_over_real_grpc_with_quoted_discovered_identifiers(
    connected: Any, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    spark, backend, _ = connected
    discovered = TABLE._replace(namespace=["work.space", "lake", "sf100"], name="order`items")
    monkeypatch.setattr(type(spark), "catalog", property(lambda self: catalog([discovered])))
    runpy.run_path(str(EXAMPLE))["query_discovered_table"](spark)
    name = "`work.space`.`lake`.`sf100`.`order``items`"
    assert backend.calls == [(f"SELECT * FROM {name} LIMIT 5", 5, 40, False)]
    assert len(backend.dataframe_calls) == 1
    plan, n, truncate, vertical = backend.dataframe_calls[0]
    assert (n, truncate, vertical) == (5, 40, False)
    assert f"spark.table({name!r})" in "\n".join(plan.statements)
    assert ".limit(5)" in "\n".join(plan.statements)
    assert "Both previews completed" in capsys.readouterr().out


@pytest.mark.parametrize("tables", [[], [TABLE._replace(isTemporary=True)]])
def test_empty_or_temporary_only_listing_runs_no_queries(
    tables: list[Table], capsys: pytest.CaptureFixture[str],
) -> None:
    spark = SimpleNamespace(catalog=catalog(tables))
    runpy.run_path(str(EXAMPLE))["query_discovered_table"](spark)
    assert "no data queries were run" in capsys.readouterr().out


@pytest.mark.parametrize("table", [
    TABLE._replace(namespace=None), TABLE._replace(namespace=[]),
    TABLE._replace(name=""), TABLE._replace(name="${variable}"),
    TABLE._replace(namespace=["bad\x00name"]),
])
def test_invalid_metadata_rejected_before_query(table: Table) -> None:
    spark = SimpleNamespace(catalog=catalog([table]))
    with pytest.raises(RuntimeError, match="discovered table"):
        runpy.run_path(str(EXAMPLE))["query_discovered_table"](spark)


def test_skips_empty_schema_and_queries_only_first_eligible_table(
    capsys: pytest.CaptureFixture[str],
) -> None:
    calls = []
    frame = SimpleNamespace(
        show=lambda **kwargs: calls.append(("show", kwargs)),
    )
    frame.limit = lambda rows: calls.append(("limit", rows)) or frame
    metadata = SimpleNamespace(
        listDatabases=lambda pattern: [DATABASE._replace(name="empty"), DATABASE],
        listTables=lambda name: [] if name == "empty" else [
            TABLE._replace(isTemporary=True), TABLE, TABLE._replace(name="unused"),
        ],
    )
    spark = SimpleNamespace(
        catalog=metadata,
        sql=lambda query: calls.append(("sql", query)) or frame,
        table=lambda name: calls.append(("table", name)) or frame,
    )
    runpy.run_path(str(EXAMPLE))["query_discovered_table"](spark)
    assert len([call for call in calls if call[0] == "sql"]) == 1
    assert len([call for call in calls if call[0] == "table"]) == 1
    assert "unused" not in str(calls)
    assert "no data or namespace was changed" in capsys.readouterr().out


@pytest.mark.parametrize("fail", [False, True])
def test_main_closes_session_and_never_retries_failed_queries(
    monkeypatch: pytest.MonkeyPatch, fail: bool,
) -> None:
    import fabric.spark.livy.connect as package

    events = []
    frame = SimpleNamespace(show=lambda **kwargs: None)
    frame.limit = lambda rows: frame

    def sql(query: str) -> Any:
        events.append("sql")
        if fail:
            raise RuntimeError("query failed")
        return frame

    @contextmanager
    def session(**options: Any) -> Any:
        assert options["authentication"] == "azure-cli"
        assert options["livy_session_reuse"] is False
        events.append("open")
        try:
            yield SimpleNamespace(catalog=catalog([TABLE]), sql=sql, table=lambda name: frame)
        finally:
            events.append("close")

    monkeypatch.setattr(package, "FabricSparkSession", session)
    monkeypatch.setenv("FABRIC_WORKSPACE_ID", "workspace")
    monkeypatch.setenv("FABRIC_LAKEHOUSE_ID", "lakehouse")
    if fail:
        with pytest.raises(RuntimeError, match="query failed"):
            runpy.run_path(str(EXAMPLE), run_name="__main__")
    else:
        runpy.run_path(str(EXAMPLE), run_name="__main__")
    assert events == ["open", "sql", "close"]
