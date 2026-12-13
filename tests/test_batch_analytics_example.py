"""Offline coverage of the debugger profile's default example, with no Fabric work."""

import runpy
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, Mock

import pytest
from pyspark.sql.connect.session import SparkSession
from test_bridge import LAKEHOUSE, WORKSPACE
from test_bridge_analytics import AnalyticsBackend

from fabric.spark.livy.connect.bridge import LocalBridge
from fabric.spark.livy.connect.config import FabricConfig
from fabric.spark.livy.connect.dataframe import DataFramePreview

SOURCE = Path(__file__).resolve().parents[1] / "examples" / "batch_analytics.py"


class RecordingBackend(AnalyticsBackend):
    def show_dataframe(
        self, plan: DataFramePreview, n: int, truncate: int, vertical: bool,
    ) -> str:
        self.dataframe_calls.append((plan, n, truncate, vertical))
        return f"display {len(self.dataframe_calls)}\n"


@pytest.fixture
def connected() -> Iterator[tuple[SparkSession, RecordingBackend]]:
    backend = RecordingBackend()
    bridge = LocalBridge(backend, FabricConfig(WORKSPACE, LAKEHOUSE))
    spark = SparkSession(bridge.connection)
    try:
        yield spark, backend
    finally:
        spark.stop()
        bridge.close()


def code(plan: DataFramePreview) -> str:
    return "\n".join(plan.statements)


def test_every_example_action_compiles_to_supported_remote_pyspark(
    connected: tuple[SparkSession, RecordingBackend], capsys: pytest.CaptureFixture[str],
) -> None:
    spark, backend = connected
    runpy.run_path(str(SOURCE))["run_analytics"](spark)

    # Displays route through Spark's remote formatter with default show() options.
    assert [options for _, *options in backend.dataframe_calls] == [[20, 20, False]] * 4
    assert backend.calls == []
    numbers, summary, running, distinct = (plan for plan, *_ in backend.dataframe_calls)
    squared = "_df1 = _df0.withColumns({'squared': (_f.col('id') * _f.col('id'))})"
    assert numbers.statements == ("_df0 = spark.range(1, 11, 1).select('*')", squared)
    assert "SELECT * FROM VALUES (0, 'even'), (1, 'odd') AS categories" in code(summary)
    assert ".join(_df3, on=['remainder'], how='inner')" in code(summary)
    assert ".groupBy(_f.col('category')).agg((_f.sum(_f.col('squared'))).alias('total_squared'), " \
        "(_f.count('*')).alias('number_count'))" in code(summary)
    assert summary.statements[-1].endswith("orderBy((_f.col('category')).asc_nulls_first())")
    assert (
        ".over(_w.partitionBy(_f.col('category')).orderBy((_f.col('id')).asc_nulls_first())"
        ".rowsBetween(_w.unboundedPreceding, _w.currentRow))" in code(running)
    )
    assert "'running_total'" in code(running)
    assert [line.split(" = ", 1)[1] for line in distinct.statements[-3:]] == [
        "_df2.union(_df5)", "_df6.distinct()", "_df7.orderBy((_f.col('id')).asc_nulls_first())",
    ]

    # count(), take(3), toArrow(), and limit(3).toPandas() use bounded typed collection.
    count, take, arrow, pandas = backend.plans
    assert count.statements[-1].endswith(".groupBy().agg(_f.count(_f.lit(1).cast('int')))")
    assert take.statements[-2:] == (
        "_df2 = _df1.orderBy((_f.col('id')).asc_nulls_first())", "_df3 = _df2.limit(3)",
    )
    assert arrow.statements == numbers.statements
    assert pandas.statements[-1] == "_df2 = _df1.limit(3)"
    assert ("schema", "simple", None) in backend.analyses
    output = capsys.readouterr().out
    for expected in ("display 1", "root", "Count:", "First rows:", "Arrow rows: 2", "display 4"):
        assert expected in output


@pytest.fixture
def entry(monkeypatch: pytest.MonkeyPatch) -> tuple[MagicMock, Mock, dict[str, Any], Mock]:
    constructor = MagicMock()
    constructor.return_value.__enter__.return_value = constructor.return_value
    load = Mock()
    monkeypatch.setattr("fabric.spark.livy.connect.FabricSparkSession", constructor)
    monkeypatch.setattr("dotenv.load_dotenv", load)
    for name in ("FABRIC_WORKSPACE_ID", "FABRIC_LAKEHOUSE_ID", "FABRIC_ENVIRONMENT_ID"):
        monkeypatch.delenv(name, raising=False)
    module = runpy.run_path(str(SOURCE))
    analytics = Mock()
    monkeypatch.setitem(module["main"].__globals__, "run_analytics", analytics)
    return constructor, load, module, analytics


def test_import_is_inert(entry: Any) -> None:
    constructor, load, _, _ = entry
    constructor.assert_not_called()
    load.assert_not_called()


@pytest.mark.parametrize("environment", [None, "", "33333333-3333-4333-8333-333333333333"])
def test_main_uses_root_env_classic_reuse_and_closes_session(
    entry: Any, monkeypatch: pytest.MonkeyPatch, environment: str | None,
) -> None:
    constructor, load, module, analytics = entry
    monkeypatch.setenv("FABRIC_WORKSPACE_ID", WORKSPACE)
    monkeypatch.setenv("FABRIC_LAKEHOUSE_ID", LAKEHOUSE)
    if environment is not None:
        monkeypatch.setenv("FABRIC_ENVIRONMENT_ID", environment)
    module["main"]()
    load.assert_called_once_with(SOURCE.parents[1] / ".env")
    constructor.assert_called_once_with(
        workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE, environment_id=environment or None,
        authentication="azure-cli", livy_session_reuse=True,
    )
    analytics.assert_called_once_with(constructor.return_value)
    constructor.return_value.__exit__.assert_called_once_with(None, None, None)


def test_analytics_failure_propagates_after_context_exit(
    entry: Any, monkeypatch: pytest.MonkeyPatch,
) -> None:
    constructor, _, module, analytics = entry
    monkeypatch.setenv("FABRIC_WORKSPACE_ID", WORKSPACE)
    monkeypatch.setenv("FABRIC_LAKEHOUSE_ID", LAKEHOUSE)
    failure = RuntimeError("Generated analytics failure")
    analytics.side_effect = failure
    with pytest.raises(RuntimeError) as caught:
        module["main"]()
    assert caught.value is failure
    exit_args = constructor.return_value.__exit__.call_args.args
    assert exit_args[:2] == (RuntimeError, failure)


@pytest.mark.parametrize("missing", ["FABRIC_WORKSPACE_ID", "FABRIC_LAKEHOUSE_ID"])
def test_missing_target_fails_before_session_creation(
    entry: Any, monkeypatch: pytest.MonkeyPatch, missing: str,
) -> None:
    constructor, _, module, analytics = entry
    for name in {"FABRIC_WORKSPACE_ID", "FABRIC_LAKEHOUSE_ID"} - {missing}:
        monkeypatch.setenv(name, WORKSPACE)
    with pytest.raises(KeyError, match=missing):
        module["main"]()
    constructor.assert_not_called()
    analytics.assert_not_called()


def test_script_entrypoint_runs_main(monkeypatch: pytest.MonkeyPatch) -> None:
    constructor = MagicMock()
    constructor.return_value.__enter__.return_value = constructor.return_value
    monkeypatch.setattr("fabric.spark.livy.connect.FabricSparkSession", constructor)
    monkeypatch.setattr("dotenv.load_dotenv", Mock())
    monkeypatch.setenv("FABRIC_WORKSPACE_ID", WORKSPACE)
    monkeypatch.setenv("FABRIC_LAKEHOUSE_ID", LAKEHOUSE)
    runpy.run_path(str(SOURCE), run_name="__main__")
    constructor.return_value.__exit__.assert_called_once()
