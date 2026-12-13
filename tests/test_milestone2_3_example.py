import runpy
from contextlib import contextmanager
from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pyarrow as pa
import pytest
from pyspark.sql.connect.session import SparkSession
from pyspark.sql.types import ArrayType, DoubleType, LongType, StringType, StructField, StructType
from test_bridge import LAKEHOUSE, WORKSPACE
from test_bridge_analytics import AnalyticsBackend
from test_local_data import CONFIGS

from fabric.spark.livy.connect.bridge import LocalBridge
from fabric.spark.livy.connect.config import FabricConfig
from fabric.spark.livy.connect.lifecycle import compile_lifecycle_sql
from fabric.spark.livy.connect.writes import validate_sql_write

EXAMPLE = Path(__file__).resolve().parents[1] / "examples" / "milestone2_3_analytics.py"
KEY = "spark.sql.shuffle.partitions"


class ExampleBackend(AnalyticsBackend):
    def __init__(self, previous: str | None) -> None:
        super().__init__()
        self.previous = previous
        self.updates: list[tuple[tuple[str, str | None], ...]] = []
        self.table = pa.table({
            "position": [0, 1], "product": ["coffee", "tea"], "price": [3.5, 2.0],
        })
        self.schema = StructType([
            StructField("position", LongType()), StructField("product", StringType()),
            StructField("price", DoubleType()),
        ])

    def get_configs(
        self, items: tuple[tuple[str, str | None], ...], *, use_defaults: bool = False,
    ) -> tuple[str | None, ...]:
        if items == ((KEY, None),):
            return (self.previous,)
        values = super().get_configs(items, use_defaults=use_defaults)
        return tuple(CONFIGS.get(key, value) for (key, _), value in zip(items, values, strict=True))

    def update_configs(self, items: tuple[tuple[str, str | None], ...]) -> None:
        self.updates.append(items)

    def parse_ddl(self, ddl: str) -> StructType:
        assert ddl == "product STRING, price DOUBLE"
        return StructType([
            StructField("product", StringType()), StructField("price", DoubleType()),
        ])


@pytest.mark.parametrize("previous", [None, "7"])
@pytest.mark.parametrize("wrong_answer", [False, True])
def test_generated_example_compiles_checks_answers_and_restores_on_success(
    previous: str | None, wrong_answer: bool,
) -> None:
    backend = ExampleBackend(previous)
    if wrong_answer:
        backend.table = backend.table.set_column(2, "price", pa.array([99.0, 2.0]))
    bridge = LocalBridge(backend, FabricConfig(WORKSPACE, LAKEHOUSE))
    spark = SparkSession(bridge.connection)
    module = runpy.run_path(str(EXAMPLE))
    try:
        if wrong_answer:
            with pytest.raises(AssertionError, match="Analytics mismatch"):
                module["run_analytics"](spark)
            assert backend.updates == [((KEY, "4"),)]
        else:
            module["run_analytics"](spark)
            assert backend.updates == [((KEY, "4"),), ((KEY, previous),)]
        source = "\n".join(backend.plans[-1].statements)
        assert "broadcast" in source
        assert "posexplode" in source
        assert "'position', 'product'" in source
    finally:
        spark.stop()
        bridge.close()
    assert backend.closed


def persistent_spark() -> Any:
    spark = MagicMock()
    spark.catalog.tableExists.return_value = False
    spark.table.return_value.collect.return_value = [(1, "coffee")]
    spark.table.return_value.columns = ["id", "note", "quantity"]
    spark.table.return_value.count.side_effect = [1, 0]
    return spark


def test_coffee_expression_example_compiles_and_checks_known_values() -> None:
    backend = ExampleBackend(None)
    backend.table = pa.table({
        "numbers": [[1, 2, 3]], "amount": [3],
        "digest": [sha256(b"coffee").hexdigest()], "sample": [0.5],
    })
    backend.schema = StructType([
        StructField("numbers", ArrayType(LongType())), StructField("amount", LongType()),
        StructField("digest", StringType()), StructField("sample", DoubleType()),
    ])
    bridge = LocalBridge(backend, FabricConfig(WORKSPACE, LAKEHOUSE))
    spark = SparkSession(bridge.connection)
    try:
        runpy.run_path(str(EXAMPLE))["run_expressions"](spark)
        source = "\n".join(backend.plans[-1].statements)
        for name in ("sequence", "map", "element_at", "sha2", "rand"):
            assert name in source
    finally:
        spark.stop()
        bridge.close()


def test_persistent_example_requires_explicit_opt_in() -> None:
    spark = persistent_spark()
    with pytest.raises(ValueError, match="allow_writes=True"):
        runpy.run_path(str(EXAMPLE))["run_persistent_lifecycle"](spark, "lake.validation")
    assert spark.mock_calls == []


def test_persistent_example_uses_unique_names_and_confirms_changes() -> None:
    spark = persistent_spark()
    runpy.run_path(str(EXAMPLE))["run_persistent_lifecycle"](
        spark, "lake.validation", allow_writes=True,
    )
    queries = [call.args[0] for call in spark.sql.call_args_list]
    assert len(queries) == 10
    assert queries[0].startswith("CREATE TABLE `lake`.`validation`.`fabric_m23_")
    assert not any("OR REPLACE" in query for query in queries)
    assert all("delta.columnMapping" not in query for query in queries)
    assert queries[3].endswith("SET TBLPROPERTIES ('example.milestone'='milestone23')")
    assert queries[4].endswith("UNSET TBLPROPERTIES ('example.milestone')")
    assert queries[-1].startswith("DROP TABLE `lake`.`validation`.`fabric_m23_renamed_")
    assert spark.table.return_value.count.call_count == 2
    assert spark.catalog.tableExists.call_count == 5


def test_column_mapping_is_explicit_for_new_disposable_table_only() -> None:
    spark = persistent_spark()
    frames = [MagicMock() for _ in range(6)]
    frames[0].collect.return_value = [(1, "coffee")]
    frames[1].columns = ["id", "note", "quantity"]
    frames[2].columns = ["id", "note", "amount"]
    frames[3].columns = ["id", "note"]
    frames[4].count.return_value = 1
    frames[5].count.return_value = 0
    spark.table.side_effect = frames
    runpy.run_path(str(EXAMPLE))["run_persistent_lifecycle"](
        spark, "lake.validation", allow_writes=True, column_mapping=True,
    )
    queries = [call.args[0] for call in spark.sql.call_args_list]
    assert len(queries) == 12
    assert "'delta.columnMapping.mode'='name'" in queries[0]
    assert "'delta.minReaderVersion'='2'" in queries[0]
    assert "'delta.minWriterVersion'='5'" in queries[0]
    assert "RENAME COLUMN quantity TO amount" in queries[6]
    assert "DROP COLUMN amount" in queries[7]
    assert all("columnMapping" not in query for query in queries[1:])
    for query in queries:
        if compile_lifecycle_sql(query) is None:
            validate_sql_write(query)


def test_column_mapping_does_not_bypass_write_opt_in() -> None:
    spark = persistent_spark()
    with pytest.raises(ValueError, match="allow_writes=True"):
        runpy.run_path(str(EXAMPLE))["run_persistent_lifecycle"](
            spark, "lake.validation", column_mapping=True,
        )
    assert spark.mock_calls == []


@pytest.mark.parametrize(
    ("renamed_columns", "dropped_columns", "message", "sql_count"),
    [
        (["id", "note", "quantity"], ["id", "note"], "rename", 7),
        (["id", "note", "amount"], ["id", "note", "amount"], "drop", 8),
    ],
)
def test_column_validation_failure_stops_without_cleanup(
    renamed_columns, dropped_columns, message, sql_count,
) -> None:
    spark = persistent_spark()
    frames = [MagicMock() for _ in range(4)]
    frames[0].collect.return_value = [(1, "coffee")]
    frames[1].columns = ["id", "note", "quantity"]
    frames[2].columns = renamed_columns
    frames[3].columns = dropped_columns
    spark.table.side_effect = frames
    with pytest.raises(AssertionError, match=message):
        runpy.run_path(str(EXAMPLE))["run_persistent_lifecycle"](
            spark, "lake.validation", allow_writes=True, column_mapping=True,
        )
    assert spark.sql.call_count == sql_count
    assert not any("DROP TABLE" in call.args[0] for call in spark.sql.call_args_list)


def test_existing_destination_is_never_replaced() -> None:
    spark = persistent_spark()
    spark.catalog.tableExists.return_value = True
    with pytest.raises(RuntimeError, match="existing object"):
        runpy.run_path(str(EXAMPLE))["run_persistent_lifecycle"](
            spark, "lake.validation", allow_writes=True,
        )
    spark.sql.assert_not_called()


def test_failed_mutation_is_not_retried_or_cleaned_up_speculatively() -> None:
    spark = persistent_spark()
    spark.sql.side_effect = RuntimeError("unknown outcome")
    with pytest.raises(RuntimeError, match="unknown outcome"):
        runpy.run_path(str(EXAMPLE))["run_persistent_lifecycle"](
            spark, "lake.validation", allow_writes=True,
        )
    spark.sql.assert_called_once()


@pytest.mark.parametrize("failure", [False, True])
def test_main_owns_and_closes_session_without_persistent_writes(
    monkeypatch: pytest.MonkeyPatch, failure: bool,
) -> None:
    import fabric.spark.livy.connect as package

    closed = []
    fake = SimpleNamespace()

    @contextmanager
    def session(**kwargs: Any) -> Any:
        assert kwargs["livy_session_reuse"] is False
        try:
            yield fake
        finally:
            closed.append(True)

    monkeypatch.setattr(package, "FabricSparkSession", session)
    monkeypatch.setenv("FABRIC_WORKSPACE_ID", WORKSPACE)
    monkeypatch.setenv("FABRIC_LAKEHOUSE_ID", LAKEHOUSE)
    module = runpy.run_path(str(EXAMPLE))
    main = module["main"]
    analytics = MagicMock(side_effect=RuntimeError("mismatch") if failure else None)
    expressions = MagicMock()
    views = MagicMock()
    persistent = MagicMock()
    main.__globals__["run_analytics"] = analytics
    main.__globals__["run_expressions"] = expressions
    main.__globals__["run_session_views"] = views
    main.__globals__["run_persistent_lifecycle"] = persistent
    if failure:
        with pytest.raises(RuntimeError, match="mismatch"):
            main()
        views.assert_not_called()
    else:
        main()
        views.assert_called_once_with(fake)
    persistent.assert_not_called()
    expressions.assert_called_once_with(fake)
    assert closed == [True]
