"""Local-input bounds for iterators and context-exit behavior for unexpected errors."""

from collections.abc import Iterator
from itertools import count
from unittest.mock import Mock

import pyarrow as pa
import pytest
from pyspark.sql.types import LongType, StringType, StructField, StructType
from test_bridge_analytics import AnalyticsBackend
from test_local_data import CONFIGS

from fabric.spark.livy.connect import FabricSparkSession
from fabric.spark.livy.connect.errors import UnsupportedOperationError

WORKSPACE = "11111111-1111-4111-8111-111111111111"
LAKEHOUSE = "22222222-2222-4222-8222-222222222222"
SCHEMA = StructType([StructField("id", LongType()), StructField("label", StringType())])


@pytest.fixture
def spark(monkeypatch: pytest.MonkeyPatch) -> Iterator[FabricSparkSession]:
    credential = Mock()
    credential.scopes = ("scope",)
    monkeypatch.setattr(
        "fabric.spark.livy.connect.session.create_credential", Mock(return_value=credential),
    )
    monkeypatch.setattr(
        "fabric.spark.livy.connect.session.LivyClient", Mock(return_value=AnalyticsBackend()),
    )
    session = FabricSparkSession(
        workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE, max_local_rows=5,
    )
    # Supply the remote Arrow/pandas settings that OSS conversion reads.
    monkeypatch.setattr(session.client, "get_config_dict", lambda *keys: CONFIGS.copy())
    yield session
    session.stop()


def counted_rows(consumed: list[int], limit: int | None = None) -> Iterator[tuple[int, str]]:
    for index in count() if limit is None else range(limit):
        consumed.append(index)
        yield index, f"row-{index}"


def inline_rows(spark: FabricSparkSession, frame: object) -> list[dict[str, object]]:
    relation = frame._plan.to_proto(spark.client).root.local_relation  # type: ignore[attr-defined]
    if not relation.data:
        return []
    return pa.ipc.open_stream(relation.data).read_all().to_pylist()


def test_unbounded_generator_is_rejected_after_reading_one_extra_row(
    spark: FabricSparkSession,
) -> None:
    consumed: list[int] = []
    with pytest.raises(UnsupportedOperationError, match="max_local_rows=5"):
        spark.createDataFrame(counted_rows(consumed), SCHEMA)
    assert consumed == list(range(6))


def test_generator_at_the_row_limit_is_accepted_without_extra_reads(
    spark: FabricSparkSession,
) -> None:
    consumed: list[int] = []
    frame = spark.createDataFrame(counted_rows(consumed, 5), SCHEMA)
    assert consumed == list(range(5))
    assert inline_rows(spark, frame) == [{"id": i, "label": f"row-{i}"} for i in range(5)]


@pytest.mark.parametrize("rows", [[], iter([])], ids=["list", "iterator"])
def test_empty_sized_and_iterator_inputs_produce_no_inline_rows(
    spark: FabricSparkSession, rows: object,
) -> None:
    assert inline_rows(spark, spark.createDataFrame(rows, SCHEMA)) == []


def test_sized_input_over_the_limit_is_rejected_without_iteration(
    spark: FabricSparkSession,
) -> None:
    class Rows(list[tuple[int, str]]):
        def __iter__(self) -> Iterator[tuple[int, str]]:
            raise AssertionError("Oversized sized input must not be iterated.")

    with pytest.raises(UnsupportedOperationError, match="max_local_rows=5"):
        spark.createDataFrame(Rows([(i, "x") for i in range(6)]), SCHEMA)


def test_unexpected_cleanup_error_is_not_grouped_but_keeps_the_operation_error(
    spark: FabricSparkSession,
) -> None:
    operation = ValueError("Original operation failed.")
    unexpected = RuntimeError("Unexpected programming error during cleanup.")
    original_stop = spark.stop

    def failing_stop() -> None:
        original_stop()
        raise unexpected

    spark.stop = failing_stop  # type: ignore[method-assign]
    try:
        with pytest.raises(RuntimeError) as caught, spark:
            raise operation
    finally:
        del spark.stop
    assert caught.value is unexpected
    assert caught.value.__context__ is operation
