"""Offline Spark schema and complete Arrow stream validation."""

import base64
import json
from dataclasses import FrozenInstanceError
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any

import pyarrow as pa
import pytest
from pyspark.sql.pandas.types import to_arrow_schema
from pyspark.sql.types import (
    ArrayType,
    BinaryType,
    BooleanType,
    DateType,
    DayTimeIntervalType,
    DecimalType,
    DoubleType,
    IntegerType,
    LongType,
    MapType,
    NullType,
    StringType,
    StructField,
    StructType,
    TimestampNTZType,
    TimestampType,
)

from fabric.spark.livy.connect.errors import FabricResultError
from fabric.spark.livy.connect.results import (
    DataFrameResult,
    decode_dataframe_result,
    load_json,
    parse_schema,
)


def typed_fixture() -> tuple[StructType, list[dict[str, Any]]]:
    schema = StructType([
        StructField("number", LongType(), False, {"source": "remote"}),
        StructField("decimal", DecimalType(20, 4)),
        StructField("binary", BinaryType()),
        StructField("date", DateType()),
        StructField("instant", TimestampType()),
        StructField("local_time", TimestampNTZType()),
        StructField("array", ArrayType(IntegerType(), True)),
        StructField("map", MapType(StringType(), LongType(), True)),
        StructField("struct", StructType([StructField("x", StringType())])),
        StructField("null", NullType()),
        StructField("bool", BooleanType()),
        StructField("double", DoubleType()),
        StructField("interval", DayTimeIntervalType()),
    ])
    row = {
        "number": 2**60 + 1, "decimal": Decimal("12345678901234.5678"),
        "binary": b"\x00\xff\x01", "date": date(1901, 2, 3),
        "instant": datetime(2020, 1, 2, 3, 4, 5, 123456, tzinfo=UTC),
        "local_time": datetime(2020, 1, 2, 3, 4, 5, 123456),
        "array": [1, None, -2], "map": [("a", 3), ("b", None)],
        "struct": {"x": "é"}, "null": None, "bool": True, "double": float("inf"),
        "interval": timedelta(days=1, seconds=2),
    }
    return schema, [row, {name: (0 if name == "number" else None) for name in row}]


def stream(schema: StructType, rows: list[dict[str, Any]]) -> bytes:
    table = pa.Table.from_pylist(rows, schema=to_arrow_schema(schema))
    output = pa.BufferOutputStream()
    with pa.ipc.new_stream(output, table.schema) as writer:
        if rows:
            writer.write_table(table)
        else:
            writer.write_batch(pa.RecordBatch.from_arrays(
                [pa.array([], type=field.type) for field in table.schema], schema=table.schema,
            ))
    return output.getvalue().to_pybytes()


def payload(schema: StructType, arrow: bytes, count: int) -> str:
    return json.dumps({
        "schema": schema.json(),
        "arrow": base64.b64encode(arrow).decode("ascii"),
        "row_count": count,
    })


def test_full_typed_values_and_schema_metadata_round_trip() -> None:
    schema, rows = typed_fixture()
    arrow = stream(schema, rows)
    result = decode_dataframe_result(payload(schema, arrow, len(rows)), 10, 100_000)
    assert result.schema == schema
    assert result.schema["number"].metadata == {"source": "remote"}
    assert result.arrow == arrow
    assert result.row_count == 2
    assert pa.ipc.open_stream(result.arrow).read_all().to_pylist() == rows
    with pytest.raises(FrozenInstanceError):
        result.row_count = 3  # type: ignore[misc]


@pytest.mark.parametrize("schema", [
    StructType([]), StructType([StructField("null", NullType())]),
    StructType([StructField("value", IntegerType(), False)]),
])
def test_empty_stream_preserves_schema(schema: StructType) -> None:
    result = decode_dataframe_result(payload(schema, stream(schema, []), 0), 1, 10_000)
    assert result.schema == schema
    table = pa.ipc.open_stream(result.arrow).read_all()
    assert table.schema == to_arrow_schema(schema)
    assert table.num_rows == 0


@pytest.mark.parametrize("data_type", [
    {"type": "udt", "pyClass": "not_imported.Never", "serializedClass": "malicious"},
    {"type": "udt", "class": "example.Class", "sqlType": "integer"},
    "variant", "calendarinterval", "interval year", "decimal(39,2)", "decimal(2,3)",
    {"type": "array", "elementType": {"type": "udt"}, "containsNull": True},
    {"type": "map", "keyType": "string", "valueType": {"type": "udt"},
     "valueContainsNull": True},
    {"type": "struct", "fields": [{"name": "nested", "type": {"type": "udt"},
                                  "nullable": True, "metadata": {}}]},
])
def test_unsupported_schemas_rejected_before_spark_parsing(
    monkeypatch: pytest.MonkeyPatch, data_type: Any,
) -> None:
    def forbidden(*args: Any, **kwargs: Any) -> Any:
        pytest.fail("Unsafe schema reached Spark's parser")

    monkeypatch.setattr(StructType, "fromJson", forbidden)
    schema = {"type": "struct", "fields": [
        {"name": "x", "type": data_type, "nullable": True, "metadata": {}},
    ]}
    with pytest.raises(FabricResultError, match="schema"):
        parse_schema(json.dumps(schema))


@pytest.mark.parametrize("text", [
    '{"type":"struct","type":"struct","fields":[]}',
    '{"type":"struct","fields":[{"name":"x","nullable":1,"metadata":{},"type":"long"}]}',
    '{"type":"struct","fields":[{"name":"x","nullable":true,"metadata":NaN,"type":"long"}]}',
    '{"type":"struct","fields":[{"name":"x","nullable":true,'
    '"metadata":{"__COLLATIONS":{}},"type":"string"}]}',
    '{"type":"struct","fields":[],"unexpected":1}',
    "null", "[]", "{}",
])
def test_malformed_schema(text: str) -> None:
    with pytest.raises(FabricResultError):
        parse_schema(text)


def test_schema_complexity_is_bounded() -> None:
    kind: Any = "integer"
    for _ in range(65):
        kind = {"type": "array", "elementType": kind, "containsNull": True}
    value = {"type": "struct", "fields": [
        {"name": "x", "type": kind, "nullable": True, "metadata": {}},
    ]}
    with pytest.raises(FabricResultError):
        parse_schema(json.dumps(value))


@pytest.mark.parametrize("change", [
    {"row_count": True}, {"row_count": -1}, {"row_count": 2}, {"row_count": 100},
    {"row_count": "1"}, {"arrow": "AA=A"}, {"arrow": "***"}, {"schema": {}},
    {"extra": 1},
])
def test_malformed_result_envelope(change: dict[str, Any]) -> None:
    schema = StructType([StructField("x", IntegerType())])
    value = json.loads(payload(schema, stream(schema, [{"x": 1}]), 1))
    value.update(change)
    with pytest.raises(FabricResultError):
        decode_dataframe_result(json.dumps(value), 10, 10_000)


@pytest.mark.parametrize("mutation", ["truncated", "eos", "trailing", "two_streams", "garbage"])
def test_incomplete_or_trailing_arrow_is_rejected(mutation: str) -> None:
    schema = StructType([StructField("x", IntegerType())])
    arrow = stream(schema, [{"x": 1}])
    arrow = {
        "truncated": arrow[:-9], "eos": arrow[:-8], "trailing": arrow + b"garbage",
        "two_streams": arrow + arrow, "garbage": b"garbage" + arrow[-8:],
    }[mutation]
    with pytest.raises(FabricResultError):
        decode_dataframe_result(payload(schema, arrow, 1), 10, 10_000)


def test_arrow_schema_must_match_full_spark_schema() -> None:
    expected = StructType([StructField("x", IntegerType(), False)])
    actual = StructType([StructField("x", LongType(), True)])
    with pytest.raises(FabricResultError):
        decode_dataframe_result(payload(expected, stream(actual, [{"x": 1}]), 1), 10, 10_000)


def test_schema_only_stream_is_not_a_complete_collect_result() -> None:
    schema = StructType([])
    output = pa.BufferOutputStream()
    with pa.ipc.new_stream(output, to_arrow_schema(schema)):
        pass
    with pytest.raises(FabricResultError):
        decode_dataframe_result(payload(schema, output.getvalue().to_pybytes(), 0), 1, 10_000)


def test_arrow_extensions_are_rejected_before_deserializing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    schema = StructType([StructField("x", LongType())])
    arrow_schema = pa.schema([pa.field("x", pa.int64(), metadata={
        b"ARROW:extension:name": b"untrusted.extension",
        b"ARROW:extension:metadata": b"untrusted",
    })])
    output = pa.BufferOutputStream()
    with pa.ipc.new_stream(output, arrow_schema) as writer:
        writer.write_table(pa.Table.from_pylist([{"x": 1}], schema=arrow_schema))

    def forbidden(*args: Any, **kwargs: Any) -> Any:
        pytest.fail("Untrusted extension reached Arrow's schema deserializer")

    monkeypatch.setattr(pa.ipc, "open_stream", forbidden)
    with pytest.raises(FabricResultError):
        decode_dataframe_result(
            payload(schema, output.getvalue().to_pybytes(), 1), 10, 10_000,
        )


def test_metadata_counts_toward_result_byte_budget() -> None:
    schema = StructType([StructField("x", IntegerType(), metadata={"large": "x" * 3000})])
    text = payload(schema, stream(schema, [{"x": 1}]), 1)
    with pytest.raises(FabricResultError):
        decode_dataframe_result(text, 10, len(text.encode()) - 1)
    assert decode_dataframe_result(text, 10, len(text.encode())).row_count == 1


def test_result_public_constructor() -> None:
    schema = StructType([])
    result = DataFrameResult(schema=schema, arrow=stream(schema, []), row_count=0)
    assert result.schema is schema


@pytest.mark.parametrize("number", ["1e400", "-1e400"])
def test_json_numeric_overflow_is_rejected(number: str) -> None:
    with pytest.raises(FabricResultError, match="remote result contains invalid JSON"):
        load_json('{"metadata": {"value": ' + number + "}}")
    assert load_json('{"value": 1e308}') == {"value": 1e308}


@pytest.mark.parametrize("difference", ["name", "nullable", "metadata"])
def test_arrow_schema_agreement_checks_more_than_datatypes(difference: str) -> None:
    expected = StructType([StructField("x", LongType(), False)])
    actual = StructType([StructField(
        "renamed" if difference == "name" else "x",
        LongType(),
        difference == "nullable",
        {"note": "unexpected"} if difference == "metadata" else {},
    )])
    arrow = stream(actual, [{actual.names[0]: 7}])
    if difference == "metadata":
        arrow_schema = to_arrow_schema(actual)
        arrow_schema = arrow_schema.set(0, arrow_schema.field(0).with_metadata({"note": "extra"}))
        output = pa.BufferOutputStream()
        with pa.ipc.new_stream(output, arrow_schema) as writer:
            writer.write_table(pa.Table.from_pylist([{"x": 7}], schema=arrow_schema))
        arrow = output.getvalue().to_pybytes()
    with pytest.raises(FabricResultError, match="remote typed result is invalid"):
        decode_dataframe_result(payload(expected, arrow, 1), 1, 10_000)


def test_compressed_batches_enforce_cumulative_decoded_bytes_and_rows() -> None:
    schema = StructType([StructField("x", LongType())])
    table = pa.Table.from_pylist([{"x": 7}] * 1000, schema=to_arrow_schema(schema))
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(
        sink, table.schema, options=pa.ipc.IpcWriteOptions(compression="zstd"),
    ) as writer:
        writer.write_table(table)
        writer.write_table(table)
    arrow = sink.getvalue().to_pybytes()
    text = payload(schema, arrow, 2000)
    decoded_size = 2 * table.nbytes
    assert len(text.encode()) < decoded_size - 1
    result = decode_dataframe_result(text, 2000, decoded_size)
    assert result.row_count == 2000
    assert pa.ipc.open_stream(result.arrow).read_all().column("x").to_pylist() == [7] * 2000
    with pytest.raises(FabricResultError, match="remote typed result is invalid"):
        decode_dataframe_result(text, 2000, decoded_size - 1)
    # Lie in the envelope so the cumulative stream count, not the header, exceeds the limit.
    with pytest.raises(FabricResultError, match="remote typed result is invalid"):
        decode_dataframe_result(payload(schema, arrow, 1999), 1999, decoded_size)
    with pytest.raises(FabricResultError, match="remote typed result is invalid"):
        decode_dataframe_result(payload(schema, arrow, 1999), 2000, decoded_size)


def test_schema_depth_limit_accepts_exact_boundary() -> None:
    kind: Any = "integer"
    for _ in range(63):
        kind = {"type": "array", "elementType": kind, "containsNull": True}
    schema = {"type": "struct", "fields": [
        {"name": "x", "type": kind, "nullable": True, "metadata": {}},
    ]}
    assert parse_schema(json.dumps(schema)).jsonValue() == schema
    schema["fields"][0]["type"] = {
        "type": "array", "elementType": kind, "containsNull": True,
    }
    with pytest.raises(FabricResultError, match="Spark schema is invalid or unsupported"):
        parse_schema(json.dumps(schema))


def test_schema_node_limit_accepts_exact_boundary() -> None:
    field = {"name": "x", "type": "long", "nullable": True, "metadata": {}}
    schema = {"type": "struct", "fields": [field] * 4095}
    assert len(parse_schema(json.dumps(schema)).fields) == 4095
    schema["fields"].append(field)
    with pytest.raises(FabricResultError, match="Spark schema is invalid or unsupported"):
        parse_schema(json.dumps(schema))
