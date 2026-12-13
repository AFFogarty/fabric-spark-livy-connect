import ast
import datetime
import json
from dataclasses import asdict
from decimal import Decimal
from unittest.mock import Mock

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest
from pyspark.sql.connect.proto import relations_pb2 as relations
from pyspark.sql.connect.session import SparkSession
from pyspark.sql.types import (
    ArrayType,
    BinaryType,
    BooleanType,
    ByteType,
    DateType,
    DayTimeIntervalType,
    DecimalType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    MapType,
    NullType,
    ShortType,
    StringType,
    StructType,
    TimestampNTZType,
    TimestampType,
    UserDefinedType,
)

from fabric.spark.livy.connect.config import FabricConfig
from fabric.spark.livy.connect.dataframe import compile_dataframe
from fabric.spark.livy.connect.errors import UnsupportedOperationError
from fabric.spark.livy.connect.local_data import validate_local_relation, validate_spark_schema
from fabric.spark.livy.connect.process_bridge import CredentialOptions, _decode_request
from fabric.spark.livy.connect.session import FabricSparkSession

WORKSPACE = "11111111-1111-4111-8111-111111111111"
LAKEHOUSE = "22222222-2222-4222-8222-222222222222"
CONFIGS = {
    "spark.sql.timestampType": "TIMESTAMP_LTZ",
    "spark.sql.session.timeZone": "UTC",
    "spark.sql.session.localRelationCacheThreshold": str(2**63 - 1),
    "spark.sql.session.localRelationChunkSizeRows": "10000",
    "spark.sql.session.localRelationChunkSizeBytes": "1048576",
    "spark.sql.session.localRelationBatchOfChunksSizeBytes": "1048576",
    "spark.sql.execution.pandas.convertToArrowArraySafely": "true",
    "spark.sql.execution.pandas.inferPandasDictAsMap": "false",
    "spark.sql.pyspark.inferNestedDictAsStruct.enabled": "false",
    "spark.sql.pyspark.legacy.inferArrayTypeFromFirstElement.enabled": "false",
    "spark.sql.pyspark.legacy.inferMapTypeFromFirstPair.enabled": "false",
    "spark.sql.execution.arrow.useLargeVarTypes": "false",
}


@pytest.fixture
def session(monkeypatch, offline_plan_client):
    spark = FabricSparkSession.__new__(FabricSparkSession)
    SparkSession.__init__(spark, "sc://localhost:1")
    offline_plan_client(spark)
    spark._fabric_config = FabricConfig(workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE)
    monkeypatch.setattr(spark.client, "get_config_dict", lambda *keys: CONFIGS.copy())
    monkeypatch.setattr(
        spark.client, "_analyze", Mock(side_effect=AssertionError("Network analysis")),
    )
    monkeypatch.setattr(
        spark.client, "cache_artifact", Mock(side_effect=AssertionError("Artifact upload")),
    )
    monkeypatch.setattr(
        spark.client, "cache_artifacts",
        Mock(side_effect=AssertionError("Chunked artifact upload")),
    )
    yield spark
    spark.client.close()


def plan(session, data, schema=None):
    return session.createDataFrame(data, schema)._plan.to_proto(session.client).root


def local(table, schema=None):
    relation = relations.Relation()
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    relation.local_relation.data = sink.getvalue().to_pybytes()
    if schema is not None:
        relation.local_relation.schema = schema
    return relation


def reconstruct(relation):
    program = compile_dataframe(relation)
    ast.parse("\n".join(program.statements))
    spark = Mock()
    namespace = {"spark": spark}
    exec("\n".join(program.statements), namespace)
    return spark.createDataFrame.call_args


@pytest.mark.parametrize(("data", "schema", "expected"), [
    ([(1, "x"), (2, None)], ["id", "text"], [(1, "x"), (2, None)]),
    ([{"id": 1, "text": "x"}], None, [(1, "x")]),
    ([1, 2], IntegerType(), [(1,), (2,)]),
    (pd.DataFrame({"id": [1, 2], "text": ["x", "y"]}), None, [(1, "x"), (2, "y")]),
    (np.array([[1, 2], [3, 4]], dtype=np.int32), ["a", "b"], [(1, 2), (3, 4)]),
    (np.array([1, 2], dtype=np.int32), StructType().add("n", DoubleType()), [(1.0,), (2.0,)]),
    (pa.table({"id": [1, 2], "text": ["x", "y"]}), None, [(1, "x"), (2, "y")]),
])
def test_real_oss_conversion_inputs(session, data, schema, expected):
    args = reconstruct(plan(session, data, schema))
    assert [tuple(row) for row in args.args[0]] == expected
    session.client.cache_artifact.assert_not_called()


def test_roundtrip_supported_types(session):
    schema = (
        StructType().add("null", NullType()).add("bool", BooleanType())
        .add("byte", ByteType()).add("short", ShortType()).add("int", IntegerType())
        .add("long", LongType()).add("float", FloatType()).add("double", DoubleType())
        .add("text", StringType()).add("binary", BinaryType()).add("date", DateType())
        .add("timestamp", TimestampType()).add("ntz", TimestampNTZType())
        .add("decimal", DecimalType(10, 3)).add("interval", DayTimeIntervalType())
        .add("array", ArrayType(IntegerType()))
        .add("map", MapType(StringType(), ArrayType(StringType())))
        .add("struct", StructType().add("nested", BinaryType()))
    )
    instant = datetime.datetime(2024, 1, 2, 3, 4, 5, 123456, datetime.UTC)
    walltime = instant.replace(tzinfo=None)
    values = (
        None, True, 12, 1234, 123456, 2**40, 1.25, 2.5, "☃", b"\x00\xff",
        datetime.date(2024, 1, 2), instant, walltime, Decimal("123.456"),
        datetime.timedelta(days=2, microseconds=3), [1, None], {"x": ["y", None]}, (b"abc",),
    )
    args = reconstruct(plan(session, [values], schema))
    restored = tuple(args.args[0][0])
    expected = list(values)
    expected[11] = instant.astimezone().replace(tzinfo=None)
    assert restored == tuple(expected)
    assert args.kwargs["schema"] == schema


@pytest.mark.parametrize("source", ["pandas", "arrow"])
def test_aware_timestamps_preserve_instant(session, source):
    instant = datetime.datetime(
        2024, 1, 2, 3, 4, 5, 123456,
        datetime.timezone(datetime.timedelta(hours=5, minutes=30)),
    )
    data = (
        pd.DataFrame({"instant": [instant]}) if source == "pandas"
        else pa.table({"instant": pa.array([instant], type=pa.timestamp("us", "Asia/Kolkata"))})
    )
    args = reconstruct(plan(session, data))
    assert args.args[0][0][0] == instant.astimezone().replace(tzinfo=None)
    assert isinstance(args.kwargs["schema"][0].dataType, TimestampType)


def test_numpy_timestamp_precision_uses_spark_microseconds(session):
    data = np.array(["2024-01-01T01:02:03.123456789"], dtype="datetime64[ns]")
    args = reconstruct(plan(session, data))
    assert args.args[0][0][0] == datetime.datetime(2024, 1, 1, 1, 2, 3, 123456)


@pytest.mark.parametrize("data", [[], pd.DataFrame(), np.array([])])
def test_explicit_empty_input(session, data):
    schema = StructType().add("id", IntegerType(), False)
    args = reconstruct(plan(session, data, schema))
    assert args.args[0] == []
    assert args.kwargs["schema"] == schema


def test_atomic_empty_input(session):
    args = reconstruct(plan(session, [], IntegerType()))
    assert args.args[0] == []
    assert args.kwargs["schema"] == StructType().add("value", IntegerType())


def test_ddl_uses_oss_analysis(session, monkeypatch):
    schema = StructType().add("id", IntegerType())
    analyze = Mock(return_value=Mock(parsed=schema))
    monkeypatch.setattr(session.client, "_analyze", analyze)
    reconstruct(plan(session, [(1,)], "id int"))
    analyze.assert_called_once_with(method="ddl_parse", ddl_string="id int")


def test_limits_are_exact_and_never_truncate(session):
    relation = plan(session, [(1,), (2,)], StructType().add("id", LongType()))
    size = len(relation.local_relation.data)
    compiled = compile_dataframe(relation, max_local_rows=2, max_local_bytes=size)
    assert compiled.result
    with pytest.raises(UnsupportedOperationError, match="max_local_rows"):
        compile_dataframe(relation, max_local_rows=1)
    with pytest.raises(UnsupportedOperationError, match="max_local_bytes"):
        compile_dataframe(relation, max_local_bytes=size - 1)


@pytest.mark.parametrize("generator", [False, True])
def test_session_rejects_rows_before_conversion(session, monkeypatch, generator):
    session._fabric_config = FabricConfig(
        workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE, max_local_rows=2,
    )
    convert = Mock(side_effect=AssertionError("Must reject before conversion"))
    monkeypatch.setattr(SparkSession, "createDataFrame", convert)
    values = iter([(1,), (2,), (3,)]) if generator else [(1,), (2,), (3,)]
    with pytest.raises(UnsupportedOperationError, match="max_local_rows=2"):
        session.createDataFrame(values)
    convert.assert_not_called()


def test_session_rejects_bytes_before_action(session):
    session._fabric_config = FabricConfig(
        workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE, max_local_bytes=128,
    )
    with pytest.raises(UnsupportedOperationError, match="max_local_bytes=128"):
        session.createDataFrame([("x" * 1000,)], ["text"])
    session.client.cache_artifact.assert_not_called()
    session.client._analyze.assert_not_called()


def test_cache_threshold_never_uploads(session, monkeypatch):
    monkeypatch.setattr(
        session.client, "get_config_dict",
        lambda *keys: {**CONFIGS, "spark.sql.session.localRelationCacheThreshold": "0"},
    )
    with pytest.raises(UnsupportedOperationError, match="artifact uploads"):
        session.createDataFrame([(1,)])
    session.client.cache_artifact.assert_not_called()
    session.client.cache_artifacts.assert_not_called()


def test_aggregate_limits_count_repeated_payloads():
    leaf = local(pa.table({"id": [1, 2]}))
    relation = relations.Relation()
    relation.join.left.CopyFrom(leaf)
    relation.join.right.CopyFrom(leaf)
    relation.join.join_type = relations.Join.JOIN_TYPE_CROSS
    with pytest.raises(UnsupportedOperationError, match="Aggregate.*max_local_rows"):
        compile_dataframe(relation, max_local_rows=3)
    with pytest.raises(UnsupportedOperationError, match="Aggregate.*max_local_bytes"):
        compile_dataframe(relation, max_local_bytes=len(leaf.local_relation.data) + 1)
    compile_dataframe(
        relation, max_local_rows=4, max_local_bytes=2 * len(leaf.local_relation.data),
    )


def test_large_local_payload_does_not_consume_nonlocal_plan_budget():
    relation = local(pa.table({"text": ["x" * 300_000]}))
    program = compile_dataframe(relation)
    assert len("\n".join(program.statements)) > 256_000
    relation.common.source_info = "x" * 256_001
    with pytest.raises(UnsupportedOperationError, match="nonlocal.*256 KB"):
        compile_dataframe(relation)


@pytest.mark.parametrize(
    "mutation", ["junk", "truncated", "trailing", "schema", "udt", "extension"],
)
def test_malformed_local_relations_rejected(mutation):
    relation = local(pa.table({"id": [1]}))
    if mutation == "junk":
        relation.local_relation.data = b"junk"
    elif mutation == "truncated":
        relation.local_relation.data = relation.local_relation.data[:-8]
    elif mutation == "trailing":
        relation.local_relation.data += relation.local_relation.data
    elif mutation == "schema":
        relation.local_relation.schema = (
            StructType().add("id", MapType(StringType(), LongType())).json()
        )
    elif mutation == "udt":
        relation.local_relation.schema = json.dumps({
            "type": "udt", "pyClass": "malicious.UDT", "serializedClass": "not-pickle",
        })
    else:
        schema = pa.schema([pa.field("id", pa.int64(), metadata={
            b"ARROW:extension:name": b"untrusted",
        })])
        relation = local(pa.Table.from_arrays([pa.array([1])], schema=schema))
    with pytest.raises(UnsupportedOperationError, match="invalid Arrow IPC"):
        compile_dataframe(relation)


def test_udt_rejected_before_oss_serialization(session):
    class UnsafeType(UserDefinedType):
        @classmethod
        def sqlType(cls):
            return StringType()

        @classmethod
        def module(cls):
            return __name__

        def serialize(self, obj):
            raise AssertionError("UDT serialization must not run")

        def jsonValue(self):
            raise AssertionError("UDT JSON/pickle serialization must not run")

    with pytest.raises(UnsupportedOperationError, match="schema/type"):
        session.createDataFrame([("x",)], StructType().add("x", UnsafeType()))
    class UnsafeValue:
        __UDT__ = UnsafeType()

    with pytest.raises(UnsupportedOperationError, match="schema/type"):
        session.createDataFrame([(UnsafeValue(),)])


def test_empty_ipc_stream_with_explicit_schema():
    table = pa.Table.from_arrays([pa.array([], type=pa.int64())], names=["id"])
    value = validate_local_relation(local(table).local_relation)
    assert value.rows == 0


@pytest.mark.parametrize("key", ["max_local_rows", "max_local_bytes"])
@pytest.mark.parametrize("value", [0, -1, True, 1.5, "100"])
def test_config_and_compiler_reject_invalid_limits(key, value):
    with pytest.raises(ValueError, match=key):
        FabricConfig(workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE, **{key: value})
    with pytest.raises(ValueError, match=key):
        compile_dataframe(local(pa.table({"id": [1]})), **{key: value})


def test_child_process_config_roundtrip_and_strict_types():
    config = FabricConfig(
        workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE, max_local_rows=7, max_local_bytes=8192,
    )
    message = {
        "version": 1, "config": asdict(config), "credentials": asdict(CredentialOptions()),
        "adapter_log_directory": None,
    }
    assert _decode_request(message)[0] == config
    message["config"]["max_local_rows"] = "7"
    with pytest.raises(ValueError):
        _decode_request(message)


@pytest.mark.parametrize("error_type", [RuntimeError, UnsupportedOperationError])
def test_schema_validation_preserves_unexpected_and_explicit_errors(monkeypatch, error_type):
    error = error_type("original error")
    monkeypatch.setattr(
        "fabric.spark.livy.connect.local_data.local_schema", Mock(side_effect=error),
    )
    with pytest.raises(error_type) as raised:
        validate_spark_schema(StructType().add("id", LongType()))
    assert raised.value is error


@pytest.mark.parametrize("error_type", [RuntimeError, UnsupportedOperationError])
def test_arrow_validation_preserves_unexpected_and_explicit_errors(monkeypatch, error_type):
    error = error_type("original error")
    monkeypatch.setattr(
        "fabric.spark.livy.connect.local_data.from_arrow_schema", Mock(side_effect=error),
    )
    with pytest.raises(error_type) as raised:
        validate_local_relation(local(pa.table({"id": [1]})).local_relation)
    assert raised.value is error


def test_unsupported_arrow_type_is_an_explicit_local_error():
    table = pa.table({"time": pa.array([1], type=pa.time64("us"))})
    with pytest.raises(UnsupportedOperationError, match="unsupported types"):
        validate_local_relation(local(table).local_relation)


@pytest.mark.parametrize("container", ["struct", "array", "map"])
def test_nested_duplicate_schema_names_rejected_before_oss_conversion(
    session, monkeypatch, container,
):
    nested = StructType().add("x", LongType()).add("x", LongType())
    datatype = (
        ArrayType(nested) if container == "array"
        else MapType(StringType(), nested) if container == "map"
        else nested
    )
    convert = Mock(side_effect=AssertionError("Must reject before conversion"))
    monkeypatch.setattr(SparkSession, "createDataFrame", convert)
    with pytest.raises(UnsupportedOperationError, match="Nested duplicate struct field names"):
        session.createDataFrame([], StructType().add("nested", datatype))
    convert.assert_not_called()


def test_nested_duplicate_arrow_names_rejected_before_remote_code():
    nested = pa.StructArray.from_arrays([pa.array([1]), pa.array([2])], names=["x", "x"])
    relation = local(pa.Table.from_arrays([nested], names=["nested"]))
    with pytest.raises(UnsupportedOperationError, match="Nested duplicate struct field names"):
        compile_dataframe(relation)


def test_top_level_duplicate_names_preserve_values(session):
    schema = StructType().add("x", LongType()).add("x", LongType())
    args = reconstruct(plan(session, [(1, 2)], schema))
    assert tuple(args.args[0][0]) == (1, 2)
    assert args.kwargs["schema"].names == ["x", "x"]


def test_explicit_schema_renames_and_casts_columns_positionally():
    relation = local(
        pa.table({"b": [127, -128], "a": [2, 3]}),
        StructType().add("a", ByteType()).add("b", DoubleType()).json(),
    )
    value = validate_local_relation(relation.local_relation)
    table = pa.ipc.open_stream(value.arrow).read_all()
    assert table.column_names == ["a", "b"]
    assert table.column("a").type == pa.int8()
    assert table.column("b").type == pa.float64()
    assert table.to_pylist() == [{"a": 127, "b": 2.0}, {"a": -128, "b": 3.0}]


@pytest.mark.parametrize("number", [-129, 128])
def test_local_checked_cast_rejects_one_past_narrow_integer_bounds(number):
    relation = local(
        pa.table({"x": [number]}), StructType().add("x", ByteType()).json(),
    )
    with pytest.raises(UnsupportedOperationError, match="incompatible schema"):
        validate_local_relation(relation.local_relation)


def test_local_schema_width_cannot_drop_input_columns():
    relation = local(
        pa.table({"x": [1], "y": [2]}), StructType().add("x", LongType()).json(),
    )
    with pytest.raises(UnsupportedOperationError, match="incompatible schema"):
        validate_local_relation(relation.local_relation)


def test_absent_local_payload_is_distinct_from_explicitly_empty_ipc():
    schema = StructType().add("x", LongType(), False)
    relation = relations.LocalRelation(schema=schema.json())
    value = validate_local_relation(relation)
    assert (value.rows, value.input_bytes, value.arrow, value.schema) == (0, 0, b"", schema)
    relation.data = b""
    assert relation.HasField("data")
    with pytest.raises(UnsupportedOperationError, match="invalid Arrow IPC"):
        validate_local_relation(relation)


def test_compressed_local_batches_check_decoded_and_normalized_limits():
    table = pa.table({"x": [7] * 1000})
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(
        sink, table.schema, options=pa.ipc.IpcWriteOptions(compression="zstd"),
    ) as writer:
        writer.write_table(table)
        writer.write_table(table)
    relation = relations.LocalRelation(data=sink.getvalue().to_pybytes())
    value = validate_local_relation(relation, max_local_rows=2000)
    assert value.rows == 2000
    assert pa.ipc.open_stream(value.arrow).read_all().column("x").to_pylist() == [7] * 2000
    decoded_size = table.nbytes * 2
    assert len(relation.data) < decoded_size - 1 < len(value.arrow) - 1
    with pytest.raises(UnsupportedOperationError, match="Decoded local data exceeds"):
        validate_local_relation(relation, max_local_bytes=decoded_size - 1)
    with pytest.raises(UnsupportedOperationError, match="Normalized local data exceeds"):
        validate_local_relation(relation, max_local_bytes=len(value.arrow) - 1)
    assert validate_local_relation(
        relation, max_local_rows=2000, max_local_bytes=len(value.arrow),
    ) == value
    with pytest.raises(UnsupportedOperationError, match="max_local_rows=1999"):
        validate_local_relation(relation, max_local_rows=1999)
