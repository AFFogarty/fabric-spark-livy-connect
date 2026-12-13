"""Offline native reader contracts from real pyspark-client 4.1.1 plans."""

import ast
import json
from collections.abc import Callable, Iterator
from typing import Any, cast

import pytest
from google.protobuf.message import Message
from pyspark.sql import DataFrame
from pyspark.sql.connect import functions as F
from pyspark.sql.connect.dataframe import DataFrame as ConnectDataFrame
from pyspark.sql.connect.proto import relations_pb2 as relations
from pyspark.sql.connect.session import SparkSession
from pyspark.sql.types import (
    ArrayType,
    IntegerType,
    MapType,
    StringType,
    StructField,
    StructType,
)

from fabric.spark.livy.connect.dataframe import DataFramePreview, compile_dataframe
from fabric.spark.livy.connect.errors import UnsupportedOperationError


@pytest.fixture
def spark(
    monkeypatch: pytest.MonkeyPatch, offline_plan_client: Callable[[SparkSession], None],
) -> Iterator[SparkSession]:
    session = SparkSession("sc://localhost:1")
    offline_plan_client(session)
    monkeypatch.setattr(session, "is_mock_session", True, raising=False)

    def no_network(*args: Any, **kwargs: Any) -> Any:
        pytest.fail("Reader compiler tests must not issue live requests")

    monkeypatch.setattr(session.client, "_analyze", no_network)
    monkeypatch.setattr(session.client, "_execute", no_network)
    monkeypatch.setattr(session.client, "_execute_and_fetch", no_network)
    try:
        yield session
    finally:
        session.client.close()


def plan(frame: DataFrame) -> relations.Relation:
    connect = cast(ConnectDataFrame, frame)
    return connect._plan.to_proto(connect._session.client).root


def replay(spark: SparkSession, frame: DataFrame) -> DataFramePreview:
    original = plan(frame)
    program = compile_dataframe(original)
    source = "\n".join(program.statements)
    ast.parse(source)
    namespace: dict[str, Any] = {"spark": spark, "_f": F}
    exec(compile(source, "<generated-file-reader>", "exec"), namespace)
    result = plan(namespace[program.result])
    assert result.read == original.read
    compile_dataframe(result)
    return program


@pytest.mark.parametrize("format", ["csv", "json", "parquet", "text"])
def test_native_readers_inference_defaults(spark: SparkSession, format: str) -> None:
    frame = getattr(spark.read, format)("Files/input")
    payload = plan(frame).read.data_source
    assert payload.format == format
    assert payload.HasField("schema") and payload.schema == ""
    assert list(payload.paths) == ["Files/input"]
    assert dict(payload.options) == ({"wholetext": "false"} if format == "text" else {})
    program = replay(spark, frame)
    option = ".options(**{'wholetext': 'false'})" if format == "text" else ""
    assert program.statements == (
        f"_df0 = spark.read.format({format!r}){option}.load(['Files/input'])",
    )
    assert ".schema(" not in program.statements[0]


@pytest.mark.parametrize("format", ["csv", "json", "parquet", "text", "CSV", "Parquet"])
def test_format_load_multiple_paths_and_string_options(
    spark: SparkSession, format: str,
) -> None:
    paths = ["Files/a", "abfss://container@account.dfs.core.windows.net/b"]
    frame = (
        spark.read.format(format)
        .option("mergeSchema", True)
        .options(samplingRatio=0.25, header=False, maxColumns=12)
        .load(paths)
    )
    assert dict(plan(frame).read.data_source.options) == {
        "mergeSchema": "true", "samplingRatio": "0.25", "header": "false", "maxColumns": "12",
    }
    program = replay(spark, frame)
    assert program.statements == (
        f"_df0 = spark.read.format({format!r}).options(**"
        "{'header': 'false', 'maxColumns': '12', 'mergeSchema': 'true', "
        f"'samplingRatio': '0.25'}}).load({paths!r})",
    )


@pytest.mark.parametrize(
    "make",
    [
        lambda s, p: s.read.csv(p, header=True, inferSchema=True, sep="|"),
        lambda s, p: s.read.json(p, multiLine=True, allowComments=True, samplingRatio=0.5),
        lambda s, p: s.read.parquet(*p, mergeSchema=True, recursiveFileLookup=True),
        lambda s, p: s.read.text(p, wholetext=True, lineSep="\r\n"),
    ],
)
def test_native_method_options_and_multiple_paths(
    spark: SparkSession, make: Callable[[SparkSession, list[str]], DataFrame],
) -> None:
    frame = make(spark, ["Files/a", "Files/b"])
    assert list(plan(frame).read.data_source.paths) == ["Files/a", "Files/b"]
    replay(spark, frame)


@pytest.mark.parametrize("format", ["csv", "json", "parquet", "text"])
def test_ddl_schema_is_passed_to_native_parser(spark: SparkSession, format: str) -> None:
    ddl = "`unusual name` STRING, n INT, nested STRUCT<x: ARRAY<DECIMAL(12,2)>>"
    frame = spark.read.format(format).schema(ddl).load("Files/data")
    program = replay(spark, frame)
    assert program.statements == (
        f"_df0 = spark.read.format({format!r}).schema({ddl!r}).load(['Files/data'])",
    )


def test_json_struct_schema_preserves_nested_metadata_and_nullability(
    spark: SparkSession,
) -> None:
    schema = StructType([
        StructField("id", IntegerType(), False, {"description": "a", "nested": {"flag": True}}),
        StructField("array", ArrayType(StringType(), False), False),
        StructField("map", MapType(StringType(), IntegerType(), False), True),
        StructField("struct", StructType([StructField("x", StringType(), False)]), True),
    ])
    frame = spark.read.schema(schema).json("Files/input")
    program = replay(spark, frame)
    assert program.statements == (
        "from pyspark.sql.types import StructType as _ReaderStructType",
        "_df1 = spark.read.format('json').schema("
        f"_ReaderStructType.fromJson({schema.jsonValue()!r})).load(['Files/input'])",
    )


def test_schema_import_once_and_readers_compose(spark: SparkSession) -> None:
    schema = StructType([StructField("x", IntegerType())])
    left = spark.read.schema(schema).csv("Files/a")
    right = spark.read.schema(schema).csv("Files/b")
    frame = left.union(right).where(F.col("x") > 1).select("x").limit(2)
    program = compile_dataframe(plan(frame))
    assert program.statements.count(
        "from pyspark.sql.types import StructType as _ReaderStructType"
    ) == 1
    namespace: dict[str, Any] = {"spark": spark, "_f": F}
    exec("\n".join(program.statements), namespace)
    compile_dataframe(plan(namespace[program.result]))
    assert ".union(" in program.statements[3]
    assert program.statements[-1].endswith(".limit(2)")


def test_path_option_and_load_keyword_arguments(spark: SparkSession) -> None:
    frame = spark.read.load(format="csv", schema="x INT", path="Files/a", header=True)
    assert ".schema('x INT').options(**{'header': 'true'}).load(['Files/a'])" in (
        replay(spark, frame).statements[0]
    )
    frame = spark.read.format("json").option("PaTh", "Files/a").load()
    assert replay(spark, frame).statements == (
        "_df0 = spark.read.format('json').options(**{'PaTh': 'Files/a'}).load()",
    )


@pytest.mark.parametrize(
    "path",
    [
        "Files/part-*", "../Files/input", "/lakehouse/default/Files/input",
        "abfss://c@h/data", "s3a://bucket/data", "hdfs://cluster/data",
        "Files/x'); raise RuntimeError('injection'); #\n\u2603",
    ],
)
def test_paths_remain_remote_data(spark: SparkSession, path: str) -> None:
    replay(spark, spark.read.csv(path))


def test_arbitrary_native_options_and_schema_are_inert_strings(spark: SparkSession) -> None:
    value = "x'); raise RuntimeError('injection'); #\n\\\""
    frame = spark.read.schema(value).options(**{value: value}).csv("Files/input")
    replay(spark, frame)


@pytest.mark.parametrize("format", [None, "", "jdbc", "delta", "orc", "avro", "custom.Provider"])
def test_unknown_or_implicit_providers_fail_closed(
    spark: SparkSession, format: str | None,
) -> None:
    with pytest.raises(UnsupportedOperationError, match="explicit"):
        compile_dataframe(plan(spark.read.load("Files/a", format=format)))


@pytest.mark.parametrize("format", ["csv", "json", "parquet", "text"])
def test_streaming_readers_fail_closed(spark: SparkSession, format: str) -> None:
    frame = spark.readStream.format(format).load("Files/a")
    with pytest.raises(UnsupportedOperationError, match="Streaming"):
        compile_dataframe(plan(frame))


@pytest.mark.parametrize(
    "path",
    [
        "", " ", "Files/\x00x", "file:///data", "FILE:/data", "local:/data",
        "C:\\data", "C:/data", "C:data", "\\\\server\\share\\data", "\\data", "~/data",
    ],
)
@pytest.mark.parametrize("option", [False, True])
def test_invalid_or_explicit_local_paths_rejected(
    spark: SparkSession, path: str, option: bool,
) -> None:
    reader = spark.read.format("json")
    frame = reader.option("path", path).load() if option else reader.load(path)
    with pytest.raises(UnsupportedOperationError, match="path"):
        compile_dataframe(plan(frame))


@pytest.mark.parametrize(
    "make",
    [
        lambda s: s.read.format("csv").load(),
        lambda s: s.read.parquet(),
        lambda s: s.read.csv([]),
        lambda s: s.read.format("json").option("paths", '["Files/a"]').load(),
        lambda s: s.read.option("path", "Files/a").csv("Files/b"),
        lambda s: s.read.options(header=True, HEADER=False).csv("Files/a"),
    ],
)
def test_ambiguous_or_missing_paths_options_rejected(
    spark: SparkSession, make: Callable[[SparkSession], DataFrame],
) -> None:
    with pytest.raises(UnsupportedOperationError):
        compile_dataframe(plan(make(spark)))


def test_jdbc_and_predicates_fail_closed(spark: SparkSession) -> None:
    jdbc = spark.read.jdbc("jdbc:unsupported:test", "table", predicates=["id > 0"])
    with pytest.raises(UnsupportedOperationError):
        compile_dataframe(plan(jdbc))
    relation = plan(spark.read.csv("Files/a"))
    relation.read.data_source.predicates.append("id > 0")
    with pytest.raises(UnsupportedOperationError, match="predicates"):
        compile_dataframe(relation)


@pytest.mark.parametrize("location", ["relation", "read", "data_source"])
def test_unknown_protobuf_options_fail_closed(spark: SparkSession, location: str) -> None:
    relation = plan(spark.read.csv("Files/a"))
    targets: dict[str, Message] = {
        "relation": relation, "read": relation.read, "data_source": relation.read.data_source,
    }
    target = targets[location]
    target.MergeFromString(b"\xa0\x06\x01")  # Unknown field 100, varint 1.
    with pytest.raises(UnsupportedOperationError, match="Unknown fields"):
        compile_dataframe(relation)


@pytest.mark.parametrize(
    "schema",
    [
        '{"type":"udt","pyClass":"evil.Type","serializedClass":"payload"}',
        '{"type":"struct","fields":[],"unknown":1}',
        '{"type":"struct","type":"struct","fields":[]}',
        '{"type":"struct","fields":[{"name":"x","type":"udt","nullable":true,"metadata":{}}]}',
        '{"type":"struct","fields":[',
        '"integer"',
        "[]",
    ],
)
def test_untrusted_json_schemas_fail_closed(spark: SparkSession, schema: str) -> None:
    with pytest.raises(UnsupportedOperationError, match="JSON schema"):
        compile_dataframe(plan(spark.read.schema(schema).json("Files/a")))


def test_schema_depth_budget(spark: SparkSession) -> None:
    nested: Any = "string"
    for _ in range(65):
        nested = {"type": "array", "elementType": nested, "containsNull": True}
    schema = json.dumps({
        "type": "struct",
        "fields": [{"name": "x", "type": nested, "nullable": True, "metadata": {}}],
    })
    with pytest.raises(UnsupportedOperationError, match="JSON schema"):
        compile_dataframe(plan(spark.read.schema(schema).json("Files/a")))


def test_nonlocal_protocol_budget_exact_boundary(spark: SparkSession) -> None:
    relation = plan(spark.read.csv("Files/a"))
    relation.common.source_info = "x" * 255_900
    for _ in range(3):
        relation.common.source_info += "x" * (256_000 - relation.ByteSize())
    assert relation.ByteSize() == 256_000
    compile_dataframe(relation)
    relation.common.source_info += "x"
    with pytest.raises(UnsupportedOperationError, match="nonlocal.*256 KB"):
        compile_dataframe(relation)


def test_generated_source_budget_exact_boundary(spark: SparkSession) -> None:
    relation = plan(spark.read.csv("Files/a"))
    baseline = compile_dataframe(relation)
    size = sum(len(line.encode()) + 1 for line in baseline.statements)
    relation.read.data_source.paths[0] += "x" * (256_000 - size)
    program = compile_dataframe(relation)
    assert sum(len(line.encode()) + 1 for line in program.statements) == 256_000
    relation.read.data_source.paths[0] += "x"
    with pytest.raises(UnsupportedOperationError, match="generated.*256 KB"):
        compile_dataframe(relation)


def test_escaping_expansion_and_many_paths_share_budget(spark: SparkSession) -> None:
    relation = plan(spark.read.csv("Files/" + "\x01" * 64_000))
    assert relation.ByteSize() < 256_000
    with pytest.raises(UnsupportedOperationError, match="generated.*256 KB"):
        compile_dataframe(relation)
    frame = spark.read.parquet(*["Files/a", "Files/b"] * 2_000)
    assert len(plan(frame).read.data_source.paths) == 4_000
    replay(spark, frame)


def test_named_table_payload_unchanged(spark: SparkSession) -> None:
    frame = spark.read.table("sf1.store_sales")
    assert replay(spark, frame).statements == ("_df0 = spark.table('sf1.store_sales')",)
    with pytest.raises(UnsupportedOperationError, match="option"):
        compile_dataframe(plan(spark.read.option("mergeSchema", "true").table("table")))


@pytest.mark.parametrize("options", [
    {"versionAsOf": "0"}, {"VERSIONASOF": "9223372036854775807"},
    {"timestampAsOf": "2026-10-07 04:00:00"},
    {"TIMESTAMPASOF": "2026-10-07T04:00:00.123456+05:30"},
    {"timestampAsOf": "2026-10-07T04:00:00Z"},
    {"timestampAsOf": "2026-10-07"},
])
def test_named_table_time_travel_replays_native_options(
    spark: SparkSession, options: dict[str, str],
) -> None:
    name = "lake.`schema.with.dot`.`t``quoted`"
    frame = spark.read.options(**options).table(name)
    original = plan(frame)
    before = original.SerializeToString(deterministic=True)
    program = replay(spark, frame)
    assert program.statements == (
        f"_df0 = spark.read.options(**{options!r}).table({name!r})",
    )
    assert original.SerializeToString(deterministic=True) == before


@pytest.mark.parametrize("options", [
    {"versionAsOf": "-1"}, {"versionAsOf": "1.0"}, {"versionAsOf": "true"},
    {"versionAsOf": ""}, {"versionAsOf": " 1"}, {"versionAsOf": "+1"},
    {"versionAsOf": "01"}, {"versionAsOf": "\u0661"},
    {"versionAsOf": "9223372036854775808"}, {"versionAsOf": "1" * 300},
    {"versionAsOf": "0", "VERSIONASOF": "0"},
    {"versionAsOf": "0", "timestampAsOf": "2026-10-07"},
    {"TIMESTAMPASOF": "2026-10-07", "timestampAsOf": "2026-10-07"},
    {"timestampAsOf": ""}, {"timestampAsOf": "yesterday"},
    {"timestampAsOf": "2026-02-30"}, {"timestampAsOf": "2026-10-07 25:00:00"},
    {"timestampAsOf": "2026-10-07T04:00:00+24:00"},
    {"timestampAsOf": "2026-10-07T04:00:00+01:99"},
    {"timestampAsOf": "2026-10-07T04:00:00.1234567"},
    {"timestampAsOf": "2026-10-07 04:00:00\x00"},
    {"timestampAsOf": "2026-10-07'; DROP TABLE t; --"},
    {"timestampAsOf": "x" * 300}, {"path": "Files/x"},
    {"readChangeFeed": "true"}, {"format": "delta"}, {"mergeSchema": "true"},
])
def test_named_table_time_travel_invalid_options_fail_closed(
    spark: SparkSession, options: dict[str, str],
) -> None:
    with pytest.raises(UnsupportedOperationError):
        compile_dataframe(plan(spark.read.options(**options).table("dbo.t")))


def test_time_travel_sources_keep_distinct_bound_columns(spark: SparkSession) -> None:
    left = spark.read.option("versionAsOf", 0).table("dbo.t")
    right = spark.read.option("versionAsOf", 1).table("dbo.t")
    frame = left.join(right, left["id"] == right["id"]).select(left["id"], right["id"])
    program = compile_dataframe(plan(frame))
    source = "\n".join(program.statements)
    assert "spark.read.options(**{'versionAsOf': '0'}).table('dbo.t')" in source
    assert "spark.read.options(**{'versionAsOf': '1'}).table('dbo.t')" in source
    assert "_df0['id']" in source and "_df1['id']" in source
    namespace: dict[str, Any] = {"spark": spark, "_f": F}
    exec(source, namespace)
    compile_dataframe(plan(namespace[program.result]))


def test_time_travel_named_table_preserves_protocol_and_size_guards(
    spark: SparkSession,
) -> None:
    relation = plan(spark.read.option("versionAsOf", 0).table("dbo.t"))
    unknown = relations.Relation()
    unknown.CopyFrom(relation)
    unknown.read.named_table.MergeFromString(b"\xa0\x06\x01")
    with pytest.raises(UnsupportedOperationError, match="Unknown fields"):
        compile_dataframe(unknown)
    relation.read.is_streaming = True
    with pytest.raises(UnsupportedOperationError, match="Streaming"):
        compile_dataframe(relation)
    relation.read.is_streaming = False
    relation.read.named_table.unparsed_identifier = "x" * 256_000
    with pytest.raises(UnsupportedOperationError, match="256 KB"):
        compile_dataframe(relation)
