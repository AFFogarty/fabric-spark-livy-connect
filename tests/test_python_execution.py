"""Pinned protocol and simulated remote-driver tests (no Spark/JVM or live Fabric)."""

import sys
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from pyspark import cloudpickle
from pyspark.sql import functions as F
from pyspark.sql.connect.proto import commands_pb2 as commands
from pyspark.sql.connect.proto import expressions_pb2 as expressions
from pyspark.sql.connect.proto import relations_pb2 as relations
from pyspark.sql.connect.session import SparkSession
from pyspark.sql.connect.types import pyspark_types_to_proto_types
from pyspark.sql.types import LongType, StructField, StructType
from test_bridge import LAKEHOUSE, WORKSPACE
from test_bridge_analytics import AnalyticsBackend

from fabric.spark.livy.connect.bridge import LocalBridge
from fabric.spark.livy.connect.config import FabricConfig
from fabric.spark.livy.connect.dataframe import (
    _Compiler,
    compile_dataframe,
    compile_python_udf_registration,
)
from fabric.spark.livy.connect.errors import UnsupportedOperationError
from fabric.spark.livy.connect.lifecycle import compile_view_command
from fabric.spark.livy.connect.python_execution import (
    PYTHON_CONTROLLED_ERRORS,
    PYTHON_PREAMBLE,
    validate_python_function,
)
from fabric.spark.livy.connect.writes import compile_write

VERSION = f"{sys.version_info.major}.{sys.version_info.minor}"
SCHEMA = StructType([StructField("id", LongType(), False, {"label": "identity"})])


def function(eval_type=100, *, schema=None, command=b"opaque trusted closure"):
    value = expressions.CommonInlineUserDefinedFunction(
        function_name="increment", deterministic=False,
    )
    value.python_udf.CopyFrom(expressions.PythonUDF(
        output_type=pyspark_types_to_proto_types(schema or LongType()),
        eval_type=eval_type, command=command, python_ver=VERSION,
    ))
    return value


def attribute(name):
    return expressions.Expression(
        unresolved_attribute=expressions.Expression.UnresolvedAttribute(
            unparsed_identifier=name,
        ),
    )


def source():
    return relations.Relation(range=relations.Range(start=0, end=2, step=1))


def project(value=None):
    value = value or function()
    value.arguments.append(attribute("id"))
    return relations.Relation(project=relations.Project(
        input=source(), expressions=[
            expressions.Expression(common_inline_user_defined_function=value),
        ],
    ))


def execute(preview, namespace):
    exec("\n".join((*preview.preamble, *preview.statements)), namespace)
    return eval(preview.result, namespace)


@pytest.fixture
def remote(monkeypatch):
    """Emulate only the remote API boundary; never deserialize actual pickle in tests."""
    import pyspark.sql
    import pyspark.sql.pandas.utils
    import pyspark.sql.udf

    events = []

    class Column:
        def __init__(self, value):
            self.value = value
            self._jc = self

        def alias(self, name):
            return Column(("alias", self.value, name))

    class Frame:
        columns = ["id"]

        def __init__(self, data=None, session=None):
            self.data = data
            self.sparkSession = session
            self._jdf = self
            self._jgd = self

        def __getitem__(self, key):
            return Column(key)

        def select(self, *args):
            if args == ("*",):
                return self
            return tuple(item.value for item in args)

        def groupBy(self, *keys):
            events.append(("keys", tuple(key.value for key in keys)))
            return self

        def mapInPandas(self, col, barrier, profile):
            events.append(("map", col.value, barrier, profile))
            return col.value

        mapInArrow = mapInPandas

        def flatMapGroupsInPandas(self, col):
            events.append(("group", col.value))
            return col.value

        flatMapGroupsInArrow = flatMapGroupsInPandas

        def flatMapCoGroupsInPandas(self, other, col):
            events.append(("cogroup", col.value))
            return col.value

        flatMapCoGroupsInArrow = flatMapCoGroupsInPandas

    def create_udf(fn, schema, eval_type, *, name, deterministic):
        events.append(("udf", schema.jsonValue(), eval_type, name, deterministic))
        if eval_type == 100:
            return lambda *cols, **kwargs: Column(fn(
                *[col.value for col in cols], **{key: col.value for key, col in kwargs.items()},
            ))
        return lambda *cols: Column(tuple(col.value for col in cols))

    loads = Mock(return_value=(lambda value: value + 1, LongType()))
    monkeypatch.setattr(cloudpickle, "loads", loads)
    monkeypatch.setattr(pyspark.sql.udf, "_create_udf", create_udf)
    monkeypatch.setattr(pyspark.sql, "DataFrame", Frame)
    monkeypatch.setattr(
        pyspark.sql.pandas.utils, "require_minimum_pandas_version",
        lambda: events.append("pandas"),
    )
    monkeypatch.setattr(
        pyspark.sql.pandas.utils, "require_minimum_pyarrow_version",
        lambda: events.append("arrow"),
    )
    namespace = {
        "spark": SimpleNamespace(range=lambda *a, **kw: Frame()),
        "_f": SimpleNamespace(col=lambda name: Column(7 if name == "id" else name)),
    }
    return namespace, events, loads


def test_disabled_never_deserializes(monkeypatch):
    loads = Mock(side_effect=AssertionError("must not deserialize locally"))
    monkeypatch.setattr(cloudpickle, "loads", loads)
    with pytest.raises(UnsupportedOperationError, match="allow_python_udfs=True"):
        compile_dataframe(project())
    loads.assert_not_called()


@pytest.mark.parametrize("eval_type", [100, 101, 200, 204])
def test_scalar_protocol_and_remote_semantics(remote, eval_type):
    namespace, events, loads = remote
    value = function(eval_type)
    preview = compile_dataframe(project(value), allow_python_udfs=True)
    loads.assert_not_called()
    result = execute(preview, namespace)
    assert result == ((8,) if eval_type == 100 else ((7,),))
    assert events[-1][-1] is False
    assert preview.runtime_compatibility
    if eval_type != 100:
        assert events[:2] == ["pandas", "arrow"]
    loads.assert_called_once()


@pytest.mark.parametrize("version", ["3.99", "2.7", "", "3.13.1"])
def test_python_version_validation(remote, version):
    namespace, _, loads = remote
    value = function()
    value.python_udf.python_ver = version
    if version == "3.99":
        preview = compile_dataframe(project(value), allow_python_udfs=True)
        with pytest.raises(ValueError, match="Fabric Python UDF Python version mismatch"):
            execute(preview, namespace)
    else:
        with pytest.raises(UnsupportedOperationError, match="major.minor"):
            compile_dataframe(project(value), allow_python_udfs=True)
    loads.assert_not_called()


@pytest.mark.parametrize("failure", ["spark", "cloudpickle", "pandas", "arrow"])
def test_runtime_dependencies_checked_before_deserialization(remote, monkeypatch, failure):
    import pyspark
    import pyspark.sql.pandas.utils

    namespace, _, loads = remote
    preview = compile_dataframe(project(function(200)), allow_python_udfs=True)
    if failure == "spark":
        monkeypatch.setattr(pyspark, "__version__", "3.5.5")
    elif failure == "cloudpickle":
        monkeypatch.setattr(cloudpickle, "__version__", "0.0.0")
    else:
        monkeypatch.setattr(
            pyspark.sql.pandas.utils,
            f"require_minimum_{'pyarrow' if failure == 'arrow' else failure}_version",
            Mock(side_effect=ImportError("required dependency missing")),
        )
    with pytest.raises(ValueError) as error:
        execute(preview, namespace)
    assert str(error.value) in PYTHON_CONTROLLED_ERRORS
    assert "required dependency missing" not in str(error.value)
    loads.assert_not_called()


def test_runtime_2_python_profile_accepts_spark_4_1(remote, monkeypatch):
    import pyspark

    namespace, _, loads = remote
    monkeypatch.setattr(pyspark, "__version__", "4.1.1")
    preview = compile_dataframe(project(function()), allow_python_udfs=True)
    assert execute(preview, namespace) == (8,)
    loads.assert_called_once()


@pytest.mark.parametrize("version", ["3.5.7", "4.0.1", "4.2.0", "unknown"])
def test_other_runtime_profiles_reject_before_deserialization(remote, monkeypatch, version):
    import pyspark

    namespace, _, loads = remote
    monkeypatch.setattr(pyspark, "__version__", version)
    preview = compile_dataframe(project(function()), allow_python_udfs=True)
    with pytest.raises(ValueError, match="Fabric Python UDF PySpark compatibility mismatch"):
        execute(preview, namespace)
    loads.assert_not_called()


@pytest.mark.parametrize("payload", [None, (42, LongType()), (lambda: 1, SCHEMA), (lambda: 1,)])
def test_remote_payload_shape_and_schema_match(remote, payload):
    namespace, _, loads = remote
    loads.return_value = payload
    preview = compile_dataframe(project(), allow_python_udfs=True)
    with pytest.raises(ValueError, match="payload shape invalid|return schema mismatch"):
        execute(preview, namespace)


def test_remote_user_failure_propagates_without_fallback(remote):
    namespace, _, loads = remote

    def fail(value):
        raise RuntimeError("user closure failed")

    loads.return_value = (fail, LongType())
    preview = compile_dataframe(project(), allow_python_udfs=True)
    with pytest.raises(RuntimeError, match="user closure failed"):
        execute(preview, namespace)
    loads.assert_called_once()


@pytest.mark.parametrize("eval_type", [0, 202, 203, 208, 211, 300])
def test_unsupported_eval_families(eval_type):
    with pytest.raises(UnsupportedOperationError, match="eval_type"):
        compile_dataframe(project(function(eval_type)), allow_python_udfs=True)


def test_payload_bounds_and_aggregate_budget():
    with pytest.raises(UnsupportedOperationError, match="max_python_udf_bytes=2"):
        compile_dataframe(project(), allow_python_udfs=True, max_python_udf_bytes=2)
    node = project(function(command=b"123"))
    node.project.expressions.add().CopyFrom(node.project.expressions[0])
    with pytest.raises(UnsupportedOperationError, match="Aggregate Python"):
        compile_dataframe(node, allow_python_udfs=True, max_python_udf_bytes=5)


def test_rejects_includes_distinct_udt_and_unknown_fields():
    for option in ("includes", "distinct", "udt", "unknown"):
        value = function()
        if option == "includes":
            value.python_udf.additional_includes.append("package.zip")
        elif option == "distinct":
            value.is_distinct = True
        elif option == "udt":
            value.python_udf.output_type.Clear()
            value.python_udf.output_type.udt.python_class = "Untrusted"
        else:
            value.MergeFromString(b"\xa0\x06\x01")
        with pytest.raises(UnsupportedOperationError):
            validate_python_function(value, allow_python_udfs=True)


@pytest.mark.parametrize("kind,eval_type", [
    ("map_partitions", 205), ("map_partitions", 207),
    ("group_map", 201), ("group_map", 209),
    ("co_group_map", 206), ("co_group_map", 210),
])
@pytest.mark.parametrize("empty_keys", [False, True])
def test_batch_preserves_arguments_keys_and_empty_grouping(remote, kind, eval_type, empty_keys):
    namespace, events, loads = remote
    loads.return_value = (lambda *args: args, SCHEMA)
    node = relations.Relation()
    batch = getattr(node, kind)
    batch.input.CopyFrom(source())
    batch.func.CopyFrom(function(eval_type, schema=SCHEMA))
    if kind == "co_group_map":
        batch.other.CopyFrom(source())
        if not empty_keys:
            batch.input_grouping_expressions.append(attribute("id"))
            batch.other_grouping_expressions.append(attribute("id"))
    else:
        batch.func.arguments.append(expressions.Expression(
            alias=expressions.Expression.Alias(expr=attribute("id"), name=["renamed"]),
        ))
        if kind == "group_map" and not empty_keys:
            batch.grouping_expressions.append(attribute("id"))
    preview = compile_dataframe(node, allow_python_udfs=True)
    result = execute(preview, namespace)
    assert result.data == (("id", "id") if kind == "co_group_map" else (("alias", 7, "renamed"),))
    assert events[2] == ("udf", SCHEMA.jsonValue(), eval_type, "increment", False)
    keys = [event[1] for event in events if isinstance(event, tuple) and event[0] == "keys"]
    assert keys == ([() if empty_keys else (7,)] * (
        2 if kind == "co_group_map" else 1 if kind == "group_map" else 0
    ))


def test_batch_options_and_schema_rejected():
    node = relations.Relation(map_partitions=relations.MapPartitions(
        input=source(), func=function(205, schema=SCHEMA), profile_id=1,
    ))
    with pytest.raises(UnsupportedOperationError, match="options"):
        compile_dataframe(node, allow_python_udfs=True)
    node.map_partitions.ClearField("profile_id")
    node.map_partitions.func.CopyFrom(function(205))
    with pytest.raises(UnsupportedOperationError, match="StructType"):
        compile_dataframe(node, allow_python_udfs=True)


def test_registered_udf_calls_use_owned_registry():
    node = relations.Relation(project=relations.Project(
        input=source(), expressions=[expressions.Expression(
            unresolved_function=expressions.Expression.UnresolvedFunction(
                function_name="increment", arguments=[attribute("id")],
            ),
        )],
    ))
    with pytest.raises(UnsupportedOperationError, match="function"):
        compile_dataframe(node, allow_python_udfs=True)
    preview = compile_dataframe(
        node, allow_python_udfs=True, registered_python_udfs=frozenset({"increment"}),
    )
    assert "_f.call_udf('increment'," in preview.statements[-1]


def test_cached_remote_relation_requires_exact_safe_owned_mapping():
    node = relations.Relation(
        cached_remote_relation=relations.CachedRemoteRelation(relation_id="owned-handle"),
    )
    variable = "_fabric_owned_" + "a" * 32
    with pytest.raises(UnsupportedOperationError, match="Unknown or released"):
        compile_dataframe(node)
    with pytest.raises(UnsupportedOperationError, match="Invalid owned"):
        compile_dataframe(node, remote_relations={"owned-handle": "spark.table('injected')"})
    preview = compile_dataframe(node, remote_relations={"owned-handle": variable})
    assert preview.statements == (f"_df0 = {variable}",)
    mapping = {"owned-handle": variable}
    compiler = _Compiler(remote_relations=mapping)
    mapping["owned-handle"] = "changed after snapshot"
    assert compiler.finish(compiler.relation(node, 0)).statements == (f"_df0 = {variable}",)


def test_return_schema_preserves_nested_nullability():
    from pyspark.sql.types import ArrayType, MapType, StringType

    schema = StructType([
        StructField("array", ArrayType(LongType(), False), False),
        StructField("map", MapType(StringType(), SCHEMA, False), True),
    ])
    value = validate_python_function(function(schema=schema), allow_python_udfs=True)
    import json

    assert json.loads(value.schema_json) == schema.jsonValue()


def test_payload_at_boundary_and_untrusted_pickle_not_loaded(monkeypatch):
    class Poison:
        def __reduce__(self):
            return eval, ("__import__('builtins').print('must never run')",)

    command = cloudpickle.dumps((Poison(), LongType()))
    loads = Mock(side_effect=AssertionError("client must not load closures"))
    monkeypatch.setattr(cloudpickle, "loads", loads)
    preview = compile_dataframe(
        project(function(command=command)), allow_python_udfs=True,
        max_python_udf_bytes=len(command),
    )
    assert preview.preamble
    loads.assert_not_called()


def test_registration_and_write_view_include_preamble():
    registration = commands.Command(register_function=function())
    preview = compile_python_udf_registration(registration, allow_python_udfs=True)
    assert "spark.udf.register('increment'" in preview.statements[-1]
    assert preview.preamble == PYTHON_PREAMBLE
    view = commands.Command(create_dataframe_view=commands.CreateDataFrameViewCommand(
        input=project(), name="python_view",
    ))
    compiled_view = compile_view_command(view, allow_python_udfs=True)
    assert compiled_view.statements[:2] == PYTHON_PREAMBLE
    write = commands.Command(write_operation=commands.WriteOperation(
        input=project(), source="parquet", path="Files/output", mode=1,
    ))
    compiled_write = compile_write(write, allow_python_udfs=True)
    assert compiled_write.statements[:2] == PYTHON_PREAMBLE
    assert compiled_write.runtime_compatibility


@pytest.fixture
def enabled(monkeypatch):
    backend = AnalyticsBackend()
    bridge = LocalBridge(
        backend, FabricConfig(WORKSPACE, LAKEHOUSE, allow_python_udfs=True),
    )
    spark = SparkSession(bridge.connection)
    monkeypatch.setattr(SparkSession._active_session, "session", spark, raising=False)
    try:
        yield spark, backend
    finally:
        spark.stop()
        bridge.close()


def test_public_scalar_udf_default_constructor_and_keyword_arguments(enabled, remote):
    spark, backend = enabled
    udf = F.udf(lambda value: value + 1, LongType()).asNondeterministic()
    spark.range(2).select(udf(value="id").alias("incremented")).collect()
    assert len(backend.plans) == 1
    preview = backend.plans[0]
    assert "**{'value':" in "\n".join(preview.statements)
    assert preview.preamble
    namespace, _, _ = remote
    assert execute(preview, namespace) == (("alias", 8, "incremented"),)


@pytest.mark.parametrize("family", ["scalar", "map", "group", "cogroup", "map_arrow",
                                         "group_arrow", "cogroup_arrow"])
def test_public_pandas_arrow_client_payloads(enabled, family):
    spark, backend = enabled
    df = spark.range(2)
    if family == "scalar":
        udf = F.pandas_udf(lambda series: series + 1, LongType())
        result = df.select(udf("id"))
    elif family == "map":
        result = df.mapInPandas(lambda batches: batches, SCHEMA)
    elif family == "map_arrow":
        result = df.mapInArrow(lambda batches: batches, SCHEMA)
    elif family == "group":
        result = df.groupBy("id").applyInPandas(lambda pdf: pdf, SCHEMA)
    elif family == "group_arrow":
        result = df.groupBy("id").applyInArrow(lambda table: table, SCHEMA)
    elif family == "cogroup":
        result = df.groupBy("id").cogroup(df.groupBy("id")).applyInPandas(
            lambda left, right: left, SCHEMA,
        )
    else:
        result = df.groupBy("id").cogroup(df.groupBy("id")).applyInArrow(
            lambda left, right: left, SCHEMA,
        )
    assert [row.id for row in result.collect()] == [1, 2]
    assert backend.plans[-1].preamble
    assert "pandas>=2.2" in backend.plans[-1].runtime_compatibility[0]
