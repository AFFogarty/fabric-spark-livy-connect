import ast
import json
import runpy
import threading
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path
from unittest.mock import Mock

import pyarrow as pa
import pytest
from pyspark.errors import PySparkException
from pyspark.ml.feature import Binarizer, RegexTokenizer, StopWordsRemover, Tokenizer
from pyspark.sql.connect import proto as pb
from pyspark.sql.connect.session import SparkSession
from pyspark.sql.types import ArrayType, StringType, StructField, StructType
from test_bridge import LAKEHOUSE, WORKSPACE
from test_bridge_analytics import AnalyticsBackend

from fabric.spark.livy.connect.bridge import LocalBridge
from fabric.spark.livy.connect.config import FabricConfig
from fabric.spark.livy.connect.dataframe import compile_dataframe
from fabric.spark.livy.connect.errors import FabricResultError, UnsupportedOperationError
from fabric.spark.livy.connect.ml import (
    MlHelper,
    compile_ml_helper,
    compile_stateless_ml,
    ml_helper_result,
)


@dataclass
class MlBackend(AnalyticsBackend):
    helpers: list[MlHelper] = field(default_factory=list)

    def execute_ml_helper(self, plan: MlHelper) -> str:
        self.helpers.append(plan)
        return json.dumps("en_US" if plan.result_kind == "string" else ["a", "the"])


@pytest.fixture
def ml_session(monkeypatch: pytest.MonkeyPatch) -> Iterator[tuple[SparkSession, MlBackend]]:
    monkeypatch.setenv("SPARK_CONNECT_MODE_ENABLED", "1")
    monkeypatch.setattr(SparkSession, "_default_session", None)
    monkeypatch.setattr(SparkSession, "_active_session", threading.local())
    backend = MlBackend()
    bridge = LocalBridge(backend, FabricConfig(WORKSPACE, LAKEHOUSE))
    spark = SparkSession(bridge.connection)
    SparkSession._set_default_and_active_session(spark)
    try:
        yield spark, backend
    finally:
        spark.stop()
        bridge.close()


def _node(name: str = "Tokenizer") -> pb.MlRelation:
    node = pb.MlRelation()
    node.transform.transformer.CopyFrom(
        pb.MlOperator(
            name=f"org.apache.spark.ml.feature.{name}",
            uid="test_uid",
            type=pb.MlOperator.OPERATOR_TYPE_TRANSFORMER,
        )
    )
    node.transform.input.read.named_table.unparsed_identifier = "t"
    node.transform.params.params["inputCol"].string = "text"
    return node


def _helper(method: str, language: str | None = None) -> pb.MlCommand:
    command = pb.MlCommand()
    command.fetch.obj_ref.id = "______ML_CONNECT_HELPER______"
    item = command.fetch.methods.add(method=method)
    if language is not None:
        item.args.add().param.string = language
    return command


@pytest.mark.parametrize("transformer", [Tokenizer, RegexTokenizer, Binarizer])
def test_standard_client_transform_and_schema(ml_session, transformer) -> None:
    spark, backend = ml_session
    operation = transformer(inputCol="text", outputCol="result")
    transformed = operation.transform(spark.table("t"))
    assert not backend.plans
    assert transformed.schema == backend.schema
    assert transformed.collect()
    code = "\n".join(backend.plans[-1].statements)
    assert transformer.__name__ in code
    assert operation.uid in code
    ast.parse(code)


def test_stop_words_constructor_and_composition(ml_session) -> None:
    spark, backend = ml_session
    tokens = Tokenizer(inputCol="text", outputCol="tokens").transform(spark.table("t"))
    remover = StopWordsRemover(inputCol="tokens", outputCol="filtered")
    assert remover.getLocale() == "en_US"
    assert remover.getStopWords() == ["a", "the"]
    assert len(backend.helpers) == 2
    backend.schema = StructType(
        [
            StructField("filtered", ArrayType(StringType(), True), True),
        ]
    )
    backend.table = pa.table(
        {"filtered": [["hello"], [], None]},
        schema=pa.schema(
            [
                ("filtered", pa.list_(pa.string())),
            ]
        ),
    )
    result = remover.transform(tokens).select("filtered")
    assert result.schema == backend.schema
    assert [row.filtered for row in result.collect()] == [["hello"], [], None]
    code = "\n".join(backend.plans[-1].statements)
    assert code.index(".Tokenizer(") < code.index(".StopWordsRemover(")


def test_generated_example_uses_only_supported_plans(ml_session) -> None:
    spark, backend = ml_session
    example = Path(__file__).resolve().parents[1] / "examples" / "stateless_ml.py"
    runpy.run_path(str(example))["run_stateless_ml"](spark)
    assert len(backend.helpers) == 2


def test_client_parameters_and_default_output_uid(ml_session) -> None:
    spark, _ = ml_session
    operation = RegexTokenizer(inputCol="text", minTokenLength=0, pattern="", toLowercase=False)
    result = operation.transform(spark.table("t"))
    code = "\n".join(compile_dataframe(result._plan.to_proto(spark.client).root).statements)
    assert repr(operation.getOutputCol()) in code
    assert "'pattern': ''" in code
    assert "'minTokenLength': 0" in code
    assert "'toLowercase': False" in code


def test_standard_multiple_column_parameters(ml_session) -> None:
    spark, _ = ml_session
    operation = Binarizer(inputCols=["a", "b"], outputCols=["aa", "bb"], thresholds=[1.0, -2.0])
    result = operation.transform(spark.table("t"))
    code = "\n".join(compile_dataframe(result._plan.to_proto(spark.client).root).statements)
    assert "'thresholds': [1.0, -2.0]" in code
    assert "'outputCol':" not in code


def test_generated_expression_preserves_parameters_as_data(monkeypatch: pytest.MonkeyPatch) -> None:
    node = _node("RegexTokenizer")
    payload = "x'); raise RuntimeError('not source'); #"
    node.transform.params.params["pattern"].string = payload
    transformer = Mock()
    instance = transformer.return_value
    instance._resetUid.return_value = instance
    instance.transform.return_value = "transformed"
    monkeypatch.setattr("pyspark.ml.feature.RegexTokenizer", transformer)
    source = compile_stateless_ml(node, lambda _: "input_df")
    assert eval(source, {"input_df": "original"}) == "transformed"
    transformer.assert_called_once_with(
        inputCol="text", outputCol="test_uid__output", pattern=payload
    )
    instance._resetUid.assert_called_once_with("test_uid")
    instance.transform.assert_called_once_with("original")


@pytest.mark.parametrize(
    "change",
    [
        lambda n: n.transform.transformer.ClearField("uid"),
        lambda n: setattr(n.transform.transformer, "name", "os.system"),
        lambda n: setattr(n.transform.transformer, "type", pb.MlOperator.OPERATOR_TYPE_ESTIMATOR),
        lambda n: n.transform.obj_ref.CopyFrom(pb.ObjectRef(id="foreign_model")),
        lambda n: n.transform.ClearField("input"),
        lambda n: n.transform.params.params["arbitrary"].CopyFrom(
            pb.Expression.Literal(string="x")
        ),
        lambda n: n.transform.params.params["inputCol"].CopyFrom(pb.Expression.Literal(integer=1)),
        lambda n: n.transform.params.params["inputCol"].CopyFrom(pb.Expression.Literal(string="")),
        lambda n: n.transform.params.params.clear(),
        lambda n: n.MergeFromString(b"\xf8\x07\x01"),
    ],
)
def test_invalid_ml_rejected_before_input_compilation(change) -> None:
    node = _node()
    change(node)
    child = Mock()
    with pytest.raises(UnsupportedOperationError):
        compile_stateless_ml(node, child)
    child.assert_not_called()


@pytest.mark.parametrize("threshold", [float("nan"), float("inf"), -float("inf")])
def test_nonfinite_threshold_rejected(threshold: float) -> None:
    node = _node("Binarizer")
    node.transform.params.params["threshold"].double = threshold
    with pytest.raises(UnsupportedOperationError, match="finite"):
        compile_stateless_ml(node, lambda _: "df")


def test_negative_token_length_rejected() -> None:
    node = _node("RegexTokenizer")
    node.transform.params.params["minTokenLength"].integer = -1
    with pytest.raises(UnsupportedOperationError, match="non-negative"):
        compile_stateless_ml(node, lambda _: "df")


@pytest.mark.parametrize(
    ("inputs", "outputs", "thresholds"),
    [
        (["a", "b"], ["aa"], [1.0, 2.0]),
        (["a", "b"], ["aa", "aa"], [1.0, 2.0]),
        (["a", "b"], ["aa", "bb"], [1.0]),
        ([""], ["aa"], [1.0]),
    ],
)
def test_multi_column_validation(ml_session, inputs, outputs, thresholds) -> None:
    spark, backend = ml_session
    result = Binarizer(inputCols=inputs, outputCols=outputs, thresholds=thresholds).transform(
        spark.table("t"),
    )
    with pytest.raises(UnsupportedOperationError, match="ML"):
        compile_stateless_ml(result._plan.to_proto(spark.client).root.ml_relation, lambda _: "df")
    assert not backend.plans


def test_empty_multi_column_arrays_are_rejected_by_client_and_compiler(ml_session) -> None:
    spark, backend = ml_session
    with pytest.raises(PySparkException, match="CANNOT_INFER_ARRAY_ELEMENT_TYPE"):
        Binarizer(inputCols=[], outputCols=[], thresholds=[]).transform(spark.table("t"))
    node = _node("Binarizer")
    node.transform.params.params.clear()
    for key in ("inputCols", "outputCols"):
        node.transform.params.params[key].array.element_type.string.SetInParent()
    with pytest.raises(UnsupportedOperationError, match="paired names"):
        compile_stateless_ml(node, lambda _: "df")
    assert not backend.plans


def test_list_limit_and_collation(ml_session) -> None:
    spark, _ = ml_session
    result = Binarizer(inputCols=["a"], outputCols=["b"]).transform(spark.table("t"))
    node = result._plan.to_proto(spark.client).root.ml_relation
    node.transform.params.params["inputCols"].array.element_type.string.collation = "UTF8_LCASE"
    with pytest.raises(UnsupportedOperationError, match="collation"):
        compile_stateless_ml(node, lambda _: "df")
    words = _node("StopWordsRemover")
    array = words.transform.params.params["stopWords"].array
    array.element_type.string.SetInParent()
    array.elements.extend(pb.Expression.Literal(string="a") for _ in range(4097))
    with pytest.raises(UnsupportedOperationError, match="4096"):
        compile_stateless_ml(words, lambda _: "df")


def test_ml_parameter_size_excludes_separately_bounded_local_input() -> None:
    node = _node()
    node.transform.input.local_relation.data = b"a" * 300_000
    child = Mock(return_value="df")
    assert "transform(df)" in compile_stateless_ml(node, child)
    child.assert_called_once()
    node.transform.params.params["outputCol"].string = "a" * 256_000
    with pytest.raises(UnsupportedOperationError, match="256000"):
        compile_stateless_ml(node, child)


@pytest.mark.parametrize(
    "method", ["stopWordsRemoverGetDefaultOrUS", "stopWordsRemoverLoadDefaultStopWords"]
)
def test_helpers_are_exact_allowlist(method: str) -> None:
    language = "english" if method.endswith("StopWords") else None
    plan = compile_ml_helper(_helper(method, language))
    ast.parse(plan.expression)
    assert "StopWordsRemover" in plan.expression
    for mutated in [
        _helper("__getattribute__", "english"),
        _helper(method, "unsupported-language"),
        pb.MlCommand(fit=pb.MlCommand.Fit()),
    ]:
        with pytest.raises(UnsupportedOperationError):
            compile_ml_helper(mutated)


@pytest.mark.parametrize("mutation", ["reference", "chain", "relation", "unknown"])
def test_helper_rejects_arbitrary_remote_object_access(mutation: str) -> None:
    command = _helper("stopWordsRemoverLoadDefaultStopWords", "english")
    if mutation == "reference":
        command.fetch.obj_ref.id = "foreign_model"
    elif mutation == "chain":
        command.fetch.methods.add(method="uid")
    elif mutation == "relation":
        command.fetch.methods[0].args[0].input.CopyFrom(_node().transform.input)
    else:
        command.MergeFromString(b"\xf8\x07\x01")
    with pytest.raises(UnsupportedOperationError):
        compile_ml_helper(command)


@pytest.mark.parametrize(
    ("kind", "value"),
    [
        ("string", '""'),
        ("string", "null"),
        ("strings", "[1]"),
        ("strings", "{}"),
        ("strings", "invalid JSON"),
    ],
)
def test_helper_invalid_result_is_not_success(kind, value) -> None:
    with pytest.raises(FabricResultError):
        ml_helper_result(MlHelper("unused", kind), value)


def test_helper_empty_stop_words_is_typed() -> None:
    value = ml_helper_result(MlHelper("unused", "strings"), "[]")
    assert value.array.element_type.HasField("string")
    assert list(value.array.elements) == []


def test_unsupported_transformer_has_no_backend_effect(ml_session) -> None:
    spark, backend = ml_session
    from pyspark.ml.feature import VectorAssembler

    result = VectorAssembler(inputCols=["id"], outputCol="v").transform(spark.table("t"))
    with pytest.raises(PySparkException, match="Supported ML transformers"):
        result.collect()
    assert not backend.plans
    assert not backend.helpers
