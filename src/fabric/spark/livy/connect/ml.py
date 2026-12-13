"""Bounded stateless Spark ML translation; no model handles or arbitrary fetches."""

import json
import math
from collections.abc import Callable
from dataclasses import dataclass
from typing import Literal, TypeAlias

from google.protobuf.message import Message
from pyspark.sql.connect.proto import expressions_pb2 as expressions
from pyspark.sql.connect.proto import ml_common_pb2 as common
from pyspark.sql.connect.proto import ml_pb2 as ml
from pyspark.sql.connect.proto import relations_pb2 as relations

from fabric.spark.livy.connect.errors import FabricResultError, UnsupportedOperationError

_Scalar: TypeAlias = str | bool | int | float
_Value: TypeAlias = _Scalar | list[str] | list[float]
_COMMON = {"inputCol": "string", "outputCol": "string"}
_MULTIPLE = {"inputCols": "strings", "outputCols": "strings"}
_PARAMS = {
    "Tokenizer": _COMMON,
    "RegexTokenizer": {
        **_COMMON, "pattern": "string", "gaps": "boolean",
        "minTokenLength": "integer", "toLowercase": "boolean",
    },
    "StopWordsRemover": {
        **_COMMON, **_MULTIPLE, "stopWords": "strings",
        "caseSensitive": "boolean", "locale": "string",
    },
    "Binarizer": {
        **_COMMON, **_MULTIPLE, "threshold": "double", "thresholds": "doubles",
    },
}
_LANGUAGES = {
    "danish", "dutch", "english", "finnish", "french", "german", "hungarian",
    "italian", "norwegian", "portuguese", "russian", "spanish", "swedish", "turkish",
}
_IMPORT = "__import__('pyspark.ml.feature', fromlist=['StopWordsRemover'])"


def _known(message: Message) -> None:
    known = type(message)()
    known.CopyFrom(message)
    known.DiscardUnknownFields()
    if known.SerializeToString(deterministic=True) != message.SerializeToString(deterministic=True):
        raise UnsupportedOperationError("Unknown fields in the ML protocol version.")


def _scalar(value: expressions.Expression.Literal, expected: str) -> _Scalar:
    kind = value.WhichOneof("literal_type")
    if kind != expected:
        raise UnsupportedOperationError(f"ML parameter requires a {expected} literal.")
    if expected == "string":
        return value.string
    if expected == "boolean":
        return value.boolean
    if expected == "integer":
        return value.integer
    number = value.double
    if not math.isfinite(number):
        raise UnsupportedOperationError("ML thresholds must be finite.")
    return number


def _parameter(value: expressions.Expression.Literal, expected: str) -> _Value:
    if expected not in {"strings", "doubles"}:
        return _scalar(value, expected)
    scalar = "string" if expected == "strings" else "double"
    if value.WhichOneof("literal_type") != "array":
        raise UnsupportedOperationError("ML list parameters require typed array literals.")
    array = value.array
    if array.element_type.WhichOneof("kind") != scalar or len(array.elements) > 4096:
        raise UnsupportedOperationError("ML list parameter type is invalid or exceeds 4096 items.")
    if any(field.name != scalar for field, _ in array.element_type.ListFields()):
        raise UnsupportedOperationError("ML array element type variations are unsupported.")
    if scalar == "string" and array.element_type.string.collation not in {"", "UTF8_BINARY"}:
        raise UnsupportedOperationError("ML string arrays require UTF8_BINARY collation.")
    if scalar == "string":
        result: list[str] = []
        for item in array.elements:
            decoded = _scalar(item, scalar)
            assert isinstance(decoded, str)
            result.append(decoded)
        return result
    numbers: list[float] = []
    for item in array.elements:
        decoded = _scalar(item, scalar)
        assert isinstance(decoded, float)
        numbers.append(decoded)
    return numbers


def _columns(params: dict[str, _Value], uid: str) -> None:
    single = "inputCol" in params
    multiple = "inputCols" in params
    if single == multiple:
        raise UnsupportedOperationError("ML requires exactly one of inputCol or inputCols.")
    if single:
        if "outputCols" in params or "thresholds" in params:
            raise UnsupportedOperationError("ML multi-column options require inputCols.")
        # Python _resetUid does not rewrite the HasOutputCol default's string value.
        params.setdefault("outputCol", uid + "__output")
        for key in ("inputCol", "outputCol"):
            if not params[key]:
                raise UnsupportedOperationError(f"ML {key} must be non-empty.")
    else:
        if "outputCol" in params or "outputCols" not in params:
            raise UnsupportedOperationError("ML inputCols requires outputCols, not outputCol.")
        inputs, outputs = params["inputCols"], params["outputCols"]
        assert isinstance(inputs, list) and isinstance(outputs, list)
        if not inputs or len(inputs) != len(outputs) or any(not name for name in inputs + outputs):
            raise UnsupportedOperationError(
                "ML inputCols/outputCols require non-empty paired names."
            )
        if len(set(outputs)) != len(outputs):
            raise UnsupportedOperationError("ML outputCols must be distinct.")
        if "thresholds" in params:
            thresholds = params["thresholds"]
            assert isinstance(thresholds, list)
            if len(thresholds) != len(inputs) or "threshold" in params:
                raise UnsupportedOperationError(
                    "ML thresholds must match inputCols and cannot accompany threshold."
                )


def compile_stateless_ml(
    node: relations.MlRelation, compile_input: Callable[[relations.Relation], str],
) -> str:
    _known(node)
    if node.WhichOneof("ml_type") != "transform":
        raise UnsupportedOperationError("Only stateless ML transform relations are supported.")
    metadata = relations.MlRelation()
    metadata.CopyFrom(node)
    metadata.transform.ClearField("input")
    if metadata.ByteSize() > 256_000:
        raise UnsupportedOperationError("ML parameters exceed the 256000-byte structure limit.")
    transform = node.transform
    if transform.WhichOneof("operator") != "transformer" or not transform.HasField("input"):
        raise UnsupportedOperationError("ML requires a stateless transformer and input relation.")
    operator = transform.transformer
    names = {f"org.apache.spark.ml.feature.{name}": name for name in _PARAMS}
    if operator.name not in names or operator.type != common.MlOperator.OPERATOR_TYPE_TRANSFORMER:
        raise UnsupportedOperationError(
            "Supported ML transformers: Tokenizer, RegexTokenizer, StopWordsRemover, Binarizer."
        )
    if not operator.uid or len(operator.uid.encode("utf-8")) > 256:
        raise UnsupportedOperationError("ML transformer UID must contain 1 to 256 UTF-8 bytes.")
    name = names[operator.name]
    params: dict[str, _Value] = {}
    for key, value in sorted(transform.params.params.items()):
        if key not in _PARAMS[name]:
            raise UnsupportedOperationError(f"Unsupported {name} parameter: {key!r}.")
        params[key] = _parameter(value, _PARAMS[name][key])
    _columns(params, operator.uid)
    minimum = params.get("minTokenLength")
    if isinstance(minimum, int) and minimum < 0:
        raise UnsupportedOperationError("RegexTokenizer minTokenLength must be non-negative.")
    source = compile_input(transform.input)
    return (
        f"__import__('pyspark.ml.feature', fromlist=[{name!r}]).{name}(**{params!r})"
        f"._resetUid({operator.uid!r}).transform({source})"
    )


@dataclass(frozen=True)
class MlHelper:
    expression: str
    result_kind: Literal["string", "strings"]


def compile_ml_helper(command: ml.MlCommand) -> MlHelper:
    _known(command)
    if command.ByteSize() > 256_000:
        raise UnsupportedOperationError("ML helper exceeds the 256000-byte structure limit.")
    if command.WhichOneof("command") != "fetch":
        raise UnsupportedOperationError(
            "ML fit/evaluate, model handles and persistence are deferred."
        )
    fetch = command.fetch
    if fetch.obj_ref.id != "______ML_CONNECT_HELPER______" or len(fetch.methods) != 1:
        raise UnsupportedOperationError("Only allowlisted stateless ML defaults are supported.")
    method = fetch.methods[0]
    if method.method == "stopWordsRemoverGetDefaultOrUS" and not method.args:
        return MlHelper(f"{_IMPORT}.StopWordsRemover().getLocale()", "string")
    if method.method == "stopWordsRemoverLoadDefaultStopWords" and len(method.args) == 1:
        argument = method.args[0]
        if argument.WhichOneof("args_type") == "param":
            language = _scalar(argument.param, "string")
            if language in _LANGUAGES:
                return MlHelper(
                    f"{_IMPORT}.StopWordsRemover.loadDefaultStopWords({language!r})", "strings",
                )
    raise UnsupportedOperationError("Unsupported stateless ML helper method or arguments.")


def ml_helper_result(plan: MlHelper, text: str) -> expressions.Expression.Literal:
    try:
        value = json.loads(text)
    except (ValueError, RecursionError):
        raise FabricResultError("Invalid ML helper JSON result.") from None
    result = expressions.Expression.Literal()
    if plan.result_kind == "string":
        if not isinstance(value, str) or not value:
            raise FabricResultError("ML locale helper did not return a non-empty string.")
        result.string = value
    else:
        if (
            not isinstance(value, list) or len(value) > 4096
            or any(not isinstance(word, str) for word in value)
        ):
            raise FabricResultError("ML stop-word helper did not return a bounded string list.")
        result.array.element_type.string.SetInParent()
        result.array.elements.extend(expressions.Expression.Literal(string=word) for word in value)
    return result
