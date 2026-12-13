"""Opt-in transport of trusted Python closures; never unpickle on the client.

The wire contract is pyspark-client 4.1.1's ``(callable, returnType)`` cloudpickle
payload. Remote dependencies must already exist. This is not a code sandbox.
"""

import base64
import json
import re
from dataclasses import dataclass
from typing import Any

from google.protobuf.message import Message
from pyspark import cloudpickle
from pyspark.sql.connect.proto import expressions_pb2 as expressions
from pyspark.sql.connect.proto import types_pb2 as types
from pyspark.sql.pandas.types import to_arrow_type
from pyspark.sql.types import _parse_datatype_json_string

from fabric.spark.livy.connect.errors import UnsupportedOperationError

DEFAULT_MAX_PYTHON_UDF_BYTES = 262_144
SCALAR_EVAL_TYPES = frozenset({100, 101, 200, 204})
BATCH_EVAL_TYPES = {
    "map_partitions": frozenset({205, 207}),
    "group_map": frozenset({201, 209}),
    "co_group_map": frozenset({206, 210}),
}
PYTHON_CONTROLLED_ERRORS = {
    "Fabric Python UDF Python version mismatch":
        "Python UDF execution requires the remote Python major.minor to match the client. "
        "No closure was deserialized.",
    "Fabric Python UDF PySpark compatibility mismatch":
        "Python UDF execution targets Fabric Runtime 2.0 (remote PySpark 4.1.x) with "
        "the pinned pyspark-client 4.1.1. Use the matching local connector dependencies "
        "and Fabric runtime. No closure was deserialized.",
    "Fabric Python UDF cloudpickle compatibility mismatch":
        "Python UDF execution requires the remote bundled cloudpickle version to match "
        "the client's bundled version. No closure was deserialized.",
    "Fabric Python UDF pandas dependency unavailable":
        "This Python UDF requires preinstalled remote pandas>=2.2. "
        "No closure was deserialized; package upload and installation are not automatic.",
    "Fabric Python UDF Arrow dependency unavailable":
        "This Python UDF requires preinstalled remote pyarrow>=15.0. "
        "No closure was deserialized; package upload and installation are not automatic.",
    "Fabric Python UDF Arrow return schema unsupported":
        "The remote Arrow runtime cannot represent this Python UDF return schema. "
        "No closure was deserialized.",
    "Fabric Python UDF closure dependency unavailable":
        "The trusted Python closure references a dependency unavailable on the remote driver. "
        "Preinstall its dependencies remotely; package upload and installation are not automatic.",
    "Fabric Python UDF serialized command invalid":
        "The Python UDF serialized command is invalid or incompatible with the remote runtime.",
    "Fabric Python UDF payload shape invalid":
        "The Python UDF command must deserialize to a (callable, returnType) tuple.",
    "Fabric Python UDF return schema mismatch":
        "The Python UDF serialized returnType does not match its protocol output_type.",
}


def validate_python_limits(allow_python_udfs: bool, max_python_udf_bytes: int) -> None:
    if type(allow_python_udfs) is not bool:
        raise ValueError("allow_python_udfs must be a boolean.")
    if type(max_python_udf_bytes) is not int or max_python_udf_bytes <= 0:
        raise ValueError("max_python_udf_bytes must be a positive integer.")


def _only(value: Message, allowed: set[str]) -> None:
    if any(field.name not in allowed for field, _ in value.ListFields()):
        raise UnsupportedOperationError(
            f"Unsupported Python execution {value.DESCRIPTOR.name} options."
        )


def output_schema(value: types.DataType, depth: int = 0) -> Any:
    """Decode only inert built-in schema fields, preserving nullability and metadata."""
    if depth > 64:
        raise UnsupportedOperationError("Python UDF return schema exceeds the depth limit.")
    kind = value.WhichOneof("kind")
    _only(value, {kind} if kind else set())
    primitives = {
        "null": "void", "binary": "binary", "boolean": "boolean", "byte": "byte",
        "short": "short", "integer": "integer", "long": "long", "float": "float",
        "double": "double", "string": "string", "date": "date", "timestamp": "timestamp",
        "timestamp_ntz": "timestamp_ntz",
    }
    if kind in primitives:
        nested = getattr(value, kind)
        _only(nested, {"collation"} if kind == "string" else set())
        if kind == "string" and nested.collation not in {"", "UTF8_BINARY"}:
            raise UnsupportedOperationError("Python UDF return schema collation is unsupported.")
        return primitives[kind]
    if kind == "decimal":
        _only(value.decimal, {"precision", "scale"})
        p = value.decimal.precision if value.decimal.HasField("precision") else 10
        s = value.decimal.scale
        if not 0 <= s <= p <= 38 or p == 0:
            raise UnsupportedOperationError("Invalid Python UDF decimal return schema.")
        return f"decimal({p},{s})"
    if kind == "array":
        _only(value.array, {"element_type", "contains_null"})
        return {"type": "array", "elementType": output_schema(value.array.element_type, depth + 1),
                "containsNull": value.array.contains_null}
    if kind == "map":
        _only(value.map, {"key_type", "value_type", "value_contains_null"})
        return {"type": "map", "keyType": output_schema(value.map.key_type, depth + 1),
                "valueType": output_schema(value.map.value_type, depth + 1),
                "valueContainsNull": value.map.value_contains_null}
    if kind == "struct":
        _only(value.struct, {"fields"})
        fields = []
        for item in value.struct.fields:
            _only(item, {"name", "data_type", "nullable", "metadata"})
            if not item.name or "\x00" in item.name:
                raise UnsupportedOperationError("Invalid Python UDF return field name.")
            try:
                metadata = json.loads(item.metadata) if item.metadata else {}
            except (ValueError, RecursionError):
                raise UnsupportedOperationError("Invalid Python UDF field metadata JSON.") from None
            if not isinstance(metadata, dict):
                raise UnsupportedOperationError("Python UDF field metadata must be a JSON object.")
            fields.append({"name": item.name, "type": output_schema(item.data_type, depth + 1),
                           "nullable": item.nullable, "metadata": metadata})
        if len({item["name"] for item in fields}) != len(fields):
            raise UnsupportedOperationError("Duplicate Python UDF return field names.")
        return {"type": "struct", "fields": fields}
    raise UnsupportedOperationError(f"Unsupported Python UDF return schema: {kind}.")


@dataclass(frozen=True)
class PythonFunction:
    encoded: str
    schema_json: str
    python_version: str
    eval_type: int
    name: str
    deterministic: bool
    payload_bytes: int

    @property
    def requirement(self) -> str:
        return (
            f"Python {self.python_version}; Fabric Runtime 2.0 / PySpark 4.1.x; "
            f"cloudpickle {cloudpickle.__version__}"
            + ("; pandas>=2.2; pyarrow>=15.0" if self.eval_type != 100 else "")
        )

    def expression(self) -> str:
        return (
            f"_fabric_python_udf({self.encoded!r}, {self.schema_json!r}, "
            f"{self.python_version!r}, {cloudpickle.__version__!r}, {self.eval_type}, "
            f"{self.name!r}, {self.deterministic!r})"
        )


def validate_python_function(
    value: expressions.CommonInlineUserDefinedFunction, *,
    allow_python_udfs: bool = False,
    max_python_udf_bytes: int = DEFAULT_MAX_PYTHON_UDF_BYTES,
    eval_types: frozenset[int] = SCALAR_EVAL_TYPES,
) -> PythonFunction:
    validate_python_limits(allow_python_udfs, max_python_udf_bytes)
    if not allow_python_udfs:
        raise UnsupportedOperationError(
            "Python UDFs are unsupported unless allow_python_udfs=True is explicitly set "
            "for trusted code. No client packages or files are uploaded."
        )
    known = type(value)()
    known.CopyFrom(value)
    known.DiscardUnknownFields()
    if known.SerializeToString(deterministic=True) != value.SerializeToString(deterministic=True):
        raise UnsupportedOperationError("Unknown fields in the Python UDF protocol.")
    _only(value, {"function_name", "deterministic", "arguments", "python_udf", "is_distinct"})
    if value.WhichOneof("function") != "python_udf" or value.is_distinct:
        raise UnsupportedOperationError("Only non-distinct Python UDF payloads are supported.")
    if not value.function_name or "\x00" in value.function_name:
        raise UnsupportedOperationError("A nonempty Python UDF name is required.")
    udf = value.python_udf
    _only(udf, {"output_type", "eval_type", "command", "python_ver"})
    if udf.eval_type not in eval_types:
        raise UnsupportedOperationError(
            f"Unsupported Python UDF eval_type={udf.eval_type}; "
            f"supported here: {sorted(eval_types)}. "
            "Stateful, aggregate/window and table UDF families are not enabled."
        )
    if not re.fullmatch(r"3\.[0-9]+", udf.python_ver):
        raise UnsupportedOperationError("Python UDF python_ver must be a Python 3 major.minor.")
    if not udf.command or len(udf.command) > max_python_udf_bytes:
        raise UnsupportedOperationError(
            f"Python UDF command must contain 1..max_python_udf_bytes={max_python_udf_bytes} bytes."
        )
    schema = output_schema(udf.output_type)
    if udf.eval_type in {201, 205, 206, 207, 209, 210} and (
        not isinstance(schema, dict) or schema.get("type") != "struct"
    ):
        raise UnsupportedOperationError(
            "Batch Python functions require a StructType return schema."
        )
    try:
        schema_json = json.dumps(schema, allow_nan=False)
        parsed_schema = _parse_datatype_json_string(schema_json)
        if udf.eval_type != 100:
            to_arrow_type(parsed_schema)
    except (ValueError, TypeError, NotImplementedError):
        raise UnsupportedOperationError(
            "Python UDF return schema is invalid or incompatible with its Arrow evaluation type."
        ) from None
    return PythonFunction(
        base64.b64encode(udf.command).decode("ascii"),
        schema_json, udf.python_ver, udf.eval_type,
        value.function_name, value.deterministic, len(udf.command),
    )


# This source executes exclusively on the remote driver, after explicit opt-in.
# Dependency/version checks precede loads; arbitrary closure code is trusted.
PYTHON_PREAMBLE = (
    """def _fabric_python_udf(
    encoded, schema_json, python_version, pickle_version, eval_type, name, deterministic
):
    import sys
    import base64
    import json
    import pickle
    import pyspark
    from pyspark import cloudpickle
    if '.'.join(map(str, sys.version_info[:2])) != python_version:
        raise ValueError('Fabric Python UDF Python version mismatch')
    if pyspark.__version__.split('.')[:2] != ['4', '1']:
        raise ValueError('Fabric Python UDF PySpark compatibility mismatch')
    if cloudpickle.__version__ != pickle_version:
        raise ValueError('Fabric Python UDF cloudpickle compatibility mismatch')
    from pyspark.sql.types import _parse_datatype_json_string, DataType
    from pyspark.sql.udf import _create_udf
    if eval_type != 100:
        from pyspark.sql.pandas.utils import (
            require_minimum_pandas_version, require_minimum_pyarrow_version
        )
        try:
            require_minimum_pandas_version()
        except ImportError:
            raise ValueError('Fabric Python UDF pandas dependency unavailable') from None
        try:
            require_minimum_pyarrow_version()
        except ImportError:
            raise ValueError('Fabric Python UDF Arrow dependency unavailable') from None
    schema = _parse_datatype_json_string(schema_json)
    if eval_type != 100:
        from pyspark.sql.pandas.types import to_arrow_type
        try:
            to_arrow_type(schema)
        except (TypeError, ValueError, NotImplementedError):
            raise ValueError('Fabric Python UDF Arrow return schema unsupported') from None
    try:
        payload = cloudpickle.loads(base64.b64decode(encoded, validate=True))
    except ImportError:
        raise ValueError('Fabric Python UDF closure dependency unavailable') from None
    except (pickle.UnpicklingError, EOFError):
        raise ValueError('Fabric Python UDF serialized command invalid') from None
    if not isinstance(payload, tuple) or len(payload) != 2 or not callable(payload[0]):
        raise ValueError('Fabric Python UDF payload shape invalid')
    function, declared_schema = payload
    if (
        not isinstance(declared_schema, DataType)
        or declared_schema.jsonValue() != json.loads(schema_json)
    ):
        raise ValueError('Fabric Python UDF return schema mismatch')
    return _create_udf(function, schema, eval_type, name=name, deterministic=deterministic)""",
    "from pyspark.sql import DataFrame as _FabricPythonDataFrame",
)
