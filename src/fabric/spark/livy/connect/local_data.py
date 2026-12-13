"""Validate inline OSS Connect Arrow data before generating remote Python."""

from __future__ import annotations

import base64
import json
from dataclasses import dataclass

import pyarrow as pa
from pyspark.sql.connect.proto import relations_pb2 as relations
from pyspark.sql.pandas.types import (
    _check_arrow_table_timestamps_localize,
    from_arrow_schema,
    to_arrow_schema,
)
from pyspark.sql.types import ArrayType, DataType, MapType, StructType, UserDefinedType

from fabric.spark.livy.connect.errors import FabricResultError, UnsupportedOperationError
from fabric.spark.livy.connect.results import load_json, parse_schema

DEFAULT_MAX_LOCAL_ROWS = 10_000
DEFAULT_MAX_LOCAL_BYTES = 1_048_576


def validate_local_limits(max_local_rows: int, max_local_bytes: int) -> None:
    for name, value in (
        ("max_local_rows", max_local_rows), ("max_local_bytes", max_local_bytes),
    ):
        if type(value) is not int or value <= 0:
            raise ValueError(f"{name} must be a positive integer.")


def local_schema(text: str) -> StructType:
    """Accept only Spark's inert JSON types, including an atomic empty schema."""
    value = load_json(text)
    if isinstance(value, str):
        value = {
            "type": "struct",
            "fields": [{"name": "value", "type": value, "nullable": True, "metadata": {}}],
        }
    schema = parse_schema(json.dumps(value))
    pending = [field.dataType for field in schema.fields]
    while pending:
        current = pending.pop()
        if isinstance(current, StructType):
            if len(current.names) != len(set(current.names)):
                raise UnsupportedOperationError(
                    "Nested duplicate struct field names are unsupported in local data."
                )
            pending.extend(field.dataType for field in current.fields)
        elif isinstance(current, ArrayType):
            pending.append(current.elementType)
        elif isinstance(current, MapType):
            pending.extend((current.keyType, current.valueType))
    return schema


def validate_spark_schema(schema: DataType) -> None:
    """Reject UDTs before their JSON serialization can pickle Python classes."""
    pending = [schema]
    nodes = 0
    try:
        while pending:
            current = pending.pop()
            nodes += 1
            if nodes > 4096 or isinstance(current, UserDefinedType):
                raise ValueError("Unsupported local type")
            if isinstance(current, StructType):
                pending.extend(field.dataType for field in current.fields)
            elif isinstance(current, ArrayType):
                pending.append(current.elementType)
            elif isinstance(current, MapType):
                pending.extend((current.keyType, current.valueType))
        local_schema(schema.json())
    except (FabricResultError, ValueError, TypeError, RecursionError):
        raise UnsupportedOperationError("Unsupported local Spark schema/type.") from None


@dataclass(frozen=True)
class LocalData:
    rows: int
    input_bytes: int
    arrow: bytes
    schema: StructType

    @property
    def encoded(self) -> str:
        return base64.b64encode(self.arrow).decode("ascii")


def validate_local_relation(
    relation: relations.LocalRelation, *, max_local_rows: int = DEFAULT_MAX_LOCAL_ROWS,
    max_local_bytes: int = DEFAULT_MAX_LOCAL_BYTES,
) -> LocalData:
    """Validate framing, content, schema and limits; never truncate local input."""
    validate_local_limits(max_local_rows, max_local_bytes)
    payload = relation.data
    if len(payload) > max_local_bytes:
        raise UnsupportedOperationError(
            f"Local data exceeds max_local_bytes={max_local_bytes} serialized Arrow IPC bytes."
        )
    if any(field.name not in {"data", "schema"} for field, _ in relation.ListFields()):
        raise UnsupportedOperationError("Unsupported local relation options.")
    try:
        schema = local_schema(relation.schema) if relation.HasField("schema") else None
        if not payload:
            if relation.HasField("data") or schema is None:
                raise ValueError("Missing Arrow IPC or schema")
            return LocalData(0, 0, b"", schema)
        if not payload.endswith(b"\xff\xff\xff\xff\x00\x00\x00\x00"):
            raise ValueError("Incomplete Arrow IPC stream")
        messages = pa.BufferReader(payload)
        while messages.tell() < len(payload) - 8:
            message = pa.ipc.read_message(messages)
            # Arrow extensions may load registered Python deserializers.
            if b"ARROW:extension:" in message.metadata.to_pybytes():
                raise ValueError("Unsupported Arrow extension")
        source = pa.BufferReader(payload)
        reader = pa.ipc.open_stream(source)
        inferred = from_arrow_schema(reader.schema, prefer_timestamp_ntz=True)
        local_schema(inferred.json())
        if schema is None:
            schema = inferred
        if len(schema.fields) != len(reader.schema):
            raise ValueError("Arrow schema width mismatch")
        batches = []
        count = 0
        size = 0
        for batch in reader:
            batch.validate(full=True)
            count += batch.num_rows
            size += batch.nbytes
            if count > max_local_rows:
                raise UnsupportedOperationError(
                    f"Local data exceeds max_local_rows={max_local_rows}."
                )
            if size > max_local_bytes:
                raise UnsupportedOperationError(
                    f"Decoded local data exceeds max_local_bytes={max_local_bytes}."
                )
            batches.append(batch)
        if source.tell() != len(payload):
            raise ValueError("Trailing Arrow IPC content")
        table = pa.Table.from_batches(batches, schema=reader.schema)
        # OSS leaves some explicit-schema casts (notably NumPy) to the server.
        # Apply positional names and Arrow's checked casts before trusting remote code.
        table = _check_arrow_table_timestamps_localize(table, schema, True, "UTC")
        table = table.rename_columns(schema.names).cast(to_arrow_schema(schema), safe=True)
        table.validate(full=True)
        sink = pa.BufferOutputStream()
        with pa.ipc.new_stream(sink, table.schema) as writer:
            writer.write_table(table)
        arrow = sink.getvalue().to_pybytes()
        if len(arrow) > max_local_bytes:
            raise UnsupportedOperationError(
                f"Normalized local data exceeds max_local_bytes={max_local_bytes} "
                "serialized Arrow IPC bytes."
            )
        return LocalData(count, len(payload), arrow, schema)
    except UnsupportedOperationError:
        raise
    except (
        FabricResultError, ValueError, TypeError, EOFError, OverflowError, RecursionError,
        pa.ArrowNotImplementedError, pa.ArrowCapacityError, pa.ArrowIOError,
    ):
        raise UnsupportedOperationError(
            "Local data contains invalid Arrow IPC, an incompatible schema, or unsupported types."
        ) from None


LOCAL_IMPORTS = (
    "import base64 as _local_b64",
    "import json as _local_json",
    "import pyarrow as _local_pa",
    "from pyspark.sql.types import StructType as _LocalStructType",
    "from pyspark.sql.conversion import ArrowTableToRowsConversion as _LocalRows",
)


def local_expression(value: LocalData) -> str:
    schema = f"_LocalStructType.fromJson(_local_json.loads({value.schema.json()!r}))"
    if not value.arrow:
        return f"spark.createDataFrame([], schema={schema})"
    table = f"_local_pa.ipc.open_stream(_local_b64.b64decode({value.encoded!r})).read_all()"
    return f"spark.createDataFrame(_LocalRows.convert({table}, {schema}), schema={schema})"
