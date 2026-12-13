"""Strict, non-executable Spark schema and Arrow result decoding."""

from __future__ import annotations

import base64
import json
import math
import re
from dataclasses import dataclass
from typing import Any

import pyarrow as pa
from pyspark.sql.pandas.types import to_arrow_schema
from pyspark.sql.types import StructType

from .errors import FabricResultError

_ATOMIC_TYPES = {
    "void", "boolean", "byte", "short", "integer", "long", "float", "double",
    "string", "binary", "date", "timestamp", "timestamp_ntz",
}
_DECIMAL = re.compile(r"decimal\((\d+),(-?\d+)\)\Z")
_INTERVAL = re.compile(r"interval (day|hour|minute|second)(?: to (day|hour|minute|second))?\Z")


@dataclass(frozen=True)
class DataFrameResult:
    """A full Spark schema and a complete, bounded Arrow IPC stream."""

    schema: StructType
    arrow: bytes
    row_count: int


def _json_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate JSON key")
        result[key] = value
    return result


def load_json(text: str) -> Any:
    """Reject ambiguous JSON, non-finite numbers, and excessively nested input."""
    def invalid_constant(_value: str) -> Any:
        raise ValueError("Non-finite JSON number")

    def finite_float(value: str) -> float:
        result = float(value)
        if not math.isfinite(result):
            raise ValueError("Non-finite JSON number")
        return result

    try:
        return json.loads(
            text, object_pairs_hook=_json_object, parse_constant=invalid_constant,
            parse_float=finite_float,
        )
    except (ValueError, TypeError, RecursionError):
        raise FabricResultError("The remote result contains invalid JSON.") from None


def parse_schema(text: str) -> StructType:
    """Validate the entire type tree before Spark can import or deserialize a UDT."""
    value = load_json(text)
    nodes = 0

    def visit(node: Any, depth: int) -> None:
        nonlocal nodes
        nodes += 1
        if depth > 64 or nodes > 4096:
            raise ValueError("Schema complexity")
        if isinstance(node, str):
            if node in _ATOMIC_TYPES:
                return
            decimal = _DECIMAL.fullmatch(node)
            if decimal:
                precision, scale = map(int, decimal.groups())
                if 1 <= precision <= 38 and -38 <= scale <= precision:
                    return
            interval = _INTERVAL.fullmatch(node)
            if interval:
                units = ("day", "hour", "minute", "second")
                first, last = interval.groups()
                if last is None or units.index(first) <= units.index(last):
                    return
            raise ValueError("Unsupported type")
        if not isinstance(node, dict):
            raise ValueError("Invalid type")
        kind = node.get("type")
        if kind == "struct" and set(node) == {"type", "fields"}:
            if not isinstance(node["fields"], list):
                raise ValueError("Invalid fields")
            for field in node["fields"]:
                if not isinstance(field, dict) or set(field) != {
                    "name", "type", "nullable", "metadata",
                }:
                    raise ValueError("Invalid field")
                if (
                    not isinstance(field["name"], str)
                    or type(field["nullable"]) is not bool
                    or not isinstance(field["metadata"], dict)
                    or "__COLLATIONS" in field["metadata"]
                ):
                    raise ValueError("Unsupported field")
                visit(field["type"], depth + 1)
        elif kind == "array" and set(node) == {"type", "elementType", "containsNull"}:
            if type(node["containsNull"]) is not bool:
                raise ValueError("Invalid array")
            visit(node["elementType"], depth + 1)
        elif kind == "map" and set(node) == {
            "type", "keyType", "valueType", "valueContainsNull",
        }:
            if type(node["valueContainsNull"]) is not bool:
                raise ValueError("Invalid map")
            visit(node["keyType"], depth + 1)
            visit(node["valueType"], depth + 1)
        else:
            raise ValueError("Unsupported type")

    try:
        if not isinstance(value, dict) or value.get("type") != "struct":
            raise ValueError("Expected struct")
        visit(value, 0)
        schema = StructType.fromJson(value)
        to_arrow_schema(schema)
        return schema
    except Exception:
        raise FabricResultError("The remote Spark schema is invalid or unsupported.") from None


def decode_dataframe_result(text: str, max_rows: int, max_bytes: int) -> DataFrameResult:
    """Decode an envelope whose metadata and base64 Arrow bytes share one byte budget."""
    try:
        if len(text.encode("utf-8")) > max_bytes:
            raise ValueError("Envelope byte limit")
        payload = load_json(text)
        if not isinstance(payload, dict) or set(payload) != {"schema", "arrow", "row_count"}:
            raise ValueError("Invalid result fields")
        count = payload["row_count"]
        if type(count) is not int or not 0 <= count <= max_rows:
            raise ValueError("Row limit")
        if not isinstance(payload["schema"], str) or not isinstance(payload["arrow"], str):
            raise ValueError("Invalid result types")
        schema = parse_schema(payload["schema"])
        encoded = payload["arrow"]
        if len(encoded) > 4 * ((max_bytes + 2) // 3):
            raise ValueError("Arrow byte limit")
        arrow = base64.b64decode(encoded, validate=True)
        if base64.b64encode(arrow).decode("ascii") != encoded or len(arrow) > max_bytes:
            raise ValueError("Invalid Arrow encoding")
        if not arrow.endswith(b"\xff\xff\xff\xff\x00\x00\x00\x00"):
            raise ValueError("Incomplete Arrow stream")
        # Reject extension deserializers before open_stream can invoke registered code.
        messages = pa.BufferReader(arrow)
        while messages.tell() < len(arrow) - 8:
            message = pa.ipc.read_message(messages)
            if b"ARROW:extension:" in message.metadata.to_pybytes():
                raise ValueError("Unsupported Arrow extension")
        source = pa.BufferReader(arrow)
        reader = pa.ipc.open_stream(source)
        expected = to_arrow_schema(schema)
        if not reader.schema.equals(expected, check_metadata=True):
            raise ValueError("Arrow schema mismatch")
        rows = 0
        size = 0
        batches = 0
        for batch in reader:
            batch.validate(full=True)
            batches += 1
            rows += batch.num_rows
            size += batch.nbytes
            if rows > max_rows or size > max_bytes:
                raise ValueError("Arrow content limit")
        if not batches or rows != count or source.tell() != len(arrow):
            raise ValueError("Arrow count or stream mismatch")
        return DataFrameResult(schema=schema, arrow=arrow, row_count=count)
    except FabricResultError:
        raise
    except Exception:
        raise FabricResultError(
            "The remote typed result is invalid or exceeds its limits."
        ) from None
