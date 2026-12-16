"""Opt-in, finite-trigger Structured Streaming: fail-closed validation and code generation.

Compilation has no Spark side effects. Client strings reach generated Python only as
``repr()`` literals after anchored, length-bounded validation; there is no SQL text.
foreachBatch is trusted remote code behind both ``allow_streaming`` and
``allow_python_udfs``; its payload is never unpickled on the client.
"""

import base64
import re
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from pyspark import cloudpickle
from pyspark.sql.connect.proto import commands_pb2 as commands

from fabric.spark.livy.connect.dataframe import _Compiler, _only
from fabric.spark.livy.connect.errors import FabricResultError, UnsupportedOperationError
from fabric.spark.livy.connect.python_execution import (
    DEFAULT_MAX_PYTHON_UDF_BYTES,
    validate_python_limits,
)
from fabric.spark.livy.connect.results import load_json
from fabric.spark.livy.connect.writes import _identifier, _names

MAX_STREAM_RUNS = 32
AWAIT_SLICE_MS = 20_000
SOURCE_FORMATS = frozenset({"delta", "parquet", "csv", "json", "text"})
_MAX_PLAN_BYTES = 256_000
_MAX_PATH = 4096
_MAX_OPTION_KEY = 128
_MAX_OPTION_VALUE = 4096
_MAX_TABLE_NAME = 1024
_MAX_LAYOUT_COLUMNS = 64
_OPTION_KEY = re.compile(r"[A-Za-z][A-Za-z0-9_.]{0,127}")
_NAME_PART = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,127}")
_DELAY = re.compile(r"[1-9][0-9]{0,5} (?:second|seconds|minute|minutes|hour|hours|day|days)")
_CONDITION_PART = re.compile(r"[A-Z][A-Z0-9_]{0,63}")
_EXCEPTION_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,127}")
_DELTA_SOURCE_OPTIONS = frozenset({
    "maxfilespertrigger", "maxbytespertrigger", "ignoredeletes", "ignorechanges",
    "skipchangecommits", "startingversion", "startingtimestamp", "witheventtimeorder",
})
_FILE_SOURCE_OPTIONS = frozenset({
    "maxfilespertrigger", "latestfirst", "filenameonly", "maxfileage",
})
_FORMAT_SOURCE_OPTIONS = {
    "delta": _DELTA_SOURCE_OPTIONS,
    "csv": _FILE_SOURCE_OPTIONS | {
        "header", "sep", "delimiter", "quote", "escape", "nullvalue", "dateformat",
        "timestampformat", "encoding", "multiline", "comment",
    },
    "json": _FILE_SOURCE_OPTIONS | {
        "multiline", "primitivesasstring", "dateformat", "timestampformat", "encoding",
    },
    "parquet": _FILE_SOURCE_OPTIONS | {"mergeschema"},
    "text": _FILE_SOURCE_OPTIONS | {"wholetext", "linesep"},
}
_SINK_OPTIONS = {
    "delta": frozenset({"checkpointlocation", "mergeschema", "usermetadata"}),
    "parquet": frozenset({"checkpointlocation", "compression"}),
    "json": frozenset({"checkpointlocation", "compression"}),
    "csv": frozenset({"checkpointlocation", "compression", "header", "sep"}),
    "foreach_batch": frozenset({"checkpointlocation"}),
}
_OUTPUT_MODES = {
    "delta": frozenset({"append", "complete"}),
    "parquet": frozenset({"append"}),
    "json": frozenset({"append"}),
    "csv": frozenset({"append"}),
    "foreach_batch": frozenset({"append", "complete", "update"}),
}
_START_FIELDS = {
    "input", "format", "options", "partitioning_column_names", "processing_time_interval",
    "available_now", "once", "continuous_checkpoint_interval", "output_mode", "query_name",
    "path", "table_name", "foreach_writer", "foreach_batch", "clustering_column_names",
}
QUERY_OPERATIONS = frozenset({
    "status", "last_progress", "recent_progress", "explain", "exception", "stop",
    "await_termination",
})
MANAGER_OPERATIONS = frozenset({
    "active", "get_query", "await_any_termination", "reset_terminated",
})
STREAMING_EXCEPTION_CLASS = "org.apache.spark.sql.streaming.StreamingQueryException"
STREAMING_START_REJECTED = "Fabric streaming start rejected"
STREAMING_PYTHON_ERRORS = {
    "Fabric foreachBatch Python version mismatch":
        "foreachBatch requires the remote Python major.minor to match the client. "
        "No closure was deserialized and no query was started.",
    "Fabric foreachBatch PySpark compatibility mismatch":
        "foreachBatch targets Fabric Runtime 2.0 (remote PySpark 4.1.x) with the pinned "
        "pyspark-client 4.1.1. No closure was deserialized and no query was started.",
    "Fabric foreachBatch cloudpickle compatibility mismatch":
        "foreachBatch requires the remote bundled cloudpickle version to match the client's. "
        "No closure was deserialized and no query was started.",
    "Fabric foreachBatch closure dependency unavailable":
        "The trusted foreachBatch closure references a dependency unavailable on the remote "
        "driver. No query was started; package upload and installation are not automatic.",
    "Fabric foreachBatch serialized command invalid":
        "The foreachBatch serialized command is invalid or incompatible with the remote runtime. "
        "No query was started.",
    "Fabric foreachBatch payload shape invalid":
        "The foreachBatch command must deserialize to a callable. No query was started.",
}
STREAMING_REJECTIONS = {
    "Fabric streaming query limit reached":
        f"The owned limit of {MAX_STREAM_RUNS} streaming query runs per session was reached; "
        "close this session and create a new one.",
    "Fabric streaming query name is active":
        "A streaming query with this name is already active in the session; "
        "the existing query was not changed.",
    "Fabric streaming table not found":
        "The streaming source table does not exist.",
    "Fabric streaming table is not Delta":
        "Streaming table sources and toTable targets must be Delta tables.",
}

# Remote helpers run only inside the generated operation function on the Fabric driver.
STREAM_HELPERS = (
    """def _fabric_condition(value):
    import re
    try:
        text = value.getCondition()
    except Exception:
        return None
    if not isinstance(text, str) or len(text) > 128:
        return None
    return text if re.fullmatch('[A-Z][A-Z0-9_.]{0,127}', text) else None""",
    """def _fabric_rejection(error, markers):
    message = str(error) if type(error) is ValueError else ''
    return {
        'ok': False,
        'error': type(error).__name__[:128],
        'marker': message if message in markers else None,
        'condition': _fabric_condition(error),
    }""",
    """def _fabric_conditions(error):
    if error is None:
        return None, None
    top = _fabric_condition(error)
    cause = None
    current = error
    for _ in range(8):
        try:
            current = current.getCause()
        except Exception:
            current = None
        if current is None:
            break
        cause = _fabric_condition(current)
        if cause is not None:
            break
    return top, cause""",
)
_STREAM_TABLE_HELPER = """def _fabric_stream_table(name, source):
    if not spark.catalog.tableExists(name):
        if source:
            raise ValueError('Fabric streaming table not found')
        return
    from delta.tables import DeltaTable
    try:
        DeltaTable.forName(spark, name)
    except Exception:
        raise ValueError('Fabric streaming table is not Delta') from None"""
# Version checks precede the load; the trusted closure itself is not inspected.
_FOREACH_BATCH_PREAMBLE = """def _fabric_foreach_batch(encoded, python_version, pickle_version):
    import sys
    import base64
    import pickle
    import pyspark
    from pyspark import cloudpickle
    if '.'.join(map(str, sys.version_info[:2])) != python_version:
        raise ValueError('Fabric foreachBatch Python version mismatch')
    if pyspark.__version__.split('.')[:2] != ['4', '1']:
        raise ValueError('Fabric foreachBatch PySpark compatibility mismatch')
    if cloudpickle.__version__ != pickle_version:
        raise ValueError('Fabric foreachBatch cloudpickle compatibility mismatch')
    try:
        function = cloudpickle.loads(base64.b64decode(encoded, validate=True))
    except ImportError:
        raise ValueError('Fabric foreachBatch closure dependency unavailable') from None
    except (pickle.UnpicklingError, EOFError, ValueError, AttributeError, TypeError):
        raise ValueError('Fabric foreachBatch serialized command invalid') from None
    if not callable(function):
        raise ValueError('Fabric foreachBatch payload shape invalid')
    return function"""


@dataclass(frozen=True)
class CompiledStreamStart:
    """Validated, side-effect-free preparation statements and one start expression."""

    statements: tuple[str, ...]
    start: str
    query_name: str | None = None
    runtime_compatibility: tuple[str, ...] = ()


@dataclass(frozen=True)
class StreamCommand:
    """One validated query or manager control operation."""

    operation: str
    query: tuple[str, str] | None = None
    query_id: str | None = None
    extended: bool = False
    timeout_ms: int | None = None


@dataclass(frozen=True)
class ForeachBatchFunction:
    encoded: str
    python_version: str
    payload_bytes: int

    @property
    def requirement(self) -> str:
        return (
            f"Python {self.python_version}; Fabric Runtime 2.0 / PySpark 4.1.x; "
            f"cloudpickle {cloudpickle.__version__}"
        )

    def expression(self) -> str:
        return (
            f"_fabric_foreach_batch({self.encoded!r}, {self.python_version!r}, "
            f"{cloudpickle.__version__!r})"
        )


def remote_path(path: str, label: str) -> str:
    """Accept one bounded remote path; client-local forms are never uploaded."""
    if not isinstance(path, str) or len(path) > _MAX_PATH:
        raise UnsupportedOperationError(f"The {label} must be at most {_MAX_PATH} characters.")
    if not path.strip() or any(ord(char) < 32 for char in path):
        raise UnsupportedOperationError(
            f"The {label} must be nonempty and contain no NUL or control characters."
        )
    if re.match(r"(?i)^(?:file:|local:|[a-z]:)", path) or path.startswith(("\\", "~/", "~\\")):
        raise UnsupportedOperationError(
            f"Client-local {label}s are unsupported; supply a remote Spark path such as Files/..."
        )
    return path


def _normalized(path: str) -> str:
    return path.rstrip("/").casefold()


def _disjoint(first: str, second: str, labels: str) -> None:
    a, b = _normalized(first), _normalized(second)
    if a == b or a.startswith(b + "/") or b.startswith(a + "/"):
        raise UnsupportedOperationError(
            f"The {labels} must be separate locations; neither may equal or contain the other."
        )


def _option_keys(options: Mapping[str, str]) -> dict[str, str]:
    """Map case-folded keys to their original spelling; reject duplicates and bad values."""
    keys: dict[str, str] = {}
    for key, value in sorted(options.items()):
        if not isinstance(key, str) or len(key) > _MAX_OPTION_KEY or not _OPTION_KEY.fullmatch(
            key,
        ):
            raise UnsupportedOperationError(
                "Streaming option keys must be ASCII names of at most 128 characters."
            )
        folded = key.lower()
        if folded in keys:
            raise UnsupportedOperationError(
                f"Duplicate case-insensitive streaming option: {key!r}."
            )
        if not isinstance(value, str) or len(value) > _MAX_OPTION_VALUE or "\x00" in value:
            raise UnsupportedOperationError(
                f"Streaming option values must be at most {_MAX_OPTION_VALUE} characters "
                "without NUL."
            )
        keys[folded] = key
    return keys


def source_options(options: Mapping[str, str], format: str) -> dict[str, str]:
    """Return provider-allowlisted source options, preserving their spelling."""
    allowed = _FORMAT_SOURCE_OPTIONS[format]
    keys = _option_keys(options)
    for folded, key in keys.items():
        if folded == "path":
            raise UnsupportedOperationError(
                "Supply the streaming source path as the load() argument, not a 'path' option."
            )
        if folded not in allowed:
            raise UnsupportedOperationError(
                f"Unsupported {format} streaming source option: {key!r}."
            )
    return {key: options[key] for key in keys.values()}


def stream_table_name(name: str) -> str:
    if not isinstance(name, str) or len(name) > _MAX_TABLE_NAME:
        raise UnsupportedOperationError(
            f"Streaming table names must be at most {_MAX_TABLE_NAME} characters."
        )
    return _identifier(name)


def event_time_column(name: str) -> str:
    """Accept a simple or dotted column name of plain identifier parts."""
    if not isinstance(name, str) or not name or len(name) > 1031:
        raise UnsupportedOperationError("withWatermark requires a bounded event-time column name.")
    parts = name.split(".")
    if len(parts) > 8 or any(not _NAME_PART.fullmatch(part) for part in parts):
        raise UnsupportedOperationError(
            "withWatermark requires an event-time column of plain identifier parts."
        )
    return name


def watermark_delay(delay: str) -> str:
    if not isinstance(delay, str) or len(delay) > 32 or not _DELAY.fullmatch(delay):
        raise UnsupportedOperationError(
            "withWatermark requires a delay such as '10 minutes' "
            "(1-999999 seconds, minutes, hours or days)."
        )
    return delay


def query_name(name: str) -> str:
    if not isinstance(name, str) or len(name) > 128 or not _NAME_PART.fullmatch(name):
        raise UnsupportedOperationError(
            "queryName requires an ASCII identifier of at most 128 characters."
        )
    return name


def query_uuid(value: str, label: str = "streaming query identifier") -> str:
    """Accept only the canonical lowercase UUID strings this bridge returned."""
    if not isinstance(value, str) or len(value) != 36:
        raise UnsupportedOperationError(f"A canonical {label} is required.")
    try:
        parsed = str(UUID(value))
    except ValueError:
        raise UnsupportedOperationError(f"A canonical {label} is required.") from None
    if parsed != value:
        raise UnsupportedOperationError(f"A canonical {label} is required.")
    return value


def condition(value: object) -> str | None:
    """Retain only bounded Spark condition names; never remote messages or parameters."""
    if not isinstance(value, str) or len(value) > 128:
        return None
    parts = value.split(".")
    if len(parts) > 4 or any(not _CONDITION_PART.fullmatch(part) for part in parts):
        return None
    return value


def exception_name(value: object) -> str | None:
    if isinstance(value, str) and len(value) <= 128 and _EXCEPTION_NAME.fullmatch(value):
        return value
    return None


def _layout(values: Iterable[str], label: str) -> list[str]:
    names = list(values)
    if len(names) > _MAX_LAYOUT_COLUMNS or any(
        not isinstance(name, str) or len(name) > _MAX_TABLE_NAME for name in names
    ):
        raise UnsupportedOperationError(
            f"{label} accepts at most {_MAX_LAYOUT_COLUMNS} columns of bounded length."
        )
    return _names(names)


def validate_foreach_batch(
    value: commands.StreamingForeachFunction, *, allow_python_udfs: bool,
    max_python_udf_bytes: int,
) -> ForeachBatchFunction:
    """Check the pinned client's raw cloudpickled callable without loading it."""
    validate_python_limits(allow_python_udfs, max_python_udf_bytes)
    if not allow_python_udfs:
        raise UnsupportedOperationError(
            "foreachBatch is trusted remote Python; it requires both allow_streaming=True "
            "and allow_python_udfs=True."
        )
    _only(value, {"python_function"})
    if value.WhichOneof("function") != "python_function":
        raise UnsupportedOperationError("foreachBatch requires a Python function.")
    function = value.python_function
    _only(function, {"command", "python_ver"})
    version = function.python_ver
    if len(version) > 8 or not re.fullmatch(r"3\.[0-9]{1,3}", version):
        raise UnsupportedOperationError("foreachBatch python_ver must be a Python 3 major.minor.")
    if not function.command or len(function.command) > max_python_udf_bytes:
        raise UnsupportedOperationError(
            "foreachBatch command must contain "
            f"1..max_python_udf_bytes={max_python_udf_bytes} bytes."
        )
    return ForeachBatchFunction(
        base64.b64encode(function.command).decode("ascii"), version, len(function.command),
    )


def compile_stream_start(
    command: commands.Command,
    *,
    max_local_rows: int = 10_000,
    max_local_bytes: int = 1_048_576,
    allow_python_udfs: bool = False,
    max_python_udf_bytes: int = DEFAULT_MAX_PYTHON_UDF_BYTES,
    remote_relations: Mapping[str, str] | None = None,
    registered_python_udfs: frozenset[str] = frozenset(),
) -> CompiledStreamStart:
    """Validate an entire writeStream start before returning any executable source."""
    if not isinstance(command, commands.Command):
        raise UnsupportedOperationError("An OSS Connect Command is required.")
    python_budget = max_python_udf_bytes if allow_python_udfs else 0
    if command.ByteSize() > _MAX_PLAN_BYTES + max_local_bytes + 2 * python_budget:
        raise UnsupportedOperationError("The streaming start plan exceeds the size limit.")
    known = commands.Command()
    known.CopyFrom(command)
    known.DiscardUnknownFields()
    if known.SerializeToString(deterministic=True) != command.SerializeToString(deterministic=True):
        raise UnsupportedOperationError("Unknown fields in the streaming protocol version.")
    if command.WhichOneof("command_type") != "write_stream_operation_start":
        raise UnsupportedOperationError("A writeStream start command is required.")
    _only(command, {"write_stream_operation_start"})
    value = command.write_stream_operation_start
    _only(value, _START_FIELDS)
    if not value.HasField("input"):
        raise UnsupportedOperationError("writeStream requires an input DataFrame.")
    trigger = value.WhichOneof("trigger")
    if trigger not in {"available_now", "once"} or getattr(value, trigger) is not True:
        raise UnsupportedOperationError(
            "Phase-1 streaming supports only finite trigger(availableNow=True) or "
            "trigger(once=True); processingTime, continuous and the default unbounded "
            "trigger are not implemented."
        )
    if value.HasField("foreach_writer"):
        raise UnsupportedOperationError("foreach is not implemented; use foreachBatch.")
    destination = value.WhichOneof("sink_destination")
    target = getattr(value, destination) if destination is not None else ""
    foreach = value.HasField("foreach_batch")
    options = dict(value.options)
    keys = _option_keys(options)
    if "path" in keys:
        if destination is not None or foreach:
            raise UnsupportedOperationError(
                "Supply a streaming sink path once, as start(path) or a single 'path' option; "
                "it cannot be combined with toTable or foreachBatch."
            )
        destination, target = "path", options.pop(keys.pop("path"))
    if foreach == (destination is not None):
        raise UnsupportedOperationError(
            "A streaming sink requires exactly one of toTable(name), start(path) "
            "or foreachBatch(function)."
        )
    sink_format = value.format.lower()
    if destination == "table_name":
        if sink_format not in {"", "delta"}:
            raise UnsupportedOperationError("Streaming toTable supports only Delta tables.")
        target = stream_table_name(target)
        sink = "delta"
    elif destination == "path":
        if sink_format not in {"delta", "parquet", "csv", "json"}:
            raise UnsupportedOperationError(
                "start(path) requires an explicit delta, parquet, csv or json format."
            )
        target = remote_path(target, "streaming sink path")
        sink = sink_format
    else:
        if value.format:
            raise UnsupportedOperationError("foreachBatch does not accept a sink format.")
        sink = "foreach_batch"
    for folded, key in keys.items():
        if folded == "queryname":
            raise UnsupportedOperationError(
                "Use queryName(...), not a 'queryName' option, to name a streaming query."
            )
        if folded not in _SINK_OPTIONS[sink]:
            raise UnsupportedOperationError(f"Unsupported streaming sink option: {key!r}.")
    if "checkpointlocation" not in keys:
        raise UnsupportedOperationError(
            "Every streaming sink requires an explicit checkpointLocation option."
        )
    checkpoint = remote_path(options[keys["checkpointlocation"]], "checkpointLocation")
    if destination == "path":
        _disjoint(checkpoint, target, "checkpointLocation and sink path")
    mode = value.output_mode.lower() or "append"
    if mode not in _OUTPUT_MODES[sink]:
        raise UnsupportedOperationError(
            f"Unsupported output mode {value.output_mode[:16]!r} for this sink; supported: "
            f"{', '.join(sorted(_OUTPUT_MODES[sink]))}."
        )
    name = query_name(value.query_name) if value.query_name else None
    partition = _layout(value.partitioning_column_names, "partitionBy")
    cluster = _layout(value.clustering_column_names, "clusterBy")
    if partition and cluster:
        raise UnsupportedOperationError("clusterBy cannot be combined with partitionBy.")
    if cluster and sink != "delta":
        raise UnsupportedOperationError("Streaming clusterBy is supported only for Delta sinks.")
    if partition and sink == "foreach_batch":
        raise UnsupportedOperationError("foreachBatch does not accept partitionBy.")
    function = (
        validate_foreach_batch(
            value.foreach_batch, allow_python_udfs=allow_python_udfs,
            max_python_udf_bytes=max_python_udf_bytes,
        ) if foreach else None
    )
    compiler = _Compiler(
        max_local_rows=max_local_rows, max_local_bytes=max_local_bytes,
        allow_python_udfs=allow_python_udfs, max_python_udf_bytes=max_python_udf_bytes,
        remote_relations=remote_relations, registered_python_udfs=registered_python_udfs,
        allow_streaming_reads=True,
    )
    compiler.validate_plan(value.input)
    try:
        source = compiler.relation(value.input, 0)
    except RecursionError:
        raise UnsupportedOperationError(
            "The streaming plan exceeds the complexity limit."
        ) from None
    if not compiler.streaming_reads:
        raise UnsupportedOperationError(
            "writeStream requires a streaming DataFrame created with spark.readStream."
        )
    for location in compiler.stream_paths:
        _disjoint(checkpoint, location, "checkpointLocation and streaming source path")
        if destination == "path":
            _disjoint(target, location, "streaming sink path and source path")
    sink_options = {key: options[key] for key in keys.values()}
    lines = [f"_writer = {source}.writeStream"]
    if sink != "foreach_batch":
        lines.append(f"_writer = _writer.format({sink!r})")
    lines.append(f"_writer = _writer.outputMode({mode!r})")
    lines.append(f"_writer = _writer.options(**{sink_options!r})")
    if partition:
        lines.append(f"_writer = _writer.partitionBy(*{partition!r})")
    if cluster:
        lines.append(f"_writer = _writer.clusterBy(*{cluster!r})")
    if name is not None:
        lines.append(f"_writer = _writer.queryName({name!r})")
    lines.append(
        "_writer = _writer.trigger(availableNow=True)" if trigger == "available_now"
        else "_writer = _writer.trigger(once=True)"
    )
    checks: list[str] = []
    tables = list(dict.fromkeys(compiler.stream_tables))
    if tables or destination == "table_name":
        checks.append(_STREAM_TABLE_HELPER)
        checks.extend(f"_fabric_stream_table({table!r}, True)" for table in tables)
        if destination == "table_name":
            checks.append(f"_fabric_stream_table({target!r}, False)")
    requirements: list[str] = []
    if function is not None:
        checks.append(_FOREACH_BATCH_PREAMBLE)
        checks.append(f"_fabric_batch_function = {function.expression()}")
        lines.append("_writer = _writer.foreachBatch(_fabric_batch_function)")
        requirements.append(function.requirement)
    compiler.statements.extend(lines)
    preview = compiler.finish("")
    if destination == "table_name":
        start = f"_writer.toTable({target!r})"
    elif destination == "path":
        start = f"_writer.start({target!r})"
    else:
        start = "_writer.start()"
    return CompiledStreamStart(
        (*checks, *preview.preamble, *preview.statements), start, name,
        tuple(dict.fromkeys((*preview.runtime_compatibility, *requirements))),
    )


def _flag(value: commands.StreamingQueryCommand | commands.StreamingQueryManagerCommand,
          kind: str) -> None:
    if getattr(value, kind) is not True:
        raise UnsupportedOperationError(f"The streaming {kind} command must be set to true.")


def _timeout(value: object) -> int | None:
    if not value.HasField("timeout_ms"):  # type: ignore[attr-defined]
        return None
    timeout = value.timeout_ms  # type: ignore[attr-defined]
    if type(timeout) is not int or timeout <= 0:
        raise UnsupportedOperationError("A streaming await timeout must be positive.")
    return timeout


def compile_query_command(value: commands.StreamingQueryCommand) -> StreamCommand:
    """Validate a StreamingQuery control request; IDs must be canonical UUIDs."""
    kind = value.WhichOneof("command")
    if kind == "process_all_available":
        raise UnsupportedOperationError(
            "processAllAvailable is not implemented in phase 1; use "
            "trigger(availableNow=True) with awaitTermination()."
        )
    if kind not in QUERY_OPERATIONS:
        raise UnsupportedOperationError("Unsupported streaming query command.")
    _only(value, {"query_id", kind})
    if not value.HasField("query_id"):
        raise UnsupportedOperationError("A streaming query identifier is required.")
    _only(value.query_id, {"id", "run_id"})
    query = (query_uuid(value.query_id.id), query_uuid(value.query_id.run_id))
    if kind == "explain":
        _only(value.explain, {"extended"})
        return StreamCommand(kind, query, extended=value.explain.extended)
    if kind == "await_termination":
        _only(value.await_termination, {"timeout_ms"})
        return StreamCommand(kind, query, timeout_ms=_timeout(value.await_termination))
    _flag(value, kind)
    return StreamCommand(kind, query)


def compile_manager_command(value: commands.StreamingQueryManagerCommand) -> StreamCommand:
    """Validate a StreamingQueryManager request; listener operations are not implemented."""
    kind = value.WhichOneof("command")
    if kind in {"add_listener", "remove_listener", "list_listeners"}:
        raise UnsupportedOperationError(
            "Streaming query listeners are not implemented; poll query status and progress."
        )
    if kind not in MANAGER_OPERATIONS:
        raise UnsupportedOperationError("Unsupported streaming query manager command.")
    _only(value, {kind})
    if kind == "get_query":
        text = value.get_query
        if len(text) > 45:
            raise UnsupportedOperationError("streams.get requires a UUID query identifier.")
        try:
            identifier = str(UUID(text))
        except ValueError:
            raise UnsupportedOperationError(
                "streams.get requires a UUID query identifier."
            ) from None
        return StreamCommand(kind, query_id=identifier)
    if kind == "await_any_termination":
        _only(value.await_any_termination, {"timeout_ms"})
        return StreamCommand(kind, timeout_ms=_timeout(value.await_any_termination))
    _flag(value, kind)
    return StreamCommand(kind)


def _budget_lines(budget: int) -> list[str]:
    # Drop whole oldest entries; progress JSON strings are never truncated.
    return [
        "_kept = []",
        "_size = 0",
        "for _item in reversed(_items):\n"
        "    _size += len(json.dumps(_item)) + 2\n"
        f"    if _size > {budget}:\n"
        "        break\n"
        "    _kept.append(_item)",
        "_kept.reverse()",
        "_result = {'ok': False, 'too_large': True} if _items and not _kept "
        "else {'ok': True, 'progress': _kept}",
    ]


def command_body(command: StreamCommand, max_result_bytes: int) -> list[str]:
    """Generate remote statements that leave a typed ``_result`` dictionary."""
    if not isinstance(command, StreamCommand):
        raise ValueError("Expected a validated streaming command.")
    budget = max(0, max_result_bytes - 4096)
    operation = command.operation
    if operation == "stop_all":
        return [
            "for _query in list(_streams.values()):\n"
            "    if _query.isActive:\n"
            "        _query.stop()",
            "_result = {'ok': True}",
        ]
    if operation in MANAGER_OPERATIONS:
        if operation == "active":
            return [
                "_result = {'ok': True, 'queries': [[_key[0], _key[1], _query.name] "
                "for _key, _query in _streams.items() if _query.isActive]}",
            ]
        if operation == "get_query":
            identifier = query_uuid(command.query_id or "")
            return [
                "_result = {'ok': True, 'queries': [[_key[0], _key[1], _query.name] "
                f"for _key, _query in _streams.items() if _key[0] == {identifier!r} "
                "and _query.isActive][:1]}",
            ]
        if operation == "reset_terminated":
            return ["spark.streams.resetTerminated()", "_result = {'ok': True}"]
        return [
            "try:\n"
            "    _result = {'ok': True, 'terminated': "
            f"bool(spark.streams._jsqm.awaitAnyTermination({_slice(command)}))}}\n"
            "except _FabricStreamingQueryException as _error:\n"
            "    _top, _cause = _fabric_conditions(getattr(_error, '_origin', None))\n"
            "    _result = {'ok': False, 'failed': True, 'error_class': _top, 'cause': _cause}",
        ]
    if operation not in QUERY_OPERATIONS or command.query is None:
        raise ValueError("Unsupported streaming command.")
    query_id, run_id = (query_uuid(item) for item in command.query)
    if operation == "status":
        body = [
            "_status = _query.status",
            "_result = {'ok': True, 'message': str(_status.get('message', '')), "
            "'data': bool(_status.get('isDataAvailable')), "
            "'trigger': bool(_status.get('isTriggerActive')), 'active': bool(_query.isActive)}",
            "if len(json.dumps(_result['message'])) > 4096:\n"
            "    _result = {'ok': False, 'too_large': True}",
        ]
    elif operation == "last_progress":
        body = [
            "_progress = _query._jsq.lastProgress()",
            "_items = [] if _progress is None else [str(_progress.json())]",
            *_budget_lines(budget),
        ]
    elif operation == "recent_progress":
        body = [
            "_items = [str(_item.json()) for _item in _query._jsq.recentProgress()]",
            *_budget_lines(budget),
        ]
    elif operation == "explain":
        body = [
            f"_text = str(_query._jsq.explainInternal({command.extended is True!r}))",
            f"_result = {{'ok': True, 'text': _text}} if len(json.dumps(_text)) <= {budget} "
            "else {'ok': False, 'too_large': True}",
        ]
    elif operation == "exception":
        body = [
            "_option = _query._jsq.exception()",
            "if _option.isDefined():\n"
            "    _top, _cause = _fabric_conditions(_option.get())\n"
            "    _result = {'ok': True, 'failed': True, 'error_class': _top, 'cause': _cause}\n"
            "else:\n"
            "    _result = {'ok': True, 'failed': False}",
        ]
    elif operation == "stop":
        body = ["_query.stop()", "_result = {'ok': True}"]
    else:
        body = [
            "_result = {'ok': True, 'terminated': "
            f"bool(_query._jsq.awaitTermination({_slice(command)}))}}",
        ]
    lines = [
        f"_query = _streams.get(({query_id!r}, {run_id!r}))",
        "if _query is None:\n    _result = {'ok': False, 'missing': True}",
        "else:\n    try:\n"
        + "\n".join(
            f"        {line}" for statement in body for line in statement.splitlines()
        )
        + "\n    except _FabricStreamingQueryException as _error:\n"
        "        _top, _cause = _fabric_conditions(getattr(_error, '_origin', None))\n"
        "        _result = {'ok': False, 'failed': True, 'error_class': _top, 'cause': _cause}",
    ]
    return lines


def _slice(command: StreamCommand) -> int:
    timeout = command.timeout_ms
    if type(timeout) is not int or not 0 < timeout <= AWAIT_SLICE_MS:
        raise ValueError("A bounded streaming await slice is required.")
    return timeout


def _optional_text(value: object) -> bool:
    return value is None or (isinstance(value, str) and len(value) <= 128)


def _is_true(value: object) -> bool:
    return value is True


def _is_false(value: object) -> bool:
    return value is False


def _is_bool(value: object) -> bool:
    return type(value) is bool


def _progress(value: object) -> bool:
    if not isinstance(value, list) or any(not isinstance(item, str) for item in value):
        return False
    for item in value:
        try:
            parsed = load_json(item)
        except FabricResultError:
            return False
        if not isinstance(parsed, dict):
            return False
    return True


def _queries(value: object) -> bool:
    if not isinstance(value, list) or len(value) > MAX_STREAM_RUNS:
        return False
    for item in value:
        if not isinstance(item, list) or len(item) != 3:
            return False
        try:
            query_uuid(item[0])
            query_uuid(item[1])
        except UnsupportedOperationError:
            return False
        if item[2] is not None and (
            not isinstance(item[2], str) or len(item[2]) > 128
            or not _NAME_PART.fullmatch(item[2])
        ):
            return False
    return True


_SHAPES: dict[str, tuple[dict[str, Callable[[object], bool]], ...]] = {
    "status": ({
        "ok": _is_true, "message": lambda value: isinstance(value, str), "data": _is_bool,
        "trigger": _is_bool, "active": _is_bool,
    },),
    "last_progress": ({"ok": _is_true, "progress": _progress},),
    "recent_progress": ({"ok": _is_true, "progress": _progress},),
    "explain": ({"ok": _is_true, "text": lambda value: isinstance(value, str)},),
    "exception": (
        {"ok": _is_true, "failed": _is_false},
        {"ok": _is_true, "failed": _is_true, "error_class": _optional_text,
         "cause": _optional_text},
    ),
    "stop": ({"ok": _is_true},),
    "stop_all": ({"ok": _is_true},),
    "reset_terminated": ({"ok": _is_true},),
    "await_termination": ({"ok": _is_true, "terminated": _is_bool},),
    "await_any_termination": ({"ok": _is_true, "terminated": _is_bool},),
    "active": ({"ok": _is_true, "queries": _queries},),
    "get_query": ({"ok": _is_true, "queries": _queries},),
}
_FAILURE_SHAPES: tuple[dict[str, Callable[[object], bool]], ...] = (
    {"ok": _is_false, "failed": _is_true, "error_class": _optional_text,
     "cause": _optional_text},
    {"ok": _is_false, "too_large": _is_true},
    {"ok": _is_false, "missing": _is_true},
)


def validate_result(
    operation: str, value: object, *, query_name: str | None = None,
) -> dict[str, Any]:
    """Accept only the exact typed shapes generated by the remote streaming code."""
    if not isinstance(value, dict):
        raise FabricResultError("The remote streaming response is invalid.")
    if operation == "start":
        if value.get("ok") is True:
            if (
                set(value) != {"ok", "id", "run_id", "name"}
                or value["name"] != query_name
            ):
                raise FabricResultError("The remote streaming start acknowledgement is invalid.")
            try:
                query_uuid(value["id"])
                query_uuid(value["run_id"])
            except UnsupportedOperationError:
                raise FabricResultError(
                    "The remote streaming start acknowledgement is invalid."
                ) from None
            return value
        if (
            set(value) != {"ok", "error", "marker", "condition"} or value["ok"] is not False
            or not isinstance(value["error"], str) or not _optional_text(value["marker"])
            or not _optional_text(value["condition"])
        ):
            raise FabricResultError("The remote streaming start response is invalid.")
        return value
    shapes = _SHAPES.get(operation)
    if shapes is None:
        raise ValueError("Unsupported streaming operation.")
    for shape in (*shapes, *_FAILURE_SHAPES):
        if set(value) == set(shape) and all(check(value[key]) for key, check in shape.items()):
            return value
    raise FabricResultError("The remote streaming response is invalid.")
