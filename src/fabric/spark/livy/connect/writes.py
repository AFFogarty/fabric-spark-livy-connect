"""Fail-closed translation of OSS Spark Connect batch write commands.

Compilation has no Spark side effects. The returned source uses the remote
``spark`` session and ``_f`` functions module; runtime capability errors propagate.
"""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass

import sqlglot
from google.protobuf.message import Message
from pyspark.sql.connect.proto import commands_pb2 as commands
from pyspark.sql.connect.proto import expressions_pb2 as expressions
from sqlglot import exp
from sqlglot.errors import SqlglotError

from fabric.spark.livy.connect.dataframe import _Compiler, _only, _Scope
from fabric.spark.livy.connect.errors import UnsupportedOperationError
from fabric.spark.livy.connect.python_execution import DEFAULT_MAX_PYTHON_UDF_BYTES

_PROVIDERS = frozenset({"delta", "parquet", "orc", "csv", "json", "text", "xml"})
_MAX_PLAN_BYTES = 256_000


@dataclass(frozen=True)
class CompiledWrite:
    """Validated, complete Python statements for one batch write."""

    statements: tuple[str, ...]
    runtime_compatibility: tuple[str, ...] = ()


def validate_sql_write(query: str) -> None:
    """Validate a SQL write without changing the caller's original SQL text."""
    from fabric.spark.livy.connect.query import compile_sql_write

    compile_sql_write(query)


def _required(text: str, label: str) -> str:
    if not text or "\x00" in text:
        raise UnsupportedOperationError(f"A non-empty {label} without NUL is required.")
    return text


def _provider(text: str) -> None:
    if text.lower() not in _PROVIDERS:
        raise UnsupportedOperationError(f"Unsupported batch write provider: {text!r}.")


def _names(values: Iterable[str]) -> list[str]:
    names = list(values)
    for name in names:
        _required(name, "column name")
    if len(set(names)) != len(names):
        raise UnsupportedOperationError("Duplicate writer layout columns.")
    return names


def _options(options: Mapping[str, str]) -> dict[str, str]:
    result = dict(options)
    for key, value in result.items():
        _required(key, "writer option")
        # Do not let options select a different connector or a streaming sink.
        if key.casefold() in {
            "provider",
            "spark.sql.sources.provider",
            "format",
            "source",
            "url",
            "driver",
            "dbtable",
            "query",
            "checkpointlocation",
            "readchangefeed",
            "readstream",
            "writestream",
        }:
            raise UnsupportedOperationError(f"Unsupported batch writer option: {key!r}.")
        if "\x00" in value:
            raise UnsupportedOperationError("NUL in writer option.")
    return result


def _identifier(text: str) -> str:
    """Validate an identifier without re-quoting or changing its component order."""
    _required(text, "table identifier")
    try:
        parsed = sqlglot.parse_one(text, read="spark", into=exp.Table)
    except SqlglotError:
        raise UnsupportedOperationError("Invalid table identifier.") from None
    if not isinstance(parsed, exp.Table) or not parsed.parts:
        raise UnsupportedOperationError("Invalid table identifier.")
    if any(not isinstance(part, exp.Identifier) for part in parsed.parts):
        raise UnsupportedOperationError("Only named table identifiers are supported.")
    if any(part.name.casefold() in {"jdbc", "stream"} for part in parsed.parts[:-1]):
        raise UnsupportedOperationError("JDBC and streaming sources are not supported.")
    if any(value for key, value in parsed.args.items() if key not in {"this", "db", "catalog"}):
        raise UnsupportedOperationError("Only named table identifiers are supported.")
    return text


def compile_write(
    command: commands.Command,
    *,
    max_local_rows: int = 10_000,
    max_local_bytes: int = 1_048_576,
    allow_python_udfs: bool = False,
    max_python_udf_bytes: int = DEFAULT_MAX_PYTHON_UDF_BYTES,
    remote_relations: Mapping[str, str] | None = None,
    registered_python_udfs: frozenset[str] = frozenset(),
) -> CompiledWrite:
    """Validate the entire command before returning source (never execute it)."""
    if not isinstance(command, commands.Command):
        raise UnsupportedOperationError("An OSS Connect Command is required.")
    compiler = _Compiler(
        max_local_rows=max_local_rows, max_local_bytes=max_local_bytes,
        allow_python_udfs=allow_python_udfs, max_python_udf_bytes=max_python_udf_bytes,
        remote_relations=remote_relations,
        registered_python_udfs=registered_python_udfs,
    )
    python_budget = max_python_udf_bytes if allow_python_udfs else 0
    if command.ByteSize() > _MAX_PLAN_BYTES + max_local_bytes + python_budget:
        raise UnsupportedOperationError("The batch write plan exceeds the size limit.")
    known = commands.Command()
    known.CopyFrom(command)
    known.DiscardUnknownFields()
    if known.SerializeToString(deterministic=True) != command.SerializeToString(deterministic=True):
        raise UnsupportedOperationError("Unknown fields in the write protocol version.")
    kind = command.WhichOneof("command_type")
    if kind not in {"write_operation", "write_operation_v2", "merge_into_table_command"}:
        raise UnsupportedOperationError(f"Unsupported batch write command: {kind}.")
    _only(command, {kind})
    _validate_sql_sources(known)
    if known.ByteSize() > _MAX_PLAN_BYTES:
        raise UnsupportedOperationError("The nonlocal write plan exceeds the 256 KB limit.")
    value = getattr(command, kind)
    compiler.validate_plan(
        value.source_table_plan if kind == "merge_into_table_command" else value.input
    )
    try:
        if kind == "write_operation":
            _v1(compiler, command.write_operation)
        elif kind == "write_operation_v2":
            _v2(compiler, command.write_operation_v2)
        else:
            _merge(compiler, command.merge_into_table_command)
    except RecursionError:
        raise UnsupportedOperationError("The write plan exceeds the complexity limit.") from None
    preview = compiler.finish("")
    return CompiledWrite(
        (*preview.preamble, *preview.statements), preview.runtime_compatibility,
    )


def _validate_sql_sources(command: commands.Command) -> None:
    """Validate SQL sources and strip local payloads from a size-checking copy."""
    from fabric.spark.livy.connect.query import compile_sql_write

    stack: list[Message] = [command]
    while stack:
        message = stack.pop()
        if message.DESCRIPTOR.full_name == "spark.connect.LocalRelation":
            message.ClearField("data")
        if message.DESCRIPTOR.full_name == "spark.connect.PythonUDF":
            message.ClearField("command")
        if message.DESCRIPTOR.full_name == "spark.connect.SQL":
            query = message.query  # type: ignore[attr-defined]
            compile_sql_write("INSERT INTO `_fabric_write_validation_target` " + query)
        if message.DESCRIPTOR.full_name == "spark.connect.Read.NamedTable":
            _identifier(message.unparsed_identifier)  # type: ignore[attr-defined]
        for field, value in message.ListFields():
            if field.message_type is not None:
                if field.is_repeated:
                    if not field.message_type.GetOptions().map_entry:
                        stack.extend(value)
                else:
                    stack.append(value)


def _v1(compiler: _Compiler, value: commands.WriteOperation) -> None:
    _only(
        value,
        {
            "input",
            "source",
            "path",
            "table",
            "mode",
            "sort_column_names",
            "partitioning_columns",
            "bucket_by",
            "options",
            "clustering_columns",
        },
    )
    mode = {0: None, 1: "append", 2: "overwrite", 3: "error", 4: "ignore"}
    if value.mode not in mode:
        raise UnsupportedOperationError("Unknown V1 save mode.")
    if value.HasField("source"):
        _provider(value.source)
    options = _options(value.options)
    partition = _names(value.partitioning_columns)
    cluster = _names(value.clustering_columns)
    sort = _names(value.sort_column_names)
    buckets: list[str] = []
    if value.HasField("bucket_by"):
        _only(value.bucket_by, {"num_buckets", "bucket_column_names"})
        buckets = _names(value.bucket_by.bucket_column_names)
        if not buckets or value.bucket_by.num_buckets <= 0:
            raise UnsupportedOperationError("Bucket count and columns must be non-empty/positive.")
    if sort and not buckets:
        raise UnsupportedOperationError("sortBy requires bucketBy.")
    if cluster and (partition or buckets):
        raise UnsupportedOperationError("clusterBy cannot be combined with partitionBy/bucketBy.")
    method = "save"
    target = ""
    if value.HasField("table"):
        _only(value.table, {"table_name", "save_method"})
        target = _identifier(value.table.table_name)
        method = {1: "saveAsTable", 2: "insertInto"}.get(value.table.save_method, "")
        if not method:
            raise UnsupportedOperationError("Unknown table save method.")
    elif value.HasField("path"):
        target = _required(value.path, "save path")
    elif not options.get("path"):
        raise UnsupportedOperationError("save requires a path or a path option.")
    source = compiler.relation(value.input, 0)
    lines = [f"_writer = {source}.write"]
    if value.HasField("source"):
        lines.append(f"_writer = _writer.format({value.source!r})")
    if mode[value.mode] is not None:
        lines.append(f"_writer = _writer.mode({mode[value.mode]!r})")
    if options:
        lines.append(f"_writer = _writer.options(**{options!r})")
    for columns, api in ((partition, "partitionBy"), (cluster, "clusterBy"), (sort, "sortBy")):
        if columns:
            lines.append(f"_writer = _writer.{api}(*{columns!r})")
    if buckets:
        lines.append(f"_writer = _writer.bucketBy({value.bucket_by.num_buckets}, *{buckets!r})")
    lines.append(f"_writer.{method}({target!r})" if target else "_writer.save()")
    compiler.statements.extend(lines)


def _partition(compiler: _Compiler, node: expressions.Expression, scope: _Scope) -> str:
    if node.WhichOneof("expr_type") == "unresolved_attribute":
        return compiler.expression(node, 0, scope)
    _only(node, {"common", "unresolved_function"})
    function = node.unresolved_function
    _only(
        function,
        {"function_name", "arguments", "is_distinct", "is_user_defined_function", "is_internal"},
    )
    name = function.function_name
    if function.is_distinct or function.is_internal or function.is_user_defined_function:
        raise UnsupportedOperationError("Unsupported partition transform flags.")
    arguments = list(function.arguments)
    if name in {"years", "months", "days", "hours"} and len(arguments) == 1:
        columns = arguments
    elif name == "bucket" and len(arguments) == 2:
        count = arguments[0]
        if (
            count.WhichOneof("expr_type") != "literal"
            or count.literal.WhichOneof("literal_type") != "integer"
            or count.literal.integer <= 0
        ):
            raise UnsupportedOperationError("Partition bucket count must be a positive integer.")
        columns = arguments[1:]
    else:
        raise UnsupportedOperationError("Unsupported writer partition transform.")
    if any(item.WhichOneof("expr_type") != "unresolved_attribute" for item in columns):
        raise UnsupportedOperationError("Partition transforms require column references.")
    code = [compiler.expression(item, 0, scope) for item in columns]
    if name == "bucket":
        code.insert(0, repr(arguments[0].literal.integer))
    # The deprecated aliases remain available in Spark 4 and avoid an extra import.
    return f"_f.{name}({', '.join(code)})"


def _v2(compiler: _Compiler, value: commands.WriteOperationV2) -> None:
    _only(
        value,
        {
            "input",
            "table_name",
            "provider",
            "partitioning_columns",
            "options",
            "table_properties",
            "mode",
            "overwrite_condition",
            "clustering_columns",
        },
    )
    target = _identifier(value.table_name)
    method = {
        1: "create",
        2: "overwrite",
        3: "overwritePartitions",
        4: "append",
        5: "replace",
        6: "createOrReplace",
    }.get(value.mode)
    if method is None:
        raise UnsupportedOperationError("Unknown V2 write mode.")
    if value.HasField("overwrite_condition") != (method == "overwrite"):
        raise UnsupportedOperationError("Only V2 overwrite requires an overwrite condition.")
    if value.HasField("provider"):
        _provider(value.provider)
    options = _options(value.options)
    properties = _options(value.table_properties)
    cluster = _names(value.clustering_columns)
    if cluster and value.partitioning_columns:
        raise UnsupportedOperationError("clusterBy cannot be combined with partitionedBy.")
    source = compiler.relation(value.input, 0)
    scope = compiler.scopes[source]
    partitions = [_partition(compiler, item, scope) for item in value.partitioning_columns]
    condition = (
        compiler.expression(value.overwrite_condition, 0, scope) if method == "overwrite" else ""
    )
    lines = [f"_writer = {source}.writeTo({target!r})"]
    if value.HasField("provider"):
        lines.append(f"_writer = _writer.using({value.provider!r})")
    if options:
        lines.append(f"_writer = _writer.options(**{options!r})")
    for key, item in properties.items():
        lines.append(f"_writer = _writer.tableProperty({key!r}, {item!r})")
    if partitions:
        lines.append(f"_writer = _writer.partitionedBy({', '.join(partitions)})")
    if cluster:
        lines.append(f"_writer = _writer.clusterBy(*{cluster!r})")
    lines.append(f"_writer.{method}({condition})")
    compiler.statements.extend(lines)


def _assignment_key(compiler: _Compiler, node: expressions.Expression) -> str:
    kind = node.WhichOneof("expr_type")
    _only(node, {"common", kind} if kind else {"common"})
    if kind == "expression_string":
        _only(node.expression_string, {"expression"})
        text = node.expression_string.expression
    elif kind == "unresolved_attribute":
        _only(node.unresolved_attribute, {"unparsed_identifier"})
        text = node.unresolved_attribute.unparsed_identifier
    else:
        raise UnsupportedOperationError("Merge assignment keys must be column names.")
    try:
        parsed = sqlglot.parse_one(text, read="spark")
    except SqlglotError:
        parsed = None
    if not isinstance(parsed, exp.Column) or parsed.is_star:
        raise UnsupportedOperationError("Merge assignment keys must be column names.")
    compiler.sql_expression(text, 0, _Scope())
    return text


def _merge(compiler: _Compiler, value: commands.MergeIntoTableCommand) -> None:
    _only(
        value,
        {
            "target_table_name",
            "source_table_plan",
            "merge_condition",
            "match_actions",
            "not_matched_actions",
            "not_matched_by_source_actions",
            "with_schema_evolution",
        },
    )
    target = _identifier(value.target_table_name)
    source = compiler.relation(value.source_table_plan, 0)
    scope = compiler.scopes[source]
    # The target has no plan ID in this protocol. Qualified target identifiers
    # remain unresolved for Spark; only source-plan bound attributes can resolve.
    condition = compiler.expression(value.merge_condition, 0, scope)
    lines = [f"_merge = {source}.mergeInto({target!r}, {condition})"]
    if value.with_schema_evolution:
        lines.append("_merge = _merge.withSchemaEvolution()")
    total = 0
    for actions, api, allowed in (
        (value.match_actions, "whenMatched", {1, 4, 5}),
        (value.not_matched_actions, "whenNotMatched", {2, 3}),
        (value.not_matched_by_source_actions, "whenNotMatchedBySource", {1, 4, 5}),
    ):
        for index, node in enumerate(actions):
            total += 1
            compiler._visit(0)
            _only(node, {"common", "merge_action"})
            if node.WhichOneof("expr_type") != "merge_action":
                raise UnsupportedOperationError("Expected a merge action expression.")
            action = node.merge_action
            _only(action, {"action_type", "condition", "assignments"})
            if action.action_type not in allowed:
                raise UnsupportedOperationError(f"Invalid action for {api}.")
            if index < len(actions) - 1 and not action.HasField("condition"):
                raise UnsupportedOperationError("Only the last merge action may be unconditional.")
            predicate = (
                compiler.expression(action.condition, 0, scope)
                if action.HasField("condition")
                else ""
            )
            method = {1: "delete", 2: "insert", 3: "insertAll", 4: "update", 5: "updateAll"}[
                action.action_type
            ]
            assignments: dict[str, str] = {}
            for assignment in action.assignments:
                _only(assignment, {"key", "value"})
                key = _assignment_key(compiler, assignment.key)
                if key in assignments:
                    raise UnsupportedOperationError("Duplicate merge assignment key.")
                assignments[key] = compiler.expression(assignment.value, 0, scope)
            if bool(assignments) != (method in {"insert", "update"}):
                raise UnsupportedOperationError("Merge assignments do not match the action type.")
            argument = (
                "{" + ", ".join(f"{key!r}: {item}" for key, item in assignments.items()) + "}"
                if assignments
                else ""
            )
            lines.append(f"_merge = _merge.{api}({predicate}).{method}({argument})")
    if not total:
        raise UnsupportedOperationError("mergeInto requires at least one action.")
    lines.append("_merge.merge()")
    compiler.statements.extend(lines)
