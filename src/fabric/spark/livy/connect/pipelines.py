"""Opt-in Spark Declarative Pipelines (SDP): SQL and Python-defined datasets on Fabric.

``FabricSparkSession(..., allow_pipelines=True)`` accepts the ``PipelineCommand``s that
the unmodified ``pyspark.pipelines`` client sends. Fabric exposes no Spark Connect
server, so the bridge keeps each dataflow graph locally, validates every element as it
arrives (like OSS, errors surface at definition time), and on ``StartRun`` registers the
whole graph with the Spark 4.1 pipeline engine on the Fabric driver in one Livy
statement (see :mod:`fabric.spark.livy.connect.pipeline_driver`).

SQL files accept what OSS ``SqlGraphRegistrationContext`` accepts: ``SET``, ``USE
{NAMESPACE|DATABASE|SCHEMA}``, ``SET CATALOG spark_catalog``, ``CREATE [OR REPLACE] VIEW``,
``CREATE [OR REPLACE] TEMPORARY VIEW``, ``CREATE MATERIALIZED VIEW``, ``CREATE STREAMING
TABLE [AS ...]`` and ``CREATE FLOW ... AS INSERT INTO ... BY NAME``. Every statement is
validated locally; queries use the connector's SELECT validator after FROM/JOIN
``STREAM(...)`` relations are reduced to their table names. Statement interiors may not
contain comments or hints, so sqlglot and Spark cannot disagree about them.

Python definitions (``@dp.materialized_view``, ``@dp.table``, ``@dp.temporary_view``,
``@dp.append_flow``, ``create_streaming_table`` and Delta ``create_sink``) are rebuilt
from validated fields; each flow relation passes the connector's relation, expression
and function validators (Python UDFs still need ``allow_python_udfs``; client-local
paths, cached remote relations and oversized plans stay rejected) and reaches the driver
only as a base64 ``repr()`` literal for Spark Connect's planner.

Fabric schema-enabled lakehouses resolve logical schemas (``dbo``) through encoded
namespaces. Dataset, view and flow-target names may be ``name``, ``schema.name`` or
``spark_catalog.schema.name``; the driver encodes each schema per name. Pipelines are
dedicated-session-only (incompatible with HC). Errors keep only Spark condition names
unless ``pipeline_error_detail="full"`` relays Spark's full messages.
"""

from __future__ import annotations

import ast
import base64
import hashlib
import re
from collections.abc import Callable
from dataclasses import dataclass, field
from functools import cache
from importlib import resources
from pathlib import PurePosixPath, PureWindowsPath
from typing import Any, NoReturn
from urllib.parse import urlsplit
from uuid import uuid4

import sqlglot
from google.protobuf.message import Message
from pyspark.sql.connect.proto import pipelines_pb2 as pipelines
from pyspark.sql.connect.proto import relations_pb2 as relations
from sqlglot.errors import SqlglotError
from sqlglot.tokens import Token, TokenType

from fabric.spark.livy.connect import pipeline_driver as driver
from fabric.spark.livy.connect.config import MIN_PIPELINE_RESULT_BYTES
from fabric.spark.livy.connect.errors import (
    FabricRemoteError,
    FabricResultError,
    UnsupportedOperationError,
)
from fabric.spark.livy.connect.lifecycle import _MAX_ITEMS, _SPACE, _LifecycleParser
from fabric.spark.livy.connect.materialized_views import _MaterializedViewParser
from fabric.spark.livy.connect.query import validate_query
from fabric.spark.livy.connect.runtime_config import validate_config_updates
from fabric.spark.livy.connect.streaming import (
    _option_keys,
    condition,
    exception_name,
    remote_path,
)

MAX_GRAPHS = 16
MAX_PIPELINE_RUNS = 32
MAX_STATEMENTS = 256
MAX_ELEMENTS = 512
MAX_EVENTS = 10_000
# JSON bytes reserved in max_result_bytes beyond each driver result's own budget.
_RESULT_SLACK = 1024
EVENT_MESSAGE_BYTES = 4096
FULL_MESSAGE_BYTES = 32_768
ERROR_DETAILS = ("sanitized", "full")
_MAX_STATEMENT_BYTES = 256_000
_MAX_GRAPH_SQL_BYTES = 512_000
_MAX_PYTHON_BYTES = 8_388_608
_MAX_PATH = 1024
_MAX_TEXT = 4096
_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,127}")
_STATE = re.compile(r"[A-Z][A-Z_]{0,31}")
_KIND = re.compile(r"[A-Za-z][A-Za-z0-9]{0,63}")
_PARSER_NAME = re.compile(r"[A-Za-z_$][A-Za-z0-9_$]{0,127}")
_RUN_STATES = frozenset({"COMPLETED", "FAILED", "CANCELED"})
_LEVELS = frozenset({"INFO", "WARN", "ERROR"})
_ANALYSIS_CONTEXT = "spark.connect.PipelineAnalysisContext"
# Logical plan classes each statement kind may produce on the driver (defense in depth).
PIPELINE_PLANS = {
    "materialized_view": ("CreateMaterializedViewAsSelect",),
    "streaming_table": ("CreateStreamingTable", "CreateStreamingTableAsSelect"),
    "flow": ("CreateFlowCommand",),
    "view": ("CreateView",),
    "temporary_view": ("CreateViewCommand",),
    "set": ("SetCommand",),
    "use_schema": ("SetNamespaceCommand",),
    "set_catalog": ("SetCatalogCommand",),
}
PIPELINE_REJECTIONS = {
    driver.ACTIVE: "Another pipeline run is still active in this session; it was not changed.",
    driver.LIMIT:
        f"The owned limit of {MAX_PIPELINE_RUNS} pipeline runs per session was reached; "
        "close this session and create a new one.",
    driver.CATALOG: "The pipeline catalog must be the session catalog (spark_catalog).",
    driver.PARSED: "A pipeline statement did not parse to its validated statement kind.",
    driver.STORAGE:
        "The pipeline storage root must resolve to an absolute OneLake abfss:// location.",
    driver.PARSER:
        "This Fabric runtime's SQL parser chain cannot be rebuilt without Fabric's parser "
        "extensions, so pipeline SQL cannot be parsed safely here.",
    driver.SCHEMAS:
        "Pipelines require a schema-enabled lakehouse; this lakehouse does not use "
        "Fabric's multipart (schema) namespaces.",
    driver.NAMESPACE: "A pipeline schema name could not be resolved in this lakehouse.",
    driver.PYTHON:
        "Python UDFs in pipeline flows require the same Python major.minor and "
        "cloudpickle versions locally and on the Fabric driver.",
    driver.OVERLAP: "Datasets specified for refresh and full refresh cannot overlap.",
}
_REMOTE_NAMES = frozenset({
    "AnalysisException", "ParseException", "SparkException", "SparkRuntimeException",
    "SqlGraphElementRegistrationException", "UnresolvedPipelineException",
    "TableMaterializationException", "IllegalArgumentException", "StreamingQueryException",
    "UnsupportedOperationException", "SparkUnsupportedOperationException",
    "IllegalStateException",
})
_DATASET_CLAUSES = frozenset({"COMMENT", "PARTITIONED", "TBLPROPERTIES", "USING"})
_STATEMENTS = (
    "Pipeline SQL supports SET, SET CATALOG spark_catalog, USE {NAMESPACE|DATABASE|SCHEMA}, "
    "CREATE [OR REPLACE] [TEMPORARY] VIEW, CREATE MATERIALIZED VIEW, CREATE STREAMING TABLE "
    "and CREATE FLOW ... AS INSERT INTO ... BY NAME."
)
_MLV = re.compile(
    rf"^{_SPACE}*CREATE(?:{_SPACE}+OR{_SPACE}+REPLACE)?{_SPACE}+MATERIALIZED{_SPACE}+LAKE\b",
    re.IGNORECASE,
)
_OUTPUT_TYPES = {
    pipelines.OutputType.MATERIALIZED_VIEW: "materialized_view",
    pipelines.OutputType.TABLE: "streaming_table",
    pipelines.OutputType.TEMPORARY_VIEW: "temporary_view",
    pipelines.OutputType.SINK: "sink",
}
_SINK_OPTIONS = frozenset({"path", "mergeschema", "usermetadata"})


def _fail(message: str = "Unsupported or malformed pipeline SQL statement.") -> NoReturn:
    raise UnsupportedOperationError(message)


def _tokens(text: str) -> list[Token]:
    try:
        return sqlglot.Dialect.get_or_raise("spark").tokenize(text)
    except (SqlglotError, RecursionError):
        raise UnsupportedOperationError("Pipeline SQL could not be tokenized.") from None


def split_pipeline_sql(text: str) -> list[tuple[str, int, int]]:
    """Split one SQL file into ``(statement, line, offset)`` without interior comments.

    Comments may only appear between statements. Spark and sqlglot end some comment
    forms differently, so a statement whose interior holds anything but whitespace
    between two tokens is rejected rather than trusting either lexer.
    """
    if not isinstance(text, str) or len(text.encode("utf-8")) > _MAX_GRAPH_SQL_BYTES:
        _fail("A pipeline SQL file must be text within the 512 KB limit.")
    if "\x00" in text or "${" in text:
        _fail("Pipeline SQL forbids NUL and variable substitution.")
    tokens = _tokens(text)
    statements: list[tuple[str, int, int]] = []
    current: list[Token] = []
    for token in [*tokens, None]:
        if token is not None and token.token_type != TokenType.SEMICOLON:
            current.append(token)
            continue
        if current:
            for previous, following in zip(current, current[1:]):
                if text[previous.end + 1:following.start].strip() or (
                    following.token_type == TokenType.HINT
                ):
                    _fail(
                        "Comments inside a pipeline statement (including /*+ hints */) are not "
                        "supported; place comments between statements."
                    )
            start = current[0].start
            statements.append((
                text[start:current[-1].end + 1], text.count("\n", 0, start) + 1, start,
            ))
            if len(statements) > MAX_STATEMENTS:
                _fail(f"A pipeline graph supports at most {MAX_STATEMENTS} statements.")
        current = []
    return statements


def _without_stream_relations(body: str) -> str:
    """Return validation-only text where FROM/JOIN ``STREAM`` relations become tables."""
    tokens = _tokens(body)
    changes: list[tuple[int, int, str]] = []
    index = 0
    while index < len(tokens):
        token = tokens[index]
        previous = tokens[index - 1].text.upper().split() if index else []
        if (
            token.token_type != TokenType.IDENTIFIER and token.text.upper() == "STREAM"
            and previous[-1:] in (["FROM"], ["JOIN"]) and index + 1 < len(tokens)
        ):
            parenthesized = tokens[index + 1].token_type == TokenType.L_PAREN
            cursor = index + 2 if parenthesized else index + 1
            parts: list[Token] = []
            while cursor < len(tokens):
                part = tokens[cursor]
                raw = body[part.start:part.end + 1]
                if part.token_type != TokenType.IDENTIFIER and not re.fullmatch(
                    r"(?=[A-Za-z0-9_]*[A-Za-z_])[A-Za-z0-9_]+", raw,
                ):
                    break
                parts.append(part)
                cursor += 1
                if len(parts) > 3 or cursor >= len(tokens) or tokens[cursor].token_type != (
                    TokenType.DOT
                ):
                    break
                cursor += 1
            if parts and len(parts) <= 3 and (
                not parenthesized
                or (cursor < len(tokens) and tokens[cursor].token_type == TokenType.R_PAREN)
            ):
                end = tokens[cursor].end if parenthesized else parts[-1].end
                changes.append((token.start, end + 1, body[parts[0].start:parts[-1].end + 1]))
                index = cursor + (1 if parenthesized else 0)
                continue
        index += 1
    for start, end, replacement in reversed(changes):
        body = body[:start] + replacement + body[end:]
    return body


def validate_pipeline_query(query: str) -> None:
    """One read-only SELECT whose FROM/JOIN ``STREAM`` relations name pipeline inputs."""
    if not isinstance(query, str) or not query.strip():
        _fail("A pipeline query is required.")
    validate_query(_without_stream_relations(query))


def pipeline_relation_query(relation: relations.Relation) -> str:
    """The SQL text of a flow's ``spark.sql`` relation, validated like pipeline SQL."""
    if relation.WhichOneof("rel_type") != "sql":
        _fail("A SQL relation is required.")
    sql = relation.sql
    if any(item.name != "query" and bool(value) for item, value in sql.ListFields()):
        _fail("Parameterized SQL is not supported in pipeline flows.")
    validate_pipeline_query(sql.query)
    return sql.query


def has_analysis_context(user_context: Message) -> bool:
    """Whether a request runs inside a pyspark.pipelines definition (OSS extension)."""
    return any(
        item.type_url.rsplit("/", 1)[-1] == _ANALYSIS_CONTEXT
        for item in getattr(user_context, "extensions", ())
    )


def _validate_body(body: str, *, streaming: bool) -> None:
    if not body.strip():
        _fail("A pipeline query is required after AS.")
    validate_query(_without_stream_relations(body) if streaming else body)


Template = tuple[Any, ...]


class _PipelineParser(_MaterializedViewParser):
    """OSS pipeline statement grammar; records schema spans the driver encodes."""

    def __init__(self, tokens: list[Token], source: str) -> None:
        super().__init__(tokens, source)
        self.spans: list[tuple[int, int, tuple[str, ...]]] = []

    def fail(self) -> None:
        _fail(f"Unsupported or malformed pipeline SQL statement. {_STATEMENTS}")

    def _part(self, label: str) -> tuple[str, int, int]:
        if self.index >= len(self.tokens):
            self.fail()
        token = self.tokens[self.index]
        raw = self.source[token.start:token.end + 1]
        if not (
            token.token_type == TokenType.IDENTIFIER or re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", raw)
        ) or not _NAME.fullmatch(token.text):
            _fail(
                f"Pipeline {label} names must be identifiers of ASCII letters, digits and "
                "underscores (at most 128 characters)."
            )
        self.index += 1
        return token.text, token.start, token.end + 1

    def name(self, label: str, *, qualified: bool = True) -> tuple[str, ...]:
        found = [self._part(label)]
        while self.take("."):
            if len(found) >= 3:
                _fail(f"Pipeline {label} names have at most three parts.")
            found.append(self._part(label))
        parts = tuple(part for part, _, _ in found)
        if len(parts) == 3 and parts[0].casefold() != "spark_catalog":
            _fail(
                f"Pipeline {label} names may be name, schema.name or spark_catalog.schema.name; "
                "names in other lakehouses or catalogs are not supported."
            )
        if not qualified and len(parts) > 1:
            _fail(f"Pipeline {label} names must be unqualified.")
        if len(parts) > 1:
            _, start, end = found[-2]
            self.spans.append((start, end, (parts[-2],)))
        return parts

    def dataset(self, kind: str) -> tuple[str, ...]:
        if self.take("IF"):
            self.require("NOT")
            self.require("EXISTS")
        name = self.name("dataset")
        if self.take("("):
            self.columns()
            self.require(")")
        clauses: set[str] = set()
        while self.index < len(self.tokens):
            if self.take("USING"):
                clause = "USING"
                if self.identifier(multipart=False).casefold() != "delta":
                    _fail("Pipeline datasets support only the Delta provider (USING delta).")
            elif self.peek(TokenType.PARTITION_BY) or self.take("PARTITIONED"):
                clause = "PARTITIONED"
                if self.peek(TokenType.PARTITION_BY):
                    token = self.tokens[self.index]
                    if not re.fullmatch(
                        rf"PARTITIONED{_SPACE}+BY", self.source[token.start:token.end + 1],
                        re.IGNORECASE,
                    ):
                        self.fail()
                    self.index += 1
                else:
                    self.require("BY")
                self.require("(")
                self.columns(aliases=True)
                self.require(")")
            elif self.take("COMMENT"):
                clause = "COMMENT"
                if len(self.string()) > _MAX_TEXT:
                    self.fail()
            elif self.take("TBLPROPERTIES"):
                clause = "TBLPROPERTIES"
                self.properties(unset=False)
            else:
                break
            if clause in clauses or clause not in _DATASET_CLAUSES:
                self.fail()
            clauses.add(clause)
        if self.take("AS"):
            _validate_body(self.body(), streaming=kind == "streaming_table")
        elif kind == "materialized_view":
            _fail("A materialized view requires AS followed by a query.")
        return name

    def body(self) -> str:
        if self.index >= len(self.tokens):
            _fail("A pipeline query is required after AS.")
        text = self.source[self.tokens[self.index].start:]
        self.index = len(self.tokens)
        return text

    def flow(self) -> tuple[str, ...]:
        name = self.name("flow", qualified=False)
        if self.take("COMMENT") and len(self.string()) > _MAX_TEXT:
            self.fail()
        self.require("AS")
        self.require("INSERT")
        self.require("INTO")
        self.take("TABLE")
        self.name("flow target")
        self.require("BY")
        self.require("NAME")
        _validate_body(self.body(), streaming=True)
        return name

    def view(self, *, temporary: bool) -> tuple[str, ...]:
        if not temporary and self.take("IF"):
            self.require("NOT")
            self.require("EXISTS")
        name = self.name("temporary view" if temporary else "view", qualified=not temporary)
        if self.take("("):
            self.columns(aliases=True)
            self.require(")")
        clauses: set[str] = set()
        while not temporary and self.index < len(self.tokens):
            if self.take("COMMENT"):
                clause = "COMMENT"
                if len(self.string()) > _MAX_TEXT:
                    self.fail()
            elif self.take("TBLPROPERTIES"):
                clause = "TBLPROPERTIES"
                self.properties(unset=False)
            else:
                break
            if clause in clauses:
                self.fail()
            clauses.add(clause)
        self.require("AS")
        _validate_body(self.body(), streaming=temporary)
        return name

    def catalog(self) -> str:
        if self.peek(TokenType.STRING):
            catalog = self.string()
        else:
            catalog = self.identifier(multipart=False)
        if catalog.casefold() != "spark_catalog":
            _fail(
                "Pipelines run in Fabric's session catalog; only SET CATALOG spark_catalog "
                "is supported."
            )
        return "set_catalog"

    def use(self) -> str:
        if self.take("CATALOG"):
            _fail(
                "Spark SQL has no USE CATALOG statement; use SET CATALOG spark_catalog or "
                "USE SCHEMA name."
            )
        if not self.take("NAMESPACE", "DATABASE", "SCHEMA"):
            _fail(
                "Pipeline SQL supports USE {NAMESPACE|DATABASE|SCHEMA} name and SET CATALOG "
                "spark_catalog (OSS pipelines reject a bare USE)."
            )
        found = [self._part("schema")]
        if self.take("."):
            found.append(self._part("schema"))
        if len(found) == 2 and found[0][0].casefold() != "spark_catalog":
            _fail(
                "A pipeline USE target is schema or spark_catalog.schema; other lakehouses and "
                "catalogs are not supported."
            )
        part, start, end = found[-1]
        self.spans.append((start, end, (part,)))
        return "use_schema"

    def setting(self) -> None:
        start = self.index
        while self.index < len(self.tokens) and self.tokens[self.index].token_type != (
            TokenType.EQ
        ):
            self.index += 1
        if self.index in (start, len(self.tokens)):
            _fail("Pipeline SET requires 'key = value'.")
        key = self.source[self.tokens[start].start:self.tokens[self.index - 1].end + 1]
        self.index += 1
        if self.index != len(self.tokens) - 1:
            _fail("Pipeline SET requires one literal value.")
        token = self.tokens[self.index]
        value = self.source[token.start:token.end + 1]
        self.index += 1
        if not re.fullmatch(r"[A-Za-z0-9_.]+", key) or not re.fullmatch(r"[A-Za-z0-9_.+-]+", value):
            _fail("Pipeline SET requires an unquoted setting key and value.")
        validate_config_updates(((key, value),))

    def classify(self) -> tuple[str, tuple[str, ...] | None]:
        if self.take("SET"):
            if self.index + 1 < len(self.tokens) and self.source[
                self.tokens[self.index].start:self.tokens[self.index].end + 1
            ].upper() == "CATALOG" and self.tokens[self.index + 1].token_type not in (
                TokenType.EQ, TokenType.DOT,
            ):
                self.index += 1
                return self.catalog(), None
            self.setting()
            return "set", None
        if self.take("USE"):
            return self.use(), None
        self.require("CREATE")
        if self.take("MATERIALIZED"):
            self.require("VIEW")
            return "materialized_view", self.dataset("materialized_view")
        if self.take("STREAMING"):
            self.require("TABLE")
            return "streaming_table", self.dataset("streaming_table")
        if self.take("FLOW"):
            return "flow", self.flow()
        if self.take("OR"):
            self.require("REPLACE")
        if self.take("TEMPORARY", "TEMP"):
            self.require("VIEW")
            return "temporary_view", self.view(temporary=True)
        self.require("VIEW")
        return "view", self.view(temporary=False)


@dataclass(frozen=True)
class PipelineStatement:
    """One validated statement: its kind and a template of text and schema placeholders."""

    kind: str
    template: Template
    line: int
    start: int
    name: tuple[str, ...] | None = None


def _template(text: str, spans: list[tuple[int, int, tuple[str, ...]]]) -> Template:
    parts: list[Any] = []
    cursor = 0
    for start, end, namespace in sorted(spans):
        if start < cursor:
            _fail()
        if start > cursor:
            parts.append(text[cursor:start])
        parts.append(namespace)
        cursor = end
    if cursor < len(text):
        parts.append(text[cursor:])
    return tuple(parts)


def classify_pipeline_statement(text: str) -> tuple[str, Template, tuple[str, ...] | None]:
    """Validate one statement; return ``(kind, template, name)``.

    The template is the caller's text, except that each schema qualifier (and USE
    target) becomes a ``(schema,)`` placeholder that the driver replaces with the
    backtick-quoted encoded namespace.
    """
    if len(text.encode("utf-8")) > _MAX_STATEMENT_BYTES:
        _fail("A pipeline statement exceeds the 256 KB limit.")
    if _MLV.match(text):
        _fail(
            "CREATE MATERIALIZED LAKE VIEW is a Fabric materialized lake view, not a pipeline "
            "dataset; run it with spark.sql() outside the pipeline."
        )
    tokens = _tokens(text)
    if len(tokens) > 16_384:
        _fail("A pipeline statement exceeds the complexity limit.")
    parser = _PipelineParser(tokens, text)
    try:
        kind, name = parser.classify()
    except (SqlglotError, RecursionError):
        raise UnsupportedOperationError(
            "Unsupported or malformed pipeline SQL statement."
        ) from None
    if parser.index != len(tokens):
        parser.fail()
    return kind, _template(text, parser.spans), name


def pipeline_only_statement(query: str) -> bool:
    """Whether ``spark.sql()`` received an SDP dataset definition (pipeline-only SQL)."""
    if not isinstance(query, str):
        return False
    return re.match(
        rf"^{_SPACE}*CREATE{_SPACE}+(?:MATERIALIZED{_SPACE}+VIEW|STREAMING{_SPACE}+TABLE"
        rf"|FLOW)\b",
        query, re.IGNORECASE,
    ) is not None


def _text(value: str, label: str, maximum: int = _MAX_PATH) -> str:
    if not isinstance(value, str) or not value or len(value) > maximum or any(
        ord(char) < 32 for char in value
    ):
        _fail(f"The pipeline {label} must be non-empty, bounded text without control characters.")
    return value


def _comment(value: str) -> str:
    if len(value) > _MAX_TEXT or "\x00" in value:
        _fail("Pipeline comments must be at most 4096 characters without NUL.")
    return value


def dataset_name(value: str, label: str, *, qualified: bool = True) -> tuple[str, ...]:
    """Parse a Python-supplied dataset/flow name with the SQL name rules."""
    _text(value, f"{label} name", 512)
    tokens = _tokens(value)
    parser = _PipelineParser(tokens, value)
    name = parser.name(label, qualified=qualified)
    if parser.index != len(tokens):
        _fail(f"The pipeline {label} name must be one identifier.")
    return name


def storage_root(value: str) -> str:
    """Accept a lakehouse-relative ``Files/...`` folder or an absolute abfss:// URI."""
    value = remote_path(value, "pipeline storage root")
    if value.startswith("Files/"):
        segments = value.rstrip("/").split("/")
        if len(segments) < 2 or any(
            not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,254}", part)
            for part in segments[1:]
        ):
            _fail("A relative pipeline storage root must be Files/<folder>[/<folder>...].")
        return value
    parsed = urlsplit(value)
    if (
        parsed.scheme != "abfss" or not parsed.netloc or parsed.query or parsed.fragment
        or ".." in parsed.path.split("/") or not parsed.path.strip("/")
    ):
        _fail(
            "The pipeline storage root must be Files/<folder> in the session lakehouse "
            "or an absolute abfss:// URI."
        )
    return value


def _known(message: Message, label: str) -> None:
    known = type(message)()
    known.CopyFrom(message)
    known.DiscardUnknownFields()
    if known.SerializeToString(deterministic=True) != message.SerializeToString(
        deterministic=True,
    ):
        _fail(f"Unknown fields in the pipeline {label} protocol.")


def _only(message: Message, allowed: set[str], label: str) -> None:
    extra = [item.name for item, _ in message.ListFields() if item.name not in allowed]
    if extra:
        _fail(f"Unsupported pipeline {label} fields: {', '.join(sorted(extra))}.")


def _location(value: pipelines.SourceCodeLocation) -> pipelines.SourceCodeLocation:
    """Keep only a source file's base name; client directories never leave the machine."""
    _only(value, {"file_name", "line_number"}, "source location")
    result = pipelines.SourceCodeLocation()
    if value.HasField("file_name") and value.file_name:
        name = PureWindowsPath(PurePosixPath(value.file_name).name).name
        result.file_name = _text(name, "source file name", 255)
    if value.HasField("line_number"):
        if not 0 <= value.line_number <= 10_000_000:
            _fail("The pipeline source line number is out of range.")
        result.line_number = value.line_number
    return result


def _columns(values: Any, label: str) -> list[str]:
    columns = list(values)
    if len(columns) > _MAX_ITEMS or len({item.casefold() for item in columns}) != len(columns):
        _fail(f"Pipeline {label} must be at most {_MAX_ITEMS} distinct columns.")
    for item in columns:
        if not _NAME.fullmatch(item):
            _fail(f"Pipeline {label} must be simple column names.")
    return columns


def _properties(values: Any) -> dict[str, str]:
    items = dict(values)
    if len(items) > _MAX_ITEMS:
        _fail(f"Pipeline datasets accept at most {_MAX_ITEMS} table properties.")
    folded: set[str] = set()
    for key, value in items.items():
        lowered = key.casefold()
        if (
            not key or len(key) > 256 or len(value) > _MAX_TEXT or "\x00" in key + value
            or lowered in folded or lowered.startswith(("spark.sql.", "option."))
            or lowered in {"provider", "location", "path", "external", "owner"}
        ):
            _fail("Unsupported or duplicate pipeline table property.")
        folded.add(lowered)
    return items


def _schema_string(value: str) -> str:
    if len(value) > _MAX_STATEMENT_BYTES:
        _fail("The pipeline table schema is too large.")
    tokens = _tokens(value)
    parser = _LifecycleParser(tokens, value)
    try:
        parser.columns()
    except (SqlglotError, RecursionError, IndexError, UnsupportedOperationError):
        _fail("Unsupported pipeline table schema.")
    if parser.index != len(tokens):
        _fail("Unsupported pipeline table schema.")
    return value


def _output_command(
    command: pipelines.PipelineCommand.DefineOutput,
    schema_type: Callable[[Any], None],
) -> tuple[pipelines.PipelineCommand, str, tuple[str, ...]]:
    _known(command, "output")
    _only(command, {
        "dataflow_graph_id", "output_name", "output_type", "comment", "table_details",
        "sink_details", "source_code_location",
    }, "output")
    kind = _OUTPUT_TYPES.get(command.output_type)
    if kind is None:
        _fail("Unsupported pipeline output type.")
    name = dataset_name(
        command.output_name, kind.replace("_", " "),
        qualified=kind in {"materialized_view", "streaming_table"},
    )
    clean = pipelines.PipelineCommand()
    output = clean.define_output
    output.output_name = command.output_name
    output.output_type = command.output_type
    if command.HasField("comment"):
        output.comment = _comment(command.comment)
    if command.HasField("source_code_location"):
        output.source_code_location.CopyFrom(_location(command.source_code_location))
    if command.HasField("table_details"):
        if kind not in {"materialized_view", "streaming_table"}:
            _fail("Table details apply only to materialized views and tables.")
        details = command.table_details
        _only(details, {
            "table_properties", "partition_cols", "format", "schema_data_type",
            "schema_string", "clustering_columns",
        }, "table details")
        target = output.table_details
        target.table_properties.update(_properties(details.table_properties))
        target.partition_cols.extend(_columns(details.partition_cols, "partition columns"))
        target.clustering_columns.extend(
            _columns(details.clustering_columns, "clustering columns"),
        )
        if details.HasField("format"):
            if details.format.casefold() != "delta":
                _fail("Pipeline datasets support only the Delta format.")
            target.format = details.format
        schema = details.WhichOneof("schema")
        if schema == "schema_string":
            target.schema_string = _schema_string(details.schema_string)
        elif schema == "schema_data_type":
            if details.schema_data_type.WhichOneof("kind") != "struct":
                _fail("A pipeline table schema must be a struct type.")
            schema_type(details.schema_data_type)
            target.schema_data_type.CopyFrom(details.schema_data_type)
    if command.HasField("sink_details"):
        if kind != "sink":
            _fail("Sink details apply only to sinks.")
        details = command.sink_details
        _only(details, {"options", "format"}, "sink details")
        if details.format.casefold() != "delta":
            _fail("Pipeline sinks support only the Delta format; Kafka and others are rejected.")
        keys = _option_keys(dict(details.options))
        unsupported = sorted(key for folded, key in keys.items() if folded not in _SINK_OPTIONS)
        if unsupported:
            _fail(f"Unsupported pipeline sink option: {unsupported[0]!r}.")
        path = keys.get("path")
        if path is None:
            _fail("A Delta pipeline sink requires a remote 'path' option.")
        storage_root(details.options[path])
        output.sink_details.format = details.format
        output.sink_details.options.update(dict(details.options))
    elif kind == "sink":
        _fail("A pipeline sink requires sink details.")
    return clean, kind, name


def _python_versions(relation: Message) -> set[str]:
    versions: set[str] = set()
    pending: list[Message] = [relation]
    while pending:
        message = pending.pop()
        if message.DESCRIPTOR.full_name == "spark.connect.PythonUDF":
            versions.add(getattr(message, "python_ver"))
            continue
        for descriptor, value in message.ListFields():
            if descriptor.message_type is not None:
                if descriptor.message_type.GetOptions().map_entry:
                    continue
                pending.extend(value if descriptor.is_repeated else [value])
    return versions


def _reject_cached(relation: Message) -> None:
    pending: list[Message] = [relation]
    while pending:
        message = pending.pop()
        if message.DESCRIPTOR.full_name == "spark.connect.CachedRemoteRelation":
            _fail(
                "Pipeline flows cannot read cached or checkpointed DataFrames; define them "
                "from tables, files or pipeline datasets."
            )
        for descriptor, value in message.ListFields():
            if descriptor.message_type is not None:
                if descriptor.message_type.GetOptions().map_entry:
                    continue
                pending.extend(value if descriptor.is_repeated else [value])


@dataclass
class _Graph:
    catalog: str | None
    database: str | None
    conf: tuple[tuple[str, str], ...]
    elements: list[tuple[Any, ...]] = field(default_factory=list)
    statements: int = 0
    sql_bytes: int = 0
    python_bytes: int = 0
    python: set[str] = field(default_factory=set)
    datasets: int = 0


@dataclass(frozen=True)
class CompiledPipelineRun:
    """A complete graph as one literal; only primitive values are ever embedded."""

    spec: dict[str, Any]


@dataclass(frozen=True)
class PipelineControl:
    operation: str
    run: str
    cursor: int = 0
    timeout_ms: int = 0
    linger_ms: int = 0


class PipelineGraphs:
    """Bridge-local dataflow graphs; nothing reaches Fabric before StartRun."""

    def __init__(self) -> None:
        self.graphs: dict[str, _Graph] = {}

    def create(self, command: pipelines.PipelineCommand.CreateDataflowGraph) -> str:
        if len(self.graphs) >= MAX_GRAPHS:
            _fail(f"The limit of {MAX_GRAPHS} dataflow graphs per session was reached.")
        catalog = command.default_catalog if command.HasField("default_catalog") else None
        if catalog is not None and catalog.casefold() != "spark_catalog":
            _fail("Pipelines run in the session catalog; omit the spec 'catalog' field.")
        database = command.default_database if command.HasField("default_database") else None
        if database is not None and not _NAME.fullmatch(database):
            _fail("The pipeline database (schema) must be a simple identifier.")
        conf = tuple(sorted(command.sql_conf.items()))
        if conf:
            validate_config_updates(conf)
        graph_id = str(uuid4())
        self.graphs[graph_id] = _Graph(catalog, database, conf)
        return graph_id

    def _graph(self, graph_id: str) -> _Graph:
        graph = self.graphs.get(graph_id) if isinstance(graph_id, str) else None
        if graph is None:
            _fail("Unknown dataflow graph for this session.")
        assert graph is not None
        return graph

    def _element(self, graph: _Graph) -> None:
        if len(graph.elements) >= MAX_ELEMENTS:
            _fail(f"A pipeline graph supports at most {MAX_ELEMENTS} definitions.")

    def define_sql(self, command: pipelines.PipelineCommand.DefineSqlGraphElements) -> None:
        graph = self._graph(command.dataflow_graph_id)
        self._element(graph)
        path = _text(command.sql_file_path, "SQL file path")
        size = len(command.sql_text.encode("utf-8"))
        if graph.sql_bytes + size > _MAX_GRAPH_SQL_BYTES:
            _fail("The pipeline SQL exceeds the 512 KB per-graph limit.")
        statements: list[tuple[str, Template, int, int]] = []
        datasets = 0
        for text, line, start in split_pipeline_sql(command.sql_text):
            kind, template, _ = classify_pipeline_statement(text)
            statements.append((kind, template, line, start))
            datasets += kind in {"materialized_view", "streaming_table"}
        if graph.statements + len(statements) > MAX_STATEMENTS:
            _fail(f"A pipeline graph supports at most {MAX_STATEMENTS} statements.")
        graph.elements.append(("sql", path, tuple(statements)))
        graph.statements += len(statements)
        graph.sql_bytes += size
        graph.datasets += datasets

    def _python(self, graph: _Graph, command: pipelines.PipelineCommand, kind: str) -> None:
        encoded = command.SerializeToString(deterministic=True)
        if graph.python_bytes + len(encoded) > _MAX_PYTHON_BYTES:
            _fail("The pipeline's Python definitions exceed the 8 MB per-graph limit.")
        graph.elements.append((kind, base64.b64encode(encoded).decode("ascii")))
        graph.python_bytes += len(encoded)

    def define_output(
        self, command: pipelines.PipelineCommand.DefineOutput,
        schema_type: Callable[[Any], None],
    ) -> tuple[str, ...]:
        graph = self._graph(command.dataflow_graph_id)
        self._element(graph)
        clean, kind, name = _output_command(command, schema_type)
        self._python(graph, clean, "output")
        graph.datasets += kind in {"materialized_view", "streaming_table"}
        return name

    def define_flow(
        self, command: pipelines.PipelineCommand.DefineFlow,
        validate: Callable[[relations.Relation], None],
    ) -> tuple[str, ...]:
        graph = self._graph(command.dataflow_graph_id)
        self._element(graph)
        _known(command, "flow")
        _only(command, {
            "dataflow_graph_id", "flow_name", "target_dataset_name", "sql_conf",
            "relation_flow_details", "source_code_location", "once",
        }, "flow")
        if command.HasField("once"):
            _fail("Pipeline flows do not support once (DEFINE_FLOW_ONCE_OPTION_NOT_SUPPORTED).")
        dataset_name(command.target_dataset_name, "flow target")
        name = dataset_name(
            command.flow_name, "flow", qualified=command.flow_name == command.target_dataset_name,
        )
        conf = tuple(sorted(command.sql_conf.items()))
        if conf:
            validate_config_updates(conf)
        details = command.relation_flow_details
        _only(details, {"relation"}, "flow details")
        if not details.HasField("relation"):
            _fail("A pipeline flow requires a query function result.")
        _reject_cached(details.relation)
        validate(details.relation)
        versions = _python_versions(details.relation)
        if len(versions | graph.python) > 1:
            _fail("Python UDFs in one pipeline must share one Python major.minor version.")
        clean = pipelines.PipelineCommand()
        flow = clean.define_flow
        flow.flow_name = command.flow_name
        flow.target_dataset_name = command.target_dataset_name
        flow.sql_conf.update(dict(conf))
        flow.relation_flow_details.relation.CopyFrom(details.relation)
        if command.HasField("source_code_location"):
            flow.source_code_location.CopyFrom(_location(command.source_code_location))
        self._python(graph, clean, "flow")
        graph.python |= versions
        return name

    def drop(self, command: pipelines.PipelineCommand.DropDataflowGraph) -> None:
        self._graph(command.dataflow_graph_id)
        self.graphs.pop(command.dataflow_graph_id)

    def compile_start(
        self, command: pipelines.PipelineCommand.StartRun, *, default_schema: str | None,
        error_detail: str = "sanitized",
    ) -> CompiledPipelineRun:
        graph = self._graph(command.dataflow_graph_id)
        if error_detail not in ERROR_DETAILS:
            raise ValueError("Invalid pipeline error detail.")
        if not command.HasField("storage") or not command.storage:
            _fail("A pipeline storage root is required (the spec 'storage' field).")
        storage = storage_root(command.storage)
        if not graph.elements:
            _fail("The pipeline defines no datasets.")
        if not graph.datasets:
            _fail("The pipeline defines no materialized view or streaming table.")
        full_all = command.full_refresh_all
        refresh = tuple(dict.fromkeys(
            ".".join(dataset_name(name, "refresh selection")) for name in command.refresh_selection
        ))
        full = tuple(dict.fromkeys(
            ".".join(dataset_name(name, "full refresh selection"))
            for name in command.full_refresh_selection
        ))
        if len(refresh) + len(full) > MAX_STATEMENTS:
            _fail("Too many refresh selections.")
        if full_all and (refresh or full):
            _fail("full_refresh_all cannot be combined with refresh selections.")
        python = None
        if graph.python:
            from pyspark import cloudpickle

            python = (next(iter(graph.python)), cloudpickle.__version__)
        database = graph.database if graph.database is not None else default_schema
        if database is not None and not _NAME.fullmatch(database):
            database = None
        spec = {
            "catalog": graph.catalog,
            "database": database,
            "conf": graph.conf,
            "elements": tuple(graph.elements),
            "storage": storage,
            "dry": bool(command.dry),
            "full_refresh_all": bool(full_all),
            "refresh": refresh,
            "full_refresh": full,
            "python": python,
            "display": database,
            "detail": error_detail,
        }
        _literal(spec)
        return CompiledPipelineRun(spec)


def _literal(value: Any, depth: int = 0) -> None:
    """Only primitive literals may reach generated code (defense in depth)."""
    if depth > 8:
        raise ValueError("Pipeline specification nesting is too deep.")
    if value is None or type(value) in (bool, int, str):
        return
    if type(value) is tuple:
        for item in value:
            _literal(item, depth + 1)
        return
    if type(value) is dict:
        for key, item in value.items():
            if type(key) is not str:
                raise ValueError("Pipeline specification keys must be strings.")
            _literal(item, depth + 1)
        return
    raise ValueError("Pipeline specification values must be primitive literals.")


@cache
def driver_source() -> tuple[str, str]:
    """The driver runtime's source and a short content hash (its cache key remotely)."""
    source = (
        resources.files("fabric.spark.livy.connect").joinpath("pipeline_driver.py")
        .read_text(encoding="utf-8")
    )
    return source, hashlib.sha256(source.encode("utf-8")).hexdigest()[:16]


def _install(source: bool) -> list[str]:
    text, digest = driver_source()
    lines = ["_fabric_sdp = globals().get('_fabric_sdp')"]
    if not source:
        return lines
    return [
        *lines,
        f"if _fabric_sdp is None or getattr(_fabric_sdp, 'SOURCE_HASH', None) != {digest!r}:",
        "    import types as _fabric_types",
        "    _fabric_previous = _fabric_sdp",
        "    _fabric_sdp = _fabric_types.ModuleType('_fabric_sdp')",
        f"    exec(compile({text!r}, '<fabric-sdp-driver>', 'exec'), _fabric_sdp.__dict__)",
        f"    _fabric_sdp.SOURCE_HASH = {digest!r}",
        "    if _fabric_previous is not None:",
        "        _fabric_sdp.RUNS.update(_fabric_previous.RUNS)",
        "        _fabric_sdp.STARTED[0] = _fabric_previous.STARTED[0]",
        "    globals()['_fabric_sdp'] = _fabric_sdp",
    ]


def start_body(plan: CompiledPipelineRun, max_result_bytes: int) -> list[str]:
    if not isinstance(plan, CompiledPipelineRun):
        raise ValueError("Expected a compiled pipeline run.")
    budget = control_budget(max_result_bytes)
    _literal(plan.spec)
    spec = repr(plan.spec)
    if ast.literal_eval(spec) != plan.spec:
        raise ValueError("The pipeline specification is not a stable literal.")
    limits = {
        "runs": MAX_PIPELINE_RUNS, "events": MAX_EVENTS, "message_bytes": EVENT_MESSAGE_BYTES,
        "full_bytes": FULL_MESSAGE_BYTES,
    }
    detail = plan.spec["detail"]
    return [
        *_install(True),
        "try:",
        f"    _result = _fabric_sdp.start(spark, {spec}, {PIPELINE_PLANS!r}, {limits!r})",
        "except Exception as _error:",
        f"    _result = _fabric_sdp.failure(_error, {detail!r}, {FULL_MESSAGE_BYTES!r}, "
        f"{budget!r})",
    ]


def control_budget(max_result_bytes: int) -> int:
    """The JSON byte budget for one driver result: max_result_bytes less envelope slack.

    The driver packs every poll and start rejection into this budget, shortening an
    oversized event or error detail rather than exceeding max_result_bytes (which would
    fail the statement and end the client).
    """
    if type(max_result_bytes) is not int or max_result_bytes < MIN_PIPELINE_RESULT_BYTES:
        raise ValueError("Pipelines require a larger max_result_bytes.")
    return max_result_bytes - _RESULT_SLACK


def control_body(command: PipelineControl, max_result_bytes: int) -> list[str]:
    if not isinstance(command, PipelineControl) or command.operation not in {"poll", "stop"}:
        raise ValueError("Expected a validated pipeline control.")
    run = None if command.run == "*" else run_id(command.run)
    if type(command.cursor) is not int or not 0 <= command.cursor <= 4 * MAX_EVENTS:
        raise ValueError("Invalid pipeline event cursor.")
    for value in (command.timeout_ms, command.linger_ms):
        if type(value) is not int or not 0 <= value <= 600_000:
            raise ValueError("Invalid pipeline wait.")
    if command.operation == "stop":
        call = f"_fabric_sdp.stop({run!r}, {command.timeout_ms!r})"
        missing = "{'ok': True, 'stopped': True}"
    else:
        budget = control_budget(max_result_bytes)
        call = (
            f"_fabric_sdp.poll({run!r}, {command.cursor!r}, {command.timeout_ms!r}, "
            f"{command.linger_ms!r}, {budget!r})"
        )
        missing = "{'ok': False, 'missing': True}"
    return [*_install(False), f"_result = {missing} if _fabric_sdp is None else {call}"]


def run_id(value: object) -> str:
    if not isinstance(value, str) or not re.fullmatch(
        r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", value,
    ):
        raise FabricResultError("The remote pipeline run identifier is invalid.")
    return value


def _detail(value: Any) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str) or len(value.encode("utf-8")) > FULL_MESSAGE_BYTES:
        raise FabricResultError("The remote pipeline error detail is invalid.")
    return value


def validate_start(result: Any) -> dict[str, Any]:
    if not isinstance(result, dict) or result.get("ok") not in (True, False):
        raise FabricResultError("The remote pipeline start result is invalid.")
    if result["ok"]:
        if set(result) != {"ok", "run", "parsers", "truncate", "timings"}:
            raise FabricResultError("The remote pipeline start result is invalid.")
        run_id(result["run"])
        parsers, timings = result["parsers"], result["timings"]
        if (
            not isinstance(parsers, list) or len(parsers) > 16
            or any(not isinstance(name, str) or not _PARSER_NAME.fullmatch(name)
                   for name in parsers)
            or type(result["truncate"]) is not bool
            or not isinstance(timings, dict) or len(timings) > 8
            or any(not isinstance(key, str) or not re.fullmatch(r"[a-z_]{1,32}", key)
                   or type(value) is not int or not 0 <= value < 10**9
                   for key, value in timings.items())
        ):
            raise FabricResultError("The remote pipeline start result is invalid.")
        return result
    if set(result) != {"ok", "marker", "error", "condition", "cause", "detail"} or (
        result["marker"] is not None and result["marker"] not in PIPELINE_REJECTIONS
    ):
        raise FabricResultError("The remote pipeline start result is invalid.")
    return {
        "ok": False, "marker": result["marker"], "error": exception_name(result["error"]),
        "condition": condition(result["condition"]), "cause": condition(result["cause"]),
        "detail": _detail(result["detail"]),
    }


def start_rejection(result: dict[str, Any]) -> FabricRemoteError:
    """Translate a typed rejection: the graph did not start (registration failed)."""
    if result["marker"] is not None:
        return FabricRemoteError(
            f"The pipeline did not start. {PIPELINE_REJECTIONS[result['marker']]}"
        )
    name = result["error"] if result["error"] in _REMOTE_NAMES else None
    detail = f" ({name})" if name else ""
    tags = "".join(f" [{value}]" for value in (result["condition"], result["cause"]) if value)
    full = f"\n{result['detail']}" if result.get("detail") else (
        " See the Fabric Spark driver logs for full diagnostics, or set "
        "pipeline_error_detail='full'."
    )
    return FabricRemoteError(
        f"The pipeline did not start; graph registration failed{detail}{tags}. "
        f"Check the pipeline definitions against the dataset names and sources.{full}"
    )


def _event(item: Any, message_bytes: int) -> dict[str, Any]:
    if not isinstance(item, dict) or set(item) != {
        "seconds", "nanos", "level", "kind", "state", "message", "error", "condition", "cause",
    }:
        raise FabricResultError("The remote pipeline event is invalid.")
    seconds, nanos = item["seconds"], item["nanos"]
    if (
        type(seconds) is not int or not 0 <= seconds < 2**40
        or type(nanos) is not int or not 0 <= nanos < 1_000_000_000
        or item["level"] not in _LEVELS
        or not isinstance(item["kind"], str) or not _KIND.fullmatch(item["kind"])
        or (item["state"] is not None and (
            not isinstance(item["state"], str) or not _STATE.fullmatch(item["state"])
        ))
        or not isinstance(item["message"], str)
        or len(item["message"].encode("utf-8")) > message_bytes
        or (item["error"] is not None and not isinstance(item["error"], str))
    ):
        raise FabricResultError("The remote pipeline event is invalid.")
    return {
        **item, "error": exception_name(item["error"]),
        "condition": condition(item["condition"]), "cause": condition(item["cause"]),
    }


def validate_poll(result: Any, cursor: int, *, full: bool = False) -> dict[str, Any]:
    if not isinstance(result, dict) or result.get("ok") not in (True, False):
        raise FabricResultError("The remote pipeline poll result is invalid.")
    if not result["ok"]:
        if result != {"ok": False, "missing": True}:
            raise FabricResultError("The remote pipeline poll result is invalid.")
        raise FabricResultError("The owned pipeline run is not registered remotely.")
    if set(result) != {
        "ok", "events", "next", "done", "state", "condition", "cause", "detail", "dropped",
        "truncations",
    } or not isinstance(result["events"], list) or type(result["done"]) is not bool:
        raise FabricResultError("The remote pipeline poll result is invalid.")
    limit = FULL_MESSAGE_BYTES if full else EVENT_MESSAGE_BYTES
    events = [_event(item, limit) for item in result["events"]]
    if (
        type(result["next"]) is not int or result["next"] != cursor + len(events)
        or type(result["dropped"]) is not int or result["dropped"] < 0
        or type(result["truncations"]) is not int or not 0 <= result["truncations"] < 10**6
        or (result["done"] and result["state"] not in _RUN_STATES)
        or (not result["done"] and result["state"] is not None)
        or (not full and result["detail"] is not None)
    ):
        raise FabricResultError("The remote pipeline poll result is invalid.")
    return {
        **result, "events": events,
        "condition": condition(result["condition"]), "cause": condition(result["cause"]),
        "detail": _detail(result["detail"]),
    }


def validate_stop(result: Any) -> dict[str, Any]:
    if not isinstance(result, dict) or set(result) != {"ok", "stopped"} or result["ok"] is not True:
        raise FabricResultError("The remote pipeline stop result is invalid.")
    if type(result["stopped"]) is not bool:
        raise FabricResultError("The remote pipeline stop result is invalid.")
    return result


def event_message(item: dict[str, Any]) -> str:
    """The client-visible event text: Spark's message plus sanitized error names."""
    name = item["error"] if item["error"] in _REMOTE_NAMES else None
    tags = "".join(f" [{value}]" for value in (item["condition"], item["cause"]) if value)
    suffix = f" ({name}){tags}" if name else tags
    return item["message"] + suffix
