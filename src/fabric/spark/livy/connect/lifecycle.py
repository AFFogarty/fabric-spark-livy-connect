"""Bounded Spark 3.5 view/table lifecycle compilation, with no execution.

SQL is preserved verbatim. Every non-None result is a mutation, including
temporary views, and must be executed eagerly through the catalog write path.
Supported ALTERs are table rename, top-level column rename/drop, unpositioned
ADD COLUMNS, and SET/UNSET TBLPROPERTIES. Partition clauses, CASCADE/PURGE,
LOCATION, global temporary views, view options, column constraints and arbitrary
commands are excluded.
"""

import re
from collections.abc import Mapping

import sqlglot
from google.protobuf.message import Message
from pyspark.sql.connect.proto import commands_pb2 as commands
from sqlglot.errors import SqlglotError
from sqlglot.tokens import Token, TokenType

from fabric.spark.livy.connect.dataframe import DataFramePreview, _only, compile_dataframe
from fabric.spark.livy.connect.errors import UnsupportedOperationError
from fabric.spark.livy.connect.local_data import validate_local_limits
from fabric.spark.livy.connect.python_execution import DEFAULT_MAX_PYTHON_UDF_BYTES
from fabric.spark.livy.connect.query import validate_query
from fabric.spark.livy.connect.writes import CompiledWrite, _identifier, _required

_MAX_SQL_BYTES = 256_000
_MAX_ITEMS = 100
_PRIMITIVE_TYPES = frozenset(
    "BOOLEAN BYTE TINYINT SHORT SMALLINT INT INTEGER LONG BIGINT FLOAT REAL DOUBLE "
    "STRING BINARY DATE TIMESTAMP TIMESTAMP_LTZ TIMESTAMP_NTZ".split()
)
_RESERVED_PROPERTIES = frozenset(
    {"provider", "location", "path", "external", "owner", "url", "driver", "dbtable", "query"}
)
# A block comment ends at its first */ so prefix matching stays linear-time.
_SPACE = r"(?:\s|--[^\r\n]*(?:\r?\n|$)|/\*(?:[^*]|\*(?!/))*\*/)"
_PREFIX = re.compile(
    rf"^{_SPACE}*(?:CREATE{_SPACE}+"
    rf"(?:(?:OR|REPLACE|GLOBAL|TEMPORARY|TEMP){_SPACE}+)*VIEW\b"
    rf"|DROP{_SPACE}+(?:VIEW|TABLE)\b|(?:ALTER|TRUNCATE|RESTORE){_SPACE}+TABLE\b)",
    re.IGNORECASE,
)


def compile_lifecycle_sql(query: str) -> DataFramePreview | None:
    """Compile exact lifecycle SQL; return None for other statement families.

    CREATE [OR REPLACE] [TEMPORARY] VIEW supports an optional alias list and a
    SELECT source. IF NOT EXISTS is persistent-only and cannot accompany REPLACE.
    Temporary names are single-part. DROP VIEW/TABLE accepts IF EXISTS.
    ALTER TABLE supports RENAME TO, RENAME COLUMN, DROP COLUMN(S), ADD COLUMNS,
    SET TBLPROPERTIES and UNSET TBLPROPERTIES [IF EXISTS]. Column rename/drop
    are top-level only; DROP accepts an optional parenthesized list, not IF EXISTS.
    TRUNCATE TABLE is whole-table only.
    RESTORE TABLE accepts TO VERSION AS OF with a nonnegative signed-64-bit version.
    Property keys/values are bounded scalars; storage/provider overrides fail.
    Spark performs catalog/provider capability checks and semantic analysis.
    """
    if not isinstance(query, str) or not query.strip():
        return None
    if not _PREFIX.match(query):
        return None
    if len(query.encode("utf-8")) > _MAX_SQL_BYTES:
        raise UnsupportedOperationError("Lifecycle SQL exceeds the size limit.")
    try:
        tokens = sqlglot.Dialect.get_or_raise("spark").tokenize(query)
    except (SqlglotError, RecursionError):
        raise UnsupportedOperationError("Invalid lifecycle SQL tokenization.") from None
    if len(tokens) > 16_384:
        raise UnsupportedOperationError("Lifecycle SQL exceeds the complexity limit.")
    if "\x00" in query or "${" in query:
        raise UnsupportedOperationError("Lifecycle SQL forbids NUL and variable substitution.")
    if tokens and tokens[-1].token_type == TokenType.SEMICOLON:
        tokens.pop()
    parser = _LifecycleParser(tokens, query)
    try:
        parser.validate()
    except (SqlglotError, RecursionError):
        raise UnsupportedOperationError("Unsupported lifecycle SQL syntax.") from None
    return DataFramePreview((), f"spark.sql({query!r})")


class _LifecycleParser:
    """Token grammar rather than sqlglot's permissive DDL/Command fallback."""

    def __init__(self, tokens: list[Token], source: str) -> None:
        self.tokens = tokens
        self.source = source
        self.index = 0

    def fail(self) -> None:
        raise UnsupportedOperationError("Unsupported or malformed view/table lifecycle SQL.")

    def take(self, *words: str) -> bool:
        if self.index < len(self.tokens):
            token = self.tokens[self.index]
            if self.source[token.start:token.end + 1].upper() in words:
                self.index += 1
                return True
        return False

    def require(self, *words: str) -> None:
        if not self.take(*words):
            self.fail()

    def identifier(self, *, multipart: bool = True) -> str:
        start = self.index
        parts: list[str] = []
        while True:
            if self.index >= len(self.tokens):
                self.fail()
            token = self.tokens[self.index]
            raw = self.source[token.start:token.end + 1]
            if not token.text or not (
                token.token_type == TokenType.IDENTIFIER
                or re.fullmatch(r"(?=[A-Za-z0-9_]*[A-Za-z_])[A-Za-z0-9_]+", raw)
            ):
                self.fail()
            parts.append(token.text)
            self.index += 1
            if not multipart or not self.take("."):
                break
        if any(p.casefold() == "global_temp" for p in parts[:-1]):
            raise UnsupportedOperationError("Global temporary views are not supported.")
        text = self.source[self.tokens[start].start:self.tokens[self.index - 1].end + 1]
        _required(text, "identifier")
        if multipart:
            _identifier(text)
        return ".".join(parts)

    def string(self) -> str:
        if self.index >= len(self.tokens):
            self.fail()
        token = self.tokens[self.index]
        if token.token_type != TokenType.STRING:
            self.fail()
        self.index += 1
        return token.text

    def integer(self, maximum: int) -> int:
        if self.index >= len(self.tokens):
            self.fail()
        text = self.tokens[self.index].text
        if not re.fullmatch(r"[0-9]{1,7}", text):
            self.fail()
        self.index += 1
        value = int(text)
        if value > maximum:
            self.fail()
        return value

    def data_type(self, depth: int = 0) -> None:
        if depth > 8:
            self.fail()
        if self.take(*_PRIMITIVE_TYPES):
            return
        if self.take("DECIMAL", "DEC", "NUMERIC"):
            if self.take("("):
                precision = self.integer(38)
                if precision < 1:
                    self.fail()
                if self.take(","):
                    self.integer(precision)
                self.require(")")
        elif self.take("CHAR", "VARCHAR"):
            self.require("(")
            if self.integer(65_535) < 1:
                self.fail()
            self.require(")")
        elif self.take("ARRAY"):
            self.require("<")
            self.data_type(depth + 1)
            self.require(">")
        elif self.take("MAP"):
            self.require("<")
            self.data_type(depth + 1)
            self.require(",")
            self.data_type(depth + 1)
            self.require(">")
        elif self.take("STRUCT"):
            self.require("<")
            self.columns(depth + 1, struct=True)
            self.require(">")
        else:
            self.fail()

    def columns(self, depth: int = 0, *, struct: bool = False, aliases: bool = False) -> None:
        names: set[str] = set()
        while True:
            name = self.identifier(multipart=False).casefold()
            if name in names or len(names) >= _MAX_ITEMS:
                self.fail()
            names.add(name)
            if not aliases:
                if struct:
                    self.require(":")
                self.data_type(depth)
                if self.take("COMMENT") and len(self.string()) > 4096:
                    self.fail()
            if not self.take(","):
                return

    def properties(self, *, unset: bool) -> None:
        self.require("(")
        names: set[str] = set()
        while True:
            if self.index < len(self.tokens) and (
                self.tokens[self.index].token_type == TokenType.STRING
            ):
                name = self.string()
            else:
                name = self.identifier()
            folded = name.casefold()
            if (
                not name or len(name) > 256 or folded in names or len(names) >= _MAX_ITEMS
                or folded in _RESERVED_PROPERTIES
                or folded.startswith(("spark.sql.", "option.", "option__"))
            ):
                raise UnsupportedOperationError("Unsupported or duplicate table property.")
            names.add(folded)
            if not unset:
                self.require("=")
                if self.index >= len(self.tokens):
                    self.fail()
                if self.tokens[self.index].token_type == TokenType.STRING:
                    if len(self.string()) > 4096:
                        self.fail()
                elif not self.take("TRUE", "FALSE"):
                    self.take("-", "+")
                    if self.index >= len(self.tokens):
                        self.fail()
                    token = self.tokens[self.index]
                    raw = self.source[token.start:token.end + 1]
                    if token.token_type != TokenType.NUMBER or not re.fullmatch(
                        r"(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?", raw
                    ) or len(raw) > 128:
                        self.fail()
                    self.index += 1
            if not self.take(","):
                break
        self.require(")")

    def validate(self) -> None:
        if self.take("CREATE"):
            replace = self.take("OR")
            if replace:
                self.require("REPLACE")
            if self.take("GLOBAL"):
                raise UnsupportedOperationError("Global temporary views are not supported.")
            temporary = self.take("TEMPORARY")
            self.require("VIEW")
            if self.take("IF"):
                self.require("NOT")
                self.require("EXISTS")
                if replace or temporary:
                    self.fail()
            self.identifier(multipart=not temporary)
            if self.take("("):
                self.columns(aliases=True)
                self.require(")")
            self.require("AS")
            if self.index >= len(self.tokens):
                self.fail()
            validate_query(self.source[self.tokens[self.index].start:])
            self.index = len(self.tokens)
        elif self.take("DROP"):
            self.require("TABLE", "VIEW")
            if self.take("IF"):
                self.require("EXISTS")
            self.identifier()
        elif self.take("TRUNCATE"):
            self.require("TABLE")
            self.identifier()
        elif self.take("RESTORE"):
            self.require("TABLE")
            self.identifier()
            self.require("TO")
            if self.index < len(self.tokens) and (
                self.tokens[self.index].token_type == TokenType.VERSION_SNAPSHOT
            ):
                token = self.tokens[self.index]
                raw = self.source[token.start:token.end + 1]
                if not re.fullmatch(r"VERSION\s+AS\s+OF", raw, re.IGNORECASE):
                    self.fail()
                self.index += 1
            else:
                self.require("VERSION")
                self.require("AS")
                self.require("OF")
            if self.index >= len(self.tokens):
                self.fail()
            token = self.tokens[self.index]
            raw = self.source[token.start:token.end + 1]
            if not re.fullmatch(r"[0-9]{1,19}", raw) or int(raw) > 2**63 - 1:
                self.fail()
            self.index += 1
        elif self.take("ALTER"):
            self.require("TABLE")
            self.identifier()
            if self.take("RENAME"):
                column = self.take("COLUMN")
                if column:
                    self.identifier(multipart=False)
                self.require("TO")
                self.identifier(multipart=not column)
            elif self.take("DROP"):
                self.require("COLUMN", "COLUMNS")
                parenthesized = self.take("(")
                self.columns(aliases=True)
                if parenthesized:
                    self.require(")")
            elif self.take("ADD"):
                self.require("COLUMNS")
                self.require("(")
                self.columns()
                self.require(")")
            elif self.take("SET"):
                self.require("TBLPROPERTIES")
                self.properties(unset=False)
            elif self.take("UNSET"):
                self.require("TBLPROPERTIES")
                if self.take("IF"):
                    self.require("EXISTS")
                self.properties(unset=True)
            else:
                self.fail()
        else:
            self.fail()
        if self.index != len(self.tokens):
            self.fail()


def compile_view_command(
    command: commands.Command, *, max_local_rows: int = 10_000,
    max_local_bytes: int = 1_048_576,
    allow_python_udfs: bool = False,
    max_python_udf_bytes: int = DEFAULT_MAX_PYTHON_UDF_BYTES,
    remote_relations: Mapping[str, str] | None = None,
    registered_python_udfs: frozenset[str] = frozenset(),
) -> CompiledWrite | None:
    """Compile the pinned client's local createTempView/createOrReplaceTempView.

    'Local' refers to session scope, not data location. Input plans may contain
    bounded local data or supported remote reads. Global views always fail.
    """
    if not isinstance(command, commands.Command):
        raise UnsupportedOperationError("An OSS Connect Command is required.")
    if command.WhichOneof("command_type") != "create_dataframe_view":
        return None
    validate_local_limits(max_local_rows, max_local_bytes)
    if command.ByteSize() > _MAX_SQL_BYTES + max_local_bytes + max_python_udf_bytes:
        raise UnsupportedOperationError("The view command exceeds the size limit.")
    known = commands.Command()
    known.CopyFrom(command)
    known.DiscardUnknownFields()
    if known.SerializeToString(deterministic=True) != command.SerializeToString(deterministic=True):
        raise UnsupportedOperationError("Unknown fields in the view protocol version.")
    _only(command, {"create_dataframe_view"})
    value = command.create_dataframe_view
    _only(value, {"input", "name", "is_global", "replace"})
    if value.is_global:
        raise UnsupportedOperationError("Global temporary views are not supported.")
    _required(value.name, "temporary view name")
    if "${" in value.name or len(value.name.encode("utf-8")) > 1024:
        raise UnsupportedOperationError("Invalid temporary view name.")
    try:
        tokens = sqlglot.Dialect.get_or_raise("spark").tokenize(value.name)
    except SqlglotError:
        raise UnsupportedOperationError("Invalid temporary view name.") from None
    parser = _LifecycleParser(tokens, value.name)
    parser.identifier(multipart=False)
    if parser.index != len(tokens):
        raise UnsupportedOperationError("Temporary view names must be single-part identifiers.")
    if not value.HasField("input"):
        raise UnsupportedOperationError("A view input plan is required.")
    stack: list[Message] = [value.input]
    while stack:
        message = stack.pop()
        if message.DESCRIPTOR.full_name == "spark.connect.SQL":
            validate_query(message.query)  # type: ignore[attr-defined]
        for field, item in message.ListFields():
            if field.message_type is not None:
                if field.is_repeated:
                    if not field.message_type.GetOptions().map_entry:
                        stack.extend(item)
                else:
                    stack.append(item)
    preview = compile_dataframe(
        value.input, max_local_rows=max_local_rows, max_local_bytes=max_local_bytes,
        allow_python_udfs=allow_python_udfs, max_python_udf_bytes=max_python_udf_bytes,
        remote_relations=remote_relations,
        registered_python_udfs=registered_python_udfs,
    )
    method = "createOrReplaceTempView" if value.replace else "createTempView"
    return CompiledWrite(
        (*preview.preamble, *preview.statements, f"{preview.result}.{method}({value.name!r})"),
        preview.runtime_compatibility,
    )
