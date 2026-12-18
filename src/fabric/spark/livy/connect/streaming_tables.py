"""Fabric streaming tables (normal mode), validated locally and executed by Fabric.

Fabric's Spark SQL extension (``StreamingSqlParser``) owns this grammar, recovered from
its ANTLR ATN on Fabric Runtime 2.0 (Spark 4.1):

- ``CREATE [OR REPLACE] STREAMING TABLE [IF NOT EXISTS] name [(column type, ...)]
  [TBLPROPERTIES (...)] AS SELECT <projection> FROM STREAM KAFKA_ENDPOINT OPTIONS (...)
  [WHERE ...]``
- ``REFRESH STREAMING TABLE name``

Fabric validates the semantics at parse time (a ``connectionId`` UUID naming a Fabric
connection, ``subscribe``, ``format = 'json'``, ``refresh_mode = 'APPEND_ONLY'``) and
rejects inline Kafka credentials; credentials come from the Fabric connection. There is
no DROP or ALTER STREAMING TABLE form. Inside pipelines, ``CREATE STREAMING TABLE`` is
always the Spark Declarative Pipelines statement (see :mod:`pipelines`), never this one.

Kafka OPTIONS may carry secrets, so option values never appear in connector errors, and
:func:`adapter_logging.redact_sql` scrubs them from adapter logs.

These statements run only with ``allow_fabric_streaming_tables=True``: they start
Fabric-managed ingestion that outlives the session and ``close()``. Fabric rejects SQL
drops of Kafka streaming tables; removing one means deleting its OneLake table folder.
Without the opt-in every form keeps its previous rejection, and no streaming-table
statement ever runs through SQL pass-through.
"""

import re

import sqlglot
from sqlglot.errors import SqlglotError
from sqlglot.tokens import TokenType

from fabric.spark.livy.connect.dataframe import DataFramePreview
from fabric.spark.livy.connect.errors import UnsupportedOperationError
from fabric.spark.livy.connect.lifecycle import _MAX_SQL_BYTES, _SPACE, _LifecycleParser
from fabric.spark.livy.connect.query import validate_query

_PREFIX = re.compile(
    rf"^{_SPACE}*(?:CREATE(?:{_SPACE}+OR{_SPACE}+REPLACE)?{_SPACE}+STREAMING{_SPACE}+TABLE"
    rf"|REFRESH{_SPACE}+STREAMING{_SPACE}+TABLE)\b",
    re.IGNORECASE,
)
_REFRESH = re.compile(rf"^{_SPACE}*REFRESH\b", re.IGNORECASE)
# Any streaming-table statement header, including forms Fabric does not define; none of
# them may reach Fabric through SQL pass-through.
_STATEMENT = re.compile(
    rf"^{_SPACE}*(?:CREATE(?:{_SPACE}+OR{_SPACE}+(?:REPLACE|REFRESH))?|REFRESH|DROP|ALTER)"
    rf"{_SPACE}+STREAMING{_SPACE}+TABLE\b",
    re.IGNORECASE,
)
_KAFKA = re.compile(r"\bKAFKA(?:_ENDPOINT)?\b", re.IGNORECASE)
_UUID = re.compile(r"[0-9a-fA-F]{8}-(?:[0-9a-fA-F]{4}-){3}[0-9a-fA-F]{12}")
# Accepted by Fabric Runtime 2.0; Fabric validates the values.
_OPTIONS = frozenset({
    "connectionid", "subscribe", "format", "startingoffsets", "maxoffsetspertrigger",
})
_PROPERTIES = frozenset({"refresh_mode", "schema_mode", "sync_mode"})
_FAILED = "Unsupported or malformed Fabric streaming table SQL."


def is_streaming_table_sql(query: str) -> bool:
    """Whether ``spark.sql()`` text is Fabric's streaming-table DDL (not the SDP form)."""
    if not isinstance(query, str) or not _PREFIX.match(query):
        return False
    return bool(_REFRESH.match(query)) or _KAFKA.search(query) is not None


def is_streaming_table_statement(query: str) -> bool:
    """Whether text starts any CREATE/REFRESH/DROP/ALTER ... STREAMING TABLE statement."""
    return isinstance(query, str) and _STATEMENT.match(query) is not None


def compile_streaming_table_sql(query: str) -> DataFramePreview | None:
    """Compile one Fabric streaming-table statement; None for other statement families."""
    if not is_streaming_table_sql(query):
        return None
    if len(query.encode("utf-8")) > _MAX_SQL_BYTES:
        raise UnsupportedOperationError("Fabric streaming table SQL exceeds the size limit.")
    if "\x00" in query or "${" in query:
        raise UnsupportedOperationError(
            "Fabric streaming table SQL forbids NUL and variable substitution."
        )
    try:
        tokens = sqlglot.Dialect.get_or_raise("spark").tokenize(query)
    except (SqlglotError, RecursionError):
        raise UnsupportedOperationError(_FAILED) from None
    if len(tokens) > 16_384:
        raise UnsupportedOperationError("Fabric streaming table SQL exceeds the complexity limit.")
    while tokens and tokens[-1].token_type == TokenType.SEMICOLON:
        tokens.pop()
    try:
        _StreamingTableParser(tokens, query).validate()
    except (SqlglotError, RecursionError, IndexError):
        raise UnsupportedOperationError(_FAILED) from None
    return DataFramePreview((), f"spark.sql({query!r})")


class _StreamingTableParser(_LifecycleParser):
    def fail(self) -> None:
        raise UnsupportedOperationError(_FAILED)

    def peek(self, token_type: TokenType) -> bool:
        return self.index < len(self.tokens) and self.tokens[self.index].token_type == token_type

    def word(self) -> str:
        if self.index >= len(self.tokens):
            self.fail()
        token = self.tokens[self.index]
        return self.source[token.start:token.end + 1].upper()

    def value(self) -> str:
        """A string, boolean or integer literal; never echoed in errors."""
        if self.peek(TokenType.STRING):
            value = self.string()
            if len(value) > 4096:
                self.fail()
            return value
        if self.take("TRUE", "FALSE"):
            return self.tokens[self.index - 1].text.lower()
        if self.index >= len(self.tokens):
            self.fail()
        token = self.tokens[self.index]
        if token.token_type != TokenType.NUMBER or not re.fullmatch(r"[0-9]{1,18}", token.text):
            self.fail()
        self.index += 1
        return token.text

    def property_list(self, allowed: frozenset[str], label: str) -> dict[str, str]:
        self.require("(")
        values: dict[str, str] = {}
        while True:
            key = (
                self.string() if self.peek(TokenType.STRING) else self.identifier(multipart=True)
            )
            folded = key.casefold()
            if folded not in allowed or folded in values:
                raise UnsupportedOperationError(
                    f"Unsupported or duplicate Fabric streaming table {label}. Kafka "
                    "credentials come from the Fabric connection named by connectionId."
                )
            self.require("=")
            values[folded] = self.value()
            if not self.take(","):
                break
        self.require(")")
        return values

    def source_start(self) -> int:
        """Index of ``FROM STREAM KAFKA_ENDPOINT OPTIONS`` at parenthesis depth zero."""
        depth = 0
        for index in range(self.index, len(self.tokens) - 3):
            kind = self.tokens[index].token_type
            if kind == TokenType.L_PAREN:
                depth += 1
            elif kind == TokenType.R_PAREN:
                depth -= 1
            elif depth == 0 and [
                self.source[token.start:token.end + 1].upper()
                for token in self.tokens[index:index + 4]
            ] == ["FROM", "STREAM", "KAFKA_ENDPOINT", "OPTIONS"]:
                return index
        raise UnsupportedOperationError(
            "A Fabric streaming table query reads FROM STREAM KAFKA_ENDPOINT OPTIONS (...)."
        )

    def create(self) -> None:
        replace = False
        if self.take("OR"):
            self.require("REPLACE")
            replace = True
        self.require("STREAMING")
        self.require("TABLE")
        if self.take("IF"):
            if replace:
                raise UnsupportedOperationError(
                    "OR REPLACE and IF NOT EXISTS cannot be combined."
                )
            self.require("NOT")
            self.require("EXISTS")
        self.identifier()
        if self.take("("):
            self.columns()
            self.require(")")
        if self.take("TBLPROPERTIES"):
            self.property_list(_PROPERTIES, "property")
        self.require("AS")
        self.require("SELECT")
        start = self.index
        source = self.source_start()
        if source == start:
            self.fail()
        projection = self.source[self.tokens[start].start:self.tokens[source - 1].end + 1]
        self.index = source + 4
        options = self.property_list(_OPTIONS, "option")
        if not _UUID.fullmatch(options.get("connectionid", "")):
            raise UnsupportedOperationError(
                "A Fabric streaming table requires connectionId, the UUID of a Fabric "
                "connection that holds the Kafka endpoint and credentials."
            )
        rest = ""
        if self.index < len(self.tokens):
            rest = self.source[self.tokens[self.index].start:]
            self.index = len(self.tokens)
        # The source is Fabric's; validate the projection and clauses as one query.
        validate_query(f"SELECT {projection} FROM fabric_streaming_source {rest}")

    def validate(self) -> None:
        if self.take("CREATE"):
            self.create()
        elif self.take("REFRESH"):
            self.require("STREAMING")
            self.require("TABLE")
            self.identifier()
        else:
            self.fail()
        if self.index != len(self.tokens):
            self.fail()

