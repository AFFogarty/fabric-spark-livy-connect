"""Fabric materialized lake view (MLV) SQL, validated locally and executed verbatim.

Fabric's Spark SQL extensions own MLV semantics; Spark Connect cannot express these
statements as plans. This module recognizes the documented statement families and
preserves the caller's SQL text for eager execution in the owned Livy session:

- ``CREATE [OR REPLACE] MATERIALIZED LAKE VIEW [IF NOT EXISTS] name``, optionally
  followed by parenthesized ``CONSTRAINT c CHECK (condition) [ON MISMATCH DROP|FAIL]``
  and ``REFRESH_HINT h UNIQUE (column, ...)`` elements, then ``USING OneLake_Files``
  with ``OPTIONS (...)``, ``PARTITIONED BY (column, ...)``, ``COMMENT 'text'`` and
  ``TBLPROPERTIES (...)`` clauses, each at most once, and ``AS query``. File-ingesting
  views may omit ``AS``; table-based views require it.
- ``REFRESH MATERIALIZED LAKE VIEW name [FULL]``.
- ``ALTER MATERIALIZED LAKE VIEW name RENAME TO new_name``.
- ``DROP MATERIALIZED LAKE VIEW [IF EXISTS] name``.

``SHOW MATERIALIZED LAKE VIEWS`` and ``SHOW CREATE MATERIALIZED LAKE VIEW`` are
read-only metadata, validated with the other SHOW forms in ``query.py``.
Fabric performs semantic analysis, permission checks, lineage and refresh.
"""

import re

import sqlglot
from sqlglot import exp
from sqlglot.errors import ErrorLevel, SqlglotError
from sqlglot.tokens import TokenType

from fabric.spark.livy.connect.dataframe import DataFramePreview
from fabric.spark.livy.connect.errors import UnsupportedOperationError
from fabric.spark.livy.connect.lifecycle import _MAX_ITEMS, _MAX_SQL_BYTES, _SPACE, _LifecycleParser
from fabric.spark.livy.connect.query import reject_stream_relations, validate_query

# Claim every MATERIALIZED statement so malformed MLV SQL gets an MLV-specific error.
_PREFIX = re.compile(
    rf"^{_SPACE}*(?:CREATE(?:{_SPACE}+OR{_SPACE}+REPLACE)?|DROP|ALTER|REFRESH)"
    rf"{_SPACE}+MATERIALIZED\b",
    re.IGNORECASE,
)
# Documented OneLake_Files OPTIONS; Fabric manages malformed-row handling (no ``mode``).
_FILE_OPTIONS = frozenset({
    "format", "path", "header", "delimiter", "sep", "quote", "escape", "nullvalue",
    "ignoreleadingwhitespace", "ignoretrailingwhitespace", "multiline", "dateformat",
    "timestampformat", "encoding", "comment", "inferschema", "columnnameofcorruptrecord",
})
_FILE_FORMATS = frozenset({"csv", "parquet"})


def compile_materialized_view_sql(query: str) -> DataFramePreview | None:
    """Compile one documented MLV mutation; return None for other statement families."""
    if not isinstance(query, str) or not query.strip() or not _PREFIX.match(query):
        return None
    if len(query.encode("utf-8")) > _MAX_SQL_BYTES:
        raise UnsupportedOperationError("Materialized lake view SQL exceeds the size limit.")
    if "\x00" in query or "${" in query:
        raise UnsupportedOperationError(
            "Materialized lake view SQL forbids NUL and variable substitution."
        )
    try:
        tokens = sqlglot.Dialect.get_or_raise("spark").tokenize(query)
    except (SqlglotError, RecursionError):
        raise UnsupportedOperationError(
            "Invalid materialized lake view SQL tokenization."
        ) from None
    if len(tokens) > 16_384:
        raise UnsupportedOperationError("Materialized lake view SQL exceeds the complexity limit.")
    if tokens and tokens[-1].token_type == TokenType.SEMICOLON:
        tokens.pop()
    try:
        _MaterializedViewParser(tokens, query).validate()
    except (SqlglotError, RecursionError):
        raise UnsupportedOperationError(
            "Unsupported or malformed materialized lake view SQL."
        ) from None
    return DataFramePreview((), f"spark.sql({query!r})")


def _validate_body(text: str) -> None:
    """One query (SELECT, set operation or subquery) with no nested command or write."""
    try:
        tokens = sqlglot.Dialect.get_or_raise("spark").tokenize(text)
        reject_stream_relations(tokens)
        statements = sqlglot.parse(text, read="spark", error_level=ErrorLevel.RAISE)
    except (SqlglotError, RecursionError):
        raise UnsupportedOperationError(
            "The materialized lake view query cannot be validated."
        ) from None
    if len(statements) != 1 or not isinstance(statements[0], exp.Query):
        raise UnsupportedOperationError("A materialized lake view requires one query after AS.")
    if any(
        isinstance(node, (exp.DDL, exp.DML, exp.Command, exp.Into))
        for node in statements[0].walk()
    ):
        raise UnsupportedOperationError("Commands and writes are not supported inside the query.")
    reject_stream_relations([], statements[0])


class _MaterializedViewParser(_LifecycleParser):
    """Token grammar for MLV statements; the AS query and CHECK conditions use sqlglot."""

    def fail(self) -> None:
        raise UnsupportedOperationError("Unsupported or malformed materialized lake view SQL.")

    def view_keyword(self) -> None:
        self.require("MATERIALIZED")
        self.require("LAKE")
        self.require("VIEW")

    def peek(self, token_type: TokenType) -> bool:
        return self.index < len(self.tokens) and self.tokens[self.index].token_type == token_type

    def parenthesized(self) -> str:
        """Return the balanced, non-empty source text inside the next parentheses."""
        self.require("(")
        start = self.index
        depth = 1
        while self.index < len(self.tokens):
            token_type = self.tokens[self.index].token_type
            if token_type == TokenType.L_PAREN:
                depth += 1
            elif token_type == TokenType.R_PAREN:
                depth -= 1
                if depth == 0:
                    break
            self.index += 1
        if self.index >= len(self.tokens) or self.index == start:
            self.fail()
        text = self.source[self.tokens[start].start:self.tokens[self.index - 1].end + 1]
        self.index += 1
        return text

    def scalar(self) -> str:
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
        raw = self.source[token.start:token.end + 1]
        if token.token_type != TokenType.NUMBER or not re.fullmatch(r"[0-9]+(?:\.[0-9]+)?", raw):
            self.fail()
        self.index += 1
        return raw

    def elements(self, names: set[str], hints: list[str]) -> None:
        """One parenthesized block of data-quality constraints and/or a refresh hint."""
        while True:
            if self.take("CONSTRAINT"):
                name = self.identifier(multipart=False).casefold()
                if name in names or len(names) >= _MAX_ITEMS:
                    raise UnsupportedOperationError(
                        "Duplicate or excessive materialized lake view constraints."
                    )
                names.add(name)
                self.require("CHECK")
                # A WHERE predicate applies the same expression validation as a query.
                validate_query(f"SELECT 1 WHERE ({self.parenthesized()})")
                if self.take("ON"):
                    self.require("MISMATCH")
                    self.require("DROP", "FAIL")
            elif self.take("REFRESH_HINT"):
                if hints:
                    raise UnsupportedOperationError(
                        "A materialized lake view accepts one REFRESH_HINT."
                    )
                hints.append(self.identifier(multipart=False))
                self.require("UNIQUE")
                self.require("(")
                self.columns(aliases=True)
                self.require(")")
            else:
                self.fail()
            if not self.take(","):
                break
        self.require(")")

    def file_options(self) -> dict[str, str]:
        self.require("(")
        options: dict[str, str] = {}
        while True:
            key = (
                self.string() if self.peek(TokenType.STRING)
                else self.identifier(multipart=False)
            )
            folded = key.casefold()
            if folded not in _FILE_OPTIONS or folded in options:
                raise UnsupportedOperationError(
                    f"Unsupported or duplicate OneLake_Files option: {key!r}."
                )
            self.take("=")
            options[folded] = self.scalar()
            if not self.take(","):
                break
        self.require(")")
        if options.get("format", "").casefold() not in _FILE_FORMATS or not options.get("path"):
            raise UnsupportedOperationError(
                "OneLake_Files OPTIONS require 'format' ('csv' or 'parquet') and 'path'."
            )
        return options

    def create(self) -> None:
        if self.take("OR"):
            self.require("REPLACE")
        self.view_keyword()
        if self.take("IF"):
            self.require("NOT")
            self.require("EXISTS")
        self.identifier()
        constraints: set[str] = set()
        hints: list[str] = []
        while self.take("("):
            self.elements(constraints, hints)
        clauses: set[str] = set()
        while self.index < len(self.tokens):
            if self.take("USING"):
                clause = "USING"
                if self.identifier(multipart=False).casefold() != "onelake_files":
                    raise UnsupportedOperationError(
                        "Materialized lake views only support USING OneLake_Files."
                    )
            elif self.take("OPTIONS"):
                clause = "OPTIONS"
                self.file_options()
            elif self.peek(TokenType.PARTITION_BY) or self.take("PARTITIONED"):
                clause = "PARTITIONED"
                # sqlglot fuses PARTITIONED BY, PARTITION BY and PARTITIONED_BY into one
                # token; only the documented spelling is accepted.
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
                if len(self.string()) > 4096:
                    self.fail()
            elif self.take("TBLPROPERTIES"):
                clause = "TBLPROPERTIES"
                self.properties(unset=False)
            else:
                break
            if clause in clauses:
                self.fail()
            clauses.add(clause)
        files = "USING" in clauses
        if files != ("OPTIONS" in clauses):
            raise UnsupportedOperationError(
                "USING OneLake_Files and its OPTIONS must be specified together."
            )
        if self.take("AS"):
            if self.index >= len(self.tokens):
                self.fail()
            _validate_body(self.source[self.tokens[self.index].start:])
            self.index = len(self.tokens)
        elif not files:
            raise UnsupportedOperationError(
                "A table-based materialized lake view requires AS followed by a query."
            )

    def validate(self) -> None:
        if self.take("CREATE"):
            self.create()
        elif self.take("REFRESH"):
            self.view_keyword()
            self.identifier()
            self.take("FULL")
        elif self.take("ALTER"):
            self.view_keyword()
            self.identifier()
            self.require("RENAME")
            self.require("TO")
            self.identifier()
        elif self.take("DROP"):
            self.view_keyword()
            if self.take("IF"):
                self.require("EXISTS")
            self.identifier()
        else:
            self.fail()
        if self.index != len(self.tokens):
            self.fail()
