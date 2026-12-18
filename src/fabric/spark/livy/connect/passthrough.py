"""Opt-in pass-through for Spark SQL that the local validators do not recognize.

The connector validates a documented SQL subset before execution. Fabric adds Spark
SQL extensions faster than a client allowlist can follow, so with
``FabricSparkSession(..., sql_passthrough=True)`` a statement that every local
validator rejects is instead executed verbatim by ``spark.sql()`` in the owned Livy
session: eagerly, exactly once, and as a possibly mutating command whose unconfirmed
outcome is never retried. Fabric parses, analyzes and authorizes the statement; its
failures surface as remote errors.

Guards that protect the bridge itself still apply: the 256 KB size bound, NUL, and
``${...}`` variable substitution (which can expand session configuration values).
Parameterized SQL and malformed namespace statements are rejected before this point.
Security-sensitive statement families stay rejected even when enabled: settings
changes (``SET``/``RESET``, which would bypass the session-settings allowlist),
cache control, ``ADD JAR|FILE|ARCHIVE``, class-based ``CREATE FUNCTION``, and the
dynamic or compound forms that could wrap them (``EXECUTE IMMEDIATE``,
``BEGIN ... END`` and multiple statements). Any unquoted ``STREAM`` that could
begin a stream relation is refused too, wherever it appears, so streaming stays
behind ``allow_streaming`` and ``spark.readStream``. The checks read sqlglot
tokens, whose comment rules differ from Spark's lexer (nested ``/*+`` and ``--``
continued by a backslash-newline), so pass-through text containing ``--`` or
``/*`` is rejected outright rather than trusting either side's comment handling.
"""

import sqlglot
from sqlglot.errors import SqlglotError
from sqlglot.tokens import Token, TokenType

from fabric.spark.livy.connect.catalog import CatalogPlan
from fabric.spark.livy.connect.errors import UnsupportedOperationError
from fabric.spark.livy.connect.query import has_unquoted_stream

_MAX_SQL_BYTES = 256_000
_ADDED_RESOURCES = frozenset({"JAR", "JARS", "FILE", "FILES", "ARCHIVE", "ARCHIVES"})
_FUNCTION_MODIFIERS = frozenset({"OR", "REPLACE", "TEMPORARY", "TEMP"})
_MAX_FOLDED_DEPTH = 4


def _leading_words(tokens: list[Token]) -> list[str]:
    # sqlglot fuses some leading keywords into one COMMAND token ("ADD JAR") and can
    # fold a statement's tail into one STRING token, so split token text on whitespace.
    return " ".join(token.text for token in tokens[:6]).upper().split()


def _denied(query: str, tokens: list[Token]) -> str | None:
    """Name the denied statement family, or None when pass-through may run it."""
    if not tokens:
        return "an empty statement"
    # Checked on the raw text: tokenizers can fold a ';' into a STRING token. Any ';'
    # other than trailing ones is rejected, even inside a literal (fail closed).
    if ";" in query.rstrip().rstrip(";").rstrip():
        return "multiple statements or ';' before the end"
    # sqlglot and Spark end comments differently, so a comment could hide the real
    # leading keyword from these checks. Reject comment markers anywhere (fail closed).
    if "--" in query or "/*" in query:
        return "SQL comments ('--' or '/*')"
    words = _leading_words(tokens)
    first = words[0]
    if first in {"SET", "RESET"}:
        return "SET/RESET (use the spark.conf allowlist)"
    if first in {"CACHE", "UNCACHE"} or words[:2] == ["CLEAR", "CACHE"]:
        return "cache control"
    if first == "ADD" and len(words) > 1 and words[1] in _ADDED_RESOURCES:
        return "ADD JAR/FILE/ARCHIVE"
    if first == "EXECUTE":
        return "EXECUTE IMMEDIATE"
    if first == "BEGIN" or (
        len(tokens) > 2 and tokens[1].token_type == TokenType.COLON
        and tokens[2].text.upper() == "BEGIN"
    ):
        return "compound BEGIN ... END statements"
    if first == "CREATE":
        index = 1
        while index < len(tokens) and tokens[index].text.upper() in _FUNCTION_MODIFIERS:
            index += 1
        if index < len(tokens) and tokens[index].text.upper() == "FUNCTION":
            # Spark's grammar: a SQL-bodied function is `name (params) ... RETURN`, while
            # a class-based one is `name AS <string> [USING ...]` in any quoting. Allow
            # only the parameter list; SQL-bodied functions have no resource clause.
            index += 1
            if [token.text.upper() for token in tokens[index:index + 3]] == [
                "IF", "NOT", "EXISTS",
            ]:
                index += 3
            if (
                index + 1 < len(tokens) and tokens[index].text.upper() == "IDENTIFIER"
                and tokens[index + 1].token_type == TokenType.L_PAREN
            ):
                # IDENTIFIER(<expression>) names the function; skip its balanced group.
                depth, index = 0, index + 1
                while index < len(tokens):
                    if tokens[index].token_type == TokenType.L_PAREN:
                        depth += 1
                    elif tokens[index].token_type == TokenType.R_PAREN:
                        depth -= 1
                        if depth == 0:
                            break
                    index += 1
                index += 1
            else:
                index += 1
                while (
                    index + 1 < len(tokens) and tokens[index].token_type == TokenType.DOT
                ):
                    index += 2
            if index >= len(tokens) or tokens[index].token_type != TokenType.L_PAREN:
                return "class-based CREATE FUNCTION (only SQL-bodied functions pass)"
    try:
        stream = _has_stream_relation(tokens)
    except (SqlglotError, RecursionError):
        stream = True
    if stream:
        return "SQL STREAM relations (use spark.readStream with allow_streaming=True)"
    return None


def _has_stream_relation(tokens: list[Token], depth: int = 0) -> bool:
    if has_unquoted_stream(tokens):
        return True
    # sqlglot folds a command's tail (OPTIMIZE, VACUUM, EXPLAIN, ...) into one STRING
    # token; rescan those tails so a STREAM relation cannot hide inside one.
    for previous, token in zip(tokens, tokens[1:]):
        if previous.token_type == TokenType.COMMAND and token.token_type == TokenType.STRING:
            if depth >= _MAX_FOLDED_DEPTH:
                return True
            inner = sqlglot.Dialect.get_or_raise("spark").tokenize(token.text)
            if _has_stream_relation(inner, depth + 1):
                return True
    return False


def compile_passthrough_sql(query: str) -> CatalogPlan:
    """Return an eager, execute-once plan running ``query`` unchanged."""
    if not isinstance(query, str) or not query.strip():
        raise UnsupportedOperationError("Supply one non-empty Spark SQL statement.")
    if len(query.encode("utf-8")) > _MAX_SQL_BYTES:
        raise UnsupportedOperationError("The SQL statement exceeds the 256 KB limit.")
    if "\x00" in query or "${" in query:
        raise UnsupportedOperationError(
            "Pass-through SQL forbids NUL and variable substitution."
        )
    try:
        tokens = sqlglot.Dialect.get_or_raise("spark").tokenize(query)
    except (SqlglotError, RecursionError):
        raise UnsupportedOperationError(
            "Pass-through SQL could not be tokenized for its safety checks."
        ) from None
    while tokens and tokens[-1].token_type == TokenType.SEMICOLON:
        tokens = tokens[:-1]
    denied = _denied(query, tokens)
    if denied is not None:
        raise UnsupportedOperationError(
            f"SQL pass-through does not run {denied}; these stay rejected locally."
        )
    return CatalogPlan(
        (), f"spark.sql({query!r})", apply_default_schema=True, write=True, journal="passthrough",
    )
