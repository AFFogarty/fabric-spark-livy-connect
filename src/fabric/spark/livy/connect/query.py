"""Separate local validation contracts for SQL reads and batch SQL writes."""

import re
from bisect import bisect_left

import sqlglot
from pyspark.sql.connect.proto import relations_pb2 as relations
from sqlglot import exp
from sqlglot.errors import ErrorLevel, ParseError, TokenError, UnsupportedError
from sqlglot.tokens import Token, TokenType

from fabric.spark.livy.connect.errors import UnsupportedOperationError


def query_from_relation(relation: relations.Relation) -> str:
    if relation.WhichOneof("rel_type") != "sql":
        raise UnsupportedOperationError("A SQL read relation is required.")
    sql = relation.sql
    if any(field.name != "query" and bool(value) for field, value in sql.ListFields()):
        raise UnsupportedOperationError("Parameterized SQL is not supported in this MVP.")
    validate_read_query(sql.query)
    return sql.query


def _sql_tokens(query: str) -> list[Token]:
    if not isinstance(query, str) or not query.strip():
        raise UnsupportedOperationError("Supply one non-empty Spark SQL read statement.")
    if len(query.encode("utf-8")) > 256_000:
        raise UnsupportedOperationError("The SQL statement exceeds the MVP's 256 KB limit.")
    try:
        return sqlglot.Dialect.get_or_raise("spark").tokenize(query)
    except (ParseError, TokenError, UnsupportedError, RecursionError):
        raise UnsupportedOperationError("Unsupported Spark SQL syntax.") from None


def is_sql_write_candidate(query: str) -> bool:
    """Route possible writes only; callers must still validate the complete statement."""
    tokens = _sql_tokens(query)
    # A CTE can introduce a write as well as a SELECT.
    return bool(tokens) and query[tokens[0].start:tokens[0].end + 1].upper() in {
        "INSERT", "CREATE", "REPLACE", "MERGE", "UPDATE", "DELETE", "WITH",
    }


_STREAM_RELATION = (
    "SQL STREAM relations are not supported; use spark.readStream with "
    "allow_streaming=True. Quote a table or column named stream with backticks."
)
# Spark 4.1 tries streamRelationPrimary first, and STREAM plus most keywords are
# non-reserved, so only these followers cannot begin its multipart identifier.
_STREAM_SAFE_FOLLOWERS = frozenset({
    TokenType.R_PAREN, TokenType.COMMA, TokenType.SEMICOLON, TokenType.DOT,
})
_FROM_CLAUSE_ENDS = frozenset({
    "WHERE", "GROUP", "HAVING", "ORDER", "SORT", "CLUSTER", "DISTRIBUTE", "LIMIT",
    "OFFSET", "WINDOW", "QUALIFY", "UNION", "INTERSECT", "EXCEPT", "MINUS", "SELECT",
    "INSERT", "SET",
})
_QUOTED_TOKENS = frozenset(
    {TokenType.IDENTIFIER} | {kind for kind in TokenType if kind.name.endswith("STRING")}
)


def has_unquoted_stream(tokens: list[Token]) -> bool:
    """Whether any unquoted STREAM, in any position, could begin a stream relation.

    Stricter than :func:`reject_stream_relations`, for callers with no parse tree to
    check (SQL pass-through). Backticks keep a table or column named stream usable.
    """
    return any(
        token.token_type not in _QUOTED_TOKENS and token.text.upper() == "STREAM"
        and index + 1 < len(tokens)
        and tokens[index + 1].token_type not in _STREAM_SAFE_FOLLOWERS
        for index, token in enumerate(tokens)
    )


def _is_operator_from(seen: list[str]) -> bool:
    """FROM that cannot start a relation: a leading DELETE FROM, or IS [NOT] DISTINCT FROM.

    DELETE and DISTINCT are non-reserved, so a column or alias with either name does
    not make the FROM after it an operator.
    """
    if seen == ["DELETE"]:
        return True
    return seen[-1:] == ["DISTINCT"] and (
        seen[-2:-1] == ["IS"] or seen[-3:-1] == ["IS", "NOT"]
    )


def reject_stream_relations(tokens: list[Token], root: exp.Expression | None = None) -> None:
    """Fail closed on Spark's SQL STREAM relation, in every streaming mode.

    A token is in relation position after FROM, JOIN or LATERAL, after a comma in
    a FROM list, or after a parenthesis opened there. An unquoted STREAM there may
    only be followed by the end of input or by ``)``, ``,``, ``;`` or ``.``.
    """
    in_from = [False]
    start = False
    seen: list[str] = []
    for index, token in enumerate(tokens):
        quoted = token.token_type in {TokenType.IDENTIFIER, TokenType.STRING}
        # sqlglot emits some keyword pairs, such as ORDER BY, as one token.
        words = [] if quoted else token.text.upper().split()
        word = words[0] if words else ""
        if start and word == "STREAM" and index + 1 < len(tokens) and (
            tokens[index + 1].token_type not in _STREAM_SAFE_FOLLOWERS
        ):
            raise UnsupportedOperationError(_STREAM_RELATION)
        following = False
        if token.token_type == TokenType.L_PAREN:
            in_from.append(start)
            following = start
        elif token.token_type == TokenType.R_PAREN:
            if len(in_from) > 1:
                in_from.pop()
        elif word == "FROM" and not _is_operator_from(seen):
            in_from[-1] = True
            following = True
        elif word == "JOIN":
            following = True
        elif word == "LATERAL":
            if index + 1 < len(tokens) and tokens[index + 1].text.upper() == "VIEW":
                in_from[-1] = False
            else:
                following = start
        elif token.token_type == TokenType.COMMA:
            following = in_from[-1]
        elif word in _FROM_CLAUSE_ENDS:
            in_from[-1] = False
        start = following
        seen.append(word)
    if root is None:
        return
    # Spark has no STREAM function, so any STREAM(...) call shape is a stream relation,
    # whether sqlglot places it under a Table, a Lateral or elsewhere. A qualified
    # call (`db.stream(...)`) is a user function: a stream relation is never qualified.
    for call in root.find_all(exp.Anonymous):
        if str(call.this).upper() == "STREAM" and not (
            isinstance(call.parent, exp.Dot) and call.arg_key == "expression"
        ):
            raise UnsupportedOperationError(_STREAM_RELATION)
    # DELETE/UPDATE/MERGE targets and a MERGE source table are table names in Spark's
    # grammar, never stream relations, even when aliased.
    dml_tables = [root.this, root.args.get("using")] if isinstance(
        root, (exp.Delete, exp.Update, exp.Merge),
    ) else []
    for table in root.find_all(exp.Table):
        if any(table is named for named in dml_tables):
            continue
        target = table.this
        if (
            isinstance(target, exp.Identifier) and not target.quoted
            and target.name.upper() == "STREAM" and table.args.get("alias") is not None
            and not table.args.get("db") and not table.args.get("catalog")
        ):
            raise UnsupportedOperationError(_STREAM_RELATION)


def validate_read_query(query: str) -> None:
    """Accept SELECT or bounded SHOW/DESCRIBE metadata grammar, preserving SQL text."""
    tokens = _sql_tokens(query)
    keyword = query[tokens[0].start:tokens[0].end + 1].upper() if tokens else ""
    if keyword not in {"SHOW", "DESCRIBE", "DESC"}:
        if keyword not in {"SELECT", "WITH"} and (
            not tokens or tokens[0].token_type != TokenType.L_PAREN
        ):
            raise UnsupportedOperationError(
                "Unsupported SQL command. Supported reads are SELECT, SHOW metadata, "
                "and DESCRIBE TABLE/HISTORY."
            )
        validate_query(query)
        return
    try:
        if "\x00" in query or "${" in query:
            raise UnsupportedOperationError(
                "SQL metadata does not allow NUL or variable substitution."
            )
        # sqlglot 27 collapses SHOW's tail into one STRING; tokenize the tail separately.
        tail = query[tokens[0].end + 1:]
        tokens = sqlglot.Dialect.get_or_raise("spark").tokenize(tail)
    except (ParseError, TokenError, UnsupportedError, RecursionError):
        raise UnsupportedOperationError("Unsupported Spark SQL read syntax.") from None
    if tokens and tokens[-1].token_type == TokenType.SEMICOLON:
        tokens.pop()
    parser = _ShowParser if keyword == "SHOW" else _DescribeParser
    parser(tokens, tail).validate()


class _ShowParser:
    """Recognize metadata commands, not arbitrary sqlglot SHOW/Command tails."""

    def __init__(self, tokens: list[Token], source: str) -> None:
        self.tokens = tokens
        self.source = source
        self.index = 0

    def fail(self) -> None:
        raise UnsupportedOperationError(
            "Unsupported SHOW syntax. Supported metadata: CATALOGS, SCHEMAS, DATABASES, "
            "NAMESPACES, TABLES, "
            "VIEWS, MATERIALIZED LAKE VIEWS, COLUMNS, CREATE TABLE, "
            "CREATE MATERIALIZED LAKE VIEW, TBLPROPERTIES, PARTITIONS, FUNCTIONS, "
            "and TABLE EXTENDED."
        )

    def take(self, *words: str) -> bool:
        if self.index < len(self.tokens):
            token = self.tokens[self.index]
            # Raw spelling distinguishes keywords from quoted identifiers/literals.
            if self.source[token.start:token.end + 1].upper() in words:
                self.index += 1
                return True
        return False

    def require(self, *words: str) -> None:
        if not self.take(*words):
            self.fail()

    def identifier(self, *, multipart: bool = True) -> None:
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
            self.index += 1
            if not multipart or not self.take("."):
                return

    def string(self) -> bool:
        if (
            self.index < len(self.tokens)
            and self.tokens[self.index].token_type in {TokenType.STRING, TokenType.RAW_STRING}
        ):
            self.index += 1
            return True
        return False

    def namespace(self) -> None:
        if self.take("IN", "FROM"):
            self.identifier()

    def pattern(self, *, required: bool = False) -> None:
        if required:
            self.require("LIKE")
        elif not self.take("LIKE"):
            return
        if not self.string():
            self.fail()

    def literal(self) -> None:
        if self.string() or self.take("TRUE", "FALSE", "NULL"):
            return
        if self.take("DATE", "TIMESTAMP", "TIMESTAMP_LTZ", "TIMESTAMP_NTZ"):
            if not self.string():
                self.fail()
            return
        negative = self.take("-")
        if self.index >= len(self.tokens):
            self.fail()
        token = self.tokens[self.index]
        raw = self.source[token.start:token.end + 1]
        if not negative and token.token_type == TokenType.HEX_STRING:
            if not re.fullmatch(r"[xX]'[0-9A-Fa-f]*'", raw):
                self.fail()
        elif token.token_type != TokenType.NUMBER or not re.fullmatch(
            r"(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?"
            r"(?:[lLsSyYdDfF]|[bB][dD])?",
            raw,
        ):
            self.fail()
        self.index += 1
        # sqlglot expands Spark's 1L/1.0BD suffixes into synthetic cast tokens.
        # Only skip tokens sharing the validated literal's exact source span.
        while self.index < len(self.tokens):
            following = self.tokens[self.index]
            if (following.start, following.end) != (token.start, token.end):
                break
            self.index += 1

    def partition(self) -> None:
        if not self.take("PARTITION"):
            return
        self.require("(")
        while True:
            self.identifier(multipart=False)
            self.require("=")
            self.literal()
            if not self.take(","):
                break
        self.require(")")

    def validate(self) -> None:
        if self.take("CATALOGS", "SCHEMAS", "DATABASES", "NAMESPACES"):
            self.pattern()
        elif self.take("TABLES", "VIEWS"):
            self.namespace()
            self.pattern()
        elif self.take("COLUMNS"):
            self.require("IN", "FROM")
            self.identifier()
            self.namespace()
        elif self.take("MATERIALIZED"):
            self.require("LAKE")
            self.require("VIEWS")
            self.namespace()
        elif self.take("CREATE"):
            if self.take("MATERIALIZED"):
                self.require("LAKE")
                self.require("VIEW")
                self.identifier()
            else:
                self.require("TABLE")
                self.identifier()
                if self.take("AS"):
                    self.require("SERDE")
        elif self.take("TBLPROPERTIES"):
            self.identifier()
            if self.take("("):
                if not self.string():
                    self.identifier()
                self.require(")")
        elif self.take("PARTITIONS"):
            self.identifier()
            self.partition()
        elif self.take("TABLE"):
            self.require("EXTENDED")
            self.namespace()
            self.pattern(required=True)
            self.partition()
        else:
            # Spark 3.5 permits an optional kind, namespace, and either a string
            # pattern or a legacy multipart function name, with or without LIKE.
            self.take("ALL", "SYSTEM", "USER")
            self.require("FUNCTIONS")
            self.namespace()
            like = self.take("LIKE")
            if like or self.index < len(self.tokens):
                if not self.string():
                    self.identifier()
        if self.index != len(self.tokens):
            self.fail()


class _DescribeParser(_ShowParser):
    """Bounded table/history descriptions, preserving Spark's metadata result."""

    def fail(self) -> None:
        raise UnsupportedOperationError(
            "Unsupported DESCRIBE syntax. Use DESCRIBE [TABLE] table_name or "
            "DESC [TABLE] table_name, or DESCRIBE HISTORY table_name [LIMIT n]. "
            "Modifiers, column/partition descriptions "
            "and other DESCRIBE command families are unsupported."
        )

    def validate(self) -> None:
        if self.take("HISTORY"):
            self.identifier()
            if self.take("LIMIT"):
                if self.index >= len(self.tokens):
                    self.fail()
                token = self.tokens[self.index]
                raw = self.source[token.start:token.end + 1]
                if not re.fullmatch(r"[0-9]{1,10}", raw) or int(raw) > 2**31 - 1:
                    self.fail()
                self.index += 1
            if self.index != len(self.tokens):
                self.fail()
            return
        self.take("TABLE")
        if self.take(
            "EXTENDED", "FORMATTED", "FUNCTION", "DATABASE", "SCHEMA", "NAMESPACE", "QUERY",
        ):
            self.fail()
        self.identifier()
        if self.index != len(self.tokens):
            self.fail()


def validate_query(query: str) -> None:
    """Accept one SELECT, preserving the original SQL for execution by Spark."""
    if not isinstance(query, str) or not query.strip():
        raise UnsupportedOperationError("Supply one non-empty Spark SQL SELECT statement.")
    if len(query.encode("utf-8")) > 256_000:
        raise UnsupportedOperationError("The SQL statement exceeds the MVP's 256 KB limit.")
    try:
        tokens = sqlglot.Dialect.get_or_raise("spark").tokenize(query)
    except (ParseError, TokenError, UnsupportedError, RecursionError):
        tokens = []  # Parsing below rejects untokenizable SQL with the existing message.
    reject_stream_relations(tokens)
    try:
        statements = sqlglot.parse(query, read="spark", error_level=ErrorLevel.RAISE)
    except (ParseError, TokenError, UnsupportedError):
        raise UnsupportedOperationError(
            "The SQL cannot be validated by this MVP. Supply one supported SELECT statement."
        ) from None
    if len(statements) != 1 or not isinstance(statements[0], exp.Select):
        raise UnsupportedOperationError(
            "This MVP supports one SELECT statement only; commands and writes are not supported."
        )
    statement = statements[0]
    if any(
        isinstance(node, (exp.DDL, exp.DML, exp.Command, exp.Into)) for node in statement.walk()
    ):
        raise UnsupportedOperationError("Commands and writes are not supported inside the query.")
    reject_stream_relations([], statement)


def _write_parse_text(query: str) -> str:
    """Bridge Spark grammar gaps in sqlglot 27 for validation, never execution."""
    from fabric.spark.livy.connect.writes import _options

    tokens = sqlglot.Dialect.get_or_raise("spark").tokenize(query)
    words = [token.text.upper() for token in tokens]
    changes: list[tuple[int, int, str]] = []
    if words[:2] == ["REPLACE", "TABLE"]:
        changes.append((tokens[0].start, tokens[0].end + 1, "CREATE OR REPLACE"))
    if words[:4] == ["MERGE", "WITH", "SCHEMA", "EVOLUTION"]:
        changes.append((tokens[1].start, tokens[3].end + 1, ""))
    # Spark's OPTIONS allows both key=value and key value, unlike TBLPROPERTIES.
    # Validate the exact token grammar before using the latter as a parser surrogate.
    # Quoted identifiers and strings are data, even when their text is punctuation.
    if words and words[0] in {"CREATE", "REPLACE"}:
        depth = 0
        index = 0
        while index < len(tokens):
            token = tokens[index]
            if token.token_type == TokenType.L_PAREN:
                depth += 1
            elif token.token_type == TokenType.R_PAREN:
                depth -= 1
            elif (
                token.token_type == TokenType.VAR
                and token.text.upper() == "OPTIONS"
                and depth == 0
            ):
                start = index
                index += 1
                if index >= len(tokens) or tokens[index].token_type != TokenType.L_PAREN:
                    raise UnsupportedOperationError("Invalid SQL writer OPTIONS.")
                index += 1
                options: dict[str, str] = {}
                while index < len(tokens) and tokens[index].token_type != TokenType.R_PAREN:
                    key = tokens[index]
                    if key.token_type.name not in {"VAR", "STRING", "IDENTIFIER"}:
                        raise UnsupportedOperationError("Invalid SQL writer option name.")
                    index += 1
                    if index < len(tokens) and tokens[index].token_type == TokenType.EQ:
                        index += 1
                    if index >= len(tokens) or tokens[index].token_type.name not in {
                        "STRING",
                        "NUMBER",
                        "TRUE",
                        "FALSE",
                    }:
                        raise UnsupportedOperationError("SQL writer options require scalar values.")
                    if key.text in options:
                        raise UnsupportedOperationError("Duplicate SQL writer option.")
                    options[key.text] = tokens[index].text
                    index += 1
                    if index < len(tokens) and tokens[index].token_type == TokenType.COMMA:
                        index += 1
                        if index >= len(tokens) or tokens[index].token_type == TokenType.R_PAREN:
                            raise UnsupportedOperationError("Invalid SQL writer OPTIONS.")
                    elif index >= len(tokens) or tokens[index].token_type != TokenType.R_PAREN:
                        raise UnsupportedOperationError("Invalid SQL writer OPTIONS.")
                if index >= len(tokens) or not options:
                    raise UnsupportedOperationError("Invalid SQL writer OPTIONS.")
                _options(options)
                properties = ", ".join(
                    exp.Literal.string(key).sql(dialect="spark")
                    + "="
                    + exp.Literal.string(value).sql(dialect="spark")
                    for key, value in options.items()
                )
                changes.append(
                    (tokens[start].start, tokens[index].end + 1, f"TBLPROPERTIES ({properties})")
                )
            index += 1
    for start, end, replacement in sorted(changes, reverse=True):
        query = query[:start] + replacement + query[end:]
    return query


_GENERATED_SCALAR_ARGS = {
    "Column": {"this"},
    "Identifier": {"this", "quoted"},
    "Literal": {"this", "is_string"},
    "Null": set(),
    "Boolean": {"this"},
    "Paren": {"this"},
    "Neg": {"this"},
    "Add": {"this", "expression"},
    "Sub": {"this", "expression"},
    "Mul": {"this", "expression"},
    "Div": {"this", "expression", "typed", "safe"},
    "Mod": {"this", "expression"},
    "Cast": {"this", "to"},
    "TryCast": {"this", "to"},
    "DataType": {"this", "expressions", "nested"},
    "DataTypeParam": {"this"},
    "Year": {"this"},
    "Month": {"this"},
    "Day": {"this"},
    "TsOrDsToDate": {"this", "format", "safe"},
    "Upper": {"this"},
    "Lower": {"this"},
    "Length": {"this"},
    "Substring": {"this", "start", "length"},
    "Concat": {"expressions", "safe", "coalesce"},
    "Coalesce": {"this", "expressions"},
    "Abs": {"this"},
    "Round": {"this", "decimals"},
}
_GENERATED_SCALAR_TYPES = {
    "BOOLEAN", "TINYINT", "SMALLINT", "INT", "BIGINT", "FLOAT", "DOUBLE",
    "DECIMAL", "TEXT", "VARCHAR", "CHAR", "BINARY", "DATE", "TIMESTAMP",
    "TIMESTAMPTZ", "TIMESTAMPNTZ",
}


def _validate_generated_scalar(node: exp.Expression) -> None:
    """A separate deterministic subset, never the general SQL function allowlist."""
    allowed = _GENERATED_SCALAR_ARGS.get(type(node).__name__)
    if allowed is None or any(
        value is not None and value is not False and key not in allowed
        for key, value in node.args.items()
    ) or node.error_messages():
        raise UnsupportedOperationError(
            f"Unsupported generated-column expression: {type(node).__name__}."
        )
    if isinstance(node, exp.Column) and not isinstance(node.this, exp.Identifier):
        raise UnsupportedOperationError("Generated columns require simple column references.")
    if isinstance(node, exp.DataType) and (
        node.this.value not in _GENERATED_SCALAR_TYPES or node.args.get("nested")
    ):
        raise UnsupportedOperationError("Unsupported generated-column scalar type.")
    if isinstance(node, exp.DataTypeParam) and (
        not isinstance(node.this, exp.Literal)
        or node.this.is_string
        or not node.this.this.isdigit()
    ):
        raise UnsupportedOperationError("Generated-column type parameters must be integers.")
    if isinstance(node, exp.Substring) and node.args.get("start") is None:
        raise UnsupportedOperationError("Generated-column substring requires a start argument.")


def _generated_tokens(parse_text: str) -> list[Token]:
    tokens = sqlglot.Dialect.get_or_raise("spark").tokenize(parse_text)
    depth = 0
    providers = []
    for index, token in enumerate(tokens):
        if token.token_type == TokenType.L_PAREN:
            depth += 1
        elif token.token_type == TokenType.R_PAREN:
            depth -= 1
        elif depth == 0 and token.token_type == TokenType.USING:
            if index + 1 < len(tokens):
                provider = tokens[index + 1]
                providers.append(parse_text[provider.start:provider.end + 1].casefold())
    if providers != ["delta"]:
        raise UnsupportedOperationError("Generated columns require explicit USING delta.")
    return tokens


def _validate_generated_column(
    node: exp.ComputedColumnConstraint, root: exp.Expression, parse_text: str,
    tokens: list[Token],
) -> None:
    constraint = node.parent
    column = constraint.parent if isinstance(constraint, exp.ColumnConstraint) else None
    properties = root.args.get("properties")
    providers = (
        [p for p in properties.expressions if isinstance(p, exp.FileFormatProperty)]
        if isinstance(properties, exp.Properties) else []
    )
    if (
        not isinstance(root, exp.Create)
        or root.args.get("expression") is not None
        or not isinstance(root.this, exp.Schema)
        or not isinstance(column, exp.ColumnDef)
        or not isinstance(constraint, exp.ColumnConstraint)
        or column.parent is not root.this
        or constraint.args.get("kind") is not node
        or constraint.this is not None
        or not isinstance(column.this, exp.Identifier)
        or not isinstance(column.args.get("kind"), exp.DataType)
        or len(providers) != 1
        or not isinstance(providers[0].this, exp.Var)
        or providers[0].this.name.casefold() != "delta"
    ):
        raise UnsupportedOperationError(
            "Generated columns require a typed CREATE/REPLACE TABLE schema USING delta, "
            "without AS SELECT."
        )
    if any(value for key, value in node.args.items() if key != "this") or node.this is None:
        raise UnsupportedOperationError("Unsupported generated-column modifiers.")
    if any(
        value for key, value in column.args.items() if key not in {"this", "kind", "constraints"}
    ):
        raise UnsupportedOperationError("Unsupported generated-column definition.")
    kinds = []
    for item in column.args.get("constraints", []):
        kind = item.args.get("kind")
        if item.this is not None or type(kind) not in {
            exp.ComputedColumnConstraint, exp.NotNullColumnConstraint, exp.CommentColumnConstraint,
        }:
            raise UnsupportedOperationError("Unsupported generated-column constraint.")
        if isinstance(kind, exp.NotNullColumnConstraint) and any(kind.args.values()):
            raise UnsupportedOperationError("Only NOT NULL is supported on generated columns.")
        kinds.append(type(kind))
    if len(kinds) != len(set(kinds)):
        raise UnsupportedOperationError("Duplicate generated-column constraints.")
    _validate_generated_scalar(column.args["kind"])

    # sqlglot also calls bare AS(expr) a ComputedColumnConstraint. Check spelling
    # in the parser input (whose offsets include our existing OPTIONS surrogate).
    start = column.this.meta.get("start")
    if start is None:
        raise UnsupportedOperationError("Generated-column source position is required.")
    depth = 0
    aliases = []
    first = bisect_left(tokens, start, key=lambda token: token.start)
    for index in range(first, len(tokens)):
        token = tokens[index]
        if depth == 0:
            if token.token_type in {TokenType.COMMA, TokenType.R_PAREN}:
                break
            if token.token_type == TokenType.ALIAS:
                aliases.append(index)
        if token.token_type == TokenType.L_PAREN:
            depth += 1
        elif token.token_type == TokenType.R_PAREN:
            depth -= 1
    if len(aliases) != 1:
        raise UnsupportedOperationError("Use explicit GENERATED ALWAYS AS (expression).")
    index = aliases[0]
    if index < first + 2 or [
        parse_text[token.start:token.end + 1].upper()
        for token in tokens[index - 2:index + 1]
    ] != ["GENERATED", "ALWAYS", "AS"] or (
        index + 1 >= len(tokens) or tokens[index + 1].token_type != TokenType.L_PAREN
    ):
        raise UnsupportedOperationError("Use explicit GENERATED ALWAYS AS (expression).")


def _named_table(node: exp.Expression | None) -> bool:
    """One to four identifier parts; sqlglot nests a four-part name's last two in a Dot."""
    if not isinstance(node, exp.Table):
        return False
    name = node.this
    if isinstance(name, exp.Dot):
        if not isinstance(name.this, exp.Identifier) or not isinstance(
            name.expression, exp.Identifier,
        ):
            return False
    elif not isinstance(name, exp.Identifier):
        return False
    return len(node.parts) <= 4 and all(isinstance(part, exp.Identifier) for part in node.parts)


def compile_sql_write(query: str) -> str:
    """Validate one allowlisted batch SQL write and preserve its original text.

    This is deliberately separate from the existing SELECT preview contract.
    Spark remains responsible for catalog/provider capabilities and analysis.

    Typed CREATE/REPLACE TABLE USING delta (not CTAS) additionally accepts explicit
    GENERATED ALWAYS AS expressions: unqualified columns, literals, arithmetic,
    scalar casts, to_date/year/month/day, upper/lower/length/substring/concat/coalesce,
    abs/round and their compositions. NOT NULL and COMMENT may accompany them.
    Identities, other constraints, UDFs, aggregates, windows, subqueries and
    nondeterministic functions are rejected. Native Delta resolves columns/types.
    """
    from fabric.spark.livy.connect.dataframe import _SQL_NODES, _Compiler
    from fabric.spark.livy.connect.writes import _options, _provider

    if not isinstance(query, str) or not query.strip():
        raise UnsupportedOperationError("Supply one non-empty Spark SQL write statement.")
    if len(query.encode("utf-8")) > 256_000:
        raise UnsupportedOperationError("The SQL write exceeds the 256 KB limit.")
    try:
        reject_stream_relations(sqlglot.Dialect.get_or_raise("spark").tokenize(query))
        parse_text = _write_parse_text(query)
        statements = sqlglot.parse(
            parse_text, read="spark", error_level=ErrorLevel.RAISE
        )
    except (ParseError, TokenError, UnsupportedError, RecursionError):
        raise UnsupportedOperationError("Unsupported Spark SQL write syntax.") from None
    if len(statements) != 1 or not isinstance(
        statements[0], (exp.Insert, exp.Create, exp.Merge, exp.Update, exp.Delete)
    ):
        raise UnsupportedOperationError(
            "Only one INSERT, CREATE/REPLACE TABLE, MERGE, UPDATE or DELETE is supported."
        )
    root = statements[0]
    reject_stream_relations([], root)
    if isinstance(root, exp.Create):
        if root.args.get("kind") != "TABLE":
            raise UnsupportedOperationError("Only CREATE/REPLACE TABLE is supported.")
        allowed = {"this", "kind", "replace", "expression", "exists", "properties"}
    elif isinstance(root, exp.Insert):
        allowed = {"this", "expression", "overwrite", "by_name", "partition", "with"}
    elif isinstance(root, exp.Update):
        allowed = {"this", "expressions", "where", "with"}
    elif isinstance(root, exp.Delete):
        allowed = {"this", "where", "with"}
    else:
        allowed = {"this", "using", "on", "whens", "with"}
    if any(value for key, value in root.args.items() if key not in allowed):
        raise UnsupportedOperationError("Unsupported SQL write modifiers.")
    target = root.this
    if isinstance(target, exp.Schema):
        target = target.this
    if not _named_table(target):
        raise UnsupportedOperationError("A named target table is required.")
    structural = {
        "Insert",
        "Create",
        "Merge",
        "Update",
        "Delete",
        "Whens",
        "When",
        "Select",
        "From",
        "Table",
        "TableAlias",
        "Join",
        "Where",
        "Group",
        "Having",
        "Limit",
        "Offset",
        "Union",
        "Intersect",
        "Except",
        "Subquery",
        "With",
        "CTE",
        "Values",
        "Tuple",
        "Schema",
        "ColumnDef",
        "Properties",
        "Property",
        "FileFormatProperty",
        "LocationProperty",
        "PartitionedByProperty",
        "ClusteredByProperty",
        "Cluster",
        "Partition",
        "ColumnConstraint",
        "NotNullColumnConstraint",
        "CommentColumnConstraint",
        "SchemaCommentProperty",
        "Exists",
    }
    compiler = _Compiler()
    generated_tokens = None
    stack: list[tuple[exp.Expression, int, bool]] = [(root, 0, False)]
    while stack:
        node, depth, generated = stack.pop()
        compiler._visit(depth)
        if isinstance(node, exp.Command):
            raise UnsupportedOperationError("Unvalidated SQL commands are not supported.")
        if generated:
            _validate_generated_scalar(node)
        elif isinstance(node, exp.ComputedColumnConstraint):
            if generated_tokens is None:
                generated_tokens = _generated_tokens(parse_text)
            _validate_generated_column(node, root, parse_text, generated_tokens)
        elif isinstance(node, exp.Func):
            if not isinstance(node, exp.Exists):
                compiler.sql_function(node)
        elif type(node).__name__ not in structural | _SQL_NODES and not (
            isinstance(node, exp.Dot) and node.arg_key == "this" and _named_table(node.parent)
        ):
            raise UnsupportedOperationError(f"Unsupported SQL write syntax: {type(node).__name__}.")
        if isinstance(node, exp.Table):
            if not all(isinstance(part, exp.Identifier) for part in node.parts):
                raise UnsupportedOperationError("SQL table functions are not supported.")
            if any(part.name.casefold() in {"jdbc", "stream"} for part in node.parts[:-1]):
                raise UnsupportedOperationError("JDBC and streaming sources are not supported.")
        if isinstance(node, exp.FileFormatProperty):
            _provider(node.this.name)
        if type(node) is exp.Property:
            _options({node.this.name: node.args["value"].name})
        # DML is permitted only at the root or as a MERGE action, not in a CTE/source.
        if isinstance(node, (exp.DDL, exp.DML)) and node is not root:
            if not isinstance(node.parent, exp.When) or not isinstance(root, exp.Merge):
                raise UnsupportedOperationError("Nested SQL writes are not supported.")
        generated_type = (
            node.args.get("kind")
            if isinstance(node, exp.ColumnDef) and any(
                isinstance(item.args.get("kind"), exp.ComputedColumnConstraint)
                for item in node.args.get("constraints", [])
            ) else None
        )
        stack.extend(
            (child, depth + 1,
             generated or isinstance(node, exp.ComputedColumnConstraint) or child is generated_type)
            for child in node.iter_expressions()
        )
    return query
