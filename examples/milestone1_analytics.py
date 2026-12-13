"""Failure-aware Fabric validation; no benchmark data or third-party SQL is bundled.

The default runs a read-only generated-data check. Benchmark mode requires LOCAL
SQL, an existing remote dataset, and an independently trusted LOCAL JSON manifest.
Execution alone is not validation. No live benchmark validation is claimed here.
Use --preflight-only to validate local arguments/SQL/reference files and report
required inputs/outputs without loading .env, authenticating or creating a session.
Remote data, permissions and runtime capabilities cannot be verified offline.
All modes check catalog identity. --namespace selects an EXISTING schema via
setCurrentDatabase and reports currentDatabase. --expect-database checks an
explicit expected currentDatabase value without guessing multipart/leaf behavior.
--expect-table/--expect-missing-table check tableExists with explicit expectations
(unqualified names use the selected schema).
No schema is created and no catalog switch is attempted.

Reader smoke mode: --suite readers --fixture-root Files/milestone1-fixtures
reads EXISTING remote fixtures, never local files or inferred benchmark data:
  numbers.csv: header id,label; exactly the data lines 1,alpha and 2,beta.
  numbers.json: two JSON lines {"id":1,"label":"alpha"} and {"id":2,"label":"beta"}.
  numbers.parquet: id BIGINT, label STRING; exactly (1,"alpha"), (2,"beta").
  lines.txt: exactly two lines, alpha and beta (a trailing newline is allowed).
Create/upload these tiny fixtures separately; each name may also identify a
Spark data directory with exactly those rows. Root must be Files/... or abfss://...
All four schemas and unordered typed answers are checked, including duplicates.
This mode is strictly read-only and deliberately never writes non-Delta formats.

Offline tests validate parsing, safety, comparison, and lifecycle behavior only.
Live acceptance of all 22 TPC-H queries and all 17 coffee queries plus warmup
remains PENDING until run in Fabric against supplied datasets and trusted answers.
Verified format: djouallah/spark-connect-demo commit
749b1ef216983f2e2acdf9b5e7b0e04437b650f2, data/tpch/tpch_sql/tpch.sql
and data/coffee/coffee_sql/queries.sql (no source SQL is distributed here).
TPC-H accepts its 22 statements and {schema}/{SF} placeholders via --input-schema
and --scale-factor. Coffee accepts --Query 00 (warmup) through --Query 17;
--input-schema remaps its published source namespace, not string literals.
Its OR REPLACE CTAS is deliberately converted to non-replacing Delta CREATE.

Manifest format (one entry per query, including any warmup):
{"suite": "tpch", "queries": [{"id": "q01",
 "columns": [{"name": "answer", "type": "bigint"}],
 "ordered": false, "tolerance": {"absolute": 0, "relative": 0},
 "rows": [[42]]}]}
IDs are q01..q22 for TPC-H, and warmup plus q01..q17 for the published coffee
file. The manifest must describe the supplied dataset/scale, not this run's
observed output. No references are generated automatically.
Column types are Spark simpleString types. Cells are JSON null/bool/int/float/str,
or one-key objects {"decimal": "1.20"}, {"date": "2026-01-01"},
{"timestamp": "2026-01-01T00:00:00"}, {"binary": "00ff"}.
Comparison preserves types and duplicate rows. Unordered means a multiset, not a
set. Tolerance applies only to float/decimal cells, using
abs(actual-expected) <= absolute + relative * abs(expected); defaults must be
specified explicitly. Timestamps must have matching timezone-awareness.
References are bounded to 9,999 rows per query by default (one extra row detects
unexpected results). Increase --max-result-rows/--max-result-bytes explicitly for
larger trusted answers; byte limits still apply. These are correctness checks,
not full data exports or timings.

Only SELECT queries and the coffee suite's three CTAS queries are accepted.
CTAS requires --allow-writes and a dedicated, EXISTING --output-schema; outputs
are never replaced, dropped, or cleaned up automatically. Existing target names
or missing input tables abort before the first query. CTAS answers are read back
from the created Delta table and compared to the manifest. --input-schema and
--output-schema rewrite qualified table references; --namespace separately
selects the current schema. This harness issues no CREATE SCHEMA or DROP commands.
Provision the designated output schema separately.
A failure, timeout, or mismatch exits the context immediately: no retries,
continuation, or resubmission of uncertain writes. Inspect uncertain outputs
manually before a new run.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import re
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal, InvalidOperation, localcontext
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import sqlglot
from dotenv import load_dotenv
from pyspark.sql.connect import functions as F
from sqlglot import exp
from sqlglot.errors import ErrorLevel
from sqlglot.optimizer.scope import traverse_scope
from sqlglot.tokens import TokenType

from fabric.spark.livy.connect import FabricSparkSession

ROOT = Path(__file__).resolve().parents[1]
IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
HEADER = re.compile(r"(?m)^[ \t]*--[ \t]*Query[ \t]+(\d{1,2})[ \t]*\r?$")
CELL_TYPES = {"boolean", "tinyint", "smallint", "int", "bigint", "float", "double",
              "string", "date", "timestamp", "timestamp_ntz", "binary", "void"}
MAX_REFERENCE_ROWS = 9_999
COFFEE_NAMESPACE = "sweetcoffeetree.coffeesales500m_v2_small"
READER_FIXTURES = (
    ("csv", "numbers.csv"), ("json", "numbers.json"),
    ("parquet", "numbers.parquet"), ("text", "lines.txt"),
)


@dataclass(frozen=True)
class Query:
    identifier: str
    sql: str
    output_table: str | None = None
    input_tables: tuple[str, ...] = ()


@dataclass(frozen=True)
class Answer:
    columns: tuple[tuple[str, str], ...]
    rows: tuple[tuple[Any, ...], ...]
    ordered: bool
    absolute: Decimal
    relative: Decimal


def namespace(value: str) -> str:
    """Accept only unambiguous unquoted identifiers, never arbitrary SQL."""
    parts = value.split(".")
    if not 1 <= len(parts) <= 3 or any(not IDENTIFIER.fullmatch(p) for p in parts):
        raise ValueError(f"Invalid schema identifier: {value!r}")
    return ".".join(parts)


def fixture_root(value: str) -> str:
    root = value.rstrip("/")
    url = urlsplit(root)
    if (not root or "\\" in root or any(ord(char) < 32 for char in root)
            or any(part in {".", ".."} for part in url.path.split("/"))
            or url.query or url.fragment
            or not (
                (not url.scheme and root.startswith("Files/"))
                or (url.scheme == "abfss" and url.netloc and url.path)
            )):
        raise ValueError("Fixture root must be an explicit remote Files/... or abfss://... path.")
    return root


def statements(source: str) -> list[exp.Expression]:
    """Use Spark SQL parsing, including quoted semicolons and comments."""
    return [
        node for node in sqlglot.parse(source, read="spark", error_level=ErrorLevel.RAISE)
        if node is not None and not isinstance(node, exp.Semicolon)
    ]


def substitute_tpch(
    source: str, input_schema: str | None, scale_factor: int | None,
) -> str:
    """Replace only the verified template's identifier/numeric tokens."""
    if input_schema is not None:
        input_schema = namespace(input_schema)
    if scale_factor is not None and (type(scale_factor) is not int or scale_factor <= 0):
        raise ValueError("Scale factor must be a positive integer.")
    tokens = sqlglot.tokenize(source, read="spark")
    edits: list[tuple[int, int, str]] = []
    for index, token in enumerate(tokens):
        if token.token_type == TokenType.IDENTIFIER and token.text.startswith("{schema}."):
            suffix = token.text[len("{schema}."):]
            if not input_schema or not IDENTIFIER.fullmatch(suffix):
                raise ValueError("TPC-H schema placeholders require a safe --input-schema.")
            edits.append((token.start, token.end + 1, f"{input_schema}.{suffix}"))
        elif token.token_type == TokenType.L_BRACE:
            if (index + 2 >= len(tokens) or tokens[index + 1].text != "SF"
                    or tokens[index + 2].token_type != TokenType.R_BRACE):
                raise ValueError("Unknown SQL template placeholder.")
            if scale_factor is None:
                raise ValueError("TPC-H {SF} requires an explicit --scale-factor.")
            edits.append((token.start, tokens[index + 2].end + 1, str(scale_factor)))
        elif token.token_type == TokenType.IDENTIFIER and "{" in token.text:
            raise ValueError("Unknown SQL identifier template placeholder.")
    for start, end, value in reversed(edits):
        source = source[:start] + value + source[end:]
    return source


def coffee_sections(source: str) -> list[tuple[str, exp.Expression]]:
    """Split numbered comment sections, never semicolons inside SQL literals."""
    tokens = sqlglot.tokenize(source, read="spark")
    markers = [
        match for match in HEADER.finditer(source)
        if not any(token.start <= match.start() <= token.end for token in tokens)
    ]
    comment_ids = [
        int(match.group(1))
        for token in tokens for comment in token.comments
        if (match := re.fullmatch(r"Query\s+(\d{1,2})", comment.strip()))
    ]
    ids = [int(match.group(1)) for match in markers]
    if ids not in (list(range(18)), list(range(1, 18))) or comment_ids != ids:
        raise ValueError("Coffee requires --Query 01..17, optionally preceded by --Query 00.")
    result: list[tuple[str, exp.Expression]] = []
    prefix = statements(source[:markers[0].start()])
    if len(prefix) > 1 or (prefix and ids[0] == 0):
        raise ValueError("Coffee supports at most one warmup statement before Query 01.")
    if prefix:
        result.append(("warmup", prefix[0]))
    for index, marker in enumerate(markers):
        end = markers[index + 1].start() if index + 1 < len(markers) else len(source)
        section = statements(source[marker.end():end])
        if len(section) != 1:
            raise ValueError(f"Coffee q{ids[index]:02d} requires exactly one statement.")
        name = "warmup" if ids[index] == 0 else f"q{ids[index]:02d}"
        result.append((name, section[0]))
    return result


def select_only(node: exp.Expression) -> None:
    if not isinstance(node, (exp.Select, exp.SetOperation)):
        raise ValueError("Only SELECT/UNION query bodies are supported.")
    if any(isinstance(part, (exp.DDL, exp.DML, exp.Command, exp.Into))
           for part in node.walk()):
        raise ValueError("A query contains a nested command or write.")


def table_key(table: exp.Table) -> str:
    return ".".join(part.name.casefold() for part in table.parts)


def physical_tables(body: exp.Expression) -> list[exp.Table]:
    return [
        table for scope in traverse_scope(body) for table in scope.tables
        if isinstance(scope.sources.get(table.alias_or_name), exp.Table)
    ]


def prepare_queries(
    source: str, suite: str, *, allow_writes: bool = False,
    output_schema: str | None = None, input_schema: str | None = None,
    scale_factor: int | None = None,
) -> tuple[Query, ...]:
    """Validate the entire batch and rewrite approved CTAS before connecting."""
    if suite not in {"tpch", "coffee"}:
        raise ValueError("Unknown benchmark suite.")
    if allow_writes != bool(output_schema):
        raise ValueError("--allow-writes and --output-schema must be supplied together.")
    if output_schema:
        output_schema = namespace(output_schema)
    if input_schema is not None:
        input_schema = namespace(input_schema)
    if suite == "tpch":
        parsed = statements(substitute_tpch(source, input_schema, scale_factor))
        if len(parsed) != 22:
            raise ValueError("TPC-H requires exactly 22 statements.")
        sections = [(f"q{i:02d}", node) for i, node in enumerate(parsed, 1)]
    else:
        if scale_factor is not None:
            raise ValueError("--scale-factor applies only to TPC-H.")
        sections = coffee_sections(source)
    expected_writes = {"q06", "q10", "q15"} if suite == "coffee" else set()
    actual_writes = {name for name, node in sections if isinstance(node, exp.Create)}
    if actual_writes != expected_writes:
        raise ValueError(f"Expected CTAS queries: {sorted(expected_writes)}.")
    if actual_writes and not allow_writes:
        raise ValueError("Coffee CTAS requires --allow-writes and --output-schema.")
    outputs: dict[str, exp.Table] = {}
    targets: set[str] = set()
    for name, node in sections:
        if not isinstance(node, exp.Create):
            select_only(node)
            continue
        allowed = {"this", "kind", "expression", "properties", "replace"}
        if (node.args.get("kind") != "TABLE" or not isinstance(node.this, exp.Table)
                or any(value for key, value in node.args.items() if key not in allowed)):
            raise ValueError(f"{name}: only plain CREATE TABLE AS SELECT is allowed.")
        select_only(node.expression)
        properties = node.args.get("properties")
        if properties and any(
            not isinstance(prop, exp.FileFormatProperty) for prop in properties.expressions
        ):
            raise ValueError(f"{name}: CTAS properties/locations are not supported.")
        target_name = node.this.name
        if not IDENTIFIER.fullmatch(target_name) or target_name.casefold() in targets:
            raise ValueError("CTAS targets must be distinct simple table names.")
        targets.add(target_name.casefold())
        outputs[table_key(node.this)] = exp.to_table(
            f"{output_schema}.{target_name}", dialect="spark",
        )
    prepared = []
    created: set[str] = set()
    output_names = {table_key(table) for table in outputs.values()}
    for name, original in sections:
        node = original.copy()
        body = node.expression if isinstance(node, exp.Create) else node
        for table in physical_tables(body):
            key = table_key(table)
            if key in outputs:
                if key not in created:
                    raise ValueError(f"{name}: reads a CTAS output before it is created.")
                replacement = outputs[key].copy()
                replacement.set("alias", table.args.get("alias"))
                table.replace(replacement)
            elif input_schema and key.startswith(COFFEE_NAMESPACE + "."):
                replacement = exp.to_table(f"{input_schema}.{table.name}", dialect="spark")
                replacement.set("alias", table.args.get("alias"))
                table.replace(replacement)
        inputs = []
        for table in physical_tables(body):
            if table_key(table) not in output_names:
                reference = table.copy()
                reference.set("alias", None)
                inputs.append(reference.sql(dialect="spark"))
        output_table = None
        if isinstance(node, exp.Create):
            key = table_key(node.this)
            node.set("this", outputs[key].copy())
            node.set("replace", None)
            node.set("properties", exp.Properties(expressions=[
                exp.FileFormatProperty(this=exp.Var(this="DELTA")),
            ]))
            output_table = node.this.sql(dialect="spark")
            created.add(key)
        prepared.append(Query(name, node.sql(dialect="spark"), output_table, tuple(inputs)))
    return tuple(prepared)


def decode_cell(value: Any) -> Any:
    if value is None or type(value) in {bool, int, str}:
        return value
    if type(value) is float and math.isfinite(value):
        return value
    if isinstance(value, dict) and len(value) == 1:
        tag, payload = next(iter(value.items()))
        if not isinstance(payload, str):
            raise ValueError("Typed manifest cell payloads must be strings.")
        try:
            if tag == "decimal":
                decoded = Decimal(payload)
                if decoded.is_finite():
                    return decoded
            elif tag == "date":
                return date.fromisoformat(payload)
            elif tag == "timestamp":
                return datetime.fromisoformat(payload)
            elif tag == "binary":
                return bytes.fromhex(payload)
        except (ValueError, InvalidOperation) as error:
            raise ValueError(f"Invalid {tag} cell.") from error
    raise ValueError("Unsupported or non-finite manifest cell.")


def cell_key(value: Any) -> tuple[str, Any]:
    if value is None:
        return ("null", None)
    if type(value) in {bool, int, str, bytes, date}:
        return (type(value).__name__, value)
    if type(value) is bytearray:
        return ("bytes", bytes(value))
    if type(value) is datetime:
        return ("datetime-aware" if value.utcoffset() is not None else "datetime", value)
    if type(value) is float and math.isfinite(value):
        return ("float", value)
    if isinstance(value, Decimal) and value.is_finite():
        return ("decimal", value)
    raise ValueError(f"Unsupported or non-finite result type: {type(value).__name__}")


def check_cell_type(value: Any, dtype: str) -> None:
    if value is None:
        return
    integer_bits = {"tinyint": 8, "smallint": 16, "int": 32, "bigint": 64}
    if dtype in integer_bits:
        bits = integer_bits[dtype]
        valid = type(value) is int and -(2 ** (bits - 1)) <= value < 2 ** (bits - 1)
    elif dtype.startswith("decimal("):
        valid = isinstance(value, Decimal)
        if valid:
            precision, scale = map(int, dtype[8:-1].split(","))
            _, digits, exponent = value.as_tuple()
            if isinstance(exponent, int):
                while digits and digits[-1] == 0:
                    digits = digits[:-1]
                    exponent += 1
            valid = (
                isinstance(exponent, int) and (
                    value == 0 or (
                        exponent >= -scale and len(digits) + exponent <= precision - scale
                    )
                )
            )
    else:
        native = {
            "boolean": bool, "float": float, "double": float, "string": str,
            "date": date, "timestamp": datetime, "timestamp_ntz": datetime, "binary": bytes,
        }
        valid = type(value) is native.get(dtype)
        if valid and dtype == "timestamp_ntz":
            valid = value.utcoffset() is None
    if not valid:
        raise ValueError(f"Manifest cell does not match declared Spark type {dtype}.")


def load_answers(
    path: Path, suite: str, queries: Sequence[Query], *, max_rows: int = MAX_REFERENCE_ROWS,
) -> dict[str, Answer]:
    """Reject missing, extra, duplicate, or malformed answers before remote work."""
    def unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        obj: dict[str, Any] = {}
        for key, value in pairs:
            if key in obj:
                raise ValueError(f"Duplicate JSON key: {key}")
            obj[key] = value
        return obj

    document = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique_object)
    if (not isinstance(document, dict) or set(document) != {"suite", "queries"}
            or document["suite"] != suite or not isinstance(document["queries"], list)):
        raise ValueError("Manifest must contain the matching suite and a queries list.")
    answers = {}
    for item in document["queries"]:
        if not isinstance(item, dict) or set(item) != {
            "id", "columns", "rows", "ordered", "tolerance",
        }:
            raise ValueError("Each answer requires id, columns, rows, ordered, tolerance.")
        name = item["id"]
        if not isinstance(name, str) or name in answers:
            raise ValueError("Manifest query IDs must be unique strings.")
        if type(item["ordered"]) is not bool:
            raise ValueError("ordered must be an explicit boolean.")
        columns = item["columns"]
        if not isinstance(columns, list) or not columns:
            raise ValueError("Answer columns must be a nonempty list.")
        for column in columns:
            if (not isinstance(column, dict) or set(column) != {"name", "type"}
                    or not isinstance(column["name"], str)
                    or not isinstance(column["type"], str)):
                raise ValueError("Columns require string name and type.")
            dtype = column["type"]
            decimal = re.fullmatch(r"decimal\((\d+),(\d+)\)", dtype)
            if dtype not in CELL_TYPES and not (
                decimal and 1 <= int(decimal[1]) <= 38 and 0 <= int(decimal[2]) <= int(decimal[1])
            ):
                raise ValueError(f"Unsupported manifest column type: {dtype}")
        tolerance = item["tolerance"]
        if not isinstance(tolerance, dict) or set(tolerance) != {"absolute", "relative"}:
            raise ValueError("Specify both absolute and relative tolerance.")
        limits = []
        for key in ("absolute", "relative"):
            value = tolerance[key]
            if type(value) not in {int, float} or not math.isfinite(value) or value < 0:
                raise ValueError("Tolerance must be a finite nonnegative JSON number.")
            limits.append(Decimal(str(value)))
        if not isinstance(item["rows"], list) or len(item["rows"]) > max_rows:
            raise ValueError(f"rows must be a list of at most {max_rows} rows.")
        rows = []
        for row in item["rows"]:
            if not isinstance(row, list) or len(row) != len(columns):
                raise ValueError("Manifest row width does not match columns.")
            decoded = tuple(decode_cell(value) for value in row)
            for value, column in zip(decoded, columns, strict=True):
                check_cell_type(value, column["type"])
            rows.append(decoded)
        answers[name] = Answer(
            tuple((c["name"], c["type"]) for c in columns), tuple(rows),
            item["ordered"], *limits,
        )
    if set(answers) != {query.identifier for query in queries}:
        raise ValueError("Manifest query IDs/count must match every query, including warmup.")
    if any(query.output_table and answers[query.identifier].ordered for query in queries):
        raise ValueError("CTAS readback has no guaranteed row order; use ordered=false.")
    return answers


def assert_answer(
    name: str, columns: Sequence[tuple[str, str]], rows: Sequence[Sequence[Any]], answer: Answer,
) -> None:
    if tuple(columns) != answer.columns:
        raise AssertionError(f"{name}: column names/types differ from the trusted reference.")
    actual = [tuple(cell_key(cell) for cell in row) for row in rows]
    expected = [tuple(cell_key(cell) for cell in row) for row in answer.rows]
    if len(actual) != len(expected):
        raise AssertionError(f"{name}: row count {len(actual)} != expected {len(expected)}.")

    def matches(left: tuple[Any, ...], right: tuple[Any, ...]) -> bool:
        if len(left) != len(right):
            return False
        for (lt, lv), (rt, rv) in zip(left, right, strict=True):
            if lt != rt:
                return False
            if lt in {"float", "decimal"}:
                with localcontext() as context:
                    context.prec = 1000
                    if abs(Decimal(str(lv)) - Decimal(str(rv))) > (
                        answer.absolute + answer.relative * abs(Decimal(str(rv)))
                    ):
                        return False
            elif lv != rv:
                return False
        return True

    if answer.ordered:
        valid = all(matches(a, e) for a, e in zip(actual, expected, strict=True))
    elif answer.absolute == answer.relative == 0:
        valid = Counter(actual) == Counter(expected)
    else:
        # A greedy match can reject a valid multiset when tolerance windows overlap.
        owners: dict[int, int] = {}
        valid = True
        for start in range(len(actual)):
            queue = [start]
            paths: dict[int, tuple[int, int] | None] = {start: None}
            endpoint = None
            for candidate in queue:
                for index, reference in enumerate(expected):
                    if not matches(actual[candidate], reference):
                        continue
                    owner = owners.get(index)
                    if owner is None:
                        endpoint = (candidate, index)
                        break
                    if owner not in paths:
                        paths[owner] = (candidate, index)
                        queue.append(owner)
                if endpoint is not None:
                    break
            if endpoint is None:
                valid = False
                break
            while endpoint is not None:
                candidate, index = endpoint
                owners[index] = candidate
                endpoint = paths[candidate]
    if not valid:
        raise AssertionError(f"{name}: typed answers differ from the trusted reference.")


def validate_frame(name: str, frame: Any, answer: Answer) -> None:
    columns = [(field.name, field.dataType.simpleString()) for field in frame.schema.fields]
    # Collect only enough to detect an extra row, never silently truncate a result.
    rows = frame.limit(len(answer.rows) + 1).collect()
    assert_answer(name, columns, rows, answer)


def check_catalog(
    spark: Any, selected: str | None = None, existing: str | None = None,
    missing: str | None = None, expected_database: str | None = None,
) -> None:
    if selected:
        spark.catalog.setCurrentDatabase(selected)
    catalog = spark.catalog.currentCatalog()
    database = spark.catalog.currentDatabase()
    if not all(isinstance(value, str) and value.strip() for value in (catalog, database)):
        raise AssertionError("Catalog identity must contain nonempty catalog and database names.")
    if expected_database is not None and database != expected_database:
        raise AssertionError(
            f"Expected database {expected_database!r}, but currentDatabase is {database!r}.",
        )
    for name, expected in ((existing, True), (missing, False)):
        if name is not None and spark.catalog.tableExists(name) is not expected:
            raise AssertionError(f"tableExists({name!r}) did not match expected {expected}.")
    print(f"PASS catalog identity: catalog={catalog!r}, database={database!r}.")


def run_readers(spark: Any, root: str) -> None:
    expected = Answer(
        (("id", "bigint"), ("label", "string")), ((1, "alpha"), (2, "beta")),
        False, Decimal(0), Decimal(0),
    )
    for format_name, filename in READER_FIXTURES:
        path = f"{root}/{filename}"
        reader = spark.read
        if format_name == "csv":
            frame = reader.schema("id BIGINT, label STRING").csv(
                path, header=True, enforceSchema=False, mode="FAILFAST",
            )
        elif format_name == "json":
            frame = reader.schema("id BIGINT, label STRING").json(path, mode="FAILFAST")
        else:
            frame = getattr(reader, format_name)(path)
        reference = expected if format_name != "text" else Answer(
            (("value", "string"),), (("alpha",), ("beta",)), False, Decimal(0), Decimal(0),
        )
        validate_frame(format_name, frame, reference)
        print(f"PASS reader {format_name}: fixed fixture schema and typed rows match.")


def run_generated(spark: Any) -> None:
    frame = spark.range(1, 11).groupBy().agg(
        F.count("*").alias("n"), F.sum("id").alias("total"),
        F.sum(F.col("id") * F.col("id")).alias("squares"),
    )
    answer = Answer(
        (("n", "bigint"), ("total", "bigint"), ("squares", "bigint")),
        ((10, 55, 385),), True, Decimal(0), Decimal(0),
    )
    validate_frame("generated", frame, answer)
    print("PASS generated: typed count, sum, and sum-of-squares match.")


def run_benchmark(spark: Any, queries: Sequence[Query], answers: Mapping[str, Answer]) -> None:
    if set(answers) != {query.identifier for query in queries}:
        raise ValueError("All query answers are required before execution.")
    for query in queries:
        if query.output_table and spark.catalog.tableExists(query.output_table):
            raise ValueError(f"Output already exists; refusing to modify: {query.output_table}")
    inputs = dict.fromkeys(table for query in queries for table in query.input_tables)
    for table in inputs:
        if not spark.catalog.tableExists(table):
            raise ValueError(f"Required input table does not exist: {table}")
    for query in queries:
        frame = spark.sql(query.sql)
        if query.output_table:
            frame.collect()
            frame = spark.table(query.output_table)
        validate_frame(query.identifier, frame, answers[query.identifier])
        print(f"PASS {query.identifier}: trusted answer matched.")


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--suite", choices=("generated", "readers", "tpch", "coffee"), default="generated",
    )
    parser.add_argument(
        "--fixture-root", help="Existing remote root with the four documented fixtures.",
    )
    parser.add_argument(
        "--namespace", help="Existing schema to select via native catalog.",
    )
    parser.add_argument("--expect-database", help="Exact expected native currentDatabase value.")
    parser.add_argument("--expect-table", help="Assert this remote table exists; never create it.")
    parser.add_argument(
        "--expect-missing-table", help="Assert this remote table does not exist; never drop it.",
    )
    parser.add_argument("--sql-file", type=Path, help="LOCAL SQL file; never spark.read.text.")
    parser.add_argument("--expected", type=Path, help="LOCAL independently trusted JSON answers.")
    parser.add_argument(
        "--input-schema", help="Existing dataset namespace; safe schema substitution only.",
    )
    parser.add_argument("--scale-factor", type=int, help="Positive TPC-H {SF} value; no default.")
    parser.add_argument("--allow-writes", action="store_true")
    parser.add_argument(
        "--output-schema", help="Existing dedicated output namespace for coffee CTAS.",
    )
    parser.add_argument("--debugger-safe", action="store_true", default=None)
    parser.add_argument("--high-concurrency", action="store_true")
    parser.add_argument(
        "--preflight-only", action="store_true",
        help="Validate local inputs only; do not load .env or open a Fabric session.",
    )
    parser.add_argument("--max-result-rows", type=int, default=10_000)
    parser.add_argument("--max-result-bytes", type=int, default=1_000_000)
    args = parser.parse_args(argv)
    if args.max_result_rows < 2 or args.max_result_bytes < 1:
        parser.error("Result limits must allow at least two rows and one byte.")
    if args.namespace is not None:
        namespace(args.namespace)
    for value in (args.expect_table, args.expect_missing_table):
        if value is not None:
            prefix, separator, leaf = value.rpartition(".")
            namespace(leaf)
            if separator:
                namespace(prefix)
    if args.fixture_root is not None:
        args.fixture_root = fixture_root(args.fixture_root)
    if (args.suite == "readers") != bool(args.fixture_root):
        parser.error("--suite readers requires --fixture-root; other suites do not accept it.")
    if args.suite == "readers" and args.max_result_rows < 3:
        parser.error("Reader smoke checks need at least three result rows to detect extras.")
    queries: tuple[Query, ...] = ()
    answers: dict[str, Answer] = {}
    if args.suite in {"generated", "readers"}:
        if (args.sql_file or args.expected or args.allow_writes or args.output_schema
                or args.input_schema is not None or args.scale_factor is not None):
            parser.error("Smoke modes do not accept benchmark files or write options.")
    else:
        if not args.sql_file or not args.expected:
            parser.error("Benchmark mode requires --sql-file and --expected.")
        queries = prepare_queries(
            args.sql_file.read_text(encoding="utf-8-sig"), args.suite,
            allow_writes=args.allow_writes, output_schema=args.output_schema,
            input_schema=args.input_schema, scale_factor=args.scale_factor,
        )
        answers = load_answers(
            args.expected, args.suite, queries, max_rows=args.max_result_rows - 1,
        )
    if args.preflight_only:
        print(f"OFFLINE preflight passed for {args.suite} (local validation only).")
        if args.suite == "readers":
            for _, filename in READER_FIXTURES:
                print(f"Required remote fixture: {args.fixture_root}/{filename}")
        elif queries:
            print(f"{len(queries)} queries with supplied trusted answers validated locally.")
            for query in queries:
                action = (
                    f"CREATE Delta output {query.output_table}" if query.output_table else "READ"
                )
                print(f"  {query.identifier}: {action}; {len(answers[query.identifier].rows)} rows")
            for table in dict.fromkeys(t for query in queries for t in query.input_tables):
                print(f"Required input table: {table}")
            print(f"{sum(q.output_table is not None for q in queries)} persistent output table(s).")
        else:
            print("Generated-data count/sum/sum-of-squares check; no persistent writes.")
        if args.namespace:
            print(f"Existing namespace to select during live execution: {args.namespace}")
        print(
            "Fabric target, permissions, remote data, output availability, answer provenance "
            "and runtime compatibility are not verified. No Fabric session was opened."
        )
        return
    load_dotenv(ROOT / ".env", override=False)
    with FabricSparkSession(
        workspace_id=os.environ["FABRIC_WORKSPACE_ID"],
        lakehouse_id=os.environ["FABRIC_LAKEHOUSE_ID"],
        environment_id=os.getenv("FABRIC_ENVIRONMENT_ID") or None,
        authentication="azure-cli",
        debugger_safe=args.debugger_safe,
        high_concurrency=args.high_concurrency,
        livy_session_reuse=False,
        max_result_rows=args.max_result_rows,
        max_result_bytes=args.max_result_bytes,
    ) as spark:
        check_catalog(
            spark, args.namespace, args.expect_table, args.expect_missing_table,
            args.expect_database,
        )
        if args.suite == "generated":
            run_generated(spark)
        elif args.suite == "readers":
            assert isinstance(args.fixture_root, str)
            run_readers(spark, args.fixture_root)
        else:
            run_benchmark(spark, queries, answers)
            print(f"PASS {args.suite}: all {len(queries)} trusted query answers matched.")


if __name__ == "__main__":
    main()
