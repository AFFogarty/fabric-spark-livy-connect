"""Offline parser, trusted-answer, and lifecycle coverage; never contacts Fabric."""

import json
import runpy
import shutil
from datetime import UTC, date, datetime
from decimal import Decimal, localcontext
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock
from uuid import uuid4

import pyarrow as pa
import pytest
from pyspark.sql.connect.session import SparkSession
from pyspark.sql.types import LongType, StringType, StructField, StructType
from sqlglot.errors import ParseError
from test_bridge import LAKEHOUSE, WORKSPACE
from test_bridge_analytics import AnalyticsBackend

from fabric.spark.livy.connect.bridge import LocalBridge
from fabric.spark.livy.connect.config import FabricConfig

SOURCE = Path(__file__).resolve().parents[1] / "examples" / "milestone1_analytics.py"


@pytest.fixture
def module():
    return SimpleNamespace(**runpy.run_path(str(SOURCE)))


@pytest.fixture
def local_files():
    # Keep test artifacts inside the project, including on hosts forbidding temp directories.
    folder = SOURCE.parents[1] / f".milestone1-test-{uuid4().hex}"
    folder.mkdir()
    try:
        yield folder
    finally:
        shutil.rmtree(folder)


def tpch(query="SELECT 1 AS n"):
    return ";\n".join([query] * 22) + ";"


def coffee(*, warmup=True, overrides=None):
    overrides = overrides or {}
    sections = ["SELECT 1 AS ready;"] if warmup else []
    for number in range(1, 18):
        query = f"SELECT {number} AS n"
        if number in {6, 10, 15}:
            query = f"CREATE TABLE result_{number} USING PARQUET AS {query}"
        sections.append(f"--Query {number:02d}\n{overrides.get(number, query)};")
    return "\n".join(sections)


def manifest(queries, suite="tpch"):
    return {
        "suite": suite,
        "queries": [
            {
                "id": query.identifier, "columns": [{"name": "n", "type": "bigint"}],
                "rows": [[1]], "ordered": False,
                "tolerance": {"absolute": 0, "relative": 0},
            }
            for query in queries
        ],
    }


def save_manifest(local_files, document):
    path = local_files / "answers.json"
    path.write_text(json.dumps(document), encoding="utf-8")
    return path


def answer(module, rows, *, ordered=False, absolute="0", relative="0", dtype="bigint"):
    return module.Answer(
        (("n", dtype),), tuple(tuple(row) for row in rows), ordered,
        Decimal(absolute), Decimal(relative),
    )


def fake_frame(rows=((1,),), columns=(("n", "bigint"),)):
    frame = MagicMock()
    frame.schema.fields = [
        SimpleNamespace(name=name, dataType=SimpleNamespace(simpleString=lambda t=typ: t))
        for name, typ in columns
    ]
    frame.limit.return_value = frame
    frame.collect.return_value = rows
    return frame


def test_import_is_inert(monkeypatch):
    constructor, dotenv = Mock(), Mock()
    monkeypatch.setattr("fabric.spark.livy.connect.FabricSparkSession", constructor)
    monkeypatch.setattr("dotenv.load_dotenv", dotenv)
    runpy.run_path(str(SOURCE))
    constructor.assert_not_called()
    dotenv.assert_not_called()


def test_tpch_uses_real_parser_not_semicolon_split(module):
    sql = tpch("SELECT '; --Query 99' AS n /* ; */")
    queries = module.prepare_queries(sql + " -- trailing comment", "tpch")
    assert len(queries) == 22
    assert [q.identifier for q in queries] == [f"q{i:02d}" for i in range(1, 23)]
    assert all("'; --Query 99'" in q.sql and q.output_table is None for q in queries)


@pytest.mark.parametrize("count", [0, 1, 21, 23])
def test_tpch_rejects_wrong_count(module, count):
    with pytest.raises(ValueError, match="22"):
        module.prepare_queries(";".join(["SELECT 1"] * count), "tpch")


def test_invalid_syntax_raises_before_execution(module):
    with pytest.raises(ParseError):
        module.prepare_queries(tpch("SELECT * FROM ("), "tpch")


def test_tpch_substitutes_verified_identifier_and_numeric_tokens_only(module):
    source = tpch(
        "SELECT a.n / {SF}, '{schema}.literal {SF}' AS label FROM `{schema}.items` a"
    )
    queries = module.prepare_queries(
        source, "tpch", input_schema="lake.benchmark", scale_factor=100,
    )
    for query in queries:
        assert "lake.benchmark.items AS a" in query.sql
        assert "`lake.benchmark.items`" not in query.sql
        assert "/ 100" in query.sql
        assert "'{schema}.literal {SF}'" in query.sql


@pytest.mark.parametrize("kwargs", [
    {}, {"input_schema": "safe"}, {"scale_factor": 1},
    {"input_schema": "safe; DROP TABLE important", "scale_factor": 1},
    {"input_schema": "safe", "scale_factor": 0},
    {"input_schema": "safe", "scale_factor": -1},
    {"input_schema": "safe", "scale_factor": True},
    {"input_schema": "safe", "scale_factor": "1;DROP TABLE x"},
])
def test_tpch_substitutions_fail_closed(module, kwargs):
    with pytest.raises(ValueError):
        module.prepare_queries(tpch("SELECT n/{SF} FROM `{schema}.items`"), "tpch", **kwargs)


def test_unknown_templates_are_rejected(module):
    for query in ("SELECT {OTHER}", "SELECT * FROM `{unknown}.items`"):
        with pytest.raises(ValueError, match="Unknown"):
            module.prepare_queries(tpch(query), "tpch", input_schema="safe", scale_factor=1)


@pytest.mark.parametrize("sql", [
    "DROP TABLE x", "INSERT INTO x SELECT 1", "SELECT 1 INTO x",
    "CREATE TABLE x AS SELECT 1", "USE schema1", "DELETE FROM x",
])
def test_tpch_disallows_writes_and_commands(module, sql):
    with pytest.raises(ValueError):
        module.prepare_queries(tpch(sql), "tpch")


@pytest.mark.parametrize("warmup", [False, True])
def test_coffee_numbered_sections_warmup_and_delta_rewrite(module, warmup):
    queries = module.prepare_queries(
        coffee(warmup=warmup), "coffee", allow_writes=True, output_schema="lake.output",
    )
    assert len(queries) == 17 + warmup
    assert (queries[0].identifier == "warmup") == warmup
    writes = [query for query in queries if query.output_table]
    assert [query.identifier for query in writes] == ["q06", "q10", "q15"]
    for query in writes:
        assert "USING DELTA AS SELECT" in query.sql
        assert query.output_table.startswith("lake.output.result_")
        assert "PARQUET" not in query.sql
        assert "REPLACE" not in query.sql


def test_coffee_preserves_quoted_markers_semicolons_and_aliases(module):
    source = coffee(overrides={
        2: "SELECT 'line1\n--Query 99\n;line3' AS n",
        7: "SELECT r.n FROM result_6 r",
    })
    queries = module.prepare_queries(
        source, "coffee", allow_writes=True, output_schema="out",
    )
    assert "--Query 99" in queries[2].sql
    assert "out.result_6 AS r" in queries[7].sql


def test_published_coffee_warmup_and_nonreplacing_namespace_conversion(module):
    original = module.COFFEE_NAMESPACE
    source = coffee(warmup=False, overrides={
        1: f"SELECT f.n, '{original}.literal' AS label FROM {original}.facts f",
        6: f"CREATE OR REPLACE TABLE {original}.result_6 AS SELECT 6 AS n",
        7: f"SELECT r.n FROM {original}.result_6 r",
    })
    queries = module.prepare_queries(
        "--Query 00\nSELECT 'ready'\n" + source, "coffee",
        input_schema="data.input", allow_writes=True, output_schema="data.validation",
    )
    assert len(queries) == 18 and queries[0].identifier == "warmup"
    assert "FROM data.input.facts AS f" in queries[1].sql
    assert f"'{original}.literal'" in queries[1].sql
    assert "CREATE TABLE data.validation.result_6 USING DELTA" in queries[6].sql
    assert "REPLACE" not in queries[6].sql
    assert "FROM data.validation.result_6 AS r" in queries[7].sql


@pytest.mark.parametrize("change", [
    lambda text: text.replace("--Query 02", "--Query 01"),
    lambda text: text.replace("--Query 02", "--Query 19"),
    lambda text: text.replace("--Query 02", "--Missing 02"),
    lambda text: text.replace("SELECT 2 AS n;", "SELECT 2 AS n; SELECT 99;"),
    lambda text: "SELECT 1; " + text,
    lambda text: text + "\n--Query 18\nSELECT 18",
    lambda text: "/*\n--Query 09\n*/\n" + text,
])
def test_coffee_rejects_bad_headers_counts_and_hidden_extra_statements(module, change):
    with pytest.raises(ValueError):
        module.prepare_queries(
            change(coffee()), "coffee", allow_writes=True, output_schema="out",
        )


@pytest.mark.parametrize("kwargs", [
    {}, {"allow_writes": True}, {"output_schema": "out"},
    {"allow_writes": True, "output_schema": "out; DROP TABLE x"},
    {"allow_writes": True, "output_schema": "out.`trick`"},
    {"allow_writes": True, "output_schema": "out..bad"},
])
def test_coffee_requires_explicit_safe_write_namespace(module, kwargs):
    with pytest.raises(ValueError):
        module.prepare_queries(coffee(), "coffee", **kwargs)


@pytest.mark.parametrize("ctas", [
    "CREATE TABLE IF NOT EXISTS result_6 AS SELECT 6",
    "CREATE TABLE result_6 LOCATION '/external' AS SELECT 6",
    "CREATE TEMPORARY TABLE result_6 AS SELECT 6",
    "CREATE TABLE result_6 (n INT)",
    "SELECT 6",
    "CREATE TABLE result_10 AS SELECT 6",
])
def test_coffee_rejects_nonplain_ctas_and_collisions(module, ctas):
    with pytest.raises(ValueError):
        module.prepare_queries(
            coffee(overrides={6: ctas}), "coffee", allow_writes=True, output_schema="out",
        )


def test_coffee_cannot_read_future_output(module):
    with pytest.raises(ValueError, match="before"):
        module.prepare_queries(
            coffee(overrides={2: "SELECT * FROM result_6"}), "coffee",
            allow_writes=True, output_schema="out",
        )


def test_cte_names_are_not_mistaken_for_physical_ctas_outputs(module):
    queries = module.prepare_queries(
        coffee(overrides={2: "WITH result_6 AS (SELECT 1 n) SELECT * FROM result_6"}),
        "coffee", allow_writes=True, output_schema="out",
    )
    assert "FROM result_6" in queries[2].sql
    assert queries[2].input_tables == ()


def test_manifest_exact_query_set_and_typed_cells(module, local_files):
    queries = module.prepare_queries(tpch(), "tpch")
    document = manifest(queries)
    cells = [
        ("decimal(5,2)", {"decimal": "12.50"}, Decimal("12.50")),
        ("date", {"date": "2026-09-24"}, date(2026, 9, 24)),
        ("timestamp", {"timestamp": "2026-09-24T12:30:00"}, datetime(2026, 9, 24, 12, 30)),
        ("binary", {"binary": "ff00"}, b"\xff\x00"),
        ("boolean", True, True), ("double", 1.5, 1.5), ("string", "text", "text"),
        ("bigint", None, None),
    ]
    entry = document["queries"][0]
    entry["columns"] = [{"name": str(i), "type": dtype} for i, (dtype, _, _) in enumerate(cells)]
    entry["rows"] = [[encoded for _, encoded, _ in cells]]
    answers = module.load_answers(save_manifest(local_files, document), "tpch", queries)
    assert answers["q01"].rows == (tuple(decoded for _, _, decoded in cells),)
    assert len(answers) == 22


@pytest.mark.parametrize("mutation", [
    lambda d: d["queries"].pop(),
    lambda d: d["queries"].append(d["queries"][0]),
    lambda d: d["queries"][0].update(id="other"),
    lambda d: d.update(suite="coffee"),
    lambda d: d["queries"][0].pop("ordered"),
    lambda d: d["queries"][0].update(ordered="false"),
    lambda d: d["queries"][0].update(rows=[[1, 2]]),
    lambda d: d["queries"][0].update(rows=[["not-an-int"]]),
    lambda d: d["queries"][0].update(rows=[[True]]),
    lambda d: d["queries"][0].update(rows=[[{"decimal": "NaN"}]]),
    lambda d: d["queries"][0].update(rows=[[{"timestamp": "invalid"}]]),
    lambda d: d["queries"][0].update(rows=[[float("inf")]]),
    lambda d: d["queries"][0].update(tolerance={"absolute": -1, "relative": 0}),
    lambda d: d["queries"][0].update(tolerance={"absolute": True, "relative": 0}),
    lambda d: d["queries"][0].update(tolerance={"absolute": float("nan"), "relative": 0}),
    lambda d: d["queries"][0].update(columns=[{"name": "n", "type": "decimal(2,4)"}]),
])
def test_manifest_rejects_incomplete_or_untyped_reference(module, local_files, mutation):
    queries = module.prepare_queries(tpch(), "tpch")
    document = manifest(queries)
    mutation(document)
    with pytest.raises(ValueError):
        module.load_answers(save_manifest(local_files, document), "tpch", queries)


def test_duplicate_json_keys_rejected(module, local_files):
    path = local_files / "answers.json"
    path.write_text('{"suite":"tpch","suite":"coffee","queries":[]}', encoding="utf-8")
    with pytest.raises(ValueError, match="Duplicate JSON key"):
        module.load_answers(path, "tpch", ())


@pytest.mark.parametrize("value", ["0.000", "0.01", "0.9900"])
def test_decimal_manifest_values_normalize_insignificant_zeroes(module, value):
    module.check_cell_type(Decimal(value), "decimal(2,2)")


@pytest.mark.parametrize("value", ["1.00", "0.001"])
def test_decimal_manifest_values_must_fit_declared_precision_and_scale(module, value):
    with pytest.raises(ValueError):
        module.check_cell_type(Decimal(value), "decimal(2,2)")


def test_reference_row_limit_is_explicit_and_never_truncates(module, local_files):
    queries = module.prepare_queries(tpch(), "tpch")
    document = manifest(queries)
    document["queries"][0]["rows"] = [[1], [2]]
    path = save_manifest(local_files, document)
    with pytest.raises(ValueError, match="at most 1 rows"):
        module.load_answers(path, "tpch", queries, max_rows=1)
    assert len(module.load_answers(path, "tpch", queries, max_rows=2)["q01"].rows) == 2


def test_warmup_also_needs_reference(module, local_files):
    queries = module.prepare_queries(
        coffee(), "coffee", allow_writes=True, output_schema="out",
    )
    document = manifest(queries[1:], "coffee")
    with pytest.raises(ValueError, match="including warmup"):
        module.load_answers(save_manifest(local_files, document), "coffee", queries)


def test_ctas_reference_cannot_promise_physical_table_order(module, local_files):
    queries = module.prepare_queries(
        coffee(), "coffee", allow_writes=True, output_schema="out",
    )
    document = manifest(queries, "coffee")
    next(q for q in document["queries"] if q["id"] == "q06")["ordered"] = True
    with pytest.raises(ValueError, match="no guaranteed row order"):
        module.load_answers(save_manifest(local_files, document), "coffee", queries)


def test_exact_multiset_preserves_duplicates_and_nulls(module):
    reference = answer(module, [[None], [1], [1], [2]])
    module.assert_answer("q", reference.columns, [[2], [1], [None], [1]], reference)
    with pytest.raises(AssertionError, match="typed answers"):
        module.assert_answer("q", reference.columns, [[2], [1], [None], [2]], reference)
    with pytest.raises(AssertionError, match="row count"):
        module.assert_answer("q", reference.columns, [[None], [1], [2]], reference)


def test_exact_ordering_schema_and_cell_type_are_required(module):
    reference = answer(module, [[1], [2]], ordered=True)
    for rows in ([[2], [1]], [[True], [2]], [[1.0], [2]]):
        with pytest.raises(AssertionError):
            module.assert_answer("q", reference.columns, rows, reference)
    with pytest.raises(AssertionError, match="column names/types"):
        module.assert_answer("q", [("wrong", "bigint")], [[1], [2]], reference)
    with pytest.raises(AssertionError, match="column names/types"):
        module.assert_answer("q", [("n", "double")], [[1], [2]], reference)


@pytest.mark.parametrize("numeric", [float, Decimal])
def test_explicit_numeric_tolerance_and_non_greedy_multiset(module, numeric):
    reference = answer(
        module, [[numeric("1.0")], [numeric("1.2")]], absolute="0.15", dtype="double",
    )
    # 1.1 can match either reference, but 0.9 can only match 1.0.
    module.assert_answer("q", reference.columns, [[numeric("1.1")], [numeric("0.9")]], reference)
    with pytest.raises(AssertionError):
        module.assert_answer(
            "q", reference.columns, [[numeric("1.1")], [numeric("0.8")]], reference,
        )
    relative = answer(module, [[numeric("100")]], relative="0.01", dtype="double")
    module.assert_answer("q", relative.columns, [[numeric("101")]], relative)
    with pytest.raises(AssertionError):
        module.assert_answer("q", relative.columns, [[numeric("101.01")]], relative)


def test_numeric_tolerance_never_changes_integer_or_null_semantics(module):
    reference = answer(module, [[1]], absolute="100")
    with pytest.raises(AssertionError):
        module.assert_answer("q", reference.columns, [[2]], reference)
    with pytest.raises(AssertionError):
        module.assert_answer("q", reference.columns, [[None]], reference)


def test_decimal_comparison_is_independent_of_process_decimal_context(module):
    reference = answer(module, [[Decimal("123.456")]], ordered=True, dtype="decimal(6,3)")
    with localcontext() as context:
        context.prec = 2
        module.assert_answer("q", reference.columns, [[Decimal("123.456")]], reference)
        with pytest.raises(AssertionError):
            module.assert_answer("q", reference.columns, [[Decimal("123.457")]], reference)


def test_timestamp_awareness_and_nonfinite_values_are_not_silently_equal(module):
    naive = datetime(2026, 1, 1)
    reference = answer(module, [[naive]], dtype="timestamp")
    with pytest.raises(AssertionError):
        module.assert_answer(
            "q", reference.columns, [[naive.replace(tzinfo=UTC)]], reference,
        )
    for invalid in (float("nan"), float("inf"), Decimal("NaN"), {"n": 1}):
        with pytest.raises(ValueError):
            module.assert_answer("q", reference.columns, [[invalid]], reference)


def test_collection_limit_detects_extra_rows(module):
    frame = fake_frame(((1,), (2,)))
    reference = answer(module, [[1]])
    with pytest.raises(AssertionError, match="row count"):
        module.validate_frame("q", frame, reference)
    frame.limit.assert_called_once_with(2)


def test_generated_validation_is_read_only_and_checks_known_answer(module, monkeypatch):
    functions = SimpleNamespace(count=MagicMock(), sum=MagicMock(), col=MagicMock())
    monkeypatch.setitem(module.run_generated.__globals__, "F", functions)
    spark = MagicMock()
    frame = fake_frame(
        ((10, 55, 385),), (("n", "bigint"), ("total", "bigint"), ("squares", "bigint")),
    )
    spark.range.return_value.groupBy.return_value.agg.return_value = frame
    module.run_generated(spark)
    spark.range.assert_called_once_with(1, 11)
    spark.sql.assert_not_called()
    spark.table.assert_not_called()
    frame.collect.return_value = ((10, 55, 384),)
    with pytest.raises(AssertionError):
        module.run_generated(spark)


def test_generated_plan_uses_supported_typed_adapter_collection(module):
    backend = AnalyticsBackend(
        table=pa.table({"n": [10], "total": [55], "squares": [385]}),
        schema=StructType([
            StructField(name, LongType()) for name in ("n", "total", "squares")
        ]),
    )
    bridge = LocalBridge(backend, FabricConfig(WORKSPACE, LAKEHOUSE))
    spark = SparkSession(bridge.connection)
    try:
        module.run_generated(spark)
        assert len(backend.plans) == 1
        plan = "\n".join(backend.plans[0].statements)
        assert "spark.range(1, 11, 1)" in plan
        assert ".groupBy().agg(" in plan
        assert ".limit(2)" in plan
        assert backend.calls == []
    finally:
        spark.stop()
        bridge.close()
    assert backend.closed


@pytest.mark.parametrize("root", [
    "Files/milestone1", "Files/milestone1/",
    "abfss://workspace@onelake.dfs.fabric.microsoft.com/lake.Lakehouse/Files/milestone1",
])
def test_reader_root_is_explicit_remote_path(module, root):
    assert module.fixture_root(root) == root.rstrip("/")


@pytest.mark.parametrize("root", [
    "", "numbers", r"D:\local", "file:///local", "https://example/fixtures",
    "Files/../other", "Files/a?token=secret", "abfss://container", "Files/a\x00",
])
def test_reader_root_rejects_local_ambiguous_or_unsafe_paths(module, root):
    with pytest.raises(ValueError, match="explicit remote"):
        module.fixture_root(root)


def test_readers_use_fixed_typed_answers_without_writes(module):
    spark = MagicMock()
    reader = spark.read
    reader.schema.return_value = reader
    rows = ((2, "beta"), (1, "alpha"))
    columns = (("id", "bigint"), ("label", "string"))
    for name in ("csv", "json", "parquet"):
        getattr(reader, name).return_value = fake_frame(rows, columns)
    reader.text.return_value = fake_frame((("beta",), ("alpha",)), (("value", "string"),))
    module.run_readers(spark, "Files/fixtures")
    reader.csv.assert_called_once_with(
        "Files/fixtures/numbers.csv", header=True, enforceSchema=False, mode="FAILFAST",
    )
    reader.json.assert_called_once_with("Files/fixtures/numbers.json", mode="FAILFAST")
    reader.parquet.assert_called_once_with("Files/fixtures/numbers.parquet")
    reader.text.assert_called_once_with("Files/fixtures/lines.txt")
    assert reader.schema.call_count == 2
    spark.sql.assert_not_called()
    spark.createDataFrame.assert_not_called()


def test_reader_failure_stops_without_retry_or_opening_later_sources(module):
    spark = MagicMock()
    spark.read.schema.return_value = spark.read
    spark.read.csv.return_value = fake_frame(
        ((1, "wrong"),), (("id", "bigint"), ("label", "string")),
    )
    with pytest.raises(AssertionError):
        module.run_readers(spark, "Files/fixtures")
    spark.read.csv.assert_called_once()
    spark.read.json.assert_not_called()
    spark.read.parquet.assert_not_called()
    spark.read.text.assert_not_called()


def test_all_reader_plans_compile_and_collect_through_adapter(module):
    class ReaderBackend(AnalyticsBackend):
        def result_for(self, plan):
            if "format('text')" in "\n".join(plan.statements):
                self.table = pa.table({"value": ["alpha", "beta"]})
                self.schema = StructType([StructField("value", StringType())])
            else:
                self.table = pa.table({"id": [1, 2], "label": ["alpha", "beta"]})
                self.schema = StructType([
                    StructField("id", LongType()), StructField("label", StringType()),
                ])

        def analyze_dataframe(self, plan, kind, mode="simple", *, level=None):
            self.result_for(plan)
            return super().analyze_dataframe(plan, kind, mode, level=level)

        def collect_dataframe(self, plan):
            self.result_for(plan)
            return super().collect_dataframe(plan)

    backend = ReaderBackend()
    bridge = LocalBridge(backend, FabricConfig(WORKSPACE, LAKEHOUSE))
    spark = SparkSession(bridge.connection)
    try:
        module.run_readers(spark, "Files/fixtures")
        assert len(backend.plans) == 4
        for plan, name in zip(backend.plans, ("csv", "json", "parquet", "text"), strict=True):
            assert f".format('{name}')" in "\n".join(plan.statements)
            assert plan.statements[-1].endswith(".limit(3)")
        assert backend.calls == []
    finally:
        spark.stop()
        bridge.close()
    assert backend.closed


def test_catalog_checks_native_selection_and_explicit_existence_expectations(module):
    spark = MagicMock()
    spark.catalog.currentCatalog.return_value = "spark_catalog"
    spark.catalog.currentDatabase.return_value = "lake.smoke"
    spark.catalog.tableExists.side_effect = [True, False]
    module.check_catalog(spark, "lake.smoke", "present", "absent", "lake.smoke")
    spark.catalog.setCurrentDatabase.assert_called_once_with("lake.smoke")
    assert [call.args[0] for call in spark.catalog.tableExists.call_args_list] == [
        "present", "absent",
    ]
    spark.sql.assert_not_called()


@pytest.mark.parametrize("catalog,database,expected_database", [
    ("", "dbo", None), ("spark_catalog", "", None),
    ("spark_catalog", "wrong", "requested"), (None, "dbo", None),
])
def test_catalog_rejects_invalid_or_unexpected_identity(
    module, catalog, database, expected_database,
):
    spark = MagicMock()
    spark.catalog.currentCatalog.return_value = catalog
    spark.catalog.currentDatabase.return_value = database
    with pytest.raises(AssertionError):
        module.check_catalog(spark, expected_database=expected_database)


def test_catalog_does_not_guess_selected_multipart_return_shape(module):
    spark = MagicMock()
    spark.catalog.currentCatalog.return_value = "spark_catalog"
    spark.catalog.currentDatabase.return_value = "smoke"
    module.check_catalog(spark, selected="lake.smoke", expected_database="smoke")
    spark.catalog.setCurrentDatabase.assert_called_once_with("lake.smoke")


def test_catalog_rejects_mismatched_existence_expectation(module):
    spark = MagicMock()
    spark.catalog.currentCatalog.return_value = "spark_catalog"
    spark.catalog.currentDatabase.return_value = "dbo"
    spark.catalog.tableExists.return_value = False
    with pytest.raises(AssertionError, match="tableExists"):
        module.check_catalog(spark, existing="missing")


def test_ctas_preflight_checks_every_output_before_queries(module):
    queries = module.prepare_queries(
        coffee(), "coffee", allow_writes=True, output_schema="out",
    )
    spark = MagicMock()
    spark.catalog.tableExists.side_effect = [False, True]
    answers = {q.identifier: answer(module, [[1]]) for q in queries}
    with pytest.raises(ValueError, match="already exists"):
        module.run_benchmark(spark, queries, answers)
    spark.sql.assert_not_called()
    assert spark.catalog.tableExists.call_count == 2


def test_all_input_table_existence_is_checked_before_any_query(module):
    queries = module.prepare_queries(
        coffee(overrides={17: "WITH source AS (SELECT * FROM missing) SELECT * FROM source"}),
        "coffee", allow_writes=True, output_schema="out",
    )
    spark = MagicMock()
    spark.catalog.tableExists.return_value = False
    answers = {q.identifier: answer(module, [[1]]) for q in queries}
    with pytest.raises(ValueError, match="Required input table"):
        module.run_benchmark(spark, queries, answers)
    spark.sql.assert_not_called()
    assert spark.catalog.tableExists.call_count == 4
    spark.catalog.tableExists.assert_called_with("missing")


def test_ctas_completion_is_not_validation_without_readback(module):
    queries = (module.Query("q06", "CREATE TABLE out.r USING DELTA AS SELECT 1", "out.r"),)
    spark = MagicMock()
    spark.catalog.tableExists.return_value = False
    spark.table.return_value = fake_frame(((99,),))
    with pytest.raises(AssertionError, match="typed answers"):
        module.run_benchmark(spark, queries, {"q06": answer(module, [[1]])})
    spark.sql.assert_called_once_with(queries[0].sql)
    spark.sql.return_value.collect.assert_called_once_with()
    spark.table.assert_called_once_with("out.r")


def test_execution_stops_after_first_mismatch_or_error_without_retry(module):
    queries = (module.Query("q01", "SELECT 1"), module.Query("q02", "SELECT 2"))
    answers = {q.identifier: answer(module, [[1]]) for q in queries}
    spark = MagicMock()
    spark.sql.return_value = fake_frame(((2,),))
    with pytest.raises(AssertionError):
        module.run_benchmark(spark, queries, answers)
    spark.sql.assert_called_once_with("SELECT 1")
    spark.reset_mock()
    failure = TimeoutError("uncertain")
    spark.sql.side_effect = failure
    with pytest.raises(TimeoutError) as caught:
        module.run_benchmark(spark, queries, answers)
    assert caught.value is failure
    spark.sql.assert_called_once_with("SELECT 1")


@pytest.fixture
def entry(module, monkeypatch):
    constructor, load = MagicMock(), Mock()
    globals_ = module.main.__globals__
    monkeypatch.setitem(globals_, "FabricSparkSession", constructor)
    monkeypatch.setitem(globals_, "load_dotenv", load)
    for name in ("FABRIC_WORKSPACE_ID", "FABRIC_LAKEHOUSE_ID", "FABRIC_ENVIRONMENT_ID"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("FABRIC_WORKSPACE_ID", "workspace-from-process")
    monkeypatch.setenv("FABRIC_LAKEHOUSE_ID", "lakehouse-from-process")
    spark = constructor.return_value.__enter__.return_value
    spark.catalog.currentCatalog.return_value = "spark_catalog"
    spark.catalog.currentDatabase.return_value = "dbo"
    return module, constructor, load


def test_main_explicit_auth_root_dotenv_options_and_cleanup(entry, monkeypatch):
    module, constructor, load = entry
    generated = Mock()
    monkeypatch.setitem(module.main.__globals__, "run_generated", generated)
    module.main(["--debugger-safe", "--high-concurrency"])
    load.assert_called_once_with(SOURCE.parents[1] / ".env", override=False)
    constructor.assert_called_once_with(
        workspace_id="workspace-from-process", lakehouse_id="lakehouse-from-process",
        environment_id=None, authentication="azure-cli", debugger_safe=True,
        high_concurrency=True, livy_session_reuse=False,
        max_result_rows=10_000, max_result_bytes=1_000_000,
    )
    generated.assert_called_once_with(constructor.return_value.__enter__.return_value)
    constructor.return_value.__exit__.assert_called_once_with(None, None, None)


def test_main_local_failure_precedes_even_session_construction(entry, local_files):
    module, constructor, load = entry
    sql = local_files / "queries.sql"
    sql.write_text(tpch(), encoding="utf-8")
    path = save_manifest(local_files, {"suite": "tpch", "queries": []})
    with pytest.raises(ValueError):
        module.main(["--suite", "tpch", "--sql-file", str(sql), "--expected", str(path)])
    constructor.assert_not_called()
    load.assert_not_called()


@pytest.mark.parametrize("args", [
    ["--suite", "readers"],
    ["--fixture-root", "Files/fixtures"],
    ["--suite", "readers", "--fixture-root", "D:\\local"],
    ["--suite", "readers", "--fixture-root", "Files/fixtures", "--allow-writes"],
    ["--suite", "readers", "--fixture-root", "Files/fixtures", "--max-result-rows", "2"],
    ["--namespace", "dbo; DROP TABLE x"],
])
def test_reader_and_catalog_options_validate_before_remote_work(entry, args):
    module, constructor, _ = entry
    with pytest.raises((ValueError, SystemExit)):
        module.main(args)
    constructor.assert_not_called()


def test_main_reader_mode_closes_and_honors_catalog_setup(entry, monkeypatch):
    module, constructor, _ = entry
    readers = Mock()
    monkeypatch.setitem(module.main.__globals__, "run_readers", readers)
    spark = constructor.return_value.__enter__.return_value
    spark.catalog.currentDatabase.return_value = "smoke"
    spark.catalog.tableExists.return_value = True
    module.main([
        "--suite", "readers", "--fixture-root", "Files/fixtures",
        "--namespace", "smoke", "--expect-table", "facts",
    ])
    readers.assert_called_once_with(spark, "Files/fixtures")
    spark.catalog.setCurrentDatabase.assert_called_once_with("smoke")
    spark.catalog.tableExists.assert_called_once_with("facts")
    constructor.return_value.__exit__.assert_called_once_with(None, None, None)


def test_main_catalog_failure_closes_without_starting_analytics(entry, monkeypatch):
    module, constructor, _ = entry
    generated = Mock()
    monkeypatch.setitem(module.main.__globals__, "run_generated", generated)
    spark = constructor.return_value.__enter__.return_value
    spark.catalog.currentCatalog.side_effect = TimeoutError("catalog uncertain")
    with pytest.raises(TimeoutError):
        module.main([])
    generated.assert_not_called()
    constructor.return_value.__exit__.assert_called_once()
    constructor.assert_called_once()


def test_main_missing_target_never_opens_session(entry, monkeypatch):
    module, constructor, _ = entry
    monkeypatch.delenv("FABRIC_LAKEHOUSE_ID")
    with pytest.raises(KeyError):
        module.main([])
    constructor.assert_not_called()


@pytest.mark.parametrize("args", [
    [],
    ["--suite", "readers", "--fixture-root", "Files/fixtures"],
])
def test_offline_preflight_does_not_load_credentials_or_open_session(
    entry, monkeypatch, capsys, args,
):
    module, constructor, load = entry
    monkeypatch.delenv("FABRIC_WORKSPACE_ID")
    monkeypatch.delenv("FABRIC_LAKEHOUSE_ID")
    module.main([*args, "--preflight-only"])
    constructor.assert_not_called()
    load.assert_not_called()
    output = capsys.readouterr().out
    assert "OFFLINE preflight passed" in output
    assert "not verified" in output
    if args:
        for name in ("numbers.csv", "numbers.json", "numbers.parquet", "lines.txt"):
            assert f"Files/fixtures/{name}" in output


@pytest.mark.parametrize("suite", ["tpch", "coffee"])
def test_benchmark_preflight_lists_exact_queries_inputs_and_outputs(
    entry, local_files, capsys, suite,
):
    module, constructor, load = entry
    sql = local_files / "queries.sql"
    text = tpch("SELECT n FROM source.items") if suite == "tpch" else coffee()
    sql.write_text(text, encoding="utf-8")
    options = {} if suite == "tpch" else {"allow_writes": True, "output_schema": "validation"}
    queries = module.prepare_queries(text, suite, **options)
    path = save_manifest(local_files, manifest(queries, suite))
    args = [
        "--suite", suite, "--sql-file", str(sql), "--expected", str(path), "--preflight-only",
    ]
    if suite == "coffee":
        args += ["--allow-writes", "--output-schema", "validation"]
    module.main(args)
    constructor.assert_not_called()
    load.assert_not_called()
    output = capsys.readouterr().out
    assert f"{len(queries)} queries" in output
    assert "trusted answers" in output
    assert "not verified" in output
    for query in queries:
        assert query.identifier in output
        if query.output_table:
            assert query.output_table in output
    if suite == "tpch":
        assert "source.items" in output
    else:
        assert "3 persistent output" in output


def test_preflight_still_rejects_invalid_answers_before_session(entry, local_files):
    module, constructor, load = entry
    sql = local_files / "queries.sql"
    sql.write_text(tpch(), encoding="utf-8")
    path = save_manifest(local_files, {"suite": "tpch", "queries": []})
    with pytest.raises(ValueError):
        module.main([
            "--preflight-only", "--suite", "tpch",
            "--sql-file", str(sql), "--expected", str(path),
        ])
    constructor.assert_not_called()
    load.assert_not_called()


@pytest.mark.parametrize("failure_stage", ["sql", "collect", "mismatch"])
def test_main_closes_on_ambiguous_ctas_and_never_resubmits(entry, local_files, failure_stage):
    module, constructor, _ = entry
    source = local_files / "coffee.sql"
    source.write_text(coffee(warmup=False), encoding="utf-8")
    queries = module.prepare_queries(
        source.read_text(encoding="utf-8"), "coffee", allow_writes=True, output_schema="out",
    )
    path = save_manifest(local_files, manifest(queries, "coffee"))
    spark = constructor.return_value.__enter__.return_value
    spark.catalog.tableExists.return_value = False
    frames = [fake_frame() for _ in range(5)]
    if failure_stage == "sql":
        failure = TimeoutError("uncertain CTAS submit")
        spark.sql.side_effect = [*frames, failure]
    else:
        ctas = fake_frame()
        spark.sql.side_effect = [*frames, ctas]
        if failure_stage == "collect":
            failure = TimeoutError("uncertain CTAS completion")
            ctas.collect.side_effect = failure
        else:
            failure = AssertionError
            spark.table.return_value = fake_frame(((2,),))
    with pytest.raises(AssertionError if failure_stage == "mismatch" else TimeoutError):
        module.main([
            "--suite", "coffee", "--sql-file", str(source), "--expected", str(path),
            "--allow-writes", "--output-schema", "out",
        ])
    assert spark.sql.call_count == 6
    assert spark.sql.call_args.args[0].startswith("CREATE TABLE out.result_6 USING DELTA")
    constructor.assert_called_once()
    constructor.return_value.__exit__.assert_called_once()
    if failure_stage != "mismatch":
        assert constructor.return_value.__exit__.call_args.args[1] is failure
