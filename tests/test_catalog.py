"""Real Connect RPCs and generated PySpark against an offline Livy transport."""

import io
import re
import runpy
from contextlib import contextmanager, redirect_stdout
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pyarrow as pa
import pytest
import sqlglot
from pyspark.errors import PySparkException
from pyspark.sql.catalog import Database, Table
from pyspark.sql.connect.proto import catalog_pb2
from pyspark.sql.connect.proto.relations_pb2 import Relation
from pyspark.sql.connect.session import SparkSession
from sqlglot import exp
from sqlglot.tokens import TokenType
from test_livy import Response, ready
from test_livy import setup as setup
from test_livy_analytics import Frame, RuntimeConfig
from test_livy_hc import EXECUTION_PATH, HC_PATH
from test_livy_hc import hc as hc
from test_livy_hc import ready as hc_ready

from fabric.spark.livy.connect import FabricSparkSession, worker
from fabric.spark.livy.connect.bridge import LocalBridge
from fabric.spark.livy.connect.catalog import DATABASE_SCHEMA, TABLE_SCHEMA, compile_catalog
from fabric.spark.livy.connect.errors import UnsupportedOperationError
from fabric.spark.livy.connect.process_bridge import CredentialOptions

DATABASE = Database("lake.sales", "spark_catalog", "Sales", "abfss://example/Tables/sales")
TABLES = [
    Table("orders", "spark_catalog", ["lake", "sales"], None, "MANAGED", False),
    Table("external", "spark_catalog", ["lake", "sales"], "External", "EXTERNAL", False),
    Table("view", "spark_catalog", ["lake", "sales"], "View", "VIEW", False),
    Table("temporary", None, [], None, "TEMPORARY", True),
]


def identifier_parts(name: str) -> list[str]:
    return [part.name for part in sqlglot.parse_one(name, read="spark", into=exp.Table).parts]


def identifier_name(parts: list[str]) -> str:
    return ".".join(
        part if re.fullmatch(r"\w+", part) else "`" + part.replace("`", "``") + "`"
        for part in parts
    )


class MetadataFrame:
    def __init__(self, rows: list[tuple[Any, ...]]) -> None:
        self.rows = rows

    def limit(self, count: int) -> "MetadataFrame":
        return MetadataFrame(self.rows[:count])

    def collect(self) -> list[tuple[Any, ...]]:
        return self.rows


class RemoteSpark:
    def __init__(self, databases: list[Database], tables: list[Table]) -> None:
        self.databases = databases
        self.tables = tables
        self.calls: list[tuple[Any, ...]] = []
        self.frames: list[Frame] = []
        self.conf = RuntimeConfig()
        self.catalog = SimpleNamespace(
            listDatabases=self.list_databases, listTables=self.list_tables,
            getTable=self.get_table, currentDatabase=lambda: "default",
        )
        self._jsparkSession = SimpleNamespace(sessionState=lambda: SimpleNamespace(
            sqlParser=lambda: SimpleNamespace(parseMultipartIdentifier=self.parse_identifier),
        ))

    @staticmethod
    def parse_identifier(name: str) -> Any:
        parts = identifier_parts(name)
        return SimpleNamespace(size=lambda: len(parts), apply=lambda index: parts[index])

    def get_table(self, name: str) -> Table:
        parts = identifier_parts(name)
        matches = [table for table in self.tables if table.name == parts[-1]]
        if len(matches) > 1:
            matches = [table for table in matches if table.isTemporary == (len(parts) == 1)]
        assert len(matches) == 1
        return matches[0]

    def sql(self, query: str) -> Frame | MetadataFrame:
        # sqlglot treats SHOW's entire tail as one command string.
        token_text = "     " + query[5:] if query.startswith("SHOW ") else query
        tokens = sqlglot.Dialect.get_or_raise("spark").tokenize(token_text)
        like = next((index for index, token in enumerate(tokens)
                     if token.token_type == TokenType.LIKE), None)
        pattern = tokens[like + 1].text if like is not None else None
        if query.startswith("SHOW SCHEMAS"):
            return MetadataFrame([(item.name,) for item in self.catalog.listDatabases(
                pattern=pattern,
            )])
        if query.startswith("SHOW TABLES"):
            database = None
            if len(tokens) > 1 and tokens[1].token_type == TokenType.IN:
                end = tokens[like].start if like is not None else len(query)
                database = identifier_name(identifier_parts(query[tokens[2].start:end]))
            return MetadataFrame([
                (identifier_name(table.namespace or []), table.name, table.isTemporary)
                for table in self.catalog.listTables(dbName=database, pattern=pattern)
            ])
        assert query.startswith("DESCRIBE DATABASE EXTENDED ")
        name = identifier_name(identifier_parts(query[len("DESCRIBE DATABASE EXTENDED "):]))
        database = next(
            (item for item in self.databases
             if identifier_parts(item.name) == identifier_parts(name)),
            Database(name, "spark_catalog", None, ""),
        )
        return MetadataFrame([
            ("Catalog Name", database.catalog), ("Namespace Name", database.name),
            ("Comment", database.description), ("Location", database.locationUri),
        ])

    def list_databases(self, *, pattern: str | None) -> list[Database]:
        self.calls.append(("databases", pattern))
        return self.databases

    def list_tables(self, *, dbName: str | None, pattern: str | None) -> list[Table]:
        self.calls.append(("tables", dbName, pattern))
        return self.tables

    def createDataFrame(self, data: list[tuple[Any, ...]], *, schema: Any) -> Frame:
        frame = Frame(schema, [dict(zip(schema.names, row, strict=True)) for row in data])
        self.frames.append(frame)
        return frame

    def execute(self, transport: Any) -> Response:
        namespace = {"spark": self}
        output = io.StringIO()
        try:
            with redirect_stdout(output):
                exec(compile(transport.last_code, "<catalog-remote>", "exec"), namespace)
        except (ValueError, RuntimeError) as error:
            return Response({
                "state": "available",
                "output": {
                    "status": "error", "ename": type(error).__name__, "evalue": str(error),
                },
            })
        assert "_fabric_operation" not in namespace
        assert "_items" not in namespace
        return Response({
            "state": "available",
            "output": {"status": "ok", "data": {"text/plain": output.getvalue()}},
        })


@contextmanager
def connected(setup: Any, remote: RemoteSpark, *, config_reads: int = 0, **config: Any) -> Any:
    setup.config = replace(setup.config, **config)
    setup.client._config = setup.config
    ready(setup, remote.execute)
    for index in range(1, config_reads + 1):
        setup.transport.events.extend([
            Response({"state": "idle"}), Response({"id": index}), remote.execute,
        ])
    setup.transport.events.append(Response({}))
    bridge = LocalBridge(setup.client, setup.config)
    spark = SparkSession(bridge.connection)
    try:
        yield spark
    finally:
        spark.stop()
        bridge.close()
    assert setup.transport.closed
    assert setup.transport.calls[-1][0] == "DELETE"
    assert not setup.transport.events


@pytest.mark.parametrize("empty", [False, True])
@pytest.mark.parametrize("kind", ["databases", "tables"])
def test_catalog_metadata_over_real_grpc_and_livy(setup: Any, empty: bool, kind: str) -> None:
    remote = RemoteSpark([] if empty else [DATABASE], [] if empty else TABLES)
    with connected(setup, remote) as spark:
        if kind == "databases":
            assert spark.catalog.listDatabases() == remote.databases
            assert remote.calls == [("databases", None)]
            schema = DATABASE_SCHEMA
        else:
            assert spark.catalog.listTables("lake.sales") == remote.tables
            assert remote.calls == [("tables", "lake.sales", None)]
            schema = TABLE_SCHEMA
        assert remote.frames[0].schema == schema
        assert "setCurrentDatabase" not in setup.transport.last_code
        assert setup.credential.calls
    assert setup.transport.methods().count("POST") == 2


@pytest.mark.parametrize("database", [
    None, "lake.`sales.with.dot`", "`x');\nraise Exception() #`",
])
@pytest.mark.parametrize("pattern", [None, "", "sales*|dbo", "\u00e9'\\\n"])
def test_arguments_are_forwarded_without_sql_interpolation(
    setup: Any, database: str | None, pattern: str | None,
) -> None:
    remote = RemoteSpark([], [])
    with connected(setup, remote, default_schema="configured") as spark:
        assert spark.catalog.listTables(database, pattern) == []
    assert remote.calls == [
        ("tables", "configured" if database is None else database, pattern),
    ]
    assert "setCurrentDatabase" not in setup.transport.last_code


def test_database_pattern_and_metadata_are_not_normalized(setup: Any) -> None:
    database = Database("lake.`sch.\u00e9ma`", None, None, "")
    remote = RemoteSpark([database], [])
    with connected(setup, remote, default_schema="configured") as spark:
        assert spark.catalog.listDatabases("*|sales") == [database]
    assert remote.calls == [("databases", "*|sales")]
    assert "setCurrentDatabase" not in setup.transport.last_code


@pytest.mark.parametrize("kind", ["list_databases", "list_tables"])
def test_row_overflow_is_explicit_before_dataframe_creation(setup: Any, kind: str) -> None:
    remote = RemoteSpark([DATABASE] * 3, TABLES)
    with connected(setup, remote, max_result_rows=2, config_reads=1) as spark:
        method = (
            spark.catalog.listDatabases if kind == "list_databases" else spark.catalog.listTables
        )
        with pytest.raises(PySparkException, match="exceeds max_result_rows"):
            method()
        assert not remote.frames
        assert not setup.client._failed
        remote.databases = [DATABASE]
        assert spark.catalog.listDatabases() == [DATABASE]
        assert not setup.client._uncertain


def test_row_limit_boundary_is_accepted(setup: Any) -> None:
    remote = RemoteSpark([DATABASE] * 2, [])
    with connected(setup, remote, max_result_rows=2) as spark:
        assert len(spark.catalog.listDatabases()) == 2


def test_byte_limit_rejects_large_metadata(setup: Any) -> None:
    remote = RemoteSpark([DATABASE._replace(description="x" * 10_000)], [])
    with connected(setup, remote, max_result_bytes=2000) as spark:
        with pytest.raises(PySparkException, match="exceeds max_result_bytes"):
            spark.catalog.listDatabases()


def test_remote_catalog_errors_surface_without_retry_or_fallback(setup: Any) -> None:
    remote = RemoteSpark([], [])

    def fail(**kwargs: Any) -> Any:
        raise RuntimeError("private remote permissions detail")

    remote.catalog.listDatabases = fail
    with connected(setup, remote) as spark:
        with pytest.raises(PySparkException, match="remote Spark preview failed") as error:
            spark.catalog.listDatabases()
        assert "private remote" not in str(error.value)
        with pytest.raises(PySparkException, match="prior operation failed"):
            spark.catalog.listTables()
    assert setup.transport.methods().count("POST") == 2


UNSUPPORTED = [
    field.name for field in catalog_pb2.Catalog.DESCRIPTOR.oneofs_by_name["cat_type"].fields
    if field.name not in {
        "list_databases", "list_tables", "current_database", "current_catalog",
        "set_current_database", "table_exists",
        "list_catalogs", "get_database", "database_exists", "get_table", "list_columns",
        "list_functions", "get_function", "function_exists",
        "drop_temp_view",
    }
]


@pytest.mark.parametrize("kind", UNSUPPORTED)
def test_other_catalog_operations_stay_unsupported(kind: str) -> None:
    relation = Relation()
    getattr(relation.catalog, kind).SetInParent()
    with pytest.raises(UnsupportedOperationError, match="Only catalog"):
        compile_catalog(relation, default_schema=None, max_rows=10)


@pytest.mark.parametrize("target", ["root", "catalog", "listing", "common"])
def test_unknown_fields_fail_closed(target: str) -> None:
    relation = Relation()
    relation.catalog.list_tables.SetInParent()
    message = {
        "root": relation, "catalog": relation.catalog,
        "listing": relation.catalog.list_tables, "common": relation.common,
    }[target]
    message.MergeFromString(b"\xf8\x7f\x01")
    with pytest.raises(UnsupportedOperationError, match="Unknown fields"):
        compile_catalog(relation, default_schema=None, max_rows=10)


def test_plan_size_limit() -> None:
    relation = Relation()
    relation.catalog.list_databases.pattern = "x" * 256_000
    with pytest.raises(UnsupportedOperationError, match="256 KB"):
        compile_catalog(relation, default_schema=None, max_rows=10)


def test_generated_source_size_limit_includes_escaping() -> None:
    relation = Relation()
    relation.catalog.list_databases.pattern = "\x01" * 65_000
    assert relation.ByteSize() < 256_000
    with pytest.raises(UnsupportedOperationError, match="generated catalog workload"):
        compile_catalog(relation, default_schema=None, max_rows=10)


def test_catalog_common_options_are_not_ignored() -> None:
    relation = Relation()
    relation.catalog.list_databases.SetInParent()
    relation.common.origin.python_origin.fragment = "unsupported"
    with pytest.raises(UnsupportedOperationError, match="options"):
        compile_catalog(relation, default_schema=None, max_rows=10)


def test_direct_backend_returns_typed_empty_arrow(setup: Any) -> None:
    relation = Relation()
    relation.catalog.list_tables.SetInParent()
    plan = compile_catalog(relation, default_schema=None, max_rows=10)
    remote = RemoteSpark([], [])
    ready(setup, remote.execute, Response({}))
    try:
        result = setup.client.collect_catalog(plan)
        assert result.schema == TABLE_SCHEMA
        assert result.row_count == 0
        assert pa.ipc.open_stream(result.arrow).read_all().to_pylist() == []
    finally:
        setup.client.close()


def test_public_fabric_session_catalog_uses_existing_auth_and_cleanup(setup: Any) -> None:
    remote = RemoteSpark([DATABASE], TABLES)
    ready(setup, remote.execute, Response({}))
    with FabricSparkSession(
        workspace_id=setup.config.workspace_id, lakehouse_id=setup.config.lakehouse_id,
        livy_client="custom",
        authentication="access-token", access_token="offline-catalog-token", debugger_safe=False,
    ) as spark:
        assert spark.catalog.listDatabases() == [DATABASE]
    assert setup.transport.closed
    assert setup.transport.calls[-1][0] == "DELETE"


def test_catalog_uses_hc_repl_and_releases_only_owned_allocation(hc: Any) -> None:
    remote = RemoteSpark([], TABLES)
    hc_ready(hc, remote.execute, Response({}))
    bridge = LocalBridge(hc.client, hc.config)
    spark = SparkSession(bridge.connection)
    try:
        assert spark.catalog.listTables("lake.sales") == TABLES
    finally:
        spark.stop()
        bridge.close()
    requests = [(method, url.removeprefix(hc.config.livy_url))
                for method, url, _ in hc.transport.calls]
    assert ("POST", f"{EXECUTION_PATH}/statements") in requests
    assert requests[-1] == ("DELETE", HC_PATH)
    assert not any(path.startswith("/sessions") for _, path in requests)
    assert hc.transport.closed


def test_worker_entrypoint_serves_catalog_with_same_backend(
    setup: Any, monkeypatch: pytest.MonkeyPatch,
) -> None:
    remote = RemoteSpark([DATABASE], [])
    ready(setup, remote.execute, Response({}))
    monkeypatch.delenv("ADAPTER_LOGGING", raising=False)
    monkeypatch.setattr(worker, "_read_message", lambda *args: {})
    monkeypatch.setattr(worker, "_decode_request", lambda message: (
        setup.config,
        CredentialOptions(authentication="access-token", access_token="offline-token"),
        None,
    ))
    statuses = []

    def message(sink: Any, value: dict[str, Any], limit: int) -> None:
        statuses.append(value["status"])
        if value["status"] == "ready":
            spark = SparkSession(value["connection"])
            try:
                assert spark.catalog.listDatabases() == [DATABASE]
            finally:
                spark.stop()

    monkeypatch.setattr(worker, "_write_message", message)
    assert worker._serve(io.BytesIO(), io.BytesIO()) == 0
    assert statuses == ["ready", "closed"]
    assert setup.transport.closed
    assert setup.transport.calls[-1][0] == "DELETE"


def test_example_lists_each_schema_without_writes(capsys: pytest.CaptureFixture[str]) -> None:
    module = runpy.run_path(str(Path(__file__).resolve().parents[1] / "examples" /
                                "catalog_discovery.py"))
    calls = []
    catalog = SimpleNamespace(
        listDatabases=lambda pattern: [DATABASE, DATABASE._replace(name="lake.empty")],
        listTables=lambda name: calls.append(name) or (TABLES if name == DATABASE.name else []),
    )
    module["discover"](SimpleNamespace(catalog=catalog), "lake.*")
    assert calls == ["lake.sales", "lake.empty"]
    output = capsys.readouterr().out
    assert "Tables/views: 4" in output
    assert "Tables/views: 0" in output
    lines = output.splitlines()
    header = next(line for line in lines if line.split()[:3] == ["Table", "Type", "Temporary"])
    assert header.split() == ["Table", "Type", "Temporary", "Catalog", "Namespace"]
    temporary = next(line for line in lines if line.split()[:2] == ["temporary", "TEMPORARY"])
    assert temporary.split() == ["temporary", "TEMPORARY", "Yes", "-", "[]"]
    orders = next(line for line in lines if line.split()[:2] == ["orders", "MANAGED"])
    assert orders.split()[:4] == ["orders", "MANAGED", "No", "spark_catalog"]
    assert "['lake', 'sales']" in orders
    assert "  (No tables or views)" in output


@pytest.mark.parametrize("fail", [False, True])
def test_example_main_closes_session(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], fail: bool,
) -> None:
    import fabric.spark.livy.connect as package

    events = []

    def databases(pattern: str | None) -> list[Any]:
        if fail:
            raise RuntimeError("catalog unavailable")
        return []

    @contextmanager
    def session(**kwargs: Any) -> Any:
        assert kwargs["authentication"] == "azure-cli"
        assert kwargs["livy_session_reuse"] is False
        events.append("open")
        try:
            yield SimpleNamespace(catalog=SimpleNamespace(listDatabases=databases))
        finally:
            events.append("close")

    monkeypatch.setattr(package, "FabricSparkSession", session)
    monkeypatch.setenv("FABRIC_WORKSPACE_ID", "workspace")
    monkeypatch.setenv("FABRIC_LAKEHOUSE_ID", "lakehouse")
    monkeypatch.setattr("sys.argv", ["catalog_discovery.py"])
    path = Path(__file__).resolve().parents[1] / "examples" / "catalog_discovery.py"
    if fail:
        with pytest.raises(RuntimeError, match="catalog unavailable"):
            runpy.run_path(str(path), run_name="__main__")
        assert "completed" not in capsys.readouterr().out
    else:
        runpy.run_path(str(path), run_name="__main__")
        assert "Schemas visible to Spark: 0" in capsys.readouterr().out
    assert events == ["open", "close"]
