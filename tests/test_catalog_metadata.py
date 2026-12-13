"""Pinned client metadata records against generated PySpark and simulated Fabric metadata."""

import fnmatch
import io
from collections import namedtuple
from typing import Any

import pytest
from pyspark.errors import AnalysisException, PySparkException
from pyspark.sql.catalog import CatalogMetadata, Column, Function, Table
from pyspark.sql.connect.proto.relations_pb2 import Relation
from pyspark.sql.connect.session import SparkSession
from test_catalog import MetadataFrame, connected, identifier_parts
from test_catalog_logical_names import (
    LOGICAL_NAMESPACE,
    PHYSICAL_NAMESPACE,
    FabricMetadataSpark,
)
from test_catalog_namespace import connection
from test_livy import Response, ready
from test_livy import setup as setup
from test_livy_hc import EXECUTION_PATH, HC_PATH
from test_livy_hc import hc as hc
from test_livy_hc import ready as hc_ready

from fabric.spark.livy.connect import worker
from fabric.spark.livy.connect.bridge import LocalBridge
from fabric.spark.livy.connect.catalog import compile_catalog
from fabric.spark.livy.connect.errors import UnsupportedOperationError
from fabric.spark.livy.connect.process_bridge import CredentialOptions

NEW_OPERATIONS = [
    "list_catalogs", "get_database", "database_exists", "get_table", "list_columns",
    "list_functions", "get_function", "function_exists",
]
COLUMNS = [
    Column("id", "Identity", "bigint", False, False, True, False),
    Column("day", None, "date", True, True, False, True),
]
FUNCTIONS = [
    Function("abs", None, None, "Absolute", "org.example.Abs", True),
    Function("custom", "spark_catalog", [PHYSICAL_NAMESPACE], None, "org.example.Custom", False),
]


class MissingSchema(AnalysisException):
    def getErrorClass(self) -> str:
        return "SCHEMA_NOT_FOUND"


class DeniedSchema(AnalysisException):
    def getErrorClass(self) -> str:
        return "PERMISSION_DENIED"


class MetadataSpark(FabricMetadataSpark):
    def __init__(self) -> None:
        super().__init__()
        self.version = "4.0.1"
        self.columns = COLUMNS
        self.functions = FUNCTIONS
        self.catalogs = [CatalogMetadata("spark_catalog", None)]
        self.catalog.currentCatalog = lambda: "spark_catalog"
        self.catalog.setCurrentDatabase = lambda name: self.calls.append(("set", name))
        self.catalog.getTable = self.get_table
        self.catalog.listColumns = self.list_columns
        self.catalog.listCatalogs = self.list_catalogs
        self.catalog.getFunction = self.get_function
        self.catalog.functionExists = self.function_exists

    def get_table(self, name: str) -> Table:
        self.calls.append(("get_table", name))
        if name == "temporary":
            return Table("temporary", None, [], None, "TEMPORARY", True)
        return super().get_table(name)

    def list_columns(self, name: str) -> Any:
        self.calls.append(("columns", name))
        return self.columns

    def list_catalogs(self, *, pattern: str | None) -> list[CatalogMetadata]:
        self.calls.append(("catalogs", pattern))
        return [item for item in self.catalogs if fnmatch.fnmatch(item.name, pattern or "*")]

    def get_function(self, name: str) -> Function:
        self.calls.append(("get_function", name))
        return next(item for item in self.functions if item.name == identifier_parts(name)[-1])

    def function_exists(self, name: str) -> bool:
        self.calls.append(("function_exists", name))
        return identifier_parts(name)[-1] in {item.name for item in self.functions}

    def sql(self, query: str) -> Any:
        if query.startswith("DESCRIBE DATABASE EXTENDED "):
            self.calls.append(("describe", query))
            if "missing" in query:
                raise MissingSchema("missing")
            if "denied" in query:
                raise DeniedSchema("private permission detail")
        if query.startswith("SHOW FUNCTIONS"):
            self.calls.append(("functions", query))
            pattern = query.split(" LIKE '", 1)[1][:-1] if " LIKE '" in query else "*"
            return MetadataFrame([
                ((item.name if item.isTemporary else LOGICAL_NAMESPACE + "." + item.name),)
                for item in self.functions if fnmatch.fnmatch(item.name, pattern)
            ])
        return super().sql(query)

    def execute(self, transport: Any) -> Response:
        try:
            return super().execute(transport)
        except AnalysisException as error:
            return Response({
                "state": "available",
                "output": {
                    "status": "error", "ename": "AnalysisException", "evalue": str(error),
                },
            })


def test_single_object_lookups_preserve_logical_names(setup: Any) -> None:
    remote = MetadataSpark()
    with connection(setup, remote, 3) as spark:
        database = spark.catalog.getDatabase(LOGICAL_NAMESPACE)
        assert identifier_parts(database.name) == LOGICAL_NAMESPACE.split(".")
        assert database.catalog == "spark_catalog"
        assert database.description == "Schema"
        assert database.locationUri.endswith("/not_the_schema_name")
        table = spark.catalog.getTable(LOGICAL_NAMESPACE + ".orders")
        assert table.namespace == LOGICAL_NAMESPACE.split(".")
        assert table.name == "orders"
        assert table.tableType == "MANAGED"
        assert spark.catalog.getTable("temporary").namespace == []


def test_catalog_and_column_records_use_exact_pinned_client_shape(setup: Any) -> None:
    remote = MetadataSpark()
    with connection(setup, remote, 3) as spark:
        assert spark.catalog.listCatalogs("spark*") == remote.catalogs
        assert spark.catalog.listCatalogs("missing*") == []
        assert spark.catalog.listColumns(LOGICAL_NAMESPACE + ".orders") == COLUMNS
    assert ("catalogs", "spark*") in remote.calls
    assert ("columns", LOGICAL_NAMESPACE + ".orders") in remote.calls


def test_columns_spark35_has_no_clustering_field(setup: Any) -> None:
    remote = MetadataSpark()
    remote.version = "3.5.5"
    old_column = namedtuple("Column35", Column._fields[:-1])
    remote.columns = [old_column(*column[:-1]) for column in COLUMNS]
    with connected(setup, remote) as spark:
        result = spark.catalog.listColumns("orders")
    assert result == [column._replace(isCluster=False) for column in COLUMNS]


def test_missing_clustering_field_on_other_runtime_is_not_silently_defaulted(setup: Any) -> None:
    remote = MetadataSpark()
    old_column = namedtuple("Column35", Column._fields[:-1])
    remote.columns = [old_column(*COLUMNS[0][:-1])]
    with connected(setup, remote) as spark:
        with pytest.raises(PySparkException, match="invalid metadata"):
            spark.catalog.listColumns("orders")


def test_functions_preserve_builtin_and_logical_persistent_metadata(setup: Any) -> None:
    remote = MetadataSpark()
    logical = FUNCTIONS[1]._replace(namespace=LOGICAL_NAMESPACE.split("."))
    with connection(setup, remote, 6) as spark:
        assert spark.catalog.listFunctions(LOGICAL_NAMESPACE) == [FUNCTIONS[0], logical]
        assert spark.catalog.listFunctions(pattern="a*") == [FUNCTIONS[0]]
        assert spark.catalog.getFunction("abs") == FUNCTIONS[0]
        assert spark.catalog.getFunction(LOGICAL_NAMESPACE + ".custom") == logical
        assert spark.catalog.functionExists("abs") is True
        assert spark.catalog.functionExists("missing") is False
    assert ("functions", "SHOW FUNCTIONS IN `workspace`.`lakehouse`.`sf100`") in remote.calls


@pytest.mark.parametrize("method", ["listColumns", "functionExists"])
def test_legacy_database_argument_is_safely_qualified(setup: Any, method: str) -> None:
    remote = MetadataSpark()
    with connected(setup, remote) as spark:
        with pytest.warns(FutureWarning):
            getattr(spark.catalog, method)("custom", LOGICAL_NAMESPACE)
    expected = "columns" if method == "listColumns" else "function_exists"
    assert (expected, "`workspace`.`lakehouse`.`sf100`.`custom`") in remote.calls


def test_database_exists_only_suppresses_schema_not_found(setup: Any) -> None:
    remote = MetadataSpark()
    with connection(setup, remote, 3) as spark:
        assert spark.catalog.databaseExists(LOGICAL_NAMESPACE) is True
        assert spark.catalog.databaseExists("missing") is False
        with pytest.raises(PySparkException, match="remote Spark preview failed") as error:
            spark.catalog.databaseExists("denied")
        assert "private permission" not in str(error.value)
    assert setup.client._failed


@pytest.mark.parametrize("method", [
    "getDatabase", "databaseExists", "getTable", "listColumns", "listFunctions",
    "getFunction", "functionExists", "listCatalogs",
])
def test_metadata_operations_honor_effective_namespace(setup: Any, method: str) -> None:
    remote = MetadataSpark()
    args = {
        "getDatabase": (LOGICAL_NAMESPACE,), "databaseExists": (LOGICAL_NAMESPACE,),
        "getTable": ("orders",), "listColumns": ("orders",), "listFunctions": (),
        "getFunction": ("abs",), "functionExists": ("abs",), "listCatalogs": (),
    }
    setup.client._selected_database = "selected.namespace"
    with connected(setup, remote, default_schema="configured") as spark:
        getattr(spark.catalog, method)(*args[method])
    assert ("set", "selected.namespace") in remote.calls
    assert ("set", "configured") not in remote.calls


@pytest.mark.parametrize("kind", NEW_OPERATIONS)
def test_new_metadata_operations_reject_unknown_protocol_fields(kind: str) -> None:
    relation = Relation()
    getattr(relation.catalog, kind).MergeFromString(b"\xf8\x7f\x01")
    with pytest.raises(UnsupportedOperationError, match="Unknown fields"):
        compile_catalog(relation, default_schema=None, max_rows=10)


@pytest.mark.parametrize("kind", ["list_catalogs", "list_functions"])
@pytest.mark.parametrize("pattern", ["${pattern}", "bad\x00pattern"])
def test_new_listing_patterns_reject_substitution_and_nul(kind: str, pattern: str) -> None:
    relation = Relation()
    getattr(relation.catalog, kind).pattern = pattern
    with pytest.raises(UnsupportedOperationError, match="substitution and NUL"):
        compile_catalog(relation, default_schema=None, max_rows=10)


@pytest.mark.parametrize("kind,field", [
    ("list_functions", "pattern"), ("get_database", "db_name"), ("get_table", "table_name"),
])
def test_new_metadata_generated_code_is_bounded(kind: str, field: str) -> None:
    relation = Relation()
    setattr(getattr(relation.catalog, kind), field, "\x01" * 65_000)
    assert relation.ByteSize() < 256_000
    with pytest.raises(UnsupportedOperationError, match="generated catalog workload"):
        compile_catalog(relation, default_schema=None, max_rows=10)


@pytest.mark.parametrize("kind,field", [
    ("get_database", "db_name"), ("database_exists", "db_name"),
    ("get_table", "table_name"), ("list_columns", "table_name"),
    ("get_function", "function_name"), ("function_exists", "function_name"),
])
@pytest.mark.parametrize("value", ["", "bad\x00name", "${name}"])
def test_invalid_names_fail_before_execution(kind: str, field: str, value: str) -> None:
    relation = Relation()
    setattr(getattr(relation.catalog, kind), field, value)
    with pytest.raises(UnsupportedOperationError):
        compile_catalog(relation, default_schema=None, max_rows=10)


@pytest.mark.parametrize("method", ["listColumns", "listFunctions", "listCatalogs"])
@pytest.mark.parametrize("empty", [False, True])
def test_complete_bounded_lists_or_explicit_overflow(setup: Any, method: str, empty: bool) -> None:
    remote = MetadataSpark()
    if empty:
        remote.columns = []
        remote.functions = []
        remote.catalogs = []
    else:
        remote.catalogs *= 2
    with connected(setup, remote, max_result_rows=1) as spark:
        call = getattr(spark.catalog, method)
        args = ("orders",) if method == "listColumns" else ()
        if empty:
            assert call(*args) == []
        else:
            with pytest.raises(PySparkException, match="exceeds max_result_rows"):
                call(*args)
            assert not remote.frames


def test_oversized_column_metadata_reports_byte_limit(setup: Any) -> None:
    remote = MetadataSpark()
    remote.columns = [COLUMNS[0]._replace(description="x" * 5000)]
    with connected(setup, remote, max_result_bytes=2000) as spark:
        with pytest.raises(PySparkException, match="exceeds max_result_bytes"):
            spark.catalog.listColumns("orders")


def test_permission_error_is_not_retried_or_hidden_by_listing(setup: Any) -> None:
    remote = MetadataSpark()

    def fail(name: str) -> Any:
        raise RuntimeError("private permission details")

    remote.catalog.listColumns = fail
    with connected(setup, remote) as spark:
        with pytest.raises(PySparkException, match="remote Spark preview failed"):
            spark.catalog.listColumns("orders")
        with pytest.raises(PySparkException, match="prior operation failed"):
            spark.catalog.listCatalogs()
    assert setup.transport.methods().count("POST") == 2


def test_new_metadata_uses_hc_allocation(hc: Any) -> None:
    remote = MetadataSpark()
    hc_ready(hc, remote.execute, Response({}))
    bridge = LocalBridge(hc.client, hc.config)
    spark = SparkSession(bridge.connection)
    try:
        assert spark.catalog.listColumns("orders") == COLUMNS
    finally:
        spark.stop()
        bridge.close()
    requests = [(method, url.removeprefix(hc.config.livy_url))
                for method, url, _ in hc.transport.calls]
    assert ("POST", f"{EXECUTION_PATH}/statements") in requests
    assert requests[-1] == ("DELETE", HC_PATH)
    assert not any(path.startswith("/sessions") for _, path in requests)


def test_new_metadata_uses_debugger_safe_worker(
    setup: Any, monkeypatch: pytest.MonkeyPatch,
) -> None:
    remote = MetadataSpark()
    ready(setup, remote.execute, Response({}))
    monkeypatch.delenv("ADAPTER_LOGGING", raising=False)
    monkeypatch.setattr(worker, "_read_message", lambda *args: {})
    monkeypatch.setattr(worker, "_decode_request", lambda message: (
        setup.config, CredentialOptions(authentication="access-token", access_token="offline"),
        None,
    ))
    statuses = []

    def message(sink: Any, value: dict[str, Any], limit: int) -> None:
        statuses.append(value["status"])
        if value["status"] == "ready":
            spark = SparkSession(value["connection"])
            try:
                assert spark.catalog.getFunction("abs") == FUNCTIONS[0]
            finally:
                spark.stop()

    monkeypatch.setattr(worker, "_write_message", message)
    assert worker._serve(io.BytesIO(), io.BytesIO()) == 0
    assert statuses == ["ready", "closed"]
    assert setup.transport.closed
