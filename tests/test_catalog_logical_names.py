"""Fabric may expose physical metastore IDs through the native catalog API."""

import json
import runpy
from pathlib import Path
from typing import Any

import pytest
from pyspark.errors import PySparkException
from pyspark.sql.catalog import Database, Table
from pyspark.sql.connect.proto.relations_pb2 import Relation
from test_catalog import MetadataFrame, RemoteSpark, connected, identifier_parts
from test_livy import setup as setup

from fabric.spark.livy.connect.catalog import compile_catalog

LOGICAL_NAMESPACE = "workspace.lakehouse.sf100"
PHYSICAL_NAMESPACE = "opaque_metastore_database_identifier"


class FabricMetadataSpark(RemoteSpark):
    def __init__(self) -> None:
        database = Database(
            PHYSICAL_NAMESPACE, "spark_catalog", "Schema",
            "abfss://workspace@onelake.dfs.fabric.microsoft.com/lake/Tables/not_the_schema_name",
        )
        super().__init__([database], [
            Table("orders", "spark_catalog", [PHYSICAL_NAMESPACE], None, "MANAGED", False),
        ])
        self.catalog.getDatabase = lambda name: database
        self.catalog.currentDatabase = lambda: PHYSICAL_NAMESPACE

    def sql(self, query: str) -> Any:
        if query.startswith("SHOW SCHEMAS"):
            return MetadataFrame([(LOGICAL_NAMESPACE,)])
        if query.startswith("DESCRIBE DATABASE EXTENDED "):
            return MetadataFrame([
                ("Catalog Name", "spark_catalog"),
                ("Namespace Name", "`workspace`.`lakehouse`.`sf100`"),
                ("Comment", "Schema"),
                ("Location", self.databases[0].locationUri),
            ])
        assert query.startswith("SHOW TABLES IN ")
        name = query[len("SHOW TABLES IN "):]
        assert identifier_parts(name) == ["workspace", "lakehouse", "sf100"]
        return MetadataFrame([(LOGICAL_NAMESPACE, "orders", False)])


def test_logical_schema_name_is_not_native_id_or_storage_basename(setup: Any) -> None:
    remote = FabricMetadataSpark()
    with connected(setup, remote) as spark:
        databases = spark.catalog.listDatabases()
    assert [database.name for database in databases] == [LOGICAL_NAMESPACE]
    assert databases[0].locationUri.endswith("/Tables/not_the_schema_name")


def test_table_namespace_uses_logical_components_and_retains_metadata(setup: Any) -> None:
    remote = FabricMetadataSpark()
    with connected(setup, remote) as spark:
        tables = spark.catalog.listTables(LOGICAL_NAMESPACE)
    assert tables == [Table(
        "orders", "spark_catalog", ["workspace", "lakehouse", "sf100"], None, "MANAGED", False,
    )]


def test_current_database_resolves_physical_name_with_sql_metadata(setup: Any) -> None:
    remote = FabricMetadataSpark()
    with connected(setup, remote) as spark:
        assert spark.catalog.currentDatabase() == LOGICAL_NAMESPACE


@pytest.mark.parametrize("parts,canonical", [
    (["sqlengines", "sjd", "coffee"], "sqlengines.sjd.coffee"),
    (["workspace", "lake", "schema.with.dot"], "workspace.lake.`schema.with.dot`"),
    (["work`space", "lake", "coffee"], "`work``space`.lake.coffee"),
    (["caf\u00e9", "lake", "\u5496\u5561"], "`caf\u00e9`.lake.`\u5496\u5561`"),
    (["space name", "lake", "123"], "`space name`.lake.`123`"),
    (["workspace", "lake", "Mixed_CASE"], "workspace.lake.Mixed_CASE"),
    (["workspace", "first", "coffee"], "workspace.first.coffee"),
    (["workspace", "second", "coffee"], "workspace.second.coffee"),
    (["workspace", "lake", "a';\\\nb"], "workspace.lake.`a';\\\nb`"),
])
@pytest.mark.parametrize("physical_matches", [False, True])
def test_database_names_are_canonical_across_catalog_operations(
    parts: list[str], canonical: str, physical_matches: bool,
) -> None:
    quoted = ".".join("`" + part.replace("`", "``") + "`" for part in parts)
    remote = RemoteSpark([], [])
    remote.catalog.currentDatabase = lambda: quoted if physical_matches else PHYSICAL_NAMESPACE

    def metadata(query: str) -> MetadataFrame:
        if query == "SHOW SCHEMAS":
            return MetadataFrame([(quoted,)])
        assert query.startswith("DESCRIBE DATABASE EXTENDED ")
        return MetadataFrame([
            ("Catalog Name", "spark_catalog"), ("Namespace Name", quoted),
            ("Location", "/unrelated"),
        ])

    remote.sql = metadata  # type: ignore[method-assign]
    names = []
    for kind in ("current_database", "get_database", "list_databases"):
        relation = Relation()
        operation = getattr(relation.catalog, kind)
        if kind == "get_database":
            operation.db_name = canonical
        else:
            operation.SetInParent()
        program = compile_catalog(relation, default_schema=None, max_rows=10)
        namespace: dict[str, Any] = {"spark": remote, "json": json}
        exec("\n".join(program.statements), namespace)
        rows = namespace[program.result].rows
        names.append(next(iter(rows[0].values())))
        assert namespace["_catalog_parts"](canonical) == parts
        assert namespace["_catalog_name"](canonical) == canonical
    assert names == [canonical] * 3


def test_canonical_name_keeps_identifiers_rejected_unquoted_by_remote_parser() -> None:
    from fabric.spark.livy.connect.catalog import _METADATA_HELPERS

    remote = RemoteSpark([], [])
    parser = remote._jsparkSession.sessionState().sqlParser()
    original = parser.parseMultipartIdentifier

    def parse(name: str) -> Any:
        if name == "select":
            raise ValueError("Reserved identifier under remote parser configuration")
        return original(name)

    state = remote._jsparkSession.sessionState()
    state.sqlParser = lambda: parser
    remote._jsparkSession.sessionState = lambda: state
    parser.parseMultipartIdentifier = parse
    namespace: dict[str, Any] = {"spark": remote}
    exec(_METADATA_HELPERS, namespace)
    assert namespace["_catalog_name"]("`workspace`.`select`") == "workspace.`select`"


@pytest.mark.parametrize("rows", [
    [], [("Namespace Name", LOGICAL_NAMESPACE)],
    [("Catalog Name", "spark_catalog"), ("Namespace Name", LOGICAL_NAMESPACE),
     ("Namespace Name", LOGICAL_NAMESPACE), ("Location", "/wrong")],
    [("Catalog Name", "spark_catalog"), ("Namespace Name", "unrelated"),
     ("Location", "/wrong")],
])
def test_missing_duplicate_or_mismatched_metadata_is_an_explicit_error(
    setup: Any, rows: list[tuple[str, str]],
) -> None:
    remote = FabricMetadataSpark()
    original = remote.sql
    remote.sql = lambda query: (  # type: ignore[method-assign]
        MetadataFrame(rows) if query.startswith("DESCRIBE ") else original(query)
    )
    with connected(setup, remote) as spark:
        with pytest.raises(PySparkException, match="invalid or inconsistent logical namespace"):
            spark.catalog.listDatabases()


def test_duplicate_schema_leaf_names_remain_qualified(setup: Any) -> None:
    names = ["workspace.first.sf100", "workspace.second.sf100"]
    remote = RemoteSpark([
        Database(name, "spark_catalog", None, f"/arbitrary/{index}")
        for index, name in enumerate(names)
    ], [])
    with connected(setup, remote) as spark:
        assert [database.name for database in spark.catalog.listDatabases()] == names


def test_example_displays_leaf_but_looks_up_full_quoted_namespace(
    capsys: pytest.CaptureFixture[str],
) -> None:
    from types import SimpleNamespace

    name = "`work.space`.`lake`.`sf.100``quoted`"
    calls = []
    catalog = SimpleNamespace(
        listDatabases=lambda pattern: [Database(name, "spark_catalog", None, "/unrelated")],
        listTables=lambda namespace: calls.append(namespace) or [],
    )
    module = runpy.run_path(str(
        Path(__file__).resolve().parents[1] / "examples" / "catalog_discovery.py",
    ))
    module["discover"](SimpleNamespace(catalog=catalog))
    assert calls == [name]
    output = capsys.readouterr().out
    assert "Schema: sf.100`quoted" in output
    assert f"Namespace: {name}" in output


@pytest.mark.parametrize("pattern", ["${variable}", "\x00"])
def test_sql_metadata_patterns_reject_substitution_before_remote_calls(
    setup: Any, pattern: str,
) -> None:
    from pyspark.sql.connect.session import SparkSession

    from fabric.spark.livy.connect.bridge import LocalBridge

    bridge = LocalBridge(setup.client, setup.config)
    spark = SparkSession(bridge.connection)
    try:
        with pytest.raises(PySparkException, match="substitution and NUL"):
            spark.catalog.listDatabases(pattern)
        assert setup.transport.calls == []
    finally:
        spark.stop()
        bridge.close()
