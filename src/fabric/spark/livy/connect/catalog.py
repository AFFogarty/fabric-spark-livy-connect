"""Bounded catalog operations and namespace setup for the pinned Connect client."""

from dataclasses import dataclass, field

import sqlglot
from pyspark.sql.connect.proto.relations_pb2 import Relation
from pyspark.sql.types import ArrayType, BooleanType, StringType, StructField, StructType
from sqlglot import exp
from sqlglot.errors import ErrorLevel, SqlglotError

from .dataframe import DataFramePreview, _only
from .errors import UnsupportedOperationError
from .writes import _required

DATABASE_SCHEMA = StructType([
    StructField(name, StringType())
    for name in ("name", "catalog", "description", "locationUri")
])
TABLE_SCHEMA = StructType([
    StructField("name", StringType()),
    StructField("catalog", StringType()),
    StructField("namespace", ArrayType(StringType())),
    StructField("description", StringType()),
    StructField("tableType", StringType()),
    StructField("isTemporary", BooleanType()),
])
CATALOG_SCHEMA = StructType([
    StructField("name", StringType()), StructField("description", StringType()),
])
COLUMN_SCHEMA = StructType([
    StructField("name", StringType()), StructField("description", StringType()),
    StructField("dataType", StringType()), StructField("nullable", BooleanType()),
    StructField("isPartition", BooleanType()), StructField("isBucket", BooleanType()),
    StructField("isCluster", BooleanType()),
])
FUNCTION_SCHEMA = StructType([
    StructField("name", StringType()), StructField("catalog", StringType()),
    StructField("namespace", ArrayType(StringType())), StructField("description", StringType()),
    StructField("className", StringType()), StructField("isTemporary", BooleanType()),
])

SUPPORTED_CATALOG_OPERATIONS = frozenset({
    "list_databases", "list_tables", "current_database", "current_catalog",
    "set_current_database", "table_exists",
    "list_catalogs", "get_database", "database_exists", "get_table", "list_columns",
    "list_functions", "get_function", "function_exists",
    "drop_temp_view",
})

# Fabric's native database API exposes physical metastore IDs. SQL metadata
# resolves logical namespaces, including names that native listTables rejects.
_METADATA_HELPERS = """
import re as _catalog_re
def _catalog_parts(name):
    if not isinstance(name, str) or not name or '${' in name or '\\x00' in name:
        raise ValueError('Fabric catalog namespace metadata is invalid')
    value = spark._jsparkSession.sessionState().sqlParser().parseMultipartIdentifier(name)
    parts = [value.apply(index) for index in range(value.size())]
    if not parts or any(not part for part in parts):
        raise ValueError('Fabric catalog namespace metadata is invalid')
    return parts
def _catalog_quote(parts):
    return '.'.join('`' + part.replace('`', '``') + '`' for part in parts)
def _catalog_name(name):
    result = []
    for part in _catalog_parts(name):
        spelling = _catalog_quote([part])
        if _catalog_re.fullmatch('[A-Za-z_][A-Za-z0-9_]*', part):
            try:
                if _catalog_parts(part) == [part]:
                    spelling = part
            except Exception:
                pass
        result.append(spelling)
    return '.'.join(result)
def _catalog_database(name):
    query = 'DESCRIBE DATABASE EXTENDED ' + _catalog_quote(_catalog_parts(name))
    rows = spark.sql(query).limit(33).collect()
    if len(rows) > 32:
        raise ValueError('Fabric catalog namespace metadata is invalid')
    result = {}
    for row in rows:
        if len(row) != 2:
            raise ValueError('Fabric catalog namespace metadata is invalid')
        if row[0] in {'Catalog Name', 'Namespace Name', 'Comment', 'Location'}:
            if row[0] in result:
                raise ValueError('Fabric catalog namespace metadata is invalid')
            result[row[0]] = row[1]
    if not {'Catalog Name', 'Namespace Name', 'Location'} <= result.keys():
        raise ValueError('Fabric catalog namespace metadata is invalid')
    result['Namespace Name'] = _catalog_name(result['Namespace Name'])
    return result
def _catalog_current_database():
    physical = spark.catalog.currentDatabase()
    return _catalog_database(physical)['Namespace Name']
def _catalog_target(name, database):
    if database is None:
        return name
    return _catalog_quote(_catalog_parts(database) + _catalog_parts(name))
def _catalog_namespace(item):
    if item.isTemporary:
        return item.namespace
    if not item.namespace:
        raise ValueError('Fabric catalog namespace metadata is invalid')
    parts = list(item.namespace)
    if item.catalog and item.catalog != spark.catalog.currentCatalog():
        parts.insert(0, item.catalog)
    return _catalog_parts(_catalog_database(_catalog_quote(parts))['Namespace Name'])
def _catalog_database_exists(name):
    from pyspark.errors import AnalysisException
    try:
        _catalog_database(name)
    except AnalysisException as error:
        if error.getErrorClass() in {'SCHEMA_NOT_FOUND', 'NO_SUCH_NAMESPACE'}:
            return False
        raise
    return True
def _catalog_column(item):
    if hasattr(item, 'isCluster'):
        cluster = item.isCluster
    elif spark.version.split('.')[:2] == ['3', '5']:
        cluster = False
    else:
        raise ValueError('Fabric catalog metadata is invalid')
    return (item.name, item.description, item.dataType, item.nullable,
            item.isPartition, item.isBucket, cluster)
""".strip()


@dataclass(frozen=True)
class CatalogPlan(DataFramePreview):
    database: str | None = None
    apply_default_schema: bool = False
    write: bool = False
    journal: str | None = field(default=None, kw_only=True)


def _finish(
    statements: tuple[str, ...], *, database: str | None = None,
    apply_default_schema: bool = False, write: bool = False,
) -> CatalogPlan:
    if sum(len(line.encode("utf-8")) + 1 for line in statements) > 256_000:
        raise UnsupportedOperationError("The generated catalog workload exceeds 256 KB.")
    return CatalogPlan(statements, "_df0", database, apply_default_schema, write)


def _scalar(
    call: str, schema: StructType, *, database: str | None = None,
    apply_default_schema: bool = False, statements: tuple[str, ...] = (), write: bool = False,
) -> CatalogPlan:
    rows = "[(_value,)]" if schema.fields else "[]"
    return _finish((*statements,
        "from pyspark.sql.types import StructType",
        f"_value = {call}",
        f"_schema = StructType.fromJson(json.loads({schema.json()!r}))",
        f"_df0 = spark.createDataFrame({rows}, schema=_schema)",
    ), database=database, apply_default_schema=apply_default_schema,
        write=write or database is not None)


def _like(pattern: str | None) -> str:
    if pattern is None:
        return ""
    if "${" in pattern or "\x00" in pattern:
        raise UnsupportedOperationError(
            "SQL variable substitution and NUL in patterns are unsupported."
        )
    return " LIKE " + exp.Literal.string(pattern).sql(dialect="spark")


def _metadata_name(value: str, label: str) -> str:
    _required(value, label)
    if "\x00" in value or "${" in value:
        raise UnsupportedOperationError(
            "SQL variable substitution and NUL in names are unsupported."
        )
    return value


def _records(
    source: tuple[str, ...], row: str, schema: StructType, max_rows: int,
) -> CatalogPlan:
    return _finish((
        _METADATA_HELPERS,
        "from pyspark.sql.types import StructType",
        *source,
        f"if len(_items) > {max_rows}:\n"
        "    raise ValueError('Fabric result exceeds the configured row limit')",
        f"_rows = [{row} for item in _items]",
        f"_schema = StructType.fromJson(json.loads({schema.json()!r}))",
        "_df0 = spark.createDataFrame(_rows, schema=_schema)",
    ), apply_default_schema=True)


def compile_catalog(
    relation: Relation, *, default_schema: str | None, max_rows: int,
) -> CatalogPlan:
    """Validate a root operation before remote execution."""
    if relation.ByteSize() > 256_000:
        raise UnsupportedOperationError("The catalog plan exceeds the 256 KB limit.")
    known = Relation()
    known.CopyFrom(relation)
    known.DiscardUnknownFields()
    if known.SerializeToString(deterministic=True) != relation.SerializeToString(
        deterministic=True,
    ):
        raise UnsupportedOperationError("Unknown fields in the catalog protocol version.")
    _only(relation, {"common", "catalog"})
    _only(relation.common, {"source_info", "plan_id"})
    database: str | None
    kind = relation.catalog.WhichOneof("cat_type")
    if kind not in SUPPORTED_CATALOG_OPERATIONS:
        raise UnsupportedOperationError(
            "Only catalog metadata listing/lookups/existence, current database/catalog, "
            "setCurrentDatabase, and session temporary-view drop are supported."
        )
    assert kind is not None
    _only(relation.catalog, {kind})
    operation = getattr(relation.catalog, kind)
    if kind == "drop_temp_view":
        _only(operation, {"view_name"})
        name = _metadata_name(operation.view_name, "view name")
        return _scalar(
            f"spark.catalog.dropTempView({name!r})",
            StructType([StructField("dropTempView", BooleanType())]),
            apply_default_schema=True, write=True,
        )
    if kind in {"get_database", "database_exists"}:
        _only(operation, {"db_name"})
        name = _metadata_name(operation.db_name, "database name")
        if kind == "database_exists":
            return _scalar(
                f"_catalog_database_exists({name!r})",
                StructType([StructField("databaseExists", BooleanType())]),
                statements=(_METADATA_HELPERS,), apply_default_schema=True,
            )
        return _records(
            (f"_items = [_catalog_database({name!r})]",),
            "(item['Namespace Name'], item['Catalog Name'], item.get('Comment'), item['Location'])",
            DATABASE_SCHEMA, max_rows,
        )
    if kind in {"get_table", "list_columns", "get_function", "function_exists"}:
        function = kind in {"get_function", "function_exists"}
        field = "function_name" if function else "table_name"
        _only(operation, {field, "db_name"})
        name = _metadata_name(getattr(operation, field), field)
        database = (
            _metadata_name(operation.db_name, "database name")
            if operation.HasField("db_name") else None
        )
        target = f"_catalog_target({name!r}, {database!r})"
        if kind == "function_exists":
            return _scalar(
                f"spark.catalog.functionExists({target})",
                StructType([StructField("functionExists", BooleanType())]),
                statements=(_METADATA_HELPERS,), apply_default_schema=True,
            )
        if kind == "list_columns":
            return _records(
                (f"_items = spark.catalog.listColumns({target})",),
                "_catalog_column(item)", COLUMN_SCHEMA, max_rows,
            )
        method = "getFunction" if function else "getTable"
        detail = "className" if function else "tableType"
        return _records(
            (f"_items = [spark.catalog.{method}({target})]",),
            "(item.name, item.catalog, _catalog_namespace(item), item.description, "
            f"item.{detail}, item.isTemporary)",
            FUNCTION_SCHEMA if function else TABLE_SCHEMA, max_rows,
        )
    if kind == "list_catalogs":
        _only(operation, {"pattern"})
        pattern = operation.pattern if operation.HasField("pattern") else None
        _like(pattern)
        return _records(
            (f"_items = spark.catalog.listCatalogs(pattern={pattern!r})",),
            "(item.name, item.description)", CATALOG_SCHEMA, max_rows,
        )
    if kind == "list_functions":
        _only(operation, {"db_name", "pattern"})
        database = (
            _metadata_name(operation.db_name, "database name")
            if operation.HasField("db_name") else None
        )
        pattern = operation.pattern if operation.HasField("pattern") else None
        return _records((
            f"_database = {database!r}",
            "_query = 'SHOW FUNCTIONS'",
            "if _database is not None:\n"
            "    _query += ' IN ' + _catalog_quote(_catalog_parts(_database))",
            f"_query += {_like(pattern)!r}",
            f"_names = spark.sql(_query).limit({max_rows + 1}).collect()",
            f"if len(_names) > {max_rows}:\n"
            "    raise ValueError('Fabric result exceeds the configured row limit')",
            "_items = []",
            "for row in _names:\n"
            "    if len(row) != 1 or not isinstance(row[0], str) or not row[0]:\n"
            "        raise ValueError('Fabric catalog metadata is invalid')\n"
            "    _items.append(spark.catalog.getFunction(row[0]))",
        ), "(item.name, item.catalog, _catalog_namespace(item), item.description, "
            "item.className, item.isTemporary)", FUNCTION_SCHEMA, max_rows)
    if kind in {"current_database", "current_catalog"}:
        _only(getattr(relation.catalog, kind), set())
        method = "currentDatabase" if kind == "current_database" else "currentCatalog"
        return _scalar(
            "_catalog_current_database()" if kind == "current_database"
            else "spark.catalog.currentCatalog()",
            StructType([StructField(method, StringType())]),
            apply_default_schema=True,
            statements=(_METADATA_HELPERS,) if kind == "current_database" else (),
        )
    if kind == "set_current_database":
        selection = relation.catalog.set_current_database
        _only(selection, {"db_name"})
        database = _required(selection.db_name, "database name")
        return _scalar(
            f"spark.catalog.setCurrentDatabase({database!r})", StructType([]), database=database,
        )
    if kind == "table_exists":
        exists = relation.catalog.table_exists
        _only(exists, {"table_name", "db_name"})
        name = _required(exists.table_name, "table name")
        database = exists.db_name if exists.HasField("db_name") else None
        if database is not None:
            _required(database, "database name")
        return _scalar(
            f"spark.catalog.tableExists({name!r}, dbName={database!r})",
            StructType([StructField("tableExists", BooleanType())]),
            apply_default_schema=True,
        )
    listing_source: tuple[str, ...]
    if kind == "list_databases":
        listing = relation.catalog.list_databases
        _only(listing, {"pattern"})
        pattern = listing.pattern if listing.HasField("pattern") else None
        query = "SHOW SCHEMAS" + _like(pattern)
        listing_source = (
            f"_items = spark.sql({query!r}).limit({max_rows + 1}).collect()",
        )
        rows_source = (
            "_rows = []",
            "for item in _items:\n"
            "    if len(item) != 1:\n"
            "        raise ValueError('Fabric catalog namespace metadata is invalid')\n"
            "    metadata = _catalog_database(item[0])\n"
            "    if _catalog_parts(item[0]) != _catalog_parts(metadata['Namespace Name']):\n"
            "        raise ValueError('Fabric catalog namespace metadata is invalid')\n"
            "    _rows.append((metadata['Namespace Name'], metadata['Catalog Name'], "
            "metadata.get('Comment'),\n"
            "                  metadata['Location']))",
        )
        schema = DATABASE_SCHEMA
    elif kind == "list_tables":
        tables = relation.catalog.list_tables
        _only(tables, {"db_name", "pattern"})
        database = tables.db_name if tables.HasField("db_name") else default_schema
        pattern = tables.pattern if tables.HasField("pattern") else None
        listing_source = (
            f"_database = {database!r}",
            "_query = 'SHOW TABLES'",
            "if _database is not None:\n"
            "    _query += ' IN ' + _catalog_quote(_catalog_parts(_database))",
            f"_query += {_like(pattern)!r}",
            f"_items = spark.sql(_query).limit({max_rows + 1}).collect()",
        )
        rows_source = (
            "_rows = []",
            "for item in _items:\n"
            "    if (len(item) != 3 or not isinstance(item[0], str)\n"
            "            or not isinstance(item[1], str) or not item[1]\n"
            "            or type(item[2]) is not bool or '${' in item[1]):\n"
            "        raise ValueError('Fabric catalog namespace metadata is invalid')\n"
            "    parts = _catalog_parts(item[0]) if item[0] else []\n"
            "    metadata = spark.catalog.getTable(_catalog_quote(parts + [item[1]]))\n"
            "    if metadata.name != item[1] or metadata.isTemporary != item[2]:\n"
            "        raise ValueError('Fabric catalog namespace metadata is invalid')\n"
            "    _rows.append((item[1], metadata.catalog, parts, metadata.description,\n"
            "                  metadata.tableType, item[2]))",
        )
        schema = TABLE_SCHEMA
    statements = (
        _METADATA_HELPERS,
        "from pyspark.sql.types import StructType",
        *listing_source,
        f"if len(_items) > {max_rows}:\n"
        "    raise ValueError('Fabric result exceeds the configured row limit')",
        *rows_source,
        f"_schema = StructType.fromJson(json.loads({schema.json()!r}))",
        "_df0 = spark.createDataFrame(_rows, schema=_schema)",
        "del _items",
    )
    return _finish(statements)


def compile_namespace_sql(query: str) -> CatalogPlan | None:
    """Recognize only USE and plain CREATE SCHEMA/DATABASE [IF NOT EXISTS].

    Non-namespace statements belong to the separate SELECT/write validators.
    Namespace options outside this subset fail before any statement is submitted.
    """
    if not isinstance(query, str) or not query.strip() or len(query.encode("utf-8")) > 256_000:
        raise UnsupportedOperationError("Supply one SQL statement within the 256 KB limit.")
    try:
        tokens = sqlglot.Dialect.get_or_raise("spark").tokenize(query)
        words = [token.text.upper() for token in tokens[:2]]
        if words[:1] != ["USE"] and words not in (
            ["CREATE", "SCHEMA"], ["CREATE", "DATABASE"],
        ):
            return None
        statements = sqlglot.parse(query, read="spark", error_level=ErrorLevel.RAISE)
    except (SqlglotError, RecursionError):
        raise UnsupportedOperationError("Unsupported Spark SQL syntax.") from None
    if len(statements) != 1:
        raise UnsupportedOperationError("Supply exactly one SQL statement.")
    root = statements[0]
    database = None
    if isinstance(root, exp.Use):
        kind = root.args.get("kind")
        if kind is not None and kind.name.upper() not in {"SCHEMA", "DATABASE"}:
            raise UnsupportedOperationError("Only USE database/schema is supported.")
        allowed = {"this", "kind"}
    elif isinstance(root, exp.Create) and root.args.get("kind") in {"SCHEMA", "DATABASE"}:
        allowed = {"this", "kind", "exists"}
    else:
        raise UnsupportedOperationError("Unsupported namespace SQL syntax.")
    if any(value for key, value in root.args.items() if key not in allowed):
        raise UnsupportedOperationError("Unsupported namespace SQL options.")
    target = root.this
    if (
        not isinstance(target, exp.Table) or not target.parts
        or any(not isinstance(part, exp.Identifier) or not part.name for part in target.parts)
        or any(value for key, value in target.args.items() if key not in {"this", "db", "catalog"})
        or any("\x00" in part.name for part in target.parts)
    ):
        raise UnsupportedOperationError("A named database/schema is required.")
    if isinstance(root, exp.Use):
        database = target.sql(dialect="spark")
    return _finish(
        (f"_df0 = spark.sql({query!r})",), database=database, write=True,
    )
