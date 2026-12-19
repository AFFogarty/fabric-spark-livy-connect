"""Fabric streaming tables (normal mode): validated locally, run by Fabric, never logged.

The grammar follows Fabric's StreamingSqlParser ATN (Fabric Runtime 2.0); the accepted
statements below are forms Fabric's own session parser accepted in parse-only probes.
"""

import ast
import json
import re
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
from pyspark.errors import PySparkException
from pyspark.sql.connect.proto import base_pb2 as pb
from pyspark.sql.connect.session import SparkSession
from pyspark.sql.types import StructType
from test_catalog_namespace import NamespaceSpark, connection
from test_livy import setup as setup
from test_livy_analytics import Frame

from fabric.spark.livy.connect.adapter_logging import AdapterLog, redact_sql
from fabric.spark.livy.connect.bridge import LocalBridge
from fabric.spark.livy.connect.errors import UnsupportedOperationError
from fabric.spark.livy.connect.lifecycle import compile_lifecycle_sql
from fabric.spark.livy.connect.materialized_views import compile_materialized_view_sql
from fabric.spark.livy.connect.streaming_tables import (
    compile_streaming_table_sql,
    is_streaming_table_sql,
)

CONNECTION = "9a3bd0fe-3a2c-4c2e-9d47-41fdbd6a2a11"
SOURCE = (
    f"FROM STREAM KAFKA_ENDPOINT OPTIONS ('connectionId' = '{CONNECTION}', "
    "'subscribe' = 'orders', 'format' = 'json')"
)
SUPPORTED = [
    f"CREATE STREAMING TABLE t TBLPROPERTIES ('refresh_mode' = 'APPEND_ONLY') AS SELECT * {SOURCE}",
    "CREATE OR REPLACE STREAMING TABLE bronze.orders TBLPROPERTIES ("
    "'refresh_mode' = 'APPEND_ONLY', 'schema_mode' = 'DYNAMIC', 'sync_mode' = 'CONTINUOUS') "
    f"AS SELECT CAST(value AS STRING) AS v {SOURCE}",
    "CREATE STREAMING TABLE IF NOT EXISTS lake.dbo.orders (v STRING) "
    f"TBLPROPERTIES (refresh_mode = 'APPEND_ONLY') AS SELECT v {SOURCE} WHERE v IS NOT NULL",
    "create streaming table t tblproperties ('refresh_mode' = 'APPEND_ONLY') as select * "
    f"from stream kafka_endpoint options (connectionId = '{CONNECTION}', subscribe = 'o', "
    "format = 'json', startingOffsets = 'earliest', maxOffsetsPerTrigger = 1000);",
    "REFRESH STREAMING TABLE bronze.orders",
    "/* c */ REFRESH STREAMING TABLE t;",
]
SECRET = "SECRET-sasl-4242"


@pytest.mark.parametrize("query", SUPPORTED)
def test_fabric_forms_are_preserved_for_eager_execution(query: str) -> None:
    preview = compile_streaming_table_sql(query)
    assert preview is not None and preview.statements == ()
    assert preview.result == f"spark.sql({query!r})"
    calls: list[str] = []
    ast.parse(preview.result)
    eval(preview.result, {"spark": type("S", (), {"sql": lambda self, q: calls.append(q)})()})
    assert calls == [query]
    assert compile_lifecycle_sql(query) is None and compile_materialized_view_sql(query) is None


@pytest.mark.parametrize("query", [
    "", "SELECT 1", "CREATE STREAMING TABLE st AS SELECT * FROM STREAM(src)",
    "CREATE STREAMING TABLE st", "CREATE TABLE kafka AS SELECT 1",
    "CREATE MATERIALIZED LAKE VIEW v AS SELECT 1", "REFRESH TABLE t",
])
def test_pipeline_and_other_statements_are_not_claimed(query: str) -> None:
    assert not is_streaming_table_sql(query) and compile_streaming_table_sql(query) is None


@pytest.mark.parametrize(("query", "message"), [
    (f"CREATE STREAMING TABLE t USING KAFKA OPTIONS ('kafka.sasl.jaas.config' = '{SECRET}')",
     "malformed"),
    ("CREATE STREAMING TABLE t TBLPROPERTIES ('refresh_mode' = 'APPEND_ONLY') AS SELECT * "
     f"FROM STREAM KAFKA_ENDPOINT OPTIONS ('connectionId' = '{CONNECTION}', "
     f"'kafka.sasl.jaas.config' = '{SECRET}')", "credentials come from the Fabric connection"),
    ("CREATE STREAMING TABLE t AS SELECT * FROM STREAM KAFKA_ENDPOINT OPTIONS "
     f"('connectionId' = '{SECRET}', 'subscribe' = 'o')", "UUID of a Fabric connection"),
    (f"CREATE OR REPLACE STREAMING TABLE IF NOT EXISTS t AS SELECT * {SOURCE}",
     "cannot be combined"),
    (f"CREATE STREAMING TABLE t TBLPROPERTIES ('{SECRET}' = 'x') AS SELECT * {SOURCE}",
     "Unsupported or duplicate"),
    (f"CREATE STREAMING TABLE t AS SELECT * FROM kafka_endpoint WHERE x = '{SECRET}'",
     "FROM STREAM KAFKA_ENDPOINT OPTIONS"),
    (f"CREATE STREAMING TABLE t AS SELECT (SELECT 1 FROM x; DROP TABLE y) {SOURCE}", "."),
    (f"CREATE STREAMING TABLE t AS SELECT * {SOURCE} ; DROP TABLE x", "one SELECT"),
    ("REFRESH STREAMING TABLE t FULL", "malformed"),
    (f"CREATE STREAMING TABLE t AS SELECT '{SECRET}${{x}}' {SOURCE}", "variable substitution"),
])
def test_rejections_never_echo_option_values(query: str, message: str) -> None:
    with pytest.raises(UnsupportedOperationError, match=message) as error:
        compile_streaming_table_sql(query)
    assert SECRET not in str(error.value) and CONNECTION not in str(error.value)


@pytest.mark.parametrize(("text", "expected"), [
    (f"CREATE STREAMING TABLE t AS SELECT * FROM STREAM KAFKA_ENDPOINT OPTIONS ("
     f"'a' = '{SECRET}', 'b' = 'x)y') WHERE c = 1",
     "CREATE STREAMING TABLE t AS SELECT * FROM STREAM KAFKA_ENDPOINT OPTIONS [REDACTED]"),
    (f"spark.sql(\"KAFKA options ('k' = 'it\\\\'s {SECRET}') OPTIONS ('k2' = '{SECRET}'\")",
     "spark.sql(\"KAFKA options [REDACTED]"),
    (f"OPTIONS ('{SECRET}')", f"OPTIONS ('{SECRET}')"),
    (f"spark.read.options(k='{SECRET}') KAFKA", "spark.read.options [REDACTED]"),
    ("SELECT token, secret_count FROM t WHERE n = 1",) * 2,
])
def test_kafka_text_is_redacted_from_its_first_options(text: str, expected: str) -> None:
    assert redact_sql(text) == expected


KAFKA_HEAD = "CREATE STREAMING TABLE t AS SELECT * FROM STREAM KAFKA_ENDPOINT "
JAAS = (
    "org.apache.kafka.common.security.plain.PlainLoginModule required "
    f'username="u" password="{SECRET}";'
)


@pytest.mark.parametrize("text", [
    f"{KAFKA_HEAD}OPTIONS /**/ ('kafka.sasl.jaas.config' = '{SECRET}')",
    f"{KAFKA_HEAD}OPTIONS--x\n('kafka.sasl.jaas.config' = '{SECRET}')",
    f"{KAFKA_HEAD}OPTIONS /*+ hint */ ('k' = '{SECRET}')",
    f"{KAFKA_HEAD}OPTIONS /* a /* nested */ b */ ('k' = '{SECRET}')",
    f"{KAFKA_HEAD}OPTIONS\t\r\n\t('k'\n=\n'{SECRET}')",
    f"{KAFKA_HEAD}options ('k' = '{SECRET}')",
    f"{KAFKA_HEAD.lower()}OpTiOnS('k'='{SECRET}')",
    f"{KAFKA_HEAD}OPTIONS (\"kafka.sasl.jaas.config\" = \"{SECRET}\")",
    f"{KAFKA_HEAD}OPTIONS (`kafka.sasl.jaas.config` = '{SECRET}')",
    f"{KAFKA_HEAD}OPTIONS (kafka.sasl.jaas.config '{SECRET}')",
    f"{KAFKA_HEAD}OPTIONS ('kafka.sasl.jaas.config' = 'it''s' '{SECRET}')",
    f"{KAFKA_HEAD}OPTIONS ('kafka.sasl.jaas.config' = '{SECRET}",
    f"CREATE STREAMING TABLE t AS SELECT * FROM STREAM /* OPTIONS */ KAFKA_ENDPOINT "
    f"OPTIONS ('k' = '{SECRET}')",
    f"spark.readStream.format('kafka').option('kafka.sasl.jaas.config', '{JAAS}')",
    f"spark.readStream.format('KAFKA').options(**{{'kafka.sasl.jaas.config': '{SECRET}'}})",
    f"_result = spark.sql({KAFKA_HEAD + 'OPTIONS /**/ (' + repr(SECRET) + ')'!r})",
])
def test_kafka_options_never_survive_comments_hints_quotes_or_case(text: str) -> None:
    redacted = redact_sql(text)
    assert SECRET not in redacted and "[REDACTED]" in redacted


@pytest.mark.parametrize("text", [
    f"CREATE TABLE t USING jdbc OPTIONS (password '{SECRET}', user 'u')",
    f"CREATE TABLE t USING jdbc OPTIONS ('Password' /* c */ = '{SECRET}')",
    f"SET spark.hadoop.fs.azure.account.key.secret = '{SECRET}'",
    f"SELECT * FROM t WHERE sas_token = \"{SECRET}\"",
    f"spark.read.option(\"client.credential\", \"{SECRET}\")",
    f"x = 'jaas: {JAAS}'",
    f"spark.conf.set('fs.secret.value', {SECRET!r})",
    "SELECT * FROM t WHERE api_token = 4242424242",
])
def test_sensitive_values_are_redacted_without_kafka(text: str) -> None:
    redacted = redact_sql(text)
    assert SECRET not in redacted and "4242424242" not in redacted
    assert "[REDACTED]" in redacted


def test_redaction_covers_generated_code_literals() -> None:
    query = (f"CREATE STREAMING TABLE t AS SELECT * FROM STREAM KAFKA_ENDPOINT OPTIONS ("
             f"'a' = 'it''s (\"{SECRET}\")', 'b' = '{SECRET}') WHERE x = ')'")
    for text in (query, repr(query), f"_result = spark.sql({query!r})"):
        redacted = redact_sql(text)
        assert SECRET not in redacted and "[REDACTED]" in redacted


def test_adapter_logs_never_contain_kafka_options(tmp_path: Path) -> None:
    query = SUPPORTED[0].replace("'orders'", f"'{SECRET}'")
    plan = pb.Plan()
    plan.command.sql_command.input.sql.query = query
    hidden = (
        f"{KAFKA_HEAD}OPTIONS /**/ ('connectionId' = '{CONNECTION}', "
        f"'kafka.sasl.jaas.config' = '{SECRET}')"
    )
    commented = pb.Plan()
    commented.command.sql_command.input.sql.query = hidden
    read = pb.Plan()
    read.root.read.data_source.format = "kafka"
    read.root.read.data_source.options["kafka.sasl.jaas.config"] = JAAS
    read.root.read.data_source.options["subscribe"] = "orders"
    parameterized = pb.Plan()
    parameterized.root.sql.query = "SELECT * FROM t WHERE k = :password"
    parameterized.root.sql.args["password"].string = SECRET
    log = AdapterLog(tmp_path)
    with log.operation("session", "operation"):
        for item in (plan, commented, read, parameterized):
            log.logical_plan(item)
        log.livy_code(f"_result = spark.sql({query!r})", query)
        log.livy_code(f"_result = spark.sql({hidden!r})", hidden)
    text = "".join(path.read_text(encoding="utf-8") for path in tmp_path.glob("*.jsonl"))
    assert SECRET not in text and CONNECTION not in text
    entries = [json.loads(line) for line in text.splitlines()]
    assert entries[0]["plan"]["command"]["sql_command"]["input"]["sql"]["query"].endswith(
        "OPTIONS [REDACTED]",
    )
    options = entries[2]["plan"]["root"]["read"]["data_source"]["options"]
    assert options == {"kafka.sasl.jaas.config": "[REDACTED]", "subscribe": "[REDACTED]"}


OPAQUE = "opaque-value-9137"
PEM = (
    "-----BEGIN PRIVATE KEY-----\nMIIEvQIBADANBgkqhkiG9w0BAQEFAASC" + OPAQUE
    + "\n-----END PRIVATE KEY-----"
)


def _kafka_plans(source: str) -> dict[str, pb.Plan]:
    options = {
        "kafka.ssl.keystore.key": PEM, "kafka.ssl.truststore.password": OPAQUE,
        "custom.setting": OPAQUE, "subscribe": OPAQUE,
    }
    read = pb.Plan()
    read.root.read.data_source.format = source
    read.root.read.data_source.options.update(options)
    write = pb.Plan()
    write.command.write_operation.input.sql.query = "SELECT 1"
    write.command.write_operation.source = source
    write.command.write_operation.options.update(options)
    stream = pb.Plan()
    stream.command.write_stream_operation_start.input.sql.query = "SELECT 1"
    stream.command.write_stream_operation_start.format = source
    stream.command.write_stream_operation_start.options.update(options)
    return {"read": read, "write": write, "stream": stream}


@pytest.mark.parametrize("source", ["kafka", "KaFkA"])
def test_logged_kafka_plans_blank_every_option_value(tmp_path: Path, source: str) -> None:
    log = AdapterLog(tmp_path)
    with log.operation("session", "operation"):
        for plan in _kafka_plans(source).values():
            log.logical_plan(plan)
    text = "".join(path.read_text(encoding="utf-8") for path in tmp_path.glob("*.jsonl"))
    assert OPAQUE not in text and "BEGIN PRIVATE KEY" not in text
    read, write, stream = (json.loads(line)["plan"] for line in text.splitlines())
    blank = dict.fromkeys(_kafka_plans(source)["read"].root.read.data_source.options,
                          "[REDACTED]")
    assert read["root"]["read"]["data_source"]["options"] == blank
    assert write["command"]["write_operation"]["options"] == blank
    assert stream["command"]["write_stream_operation_start"]["options"] == blank
    assert read["root"]["read"]["data_source"]["format"] == source


def test_logged_plans_blank_pem_and_keystore_material_under_any_format(tmp_path: Path) -> None:
    plan = pb.Plan()
    plan.root.read.data_source.format = "parquet"
    plan.root.read.data_source.options.update({
        "note": PEM, "spark.ssl.keyStore": OPAQUE, "client.certificate": OPAQUE,
        "mergeSchema": "true",
    })
    log = AdapterLog(tmp_path)
    with log.operation("session", "operation"):
        log.logical_plan(plan)
        log.livy_code(f"spark.conf.set('opaque.setting', {PEM!r})")
    text = "".join(path.read_text(encoding="utf-8") for path in tmp_path.glob("*.jsonl"))
    assert OPAQUE not in text and "BEGIN PRIVATE KEY" not in text
    options = json.loads(text.splitlines()[0])["plan"]["root"]["read"]["data_source"]["options"]
    assert options == {
        "note": "[REDACTED]", "spark.ssl.keyStore": "[REDACTED]",
        "client.certificate": "[REDACTED]", "mergeSchema": "true",
    }


@pytest.mark.parametrize("query", [
    f"{KAFKA_HEAD}OPTIONS /**/ ('connectionId' = '{CONNECTION}', "
    f"'kafka.sasl.jaas.config' = '{SECRET}')",
    f"{KAFKA_HEAD}OPTIONS--x\n('kafka.sasl.jaas.config' = '{SECRET}')",
    f"{KAFKA_HEAD}OPTIONS (\"KAFKA.SASL.JAAS.CONFIG\" = '{SECRET}')",
])
def test_grammar_errors_never_echo_hidden_kafka_options(query: str) -> None:
    with pytest.raises(UnsupportedOperationError) as error:
        compile_streaming_table_sql(query)
    assert SECRET not in str(error.value) and CONNECTION not in str(error.value)


class StreamingTableSpark(NamespaceSpark):
    def sql(self, query: str) -> Any:
        if "STREAMING" in query.upper() or "LAKE VIEW" in query.upper():
            self.calls.append(("sql", query))
            return Frame(StructType([]), [])
        return super().sql(query)


@pytest.mark.parametrize("pipelines", [False, True])
def test_normal_mode_routes_to_fabric_alongside_materialized_lake_views(
    setup: Any, pipelines: bool,
) -> None:
    remote = StreamingTableSpark()
    mlv = "CREATE MATERIALIZED LAKE VIEW IF NOT EXISTS silver.v AS SELECT 1 AS a"
    with connection(
        setup, remote, 9, allow_pipelines=pipelines, allow_fabric_streaming_tables=True,
    ) as spark:
        for query in (SUPPORTED[1], mlv, SUPPORTED[4]):
            assert spark.sql(query).collect() == []
        if pipelines:
            with pytest.raises(PySparkException, match="run only inside a pipeline"):
                spark.sql("CREATE STREAMING TABLE st AS SELECT * FROM STREAM(src)")
    assert [query for _, query in remote.calls] == [SUPPORTED[1], mlv, SUPPORTED[4]]


def test_grammar_rejections_happen_before_livy(setup: Any) -> None:
    setup.config = replace(setup.config, allow_fabric_streaming_tables=True)
    bridge = LocalBridge(setup.client, setup.config)
    spark = SparkSession(bridge.connection)
    try:
        with pytest.raises(PySparkException, match="Fabric connection") as error:
            spark.sql(
                "CREATE STREAMING TABLE t AS SELECT * FROM STREAM KAFKA_ENDPOINT OPTIONS ("
                f"'connectionId' = '{CONNECTION}', 'sasl.jaas.config' = '{SECRET}')"
            )
        assert SECRET not in str(error.value)
        assert setup.transport.calls == []
    finally:
        spark.stop()
        bridge.close()


STREAM_REJECTED = (
    "SQL STREAM relations are not supported; use spark.readStream with allow_streaming=True. "
    "Quote a table or column named stream with backticks."
)
COMMAND_REJECTED = (
    "Unsupported SQL command. Supported reads are SELECT, SHOW metadata, and DESCRIBE "
    "TABLE/HISTORY."
)
PASSTHROUGH_STREAM_REJECTED = (
    "SQL pass-through does not run SQL STREAM relations (use spark.readStream with "
    "allow_streaming=True); these stay rejected locally."
)
PASSTHROUGH_TABLE_REJECTED = "SQL pass-through does not run streaming table statements"
KAFKA_CREATE = (
    "CREATE STREAMING TABLE t TBLPROPERTIES ('refresh_mode' = 'APPEND_ONLY') AS SELECT * "
    f"FROM STREAM KAFKA_ENDPOINT OPTIONS ('connectionId' = '{CONNECTION}', 'subscribe' = "
    "'orders', 'format' = 'json', 'kafka.sasl.jaas.config' = '" + SECRET + "')"
)


@pytest.mark.parametrize("pipelines", [False, True])
@pytest.mark.parametrize("passthrough", [False, True])
def test_fabric_streaming_tables_need_their_own_opt_in(
    setup: Any, pipelines: bool, passthrough: bool,
) -> None:
    """Without allow_fabric_streaming_tables, every form is rejected as it was before."""
    setup.config = replace(
        setup.config, allow_pipelines=pipelines, sql_passthrough=passthrough,
    )
    assert setup.config.allow_fabric_streaming_tables is False
    statements = {
        SUPPORTED[0]: PASSTHROUGH_STREAM_REJECTED if passthrough else STREAM_REJECTED,
        SUPPORTED[1]: PASSTHROUGH_STREAM_REJECTED if passthrough else STREAM_REJECTED,
        KAFKA_CREATE: PASSTHROUGH_STREAM_REJECTED if passthrough else STREAM_REJECTED,
        SUPPORTED[4]: PASSTHROUGH_TABLE_REJECTED if passthrough else COMMAND_REJECTED,
        "DROP STREAMING TABLE bronze.orders":
            PASSTHROUGH_TABLE_REJECTED if passthrough else COMMAND_REJECTED,
        "ALTER STREAMING TABLE t SET TBLPROPERTIES ('refresh_mode' = 'APPEND_ONLY')":
            PASSTHROUGH_TABLE_REJECTED if passthrough else COMMAND_REJECTED,
    }
    bridge = LocalBridge(setup.client, setup.config)
    spark = SparkSession(bridge.connection)
    try:
        for query, message in statements.items():
            with pytest.raises(PySparkException, match=re.escape(message)) as error:
                spark.sql(query)
            assert SECRET not in str(error.value)
        assert setup.transport.calls == []
    finally:
        spark.stop()
        bridge.close()
