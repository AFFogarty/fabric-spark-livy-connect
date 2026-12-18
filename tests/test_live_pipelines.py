"""Opt-in Spark Declarative Pipelines against Fabric (allow_pipelines=True).

Creates only UUID-named objects: one schema, tables and views in it and in the default
schema, one materialized lake view and one ``Files/`` folder for pipeline storage and a
Delta sink. Teardown removes exactly those names with an independent client. The
console-script case starts its own Fabric session in a child process.
"""

import os
import shutil
import subprocess
import sys
import time
from collections.abc import Iterator
from contextlib import ExitStack
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from dotenv import dotenv_values
from pyspark.errors import PySparkException

from fabric.spark.livy.connect import FabricSparkSession
from fabric.spark.livy.connect.auth import create_credential
from fabric.spark.livy.connect.config import FabricConfig
from fabric.spark.livy.connect.livy import LivyClient
from fabric.spark.livy.connect.pipeline_cli import run_pipeline
from fabric.spark.livy.connect.writes import CompiledWrite

pytestmark = pytest.mark.skipif(
    os.getenv("FABRIC_CONNECT_LIVE_PIPELINE_TESTS") != "1",
    reason=(
        "Set FABRIC_CONNECT_LIVE_PIPELINE_TESTS=1 to authorize disposable Fabric "
        "declarative pipeline runs."
    ),
)


@dataclass
class PipelineTarget:
    spark: FabricSparkSession
    options: dict[str, Any]
    hex: str = field(default_factory=lambda: uuid4().hex[:12])
    tables: list[str] = field(default_factory=list)
    views: list[str] = field(default_factory=list)
    lake_views: list[str] = field(default_factory=list)
    streaming_tables: list[str] = field(default_factory=list)

    @property
    def schema(self) -> str:
        return f"fabric_connect_sdp_{self.hex}"

    @property
    def folder(self) -> str:
        return f"Files/fabric_connect_pipeline_{self.hex}"

    @property
    def source(self) -> str:
        return f"dbo.fabric_connect_sdp_src_{self.hex}"

    def name(self, label: str, schema: str = "dbo", *, view: bool = False) -> str:
        name = f"fabric_connect_sdp_{label}_{self.hex}"
        (self.views if view else self.tables).append(f"{schema}.{name}")
        return name

    def session(self, **options: Any) -> FabricSparkSession:
        return FabricSparkSession(**{**self.options, **options})


def _settings() -> dict[str, str | None]:
    values = dotenv_values(Path(__file__).resolve().parents[1] / ".env")
    return {
        key: os.getenv(key) or values.get(key)
        for key in ("FABRIC_WORKSPACE_ID", "FABRIC_LAKEHOUSE_ID", "FABRIC_ENVIRONMENT_ID")
    }


@pytest.fixture(scope="module")
def target() -> Iterator[PipelineTarget]:
    settings = _settings()
    workspace, lakehouse = settings["FABRIC_WORKSPACE_ID"], settings["FABRIC_LAKEHOUSE_ID"]
    if not workspace or not lakehouse:
        pytest.fail("Live pipelines require FABRIC_WORKSPACE_ID and FABRIC_LAKEHOUSE_ID.")
    options: dict[str, Any] = {
        "livy_client": os.getenv("FABRIC_CONNECT_LIVE_LIVY_CLIENT", "sdk"),
        "workspace_id": workspace, "lakehouse_id": lakehouse,
        "environment_id": settings["FABRIC_ENVIRONMENT_ID"] or None,
        "authentication": "azure-cli", "livy_session_reuse": False,
        "allow_pipelines": True, "allow_python_udfs": True,
    }
    config = FabricConfig(
        livy_client=options["livy_client"], workspace_id=workspace, lakehouse_id=lakehouse,
        environment_id=options["environment_id"], livy_session_reuse=False,
    )
    resource: PipelineTarget | None = None
    try:
        with FabricSparkSession(**options) as spark:
            resource = PipelineTarget(spark, options)
            spark.sql(f"CREATE SCHEMA IF NOT EXISTS {resource.schema}").collect()
            resource.tables.append(resource.source)
            spark.createDataFrame(
                [(i, i * 10) for i in range(6)], "id BIGINT, v BIGINT",
            ).write.format("delta").mode("overwrite").saveAsTable(resource.source)
            yield resource
    finally:
        if resource is not None:
            with ExitStack() as stack:
                credential = create_credential("azure-cli", None, None)
                stack.callback(credential.close)
                backend = LivyClient(config, credential, scopes=credential.scopes)
                stack.callback(backend.close)
                cleanup = [
                    f"spark.sql('DROP MATERIALIZED LAKE VIEW IF EXISTS {name}').collect()"
                    for name in resource.lake_views
                ]
                cleanup += [f"spark.sql('DROP VIEW IF EXISTS {name}').collect()"
                            for name in resource.views]
                cleanup += [
                    line for name in resource.tables for line in (
                        f"spark.sql('DROP TABLE IF EXISTS {name}').collect()",
                        f"if spark.catalog.tableExists({name!r}):",
                        "    raise RuntimeError('Test table cleanup did not complete')",
                    )
                ]
                cleanup += [
                    f"spark.sql('DROP SCHEMA IF EXISTS {resource.schema} CASCADE').collect()",
                    "from notebookutils import fs as _test_fs",
                    "import time as _test_time",
                ]
                # Fabric rejects SQL drops of Kafka streaming tables; the catalog follows
                # the table folder.
                cleanup += [
                    line for name in resource.streaming_tables for line in (
                        f"if _test_fs.exists('Tables/dbo/{name}'):",
                        f"    _test_fs.rm('Tables/dbo/{name}', True)",
                        "for _test_attempt in range(24):",
                        f"    if not spark.sql(\"SHOW TABLES IN dbo LIKE '{name}'\").collect():",
                        "        break",
                        "    _test_time.sleep(5)",
                        "else:",
                        "    raise RuntimeError('Streaming table cleanup did not complete')",
                    )
                ]
                cleanup += [
                    f"if _test_fs.exists({resource.folder!r}):",
                    f"    _test_fs.rm({resource.folder!r}, True)",
                    f"if _test_fs.exists({resource.folder!r}):",
                    "    raise RuntimeError('Test folder cleanup did not complete')",
                ]
                backend.execute_write(CompiledWrite(tuple(cleanup)))


def _project(
    root: Path, target: PipelineTarget, sql: str | None = None, python: str | None = None,
) -> Path:
    (root / "transformations").mkdir(parents=True)
    if sql is not None:
        (root / "transformations" / "pipeline.sql").write_text(sql, encoding="utf-8")
    if python is not None:
        (root / "transformations" / "definitions.py").write_text(python, encoding="utf-8")
    (root / "spark-pipeline.yml").write_text(
        f"name: live\nstorage: {target.folder}/{root.name}\ndatabase: dbo\n"
        "libraries:\n  - glob:\n      include: transformations/**\n",
        encoding="utf-8",
    )
    return root / "spark-pipeline.yml"


def _rows(spark: FabricSparkSession, name: str) -> list[tuple[Any, ...]]:
    return sorted(tuple(row) for row in spark.table(name).collect())


def _operations(spark: FabricSparkSession, name: str) -> list[tuple[int, str]]:
    history = spark.sql(f"DESCRIBE HISTORY {name}").collect()
    return sorted((int(row["version"]), str(row["operation"])) for row in history)


def test_live_sql_pipeline_spans_schemas_views_and_refreshes_in_place(
    target: PipelineTarget, tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    spark, schema = target.spark, target.schema
    events, summary, even = target.name("events"), target.name("summary", schema), target.name(
        "even",
    )
    late, view = target.name("late", schema), target.name("summary_view", schema, view=True)
    spec = _project(tmp_path / "sql", target, f"""
SET spark.sql.shuffle.partitions = 4;
CREATE STREAMING TABLE {events} AS SELECT id, v FROM STREAM({target.source});
USE SCHEMA {schema};
CREATE MATERIALIZED VIEW {summary} AS SELECT count(*) AS n, sum(v) AS total FROM dbo.{events};
CREATE VIEW {view} AS SELECT n FROM {summary};
CREATE TEMPORARY VIEW recent_{target.hex} AS SELECT id, v FROM STREAM({target.source}) WHERE id > 2;
CREATE STREAMING TABLE {late};
CREATE FLOW to_late_{target.hex} AS INSERT INTO {late} BY NAME
SELECT id, v FROM STREAM(recent_{target.hex});
SET CATALOG spark_catalog;
USE DATABASE dbo;
CREATE MATERIALIZED VIEW {even} AS SELECT id, v FROM {target.source} WHERE id % 2 = 0;
""")
    run_pipeline(spark, spec, dry=True)
    run_pipeline(spark, spec)
    printed = capsys.readouterr().out
    assert f"Flow {schema}.{summary} has COMPLETED." in printed
    assert "Run is COMPLETED." in printed
    assert _rows(spark, f"dbo.{events}") == [(i, i * 10) for i in range(6)]
    assert _rows(spark, f"{schema}.{summary}") == [(6, 150)]
    assert _rows(spark, f"dbo.{even}") == [(0, 0), (2, 20), (4, 40)]
    assert _rows(spark, f"{schema}.{late}") == [(3, 30), (4, 40), (5, 50)]
    listed = {(item.name, item.tableType) for item in spark.catalog.listTables(schema)}
    assert (view, "VIEW") in listed
    assert _rows(spark, f"{schema}.{view}") == [(6,)]
    created = _operations(spark, f"{schema}.{summary}")

    spark.createDataFrame([(100, 1000)], "id BIGINT, v BIGINT").write.mode("append").saveAsTable(
        target.source,
    )
    run_pipeline(spark, spec)
    assert len(_rows(spark, f"dbo.{events}")) == 7
    assert _rows(spark, f"{schema}.{summary}") == [(7, 1150)]
    refreshed = _operations(spark, f"{schema}.{summary}")
    # Refreshed in place: the original versions remain and the engine's TRUNCATE ran.
    assert refreshed[:len(created)] == created and "TRUNCATE" in {op for _, op in refreshed}
    run_pipeline(spark, spec, full_refresh=[f"dbo.{events}"])
    assert len(_rows(spark, f"dbo.{events}")) == 7
    assert "TRUNCATE" in {op for _, op in _operations(spark, f"dbo.{events}")}
    run_pipeline(spark, spec, full_refresh_all=True)
    assert _rows(spark, f"{schema}.{summary}") == [(7, 1150)]


def test_live_python_pipeline_with_udf_sql_views_flows_and_sink(
    target: PipelineTarget, tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    spark, schema = target.spark, target.schema
    doubled, stream = target.name("py_doubled", schema), target.name("py_stream")
    from_view, appended = target.name("py_from_view"), target.name("py_appended", schema)
    spec = _project(tmp_path / "python", target, python=f"""
from pyspark import pipelines as dp
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import LongType

spark = SparkSession.active()
double = F.udf(lambda x: x * 2, LongType())


@dp.materialized_view(name="{schema}.{doubled}")
def py_doubled():
    return spark.read.table("{target.source}").select("id", double("v").alias("v2"))


@dp.table(name="{stream}")
def py_stream():
    return spark.sql("SELECT id, v FROM STREAM({target.source}) WHERE id >= 3")


@dp.temporary_view(name="py_tv_{target.hex}")
def py_tv():
    return spark.read.table("{schema}.{doubled}").where("v2 > 40")


@dp.materialized_view(name="{from_view}")
def py_from_view():
    return spark.read.table("py_tv_{target.hex}")


dp.create_streaming_table("{schema}.{appended}")


@dp.append_flow(target="{schema}.{appended}")
def append_small():
    return spark.readStream.table("{target.source}").where("id < 2")


dp.create_sink("py_sink_{target.hex}", format="delta",
               options={{"path": "{target.folder}/sink"}})


@dp.append_flow(target="py_sink_{target.hex}")
def to_sink():
    return spark.readStream.table("{target.source}")
""")
    run_pipeline(spark, spec)
    printed = capsys.readouterr().out
    assert "Run is COMPLETED." in printed and "Flow to_sink has COMPLETED." in printed
    rows = _rows(spark, f"{schema}.{doubled}")
    assert [(item[0], item[1]) for item in rows][:3] == [(0, 0), (1, 20), (2, 40)]
    assert [item[0] for item in _rows(spark, f"dbo.{stream}")][:3] == [3, 4, 5]
    assert [item[0] for item in _rows(spark, f"dbo.{from_view}")][:3] == [3, 4, 5]
    assert [item[0] for item in _rows(spark, f"{schema}.{appended}")] == [0, 1]


def test_live_failures_are_sanitized_unless_full_detail_is_requested(
    target: PipelineTarget, tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    hidden = f"hidden_column_{target.hex}"
    spec = _project(tmp_path / "broken", target, (
        f"CREATE MATERIALIZED VIEW {target.name('broken')} AS "
        f"SELECT {hidden} FROM {target.source};"
    ))
    with pytest.raises(PySparkException, match="UNRESOLVED_COLUMN") as sanitized:
        run_pipeline(target.spark, spec)
    printed = capsys.readouterr().out
    assert hidden not in str(sanitized.value) and hidden not in printed
    with target.session(pipeline_error_detail="full") as spark:
        with pytest.raises(PySparkException) as full:
            run_pipeline(spark, spec)
        assert hidden in str(full.value) + capsys.readouterr().out
        valid = _project(tmp_path / "valid", target, (
            f"CREATE MATERIALIZED VIEW {target.name('valid')} AS SELECT 1 AS id;"
        ))
        run_pipeline(spark, valid, dry=True)


def test_live_ctrl_c_stops_the_run_and_keeps_the_session_usable(
    target: PipelineTarget, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import pyspark.pipelines.spark_connect_pipeline as client

    slow = target.name("slow")
    spec = _project(tmp_path / "slow", target, python=f"""
import time

from pyspark import pipelines as dp
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import LongType

spark = SparkSession.active()
sleepy = F.udf(lambda x: (time.sleep(90), x)[1], LongType())


@dp.table(name="{slow}")
def slow():
    return spark.readStream.table("{target.source}").select(sleepy("id").alias("id"))
""")
    original = client.handle_pipeline_events
    seen: list[float] = []

    def interrupt_when_running(results: Iterator[Any]) -> None:
        for result in results:
            event = result.get("pipeline_event_result")
            if event is not None and slow in event.event.message and "RUNNING" in (
                event.event.message
            ):
                seen.append(time.monotonic())
                raise KeyboardInterrupt

    monkeypatch.setattr(client, "handle_pipeline_events", interrupt_when_running)
    with pytest.raises(KeyboardInterrupt):
        run_pipeline(target.spark, spec)
    stopped = time.monotonic() - seen[0]
    monkeypatch.setattr(client, "handle_pipeline_events", original)
    assert stopped < 60
    assert target.spark.sql("SELECT 1 AS one").collect()[0]["one"] == 1
    run_pipeline(target.spark, spec, dry=True)


def test_live_console_script_runs_with_its_own_session(
    target: PipelineTarget, tmp_path: Path,
) -> None:
    produced = target.name("cli")
    spec = _project(tmp_path / "cli", target, (
        f"CREATE MATERIALIZED VIEW {produced} AS SELECT count(*) AS n FROM {target.source};"
    ))
    command = shutil.which("spark-pipelines", path=str(Path(sys.executable).parent))
    launcher = [command] if command else [sys.executable, "-m",
                                          "fabric.spark.livy.connect.pipeline_cli"]
    environment = {
        **os.environ, "FABRIC_WORKSPACE_ID": target.options["workspace_id"],
        "FABRIC_LAKEHOUSE_ID": target.options["lakehouse_id"],
    }
    for arguments in (["dry-run"], ["run"]):
        completed = subprocess.run(
            [*launcher, *arguments], cwd=spec.parent, env=environment, capture_output=True,
            text=True, timeout=1500, check=False,
        )
        assert completed.returncode == 0, completed.stderr[-2000:]
        assert "Run is COMPLETED." in completed.stdout
    assert _rows(target.spark, f"dbo.{produced}")[0][0] >= 6


def test_live_lake_views_and_fabric_streaming_tables_route_to_fabric_in_normal_mode(
    target: PipelineTarget,
) -> None:
    spark = target.spark
    lake_view = f"{target.schema}.fabric_connect_mlv_{target.hex}"
    target.lake_views.append(lake_view)
    spark.sql(
        f"CREATE MATERIALIZED LAKE VIEW IF NOT EXISTS {lake_view} AS "
        f"SELECT count(*) AS n FROM {target.source}"
    ).collect()
    assert spark.table(lake_view).collect()[0]["n"] >= 6
    # Without allow_fabric_streaming_tables, a well-formed Fabric streaming table is
    # rejected locally as before; nothing reaches Fabric and no ingestion job starts.
    kafka = target.name("kafka")
    with pytest.raises(PySparkException, match="SQL STREAM relations are not supported"):
        spark.sql(
            f"CREATE STREAMING TABLE dbo.{kafka} TBLPROPERTIES ('refresh_mode' = "
            "'APPEND_ONLY') AS SELECT * FROM STREAM KAFKA_ENDPOINT OPTIONS ('connectionId' = "
            f"'{uuid4()}', 'subscribe' = 'orders', 'format' = 'json')"
        )
    with pytest.raises(PySparkException, match="Unsupported SQL command"):
        spark.sql(f"REFRESH STREAMING TABLE dbo.{kafka}")
    assert not spark.catalog.tableExists(f"dbo.{kafka}")
    with pytest.raises(PySparkException, match="run only inside a pipeline"):
        spark.sql(f"CREATE STREAMING TABLE st_{target.hex} AS SELECT * FROM STREAM(src)")
    assert spark.sql("SELECT 2 AS two").collect()[0]["two"] == 2
    # Opted in: the grammar still rejects inline credentials locally, and Fabric (not the
    # connector grammar) answers that the table does not exist. A failed eager write
    # ends that client by design, so it runs in its own session.
    with target.session(allow_fabric_streaming_tables=True) as other:
        with pytest.raises(PySparkException, match="Fabric connection") as rejected:
            other.sql(
                f"CREATE STREAMING TABLE dbo.{kafka} AS SELECT * FROM "
                "STREAM KAFKA_ENDPOINT OPTIONS ('connectionId' = "
                "'00000000-0000-4000-8000-000000000000', 'sasl.jaas.config' = 'live-secret')"
            )
        assert "live-secret" not in str(rejected.value)
        with pytest.raises(PySparkException) as missing:
            other.sql(f"REFRESH STREAMING TABLE dbo.fabric_connect_missing_{target.hex}")
        assert "Fabric streaming table SQL" not in str(missing.value)
    # Opted in, a well-formed CREATE reaches Fabric, which cannot resolve an unknown
    # connection. Only Fabric's MLV_STREAMING_* condition reaches the error. A draft
    # table may remain that SQL cannot drop; teardown deletes its folder.
    draft = f"fabric_connect_sdp_st_{target.hex}"
    target.streaming_tables.append(draft)
    with target.session(allow_fabric_streaming_tables=True) as third:
        with pytest.raises(PySparkException, match=r"\[MLV_STREAMING_[A-Z_]+\]") as failed:
            third.sql(
                f"CREATE STREAMING TABLE dbo.{draft} TBLPROPERTIES ('refresh_mode' = "
                "'APPEND_ONLY') AS SELECT * FROM STREAM KAFKA_ENDPOINT OPTIONS ("
                f"'connectionId' = '{uuid4()}', 'subscribe' = 'orders', 'format' = 'json')"
            )
        assert "orders" not in str(failed.value)
