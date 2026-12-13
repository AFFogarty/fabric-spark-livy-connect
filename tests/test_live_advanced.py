"""Bounded, opt-in state/Python/stateless-ML execution on disposable generated data.

Run with FABRIC_CONNECT_LIVE_ADVANCED_TESTS=1:
  .\\.venv\\Scripts\\python.exe -m pytest tests\\test_live_advanced.py -v -s
Uses azure-cli and existing FABRIC_WORKSPACE_ID/LAKEHOUSE_ID/ENVIRONMENT_ID settings.
Only authorized fixtures read .env. No uploads, installs, tables, or user data.
HC additionally needs FABRIC_CONNECT_LIVE_ADVANCED_HC_TESTS=1. Durable checkpoint
uses an approved UUID-named test directory under the default lakehouse Files.
FABRIC_CONNECT_LIVE_ADVANCED_CHECKPOINT_TEST_ROOT optionally overrides its parent
with a dedicated abfss/hdfs/s3a test directory. Only the UUID child is removed.
Python cases skip on incompatible preflight versions, never turn execution errors
into passes/skips. Driver versions are reported without configuration or secrets.
"""

import importlib
import json
import os
import re
import sys
from collections.abc import Callable, Iterator
from contextlib import ExitStack, contextmanager
from pathlib import Path
from textwrap import dedent
from typing import Any
from urllib.parse import unquote, urlsplit
from uuid import uuid4

import pytest
from dotenv import dotenv_values
from pyspark import StorageLevel
from pyspark.errors import PySparkException
from pyspark.ml.feature import Binarizer, RegexTokenizer, StopWordsRemover, Tokenizer
from pyspark.sql.connect import functions as F
from pyspark.sql.functions import PandasUDFType
from pyspark.sql.types import LongType

from fabric.spark.livy.connect import FabricSparkSession
from fabric.spark.livy.connect.auth import create_credential
from fabric.spark.livy.connect.config import FabricConfig
from fabric.spark.livy.connect.livy import LivyClient
from fabric.spark.livy.connect.python_execution import PYTHON_CONTROLLED_ERRORS

_AUTHORIZATION = "FABRIC_CONNECT_LIVE_ADVANCED_TESTS"
_CHECKPOINT_ROOT = "FABRIC_CONNECT_LIVE_ADVANCED_CHECKPOINT_TEST_ROOT"
pytestmark = pytest.mark.skipif(
    os.getenv(_AUTHORIZATION) != "1",
    reason=f"Set {_AUTHORIZATION}=1 to authorize disposable live advanced checks.",
)


@pytest.fixture(scope="module")
def advanced_settings() -> dict[str, str | None]:
    if os.getenv(_AUTHORIZATION) != "1":
        pytest.skip(f"Live authorization requires {_AUTHORIZATION}=1.")
    values = dotenv_values(Path(__file__).resolve().parents[1] / ".env")
    settings = {
        key: os.getenv(key) or values.get(key)
        for key in (
            "FABRIC_WORKSPACE_ID", "FABRIC_LAKEHOUSE_ID", "FABRIC_ENVIRONMENT_ID",
            _CHECKPOINT_ROOT,
        )
    }
    if not settings["FABRIC_WORKSPACE_ID"] or not settings["FABRIC_LAKEHOUSE_ID"]:
        pytest.fail("Advanced checks require FABRIC_WORKSPACE_ID and FABRIC_LAKEHOUSE_ID.")
    return settings


def _connection(settings: dict[str, str | None]) -> dict[str, Any]:
    return {
        "livy_client": os.getenv("FABRIC_CONNECT_LIVE_LIVY_CLIENT", "sdk"),
        "workspace_id": settings["FABRIC_WORKSPACE_ID"],
        "lakehouse_id": settings["FABRIC_LAKEHOUSE_ID"],
        "environment_id": settings["FABRIC_ENVIRONMENT_ID"],
        "livy_session_reuse": False,
        "execution_timeout": 180,
        "max_result_rows": 100,
        "max_result_bytes": 262_144,
    }


@pytest.mark.parametrize("mode", ["classic", "hc", "helper"])
def test_live_analysis_error_recovery(advanced_settings, mode: str) -> None:
    from pyspark.sql import functions as public_functions

    if mode == "hc" and os.getenv("FABRIC_CONNECT_LIVE_ADVANCED_HC_TESTS") != "1":
        pytest.skip("HC recovery requires FABRIC_CONNECT_LIVE_ADVANCED_HC_TESTS=1.")
    with FabricSparkSession(
        **_connection(advanced_settings), authentication="azure-cli",
        high_concurrency=mode == "hc", debugger_safe=mode == "helper",
    ) as spark:
        assert [
            row[0] for row in spark.range(3).select(public_functions.col("id") + 1).collect()
        ] == [1, 2, 3]
        assert spark.range(3).agg(public_functions.sum("id")).first()[0] == 3
        missing = "fabric_connect_missing_" + uuid4().hex
        with pytest.raises(PySparkException, match="TABLE_OR_VIEW_NOT_FOUND") as caught:
            spark.sql(f"SELECT * FROM {missing}").collect()
        assert missing not in str(caught.value)
        assert spark.sql("SELECT 1 AS recovered").first().recovered == 1
        with pytest.raises(PySparkException, match="TABLE_OR_VIEW_NOT_FOUND"):
            spark.sql(f"DESCRIBE TABLE {missing}").collect()
        assert spark.sql("SELECT 2 AS recovered").first().recovered == 2
        with pytest.raises(PySparkException, match="allow_python_udfs=True"):
            spark.udf.register("echo", lambda value: value, "string")


@contextmanager
def _backend(settings: dict[str, str | None]) -> Iterator[LivyClient]:
    with ExitStack() as stack:
        credential = create_credential("azure-cli", None, None)
        stack.callback(credential.close)
        backend = LivyClient(
            FabricConfig(**_connection(settings)), credential, scopes=credential.scopes,
        )
        stack.callback(backend.close)
        yield backend


def _execute_json(backend: LivyClient, code: str, expression: str) -> Any:
    def build(nonce: str) -> str:
        return (
            "import json\n" + dedent(code)
            + f"\nprint('FABRIC_ADVANCED_{nonce}:' + json.dumps({expression}))"
        )

    def decode(text: str, nonce: str) -> Any:
        prefix = f"FABRIC_ADVANCED_{nonce}:"
        results = [line[len(prefix):] for line in text.splitlines() if line.startswith(prefix)]
        if len(results) != 1:
            raise AssertionError("Expected exactly one bounded advanced-test result.")
        return json.loads(results[0])

    return backend._execute(build, decode)


def _version(module: str) -> str | None:
    try:
        value = str(importlib.import_module(module).__version__)
    except ImportError:
        return None
    return value if re.fullmatch(r"[0-9][0-9A-Za-z.+_-]{0,79}", value) else "unknown"


@pytest.fixture(scope="module")
def advanced_runtime(advanced_settings: dict[str, str | None]) -> dict[str, Any]:
    # Ordinary generated Livy code: no client closures need decoding for preflight.
    code = """
        import importlib, inspect, re, sys
        from pyspark.sql import DataFrame
        def _advanced_version(name):
            try:
                value = str(importlib.import_module(name).__version__)
            except ImportError:
                return None
            return value if re.fullmatch(r'[0-9][0-9A-Za-z.+_-]{0,79}', value) else 'unknown'
        _advanced_runtime = {
            'spark': spark.version,
            'python': '.'.join(map(str, sys.version_info[:3])),
            'pyspark': _advanced_version('pyspark'),
            'cloudpickle': _advanced_version('pyspark.cloudpickle'),
            'pandas': _advanced_version('pandas'),
            'pyarrow': _advanced_version('pyarrow'),
            'local_checkpoint_storage_level':
                'storageLevel' in inspect.signature(DataFrame.localCheckpoint).parameters,
        }
    """
    with _backend(advanced_settings) as backend:
        remote = _execute_json(backend, code, "_advanced_runtime")
    local = {
        "python": ".".join(map(str, sys.version_info[:3])),
        "pyspark": _version("pyspark"),
        "cloudpickle": _version("pyspark.cloudpickle"),
        "pandas": _version("pandas"),
        "pyarrow": _version("pyarrow"),
    }
    report = {"client": local, "remote_driver": remote}
    print("Advanced runtime preflight: " + json.dumps(report, sort_keys=True))
    return report


def _major_minor(value: str | None) -> tuple[int, int]:
    match = re.match(r"^(\d+)\.(\d+)", value or "")
    return (int(match[1]), int(match[2])) if match else (-1, -1)


def _require_python(runtime: dict[str, Any], *, vectorized: bool) -> None:
    local, remote = runtime["client"], runtime["remote_driver"]
    reasons = []
    if _major_minor(local["python"]) != _major_minor(remote["python"]):
        reasons.append(f"Python client={local['python']}, remote={remote['python']} must match")
    if _major_minor(remote["pyspark"]) != (4, 1):
        reasons.append(f"remote PySpark={remote['pyspark']} requires 4.1.x (Fabric Runtime 2.0)")
    if _major_minor(remote["spark"]) != (4, 1):
        reasons.append(f"remote Spark={remote['spark']} requires 4.1.x (Fabric Runtime 2.0)")
    if not local["cloudpickle"] or local["cloudpickle"] != remote["cloudpickle"]:
        reasons.append(
            f"bundled cloudpickle client={local['cloudpickle']}, "
            f"remote={remote['cloudpickle']} must match",
        )
    if vectorized:
        for side, versions in (("client", local), ("remote", remote)):
            for name, minimum in (("pandas", (2, 2)), ("pyarrow", (15, 0))):
                if _major_minor(versions[name]) < minimum:
                    reasons.append(
                        f"{side} {name}={versions[name]} requires >= {minimum[0]}.{minimum[1]}",
                    )
    if reasons:
        pytest.skip("Python execution prerequisites incompatible: " + "; ".join(reasons))


@pytest.fixture(scope="module")
def advanced_session(
    advanced_settings: dict[str, str | None], advanced_runtime: dict[str, Any],
) -> Iterator[Callable[..., Any]]:
    current: FabricSparkSession | None = None
    current_mode: str | None = None

    @contextmanager
    def session(mode: str = "classic") -> Iterator[FabricSparkSession]:
        nonlocal current, current_mode
        if current is not None and current_mode != mode:
            old, current = current, None
            old.stop()
        created = current is None
        if current is None:
            options = _connection(advanced_settings)
            if mode == "hc":
                options.update(
                    high_concurrency=True,
                    session_tag="fabric-connect-advanced-" + uuid4().hex,
                )
            current = FabricSparkSession(
                **options, authentication="azure-cli", debugger_safe=False,
                allow_python_udfs=mode == "python",
            )
            current_mode = mode
        try:
            if created and mode == "python":
                current.conf.set("spark.sql.shuffle.partitions", "2")
            yield current
        except BaseException:
            # Do not carry a possibly unusable client into another case.
            failed, current = current, None
            failed.__exit__(*sys.exc_info())
            raise

    try:
        yield session
    finally:
        if current is not None:
            current.stop()


@pytest.mark.parametrize("operation", ["cache", "persist"])
def test_live_classic_cache_storage_and_unpersist(advanced_session, operation: str) -> None:
    with advanced_session() as spark:
        frame = spark.range(0, 4, numPartitions=1)
        assert frame.storageLevel == StorageLevel.NONE
        level = (
            StorageLevel.MEMORY_AND_DISK_DESER if operation == "cache" else StorageLevel.DISK_ONLY
        )
        cached = frame.cache() if operation == "cache" else frame.persist(level)
        assert cached is frame
        assert frame.storageLevel == level
        assert [r.id for r in frame.orderBy("id").collect()] == [0, 1, 2, 3]
        assert [
            r.next for r in frame.selectExpr("id + 10 AS next").orderBy("next").collect()
        ] == [10, 11, 12, 13]
        assert frame.unpersist(blocking=True) is frame
        assert frame.storageLevel == StorageLevel.NONE
        assert [r.id for r in frame.orderBy("id").collect()] == [0, 1, 2, 3]


@pytest.mark.parametrize("eager", [True, False], ids=["eager", "lazy"])
def test_live_classic_local_checkpoint(advanced_session, eager: bool) -> None:
    with advanced_session() as spark:
        source = spark.range(0, 4, numPartitions=1).selectExpr("id", "id * id AS square")
        saved = source.localCheckpoint(eager=eager)
        assert [tuple(r) for r in saved.orderBy("id").collect()] == [
            (0, 0), (1, 1), (2, 4), (3, 9),
        ]
        assert saved.where("id >= 2").agg(F.sum("square").alias("total")).first().total == 13


def test_live_local_checkpoint_explicit_storage(advanced_session, advanced_runtime) -> None:
    if not advanced_runtime["remote_driver"]["local_checkpoint_storage_level"]:
        pytest.skip("Remote DataFrame.localCheckpoint lacks the storageLevel parameter.")
    with advanced_session() as spark:
        saved = spark.range(0, 3, numPartitions=1).localCheckpoint(
            eager=True, storageLevel=StorageLevel.DISK_ONLY,
        )
        assert [r.id for r in saved.orderBy("id").collect()] == [0, 1, 2]


def test_live_ml_tokenizer_remover_composition_and_defaults(advanced_session) -> None:
    with advanced_session() as spark:
        source = spark.sql(
            "SELECT * FROM VALUES (1, 'The QUICK fox'), (2, 'A small dog') AS t(id, text)"
        )
        tokenizer = Tokenizer(inputCol="text")
        tokens = tokenizer.transform(source)
        output = tokenizer.getOutputCol()
        assert output == tokenizer.uid + "__output"
        assert [tuple(r) for r in tokens.select("id", output).orderBy("id").collect()] == [
            (1, ["the", "quick", "fox"]), (2, ["a", "small", "dog"]),
        ]
        remover = StopWordsRemover(inputCol=output, outputCol="filtered")
        defaults = StopWordsRemover.loadDefaultStopWords("english")
        assert {"the", "a", "and"}.issubset(defaults)
        assert remover.getStopWords() == defaults
        assert isinstance(remover.getLocale(), str) and remover.getLocale()
        filtered = remover.transform(tokens).select("id", "filtered").orderBy("id")
        assert [tuple(r) for r in filtered.collect()] == [
            (1, ["quick", "fox"]), (2, ["small", "dog"]),
        ]


def test_live_ml_regex_tokenizer(advanced_session) -> None:
    with advanced_session() as spark:
        source = spark.sql("SELECT 'Hi, A SPARK-42 test!' AS text")
        result = RegexTokenizer(
            inputCol="text", outputCol="words", pattern=r"\W+", minTokenLength=2,
            toLowercase=True, gaps=True,
        ).transform(source)
        assert result.select("words").first().words == ["hi", "spark", "42", "test"]


def test_live_ml_binarizer_scalar_and_multicolumn(advanced_session) -> None:
    with advanced_session() as spark:
        source = spark.range(0, 3, numPartitions=1).selectExpr(
            "id", "cast(id as double) AS x", "cast(2 - id as double) AS y",
        )
        single = Binarizer(inputCol="x", outputCol="above", threshold=1.0).transform(source)
        assert [r.above for r in single.orderBy("id").collect()] == [0.0, 0.0, 1.0]
        multiple = Binarizer(
            inputCols=["x", "y"], outputCols=["bx", "by"], thresholds=[0.0, 1.0],
        ).transform(source)
        assert [tuple(r) for r in multiple.select("id", "bx", "by").orderBy("id").collect()] == [
            (0, 0.0, 1.0), (1, 1.0, 0.0), (2, 1.0, 0.0),
        ]


@pytest.mark.parametrize("arrow", [False, True], ids=["ordinary", "arrow"])
def test_live_scalar_python(advanced_session, advanced_runtime, arrow: bool) -> None:
    _require_python(advanced_runtime, vectorized=arrow)
    with advanced_session("python") as spark:
        increment = F.udf(
            lambda value: None if value is None else value + 10,
            returnType=LongType(), useArrow=arrow,
        )
        source = spark.sql(
            "SELECT * FROM VALUES (0, CAST(NULL AS BIGINT)), (1, CAST(1 AS BIGINT)), "
            "(2, CAST(3 AS BIGINT)) AS t(seq, value)"
        )
        result = source.select("seq", increment("value").alias("value")).orderBy("seq")
        assert [tuple(r) for r in result.collect()] == [(0, None), (1, 11), (2, 13)]


def test_live_registered_scalar_python(advanced_session, advanced_runtime) -> None:
    _require_python(advanced_runtime, vectorized=False)
    with advanced_session("python") as spark:
        name = "fabric_connect_advanced_" + uuid4().hex
        udf = F.udf(lambda value: value * 3, returnType=LongType(), useArrow=False)
        spark.udf.register(name, udf)
        # Registration belongs to this adapter session and is removed on session close.
        assert spark.sql(f"SELECT {name}(CAST(7 AS BIGINT)) AS value").first().value == 21
        assert [
            r.value for r in spark.range(0, 3, numPartitions=1).select(
                F.call_udf(name, F.col("id")).alias("value"),
            ).orderBy("value").collect()
        ] == [0, 3, 6]
        echo_name = "fabric_connect_echo_" + uuid4().hex
        spark.udf.register(echo_name, lambda value: value, "string")
        assert spark.sql(f"SELECT {echo_name}('echo') AS value").first().value == "echo"


@pytest.mark.parametrize("iterator", [False, True], ids=["scalar", "iterator"])
def test_live_pandas_udf(advanced_session, advanced_runtime, iterator: bool) -> None:
    _require_python(advanced_runtime, vectorized=True)
    with advanced_session("python") as spark:
        def scalar(series):
            return series * 2 + 1

        def batches(series_iterator):
            for series in series_iterator:
                yield series * 2 + 1

        udf = F.pandas_udf(
            batches if iterator else scalar, returnType=LongType(),
            functionType=PandasUDFType.SCALAR_ITER if iterator else PandasUDFType.SCALAR,
        )
        result = spark.range(0, 4, numPartitions=1).select(udf("id").alias("value"))
        assert [r.value for r in result.orderBy("value").collect()] == [1, 3, 5, 7]


@pytest.mark.parametrize("arrow", [False, True], ids=["pandas", "arrow"])
def test_live_map_batches(advanced_session, advanced_runtime, arrow: bool) -> None:
    _require_python(advanced_runtime, vectorized=True)
    with advanced_session("python") as spark:
        def pandas_batches(batches):
            for batch in batches:
                yield batch.assign(id=batch["id"] + 10)

        def arrow_batches(batches):
            import pyarrow as pa
            for batch in batches:
                yield pa.RecordBatch.from_arrays(
                    [pa.array([value + 10 for value in batch.column(0).to_pylist()])], ["id"],
                )

        source = spark.range(0, 4, numPartitions=1)
        result = (
            source.mapInArrow(arrow_batches, "id long") if arrow
            else source.mapInPandas(pandas_batches, "id long")
        )
        assert [r.id for r in result.orderBy("id").collect()] == [10, 11, 12, 13]


@pytest.mark.parametrize("arrow", [False, True], ids=["pandas", "arrow"])
def test_live_grouped_python(advanced_session, advanced_runtime, arrow: bool) -> None:
    _require_python(advanced_runtime, vectorized=True)
    with advanced_session("python") as spark:
        def pandas_group(key, frame):
            import pandas as pd
            return pd.DataFrame({"key": [int(key[0])], "total": [int(frame["id"].sum())]})

        def arrow_group(key, table):
            import pyarrow as pa
            return pa.table({"key": [int(key[0])], "total": [sum(table["id"].to_pylist())]})

        grouped = spark.range(0, 4, numPartitions=1).selectExpr(
            "id", "id % 2 AS key",
        ).groupBy("key")
        result = (
            grouped.applyInArrow(arrow_group, "key long, total long") if arrow
            else grouped.applyInPandas(pandas_group, "key long, total long")
        )
        assert [tuple(r) for r in result.orderBy("key").collect()] == [(0, 2), (1, 4)]


@pytest.mark.parametrize("arrow", [False, True], ids=["pandas", "arrow"])
def test_live_cogrouped_python(advanced_session, advanced_runtime, arrow: bool) -> None:
    _require_python(advanced_runtime, vectorized=True)
    with advanced_session("python") as spark:
        def pandas_cogroup(key, left, right):
            import pandas as pd
            total = int(left["value"].sum()) + int(right["value"].sum())
            return pd.DataFrame({"key": [int(key[0])], "total": [total]})

        def arrow_cogroup(key, left, right):
            import pyarrow as pa
            total = sum(left["value"].to_pylist()) + sum(right["value"].to_pylist())
            return pa.table({"key": [int(key[0])], "total": [total]})

        left = spark.sql("SELECT * FROM VALUES (0L, 1L), (1L, 2L) AS t(key, value)")
        right = spark.sql("SELECT * FROM VALUES (1L, 10L), (2L, 20L) AS t(key, value)")
        grouped = left.groupBy("key").cogroup(right.groupBy("key"))
        result = (
            grouped.applyInArrow(arrow_cogroup, "key long, total long") if arrow
            else grouped.applyInPandas(pandas_cogroup, "key long, total long")
        )
        assert [tuple(r) for r in result.orderBy("key").collect()] == [
            (0, 1), (1, 12), (2, 20),
        ]


@pytest.mark.skipif(
    os.getenv("FABRIC_CONNECT_LIVE_ADVANCED_HC_TESTS") != "1",
    reason="Set FABRIC_CONNECT_LIVE_ADVANCED_HC_TESTS=1 for the separate owned HC allocation.",
)
def test_live_hc_local_checkpoint(advanced_session) -> None:
    with advanced_session("hc") as spark:
        saved = spark.range(0, 3, numPartitions=1).localCheckpoint(eager=True)
        assert [tuple(r) for r in saved.selectExpr(
            "id", "id + 5 AS shifted",
        ).orderBy("id").collect()] == [(0, 5), (1, 6), (2, 7)]


@pytest.fixture
def durable_checkpoint_session(advanced_settings) -> Iterator[FabricSparkSession]:
    config = FabricConfig(**_connection(advanced_settings))
    root = advanced_settings[_CHECKPOINT_ROOT]
    if not root:
        root = (
            f"abfss://{config.workspace_id}@onelake.dfs.fabric.microsoft.com/"
            f"{config.lakehouse_id}/Files"
        )
    parsed = urlsplit(root)
    if (
        parsed.scheme not in {"abfss", "hdfs", "s3a"} or not parsed.netloc
        or parsed.query or parsed.fragment or not parsed.path.strip("/")
        or any(part in {".", ".."} for part in unquote(parsed.path).split("/"))
        or any(ord(char) < 32 for char in root)
    ):
        pytest.fail(f"{_CHECKPOINT_ROOT} must be a dedicated absolute, credential-free test URI.")
    leaf = "fabric_connect_checkpoint_" + uuid4().hex
    owned = root.rstrip("/") + "/" + leaf
    assert urlsplit(owned).path.rsplit("/", 1)[1] == leaf
    try:
        with FabricSparkSession(
            **_connection(advanced_settings), authentication="azure-cli",
            debugger_safe=False, checkpoint_storage_root=owned,
        ) as spark:
            yield spark
    finally:
        # A failed checkpoint may poison its Livy client. Cleanup uses an independent one.
        with _backend(advanced_settings) as backend:
            code = f"""
                from notebookutils import fs as _advanced_fs
                if _advanced_fs.exists({owned!r}):
                    _advanced_fs.rm({owned!r}, True)
                if _advanced_fs.exists({owned!r}):
                    raise RuntimeError('Owned advanced checkpoint cleanup did not complete')
            """
            assert _execute_json(backend, code, "True") is True


def test_live_durable_checkpoint(durable_checkpoint_session) -> None:
    spark = durable_checkpoint_session
    source = spark.range(0, 4, numPartitions=1).selectExpr("id", "id + 7 AS value").cache()
    saved = source.checkpoint(eager=True)
    source.unpersist(blocking=True)
    assert [tuple(r) for r in saved.orderBy("id").collect()] == [
        (0, 7), (1, 8), (2, 9), (3, 10),
    ]
    assert saved.agg(F.sum("value").alias("total")).first().total == 34


def test_live_incompatible_python_runtime_fails_with_actionable_error(
    advanced_session, advanced_runtime,
) -> None:
    local, remote = advanced_runtime["client"], advanced_runtime["remote_driver"]
    if _major_minor(local["python"]) != _major_minor(remote["python"]):
        marker = "Fabric Python UDF Python version mismatch"
    elif _major_minor(remote["pyspark"]) != (4, 1):
        marker = "Fabric Python UDF PySpark compatibility mismatch"
    elif local["cloudpickle"] != remote["cloudpickle"]:
        marker = "Fabric Python UDF cloudpickle compatibility mismatch"
    else:
        pytest.skip("This target satisfies the Python runtime compatibility profile.")
    with pytest.raises(PySparkException, match=re.escape(PYTHON_CONTROLLED_ERRORS[marker])):
        with advanced_session("python") as spark:
            increment = F.udf(lambda value: value + 1, returnType=LongType(), useArrow=False)
            spark.range(1).select(increment("id")).collect()
