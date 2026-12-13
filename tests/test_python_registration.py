import io
import threading
from contextlib import redirect_stdout
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from pyspark import cloudpickle
from pyspark.errors import PySparkException
from pyspark.sql.connect import functions as F
from pyspark.sql.connect.proto import base_pb2 as pb
from pyspark.sql.connect.proto import commands_pb2 as commands
from pyspark.sql.connect.session import SparkSession
from pyspark.sql.types import LongType
from test_bridge import LAKEHOUSE, WORKSPACE
from test_bridge_analytics import AnalyticsBackend
from test_livy import Response, ready
from test_livy import setup as setup
from test_python_execution import function, project

from fabric.spark.livy.connect.bridge import LocalBridge
from fabric.spark.livy.connect.config import FabricConfig
from fabric.spark.livy.connect.dataframe import compile_python_udf_registration
from fabric.spark.livy.connect.errors import FabricLivyError, FabricPythonError
from fabric.spark.livy.connect.livy import LivyClient


class Backend(AnalyticsBackend):
    def __init__(self):
        super().__init__()
        self.registrations = []
        self.writes = []
        self.error = None

    def register_python_function(self, name, plan):
        if self.error:
            raise self.error
        self.registrations.append((name, plan))

    def execute_write(self, command):
        self.writes.append(command)


@pytest.fixture
def registered(monkeypatch):
    monkeypatch.setattr(SparkSession, "_default_session", None)
    monkeypatch.setattr(SparkSession, "_active_session", threading.local())
    backend = Backend()
    bridge = LocalBridge(backend, FabricConfig(WORKSPACE, LAKEHOUSE, allow_python_udfs=True))
    spark = SparkSession(bridge.connection)
    SparkSession._set_default_and_active_session(spark)
    try:
        yield spark, backend, bridge
    finally:
        spark.stop()
        bridge.close()


def test_standard_registration_and_registered_calls_in_views_and_writes(registered):
    spark, backend, bridge = registered
    spark.udf.register("owned_increment", lambda value: value + 1, LongType())
    assert [name for name, _ in backend.registrations] == ["owned_increment"]
    assert bridge._service.registered_python_udfs == {"owned_increment"}
    frame = spark.range(2).select(F.call_udf("owned_increment", F.col("id")))
    frame.collect()
    assert "owned_increment" in "\n".join(backend.plans[-1].statements)
    frame.createOrReplaceTempView("owned_view")
    frame.write.mode("error").saveAsTable("owned_table")


def test_registration_failure_does_not_publish_local_name(registered):
    spark, backend, bridge = registered
    backend.error = FabricLivyError("Registration failed.")
    with pytest.raises(PySparkException, match="Registration failed"):
        spark.udf.register("owned_increment", lambda value: value + 1, LongType())
    assert bridge._service.registered_python_udfs == set()


def test_registration_names_and_quota_are_validated_before_backend(registered):
    spark, backend, bridge = registered
    with pytest.raises(PySparkException, match="unqualified identifier"):
        spark.udf.register("schema.name", lambda value: value, LongType())
    assert not backend.registrations
    bridge._service.config = replace(bridge._service.config, max_remote_objects=1)
    spark.udf.register("first", lambda value: value, LongType())
    spark.udf.register("first", lambda value: value + 1, LongType())
    with pytest.raises(PySparkException, match="function limit"):
        spark.udf.register("second", lambda value: value, LongType())
    assert len(backend.registrations) == 2


def test_client_debugging_flag_is_local_and_read_only(registered):
    spark, backend, _ = registered
    assert spark.conf.get("spark.python.sql.dataFrameDebugging.enabled", "true") == "false"
    assert not backend.config_calls
    with pytest.raises(PySparkException, match="Unsupported|allowlisted"):
        spark.conf.set("spark.python.sql.dataFrameDebugging.enabled", True)


@pytest.mark.parametrize("extra", [0, 1])
def test_configured_large_python_budget_through_real_grpc(extra):
    limit = 2 * 1024 * 1024
    backend = Backend()
    bridge = LocalBridge(backend, FabricConfig(
        WORKSPACE, LAKEHOUSE, allow_python_udfs=True, max_python_udf_bytes=limit,
    ))
    spark = SparkSession(bridge.connection)
    plan = pb.Plan(root=project(function(command=b"x" * (limit + extra))))
    try:
        if extra:
            with pytest.raises(PySparkException, match="max_python_udf_bytes"):
                spark.client.to_table(plan, {})
            assert not backend.plans
        else:
            spark.client.to_table(plan, {})
            assert len(backend.plans) == 1
            assert backend.plans[0].runtime_compatibility
    finally:
        spark.stop()
        bridge.close()


def remote(spark):
    def execute(transport):
        output = io.StringIO()
        try:
            with redirect_stdout(output):
                exec(compile(transport.last_code, "<simulated-remote>", "exec"), {"spark": spark})
        except ValueError as error:
            return Response({
                "state": "available",
                "output": {"status": "error", "ename": "ValueError", "evalue": str(error)},
            })
        return Response({
            "state": "available",
            "output": {"status": "ok", "data": {"text/plain": output.getvalue()}},
        })
    return execute


def registration():
    return compile_python_udf_registration(
        commands.Command(register_function=function(
            command=cloudpickle.dumps((lambda value: value + 1, LongType())),
        )), allow_python_udfs=True,
    )


def test_existing_function_is_not_overwritten_or_deserialized(setup, monkeypatch):
    spark = SimpleNamespace(catalog=SimpleNamespace(functionExists=lambda name: True))
    loads = Mock(side_effect=AssertionError("Must not unpickle before collision check"))
    monkeypatch.setattr("pyspark.cloudpickle.loads", loads)
    client = LivyClient(replace(setup.config, allow_python_udfs=True), setup.credential)
    ready(setup, remote(spark))
    with pytest.raises(FabricPythonError, match="pre-existing remote function"):
        client.register_python_function("increment", registration())
    loads.assert_not_called()
    assert not client._owned_functions
    assert client._failed


def test_successful_registration_is_owned_and_cleanup_drops_only_owned_name(setup, monkeypatch):
    registered = []
    dropped = []
    spark = SimpleNamespace(
        catalog=SimpleNamespace(functionExists=lambda name: False),
        udf=SimpleNamespace(register=lambda name, udf: registered.append(name)),
        sql=lambda query: dropped.append(query) or SimpleNamespace(collect=lambda: []),
    )
    monkeypatch.setattr("pyspark.sql.udf._create_udf", lambda *a, **k: object())
    client = LivyClient(replace(setup.config, allow_python_udfs=True), setup.credential)
    ready(setup, remote(spark))
    client.register_python_function("increment", registration())
    assert registered == ["increment"]
    assert client._owned_functions == {"increment"}
    assert client._state_touched
    assert setup.transport.events == []
    setup.transport.events.extend([Response({"id": 1}), remote(spark), Response({}, 204)])
    client.close()
    assert dropped == ["DROP TEMPORARY FUNCTION IF EXISTS `increment`"]
    assert not client._owned_functions
    assert setup.transport.methods() == ["POST", "GET", "POST", "GET", "POST", "GET", "DELETE"]
