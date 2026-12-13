"""Offline tests against the pinned standard Connect client and owned helpers."""

import io
from contextlib import redirect_stdout
from dataclasses import asdict
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock, patch

import pytest
from pyspark import StorageLevel
from pyspark.errors import PySparkException
from pyspark.sql.connect.proto import commands_pb2 as commands
from pyspark.sql.connect.proto.common_pb2 import StorageLevel as ProtoStorageLevel
from pyspark.sql.connect.proto.relations_pb2 import Relation
from pyspark.sql.connect.session import SparkSession

from fabric.spark.livy.connect.bridge import LocalBridge
from fabric.spark.livy.connect.config import FabricConfig
from fabric.spark.livy.connect.dataframe import DataFramePreview
from fabric.spark.livy.connect.errors import (
    FabricLivyError,
    FabricUnknownOutcomeError,
    UnsupportedOperationError,
)
from fabric.spark.livy.connect.livy import LivyClient, _HcAllocation, _HcExecution
from fabric.spark.livy.connect.process_bridge import (
    _PROTOCOL_VERSION,
    CredentialOptions,
    _decode_request,
)
from fabric.spark.livy.connect.remote_state import RemoteState, storage_tuple, validate_protocol

W = "11111111-1111-4111-8111-111111111111"
L = "22222222-2222-4222-8222-222222222222"


class Backend:
    def __init__(self) -> None:
        self.calls: list[Any] = []
        self.levels: dict[str, Any] = {}
        self.error: Exception | None = None
        self.closed = False

    def remote_state(self, action: str, obj: Any, plan: Any = None, **kwargs: Any) -> Any:
        self.calls.append((action, obj, plan, kwargs))
        if self.error:
            raise self.error
        if action == "persist":
            self.levels[obj.handle] = kwargs["level"]
        if action == "storage":
            return self.levels.get(obj.handle, (False, False, False, False, 1))
        if action in {"remove", "unpersist"}:
            self.levels.pop(obj.handle, None)
        return None

    def show_dataframe(self, plan: Any, *args: Any) -> str:
        self.calls.append(("show", plan))
        return "owned"

    def execute_write(self, plan: Any) -> None:
        self.calls.append(("write", plan))

    def get_configs(self, items: Any, **kwargs: Any) -> tuple[str, ...]:
        self.calls.append(("config", items))
        return tuple("true" for _ in items)

    def close(self) -> None:
        self.closed = True


@pytest.fixture
def connected() -> Any:
    backend = Backend()
    bridge = LocalBridge(backend, FabricConfig(W, L))
    session = SparkSession(bridge.connection)
    SparkSession._set_default_and_active_session(session)
    try:
        yield session, backend, bridge
    finally:
        session.stop()
        bridge.close()


def test_standard_client_persist_storage_unpersist_and_derived_plan(connected: Any) -> None:
    spark, backend, bridge = connected
    df = spark.range(5)
    assert df.storageLevel == StorageLevel.NONE
    assert backend.calls == []
    assert df.persist(StorageLevel.DISK_ONLY) is df
    obj = backend.calls[-1][1]
    assert df.storageLevel == StorageLevel.DISK_ONLY
    df.filter("id > 1").show()
    assert obj.variable in "\n".join(backend.calls[-1][1].statements)
    df.unpersist(blocking=True)
    assert backend.calls[-1][0] == "remove"
    assert backend.calls[-1][3]["blocking"] is True
    assert not bridge._service.remote.objects
    assert df.storageLevel == StorageLevel.NONE


def test_identical_new_plan_does_not_alias_persisted_identity(connected: Any) -> None:
    spark, backend, _ = connected
    first = spark.range(5).persist()
    second = spark.range(5)
    assert first.storageLevel == StorageLevel.MEMORY_AND_DISK_DESER
    assert second.storageLevel == StorageLevel.NONE
    assert [call[0] for call in backend.calls] == ["persist", "storage"]


@pytest.mark.parametrize("operation", ["cache", "persist", "unpersist", "storageLevel"])
def test_hc_shared_cache_apis_fail_before_backend(operation: str) -> None:
    backend = Backend()
    bridge = LocalBridge(backend, FabricConfig(W, L, high_concurrency=True))
    spark = SparkSession(bridge.connection)
    try:
        frame = spark.range(2)
        with pytest.raises(PySparkException, match="classic-session-only"):
            method = getattr(frame, operation)
            if callable(method):
                method()
        assert backend.calls == []
    finally:
        spark.stop()
        bridge.close()


@pytest.mark.parametrize("eager", [False, True])
def test_standard_client_checkpoint_handle_and_explicit_drop(connected: Any, eager: bool) -> None:
    spark, backend, bridge = connected
    df = spark.range(5).localCheckpoint(eager=eager, storageLevel=StorageLevel.DISK_ONLY)
    call = backend.calls[-1]
    assert call[0] == "checkpoint"
    assert call[3] == {
        "local": True, "eager": eager, "level": (True, False, False, False, 1),
    }
    df.show()
    assert call[1].variable in "\n".join(backend.calls[-1][1].statements)
    command = commands.Command()
    command.remove_cached_remote_relation_command.relation.CopyFrom(
        df._plan.to_proto(spark.client).root.cached_remote_relation
    )
    spark.client.execute_command(command)
    assert not bridge._service.remote.objects
    with pytest.raises(PySparkException, match="Unknown, released, or foreign"):
        df.show()
    df._plan._relation_id = None


def test_owned_handle_flows_into_write_and_view(connected: Any) -> None:
    spark, backend, _ = connected
    df = spark.range(5).localCheckpoint(eager=False)
    variable = backend.calls[-1][1].variable
    df.write.mode("overwrite").parquet("Files/owned-output")
    assert variable in "\n".join(backend.calls[-1][1].statements)
    df.createOrReplaceTempView("owned_view")
    assert variable in "\n".join(backend.calls[-1][1].statements)


def test_standard_client_finalizer_removes_owned_handle(connected: Any) -> None:
    spark, backend, bridge = connected
    df = spark.range(1).localCheckpoint()
    with patch("pyspark.sql.connect.plan.logger.warn") as warning:
        df._plan.__del__()
        df._plan.__del__()
    df._plan._relation_id = None
    assert warning.call_args is None
    assert not bridge._service.remote.objects
    assert [call[0] for call in backend.calls].count("remove") == 1


def test_missing_durable_root_rejected_before_backend(connected: Any) -> None:
    spark, backend, _ = connected
    with pytest.raises(PySparkException, match="checkpoint_storage_root"):
        spark.range(1).checkpoint()
    assert not backend.calls


def test_invalid_storage_level_rejected_without_backend(connected: Any) -> None:
    spark, backend, _ = connected
    with pytest.raises(PySparkException, match="storage level"):
        spark.range(1).persist(StorageLevel(False, True, False, False, 0))
    assert not backend.calls


@pytest.mark.parametrize("hc", [False, True])
def test_explicit_durable_root_and_hc_fail_closed(hc: bool) -> None:
    backend = Backend()
    bridge = LocalBridge(backend, FabricConfig(
        W, L, checkpoint_storage_root="abfss://container@account/path", high_concurrency=hc,
    ))
    spark = SparkSession(bridge.connection)
    SparkSession._set_default_and_active_session(spark)
    try:
        if hc:
            with pytest.raises(PySparkException, match="shared checkpoint"):
                spark.range(1).checkpoint(eager=False)
            assert not backend.calls
        else:
            df = spark.range(1).checkpoint(eager=False)
            assert backend.calls[-1][3]["eager"] is False
            assert backend.calls[-1][3]["local"] is False
            df._plan._relation_id = None
    finally:
        spark.stop()
        bridge.close()


def test_failed_persist_is_not_silently_replayed(connected: Any) -> None:
    spark, backend, _ = connected
    backend.error = FabricUnknownOutcomeError("submission unknown")
    df = spark.range(1)
    with pytest.raises(PySparkException, match="submission unknown"):
        df.cache()
    backend.error = None
    with pytest.raises(PySparkException, match="unconfirmed outcome"):
        df.cache()
    assert len(backend.calls) == 1


def test_failed_drop_keeps_tombstone(connected: Any) -> None:
    spark, backend, bridge = connected
    df = spark.range(1).cache()
    backend.error = FabricUnknownOutcomeError("cleanup unknown")
    with pytest.raises(PySparkException, match="cleanup unknown"):
        df.unpersist()
    backend.error = None
    with pytest.raises(PySparkException, match="unconfirmed outcome"):
        df.show()
    assert len(bridge._service.remote.objects) == 1


@pytest.mark.parametrize("field,value", [
    ("max_remote_objects", 0), ("max_remote_objects", True),
    ("max_remote_plan_bytes", 16_777_217), ("allow_python_udfs", 1),
    ("max_python_udf_bytes", 0), ("max_python_udf_bytes", 16_777_217),
    ("checkpoint_storage_root", "/shared"), ("checkpoint_storage_root", "abfss://a/../b"),
    ("checkpoint_storage_root", "abfss://a/b?secret=value"),
])
def test_invalid_configuration(field: str, value: Any) -> None:
    with pytest.raises(ValueError):
        FabricConfig(W, L, **{field: value})


def test_registry_capacity_owner_and_unknown_protocol() -> None:
    relation = Relation()
    relation.range.end = 5
    relation.range.step = 1
    registry = RemoteState(1, 1024)
    obj = registry.reserve(relation)
    registry.confirm(obj)
    with pytest.raises(UnsupportedOperationError, match="limit"):
        registry.reserve(relation, checkpoint=True)
    foreign = Relation()
    foreign.cached_remote_relation.relation_id = obj.handle
    with pytest.raises(UnsupportedOperationError, match="foreign"):
        RemoteState(5, 1024).resolve(foreign)
    unknown = Relation.FromString(relation.SerializeToString() + b"\xf8\x7f\x01")
    with pytest.raises(UnsupportedOperationError, match="Unknown fields"):
        validate_protocol(unknown)
    with pytest.raises(UnsupportedOperationError, match="storage level"):
        storage_tuple(ProtoStorageLevel(use_memory=True, replication=0))


def test_arrow_python_config_is_real_backend_read() -> None:
    backend = Backend()
    bridge = LocalBridge(backend, FabricConfig(W, L, allow_python_udfs=True))
    spark = SparkSession(bridge.connection)
    try:
        assert spark.conf.get("spark.sql.execution.pythonUDF.arrow.enabled") == "true"
        assert backend.calls[-1][0] == "config"
    finally:
        spark.stop()
        bridge.close()


def test_process_roundtrip_preserves_state_and_python_settings() -> None:
    config = FabricConfig(
        W, L, checkpoint_storage_root="abfss://container@host/checkpoints",
        max_remote_objects=17, max_remote_plan_bytes=8096,
        allow_python_udfs=True, max_python_udf_bytes=2048,
    )
    decoded, _, _ = _decode_request({
        "version": _PROTOCOL_VERSION, "config": asdict(config),
        "credentials": asdict(CredentialOptions()), "adapter_log_directory": None,
    })
    assert decoded == config


class FakeDF:
    def __init__(self) -> None:
        self.events: list[Any] = []
        self.storageLevel = StorageLevel.NONE
        self._jdf = SimpleNamespace(
            logicalPlan=lambda: SimpleNamespace(rdd=lambda: self),
        )

    def localCheckpoint(self, **kwargs: Any) -> "FakeDF":
        self.events.append(("local", kwargs))
        return self

    def checkpoint(self, **kwargs: Any) -> "FakeDF":
        self.events.append(("durable", kwargs))
        return self

    def persist(self, level: Any) -> "FakeDF":
        self.storageLevel = level
        self.events.append(("persist", level))
        return self

    def unpersist(self, **kwargs: Any) -> "FakeDF":
        self.events.append(("unpersist", kwargs))
        return self


def test_persist_keeps_native_plan_without_random_predicate() -> None:
    client = LivyClient(FabricConfig(W, L, livy_client="custom"), SimpleNamespace())
    obj = RemoteState(1, 1024).reserve(Relation())
    frame = FakeDF()
    namespace: dict[str, Any] = {"source": frame}

    def execute(build: Any, decode: Any, **kwargs: Any) -> Any:
        code = build("test")
        assert ".filter(" not in code
        assert "_f.rand" not in code
        output = io.StringIO()
        with redirect_stdout(output):
            exec(code, namespace)
        return decode(output.getvalue(), "test")

    client._execute = execute
    client.remote_state(
        "persist", obj, DataFramePreview((), "source"), level=(True, False, False, False, 1),
    )
    assert namespace[obj.variable] is frame
    assert frame.events == [("persist", StorageLevel.DISK_ONLY)]
    client._owned_objects.clear()
    client.close()


@pytest.mark.parametrize("hc", [False, True])
def test_classic_and_hc_local_checkpoint_helper(hc: bool) -> None:
    config = FabricConfig(W, L, livy_client="custom", high_concurrency=hc)
    client = LivyClient(config, SimpleNamespace())
    registry = RemoteState(2, 1024)
    relation = Relation()
    relation.range.end = 1
    obj = registry.reserve(relation, checkpoint=True)
    df = FakeDF()
    namespace: dict[str, Any] = {"source": df}
    codes: list[str] = []

    def execute(build: Any, decode: Any, **kwargs: Any) -> Any:
        code = build("test")
        codes.append(code)
        output = io.StringIO()
        with redirect_stdout(output):
            exec(code, namespace)
        return decode(output.getvalue(), "test")

    client._execute = execute
    client.remote_state(
        "checkpoint", obj, DataFramePreview((), "source"), local=True, eager=False,
        level=(True, False, False, False, 1),
    )
    assert namespace[obj.variable] is df
    assert df.events == [("local", {"eager": False, "storageLevel": StorageLevel.DISK_ONLY})]
    client.remote_state("remove", obj, blocking=True)
    assert namespace[obj.variable] is df
    assert "clearCache" not in "\n".join(codes)
    assert "setCheckpointDir" not in "\n".join(codes)
    client._owned_objects.clear()
    client.close()


def test_durable_helper_restores_previous_directory() -> None:
    client = LivyClient(
        FabricConfig(
            W, L, livy_client="custom", checkpoint_storage_root="abfss://container@host/root",
        ),
        SimpleNamespace(),
    )
    obj = RemoteState(1, 1024).reserve(Relation(), checkpoint=True)
    calls: list[Any] = []
    jsc = SimpleNamespace(checkpointDir=lambda: "previous")
    setattr(jsc, "checkpointDir_$eq", lambda old: calls.append(("restore", old)))
    sc = SimpleNamespace(
        _jsc=SimpleNamespace(sc=lambda: jsc),
        setCheckpointDir=lambda path: calls.append(("set", path)),
    )
    df = FakeDF()

    def execute(build: Any, decode: Any, **kwargs: Any) -> Any:
        output = io.StringIO()
        with redirect_stdout(output):
            exec(build("test"), {"source": df, "spark": SimpleNamespace(sparkContext=sc)})
        return decode(output.getvalue(), "test")

    client._execute = execute
    client.remote_state("checkpoint", obj, DataFramePreview((), "source"), eager=False)
    assert calls == [
        ("set", "abfss://container@host/root/" + obj.handle), ("restore", "previous"),
    ]
    assert df.events == [("durable", {"eager": False})]
    client._owned_objects.clear()
    client.close()


@pytest.mark.parametrize("hc", [False, True])
@pytest.mark.parametrize("fail", [False, True])
def test_close_owned_cleanup_and_conservative_release(hc: bool, fail: bool) -> None:
    client = LivyClient(
        FabricConfig(W, L, livy_client="custom", high_concurrency=hc), SimpleNamespace(),
    )
    obj = RemoteState(1, 1024).reserve(Relation(), checkpoint=True, local=True)
    client._owned_objects[obj.handle] = obj
    client._state_touched = True
    client._session_id = "1"
    if hc:
        client._hc_allocation = _HcAllocation("allocation", _HcExecution("session", "repl"))
    events: list[Any] = []
    client._delete_session = lambda: events.append("deleted")
    client._release_hc_session = lambda: events.append("released")

    def request(method: str, path: str, deadline: float, data: Any, **kwargs: Any) -> Any:
        events.append((method, path, data["code"], kwargs))
        if fail:
            raise FabricUnknownOutcomeError("cleanup unconfirmed")
        return {"id": "2"}

    client._request = request
    client._wait_statement = lambda *args, **kwargs: "{}"
    if fail:
        with pytest.raises(FabricLivyError, match="cleanup could not be confirmed"):
            client.close()
        assert obj.handle in client._owned_objects
    else:
        client.close()
        assert not client._owned_objects
    assert events[-1] == ("released" if hc else "deleted")
    code = events[0][2]
    assert obj.variable in code
    assert "globals()[name + '_checkpoint_rdd'].unpersist(True)" in code
    assert "clearCache" not in code
    assert events[0][3]["cleanup"] is True
    count = len(events)
    client.close()
    assert len(events) == count


def test_failed_state_never_reused_or_retried_on_close() -> None:
    client = LivyClient(
        FabricConfig(W, L, livy_client="custom", livy_session_reuse=True), SimpleNamespace(),
    )
    obj = RemoteState(1, 1024).reserve(Relation())
    client._owned_objects[obj.handle] = obj
    client._state_touched = True
    client._session_id = "1"
    client._successful_preview = True
    client._uncertain = True
    calls: list[str] = []
    client._lease = SimpleNamespace(
        save=lambda value: calls.append("saved"), close=lambda: calls.append("lease closed"),
    )
    client._delete_session = lambda: calls.append("deleted")
    with pytest.raises(FabricLivyError, match="cleanup could not be confirmed"):
        client.close()
    assert calls == ["deleted", "lease closed"]


def test_classic_persist_repeated_actions_use_same_object_without_plan_rewrite() -> None:
    client = LivyClient(FabricConfig(W, L, livy_client="custom"), SimpleNamespace())
    obj = RemoteState(2, 1024).reserve(Relation())
    df = FakeDF()
    df._jdf.showString = lambda n, truncate, vertical: "same owned object"
    namespace: dict[str, Any] = {"source": df}
    codes: list[str] = []

    def execute(build: Any, decode: Any, **kwargs: Any) -> Any:
        code = build("test")
        codes.append(code)
        output = io.StringIO()
        with redirect_stdout(output):
            exec(code, namespace)
        return decode(output.getvalue(), "test")

    client._execute = execute
    client.remote_state(
        "persist", obj, DataFramePreview((), "source"),
        level=(True, False, False, False, 1),
    )
    assert namespace[obj.variable] is df
    owned = DataFramePreview((), obj.variable)
    assert client.show_dataframe(owned, 1, 20, False) == "same owned object"
    assert client.show_dataframe(owned, 1, 20, False) == "same owned object"
    assert df.events == [("persist", StorageLevel.DISK_ONLY)]
    client.remote_state("remove", obj, blocking=True)
    assert obj.variable not in namespace
    assert df.events[-1] == ("unpersist", {"blocking": True})
    assert ".filter(" not in "\n".join(codes)
    assert ".rdd" not in "\n".join(codes)
    client.close()


def test_paired_state_and_session_cleanup_failures_are_preserved() -> None:
    client = LivyClient(FabricConfig(W, L, livy_client="custom"), SimpleNamespace())
    client._session_id = "owned"
    cleanup_error = FabricLivyError("State cleanup failed.")
    release_error = FabricLivyError("Session deletion failed.")
    client._cleanup_owned = Mock(side_effect=cleanup_error)
    client._delete_session = Mock(side_effect=release_error)
    with pytest.raises(FabricLivyError, match="Both owned remote-state") as caught:
        client.close()
    assert isinstance(caught.value.__cause__, ExceptionGroup)
    assert caught.value.__cause__.exceptions == (cleanup_error, release_error)
    client._delete_session.assert_called_once()
