import threading
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import Mock

import pytest
from pyspark.errors import PySparkException
from pyspark.sql.connect.session import SparkSession
from test_remote_state import Backend, L, W
from test_session_debugging import FakeProcessBridge

from fabric.spark.livy.connect import FabricSparkSession


@pytest.fixture
def owned_sessions(monkeypatch: pytest.MonkeyPatch) -> Iterator[list[Backend]]:
    monkeypatch.setattr(SparkSession, "_default_session", None)
    monkeypatch.setattr(SparkSession, "_active_session", threading.local())
    backends: list[Backend] = []

    def backend(*args, **kwargs):
        created = Backend()
        backends.append(created)
        return created

    def process(config, options, **kwargs):
        return FakeProcessBridge(backend(), config)

    credential = Mock(scopes=("scope",))
    monkeypatch.setattr(
        "fabric.spark.livy.connect.session.create_credential", lambda *a, **k: credential,
    )
    monkeypatch.setattr("fabric.spark.livy.connect.session.LivyClient", backend)
    monkeypatch.setattr("fabric.spark.livy.connect.process_bridge.ProcessBridge", process)
    yield backends
    assert all(item.closed for item in backends)


@pytest.mark.parametrize("debugger_safe", [False, True])
@pytest.mark.parametrize("local", [False, True], ids=["durable", "local"])
@pytest.mark.parametrize("thread", ["main", "worker"])
def test_checkpoint_retains_originating_session_and_finalizer(
    owned_sessions: list[Backend], debugger_safe: bool, local: bool, thread: str,
) -> None:
    with (
        FabricSparkSession(workspace_id=W, lakehouse_id=L, high_concurrency=True) as first,
        FabricSparkSession(
            workspace_id=W, lakehouse_id=L, debugger_safe=debugger_safe,
            checkpoint_storage_root="abfss://container@account/checkpoints",
        ) as owner,
    ):
        assert SparkSession.active() is first

        def exercise() -> None:
            previous = SparkSession.getActiveSession()
            source = owner.range(5).cache()
            saved = source.localCheckpoint() if local else source.checkpoint()
            assert saved.sparkSession is owner
            assert saved._plan._spark_session is owner
            assert SparkSession.getActiveSession() is previous
            source.unpersist(blocking=True)
            saved.filter("id > 1").show()
            saved._plan.__del__()
            saved._plan._relation_id = None
            assert SparkSession.getActiveSession() is previous

        if thread == "worker":
            with ThreadPoolExecutor(max_workers=1) as pool:
                pool.submit(exercise).result(timeout=15)
        else:
            exercise()
        assert SparkSession.active() is first
        assert not owned_sessions[0].calls
        assert [call[0] for call in owned_sessions[1].calls].count("checkpoint") == 1
        assert [call[0] for call in owned_sessions[1].calls].count("remove") == 2


def test_checkpoint_failure_restores_other_active_session(owned_sessions: list[Backend]) -> None:
    with (
        FabricSparkSession(workspace_id=W, lakehouse_id=L) as first,
        FabricSparkSession(workspace_id=W, lakehouse_id=L) as owner,
    ):
        with pytest.raises(PySparkException, match="checkpoint_storage_root"):
            owner.range(1).checkpoint()
        assert SparkSession.active() is first
        assert all(not backend.calls for backend in owned_sessions)


def test_checkpoint_works_after_default_session_stops(owned_sessions: list[Backend]) -> None:
    with (
        FabricSparkSession(workspace_id=W, lakehouse_id=L) as first,
        FabricSparkSession(workspace_id=W, lakehouse_id=L) as owner,
    ):
        first.stop()
        assert SparkSession.getActiveSession() is None
        assert SparkSession._get_default_session() is None
        saved = owner.range(1).localCheckpoint()
        assert saved.sparkSession is owner
        saved.show()
        saved._plan.__del__()
        saved._plan._relation_id = None
        assert SparkSession.getActiveSession() is None
        assert SparkSession._get_default_session() is None
