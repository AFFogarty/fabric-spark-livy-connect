"""Finalizers must not block on the pinned client's process-global release pool."""

import threading
from collections.abc import Callable, Iterator
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from pyspark.sql.connect.client.reattach import ExecutePlanResponseReattachableIterator
from pyspark.sql.connect.session import SparkSession

from fabric.spark.livy.connect import FabricSparkSession

WORKSPACE = "11111111-1111-4111-8111-111111111111"
LAKEHOUSE = "22222222-2222-4222-8222-222222222222"


@pytest.fixture
def spark(monkeypatch: pytest.MonkeyPatch) -> Iterator[FabricSparkSession]:
    credential = Mock()
    credential.scopes = ("scope",)
    monkeypatch.setattr(
        "fabric.spark.livy.connect.session.create_credential", Mock(return_value=credential),
    )
    monkeypatch.setattr("fabric.spark.livy.connect.session.LivyClient", Mock(return_value=Mock()))
    session = FabricSparkSession(workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE)
    yield session
    session.stop()


def finalize_while_release_worker_waits(finalize: Callable[[], object]) -> bool:
    """Return whether finalization completed while a release worker needs a held lock.

    This mirrors an in-process bridge thread that holds its service lock when garbage
    collection runs a session finalizer; the release worker's RPC needs that lock.
    """
    needed_by_worker = threading.Lock()
    worker_started = threading.Event()

    def release_rpc() -> None:
        worker_started.set()
        with needed_by_worker:
            pass

    pool = ExecutePlanResponseReattachableIterator._get_or_create_release_thread_pool()
    with needed_by_worker:
        pool.submit(release_rpc)
        assert worker_started.wait(timeout=5)
        finalizer = threading.Thread(target=finalize, daemon=True)
        finalizer.start()
        finalizer.join(timeout=2)
        completed = not finalizer.is_alive()
    finalizer.join(timeout=10)
    assert not finalizer.is_alive(), "Finalizer did not finish after the lock was released."
    return completed


def test_inherited_finalizer_blocks_on_the_global_release_pool(
    spark: FabricSparkSession,
) -> None:
    """Control: proves the harness detects the upstream blocking finalizer."""
    closed_channel = Mock()
    original_channel = spark.client._channel
    spark.client._channel = closed_channel
    try:
        # The inherited finalizer closes this real client without streaming state.
        probe = SimpleNamespace(client=spark.client)
        assert not finalize_while_release_worker_waits(lambda: SparkSession.__del__(probe))
    finally:
        spark.client._channel = original_channel
        spark.client._closed = False
    closed_channel.close.assert_called_once()


def test_fabric_finalizer_does_not_block_or_close_the_global_release_pool(
    spark: FabricSparkSession, monkeypatch: pytest.MonkeyPatch,
) -> None:
    shutdown = Mock(wraps=ExecutePlanResponseReattachableIterator.shutdown)
    monkeypatch.setattr(ExecutePlanResponseReattachableIterator, "shutdown", shutdown)
    assert finalize_while_release_worker_waits(spark.__del__)
    shutdown.assert_not_called()
    assert not spark.client.is_closed


@pytest.mark.parametrize("stopped", [False, True])
def test_finalizer_is_inert_and_explicit_stop_still_closes_the_client(
    spark: FabricSparkSession, monkeypatch: pytest.MonkeyPatch, stopped: bool,
) -> None:
    close = Mock(wraps=spark.client.close)
    monkeypatch.setattr(spark.client, "close", close)
    if stopped:
        spark.stop()
        assert close.call_count == 1
    spark.__del__()
    assert close.call_count == int(stopped)
    spark.stop()
    assert close.call_count == 1
