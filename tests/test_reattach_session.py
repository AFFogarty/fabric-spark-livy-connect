"""Offline tracked-session lifecycle tests: bridge, FabricSparkSession and the helper."""

from __future__ import annotations

import io
import json
import subprocess
import sys
from pathlib import Path
from typing import Any
from unittest.mock import Mock

import pytest
from pyspark.sql.connect.session import SparkSession
from test_process_bridge import CONNECTION, FakeProcess, install_fake
from test_reattach_livy import (
    LAKEHOUSE,
    WORKSPACE,
    Credential,
    FakeFabric,
    Transport,
    make,
    record,
    start,
)

from fabric.spark.livy.connect import (
    FabricSparkSession,
    livy,
    session_reattach,
    session_reuse,
    worker,
)
from fabric.spark.livy.connect import process_bridge as process
from fabric.spark.livy.connect.bridge import LocalBridge
from fabric.spark.livy.connect.config import FabricConfig
from fabric.spark.livy.connect.errors import FabricReattachError, FabricSparkError
from fabric.spark.livy.connect.process_bridge import CredentialOptions, ProcessBridge
from fabric.spark.livy.connect.session_reattach import ReattachInfo, ReattachSnapshot

INFO = ReattachInfo(mode="auto", attached=True, created_new=False, livy_session_id="s1")


class ClosableCredential(Credential):
    def close(self) -> None:
        return None


@pytest.fixture(autouse=True)
def isolated_slot_guard(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(session_reattach, "_ACTIVE_SLOTS", set())


@pytest.fixture
def cache(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    root = tmp_path / "cache"
    sessions = root / "fabric-spark-livy-connect" / "sessions"
    monkeypatch.setattr(session_reuse, "cache_directory", lambda: sessions)
    monkeypatch.setattr(session_reattach, "cache_directory", lambda: sessions)
    return root


@pytest.fixture
def fabric(monkeypatch: pytest.MonkeyPatch, cache: Path) -> FakeFabric:
    remote = FakeFabric()
    monkeypatch.setattr(livy.requests, "Session", lambda: Transport(remote))
    monkeypatch.setattr(
        "fabric.spark.livy.connect.session.create_credential",
        lambda *args, **kwargs: ClosableCredential(),
    )
    monkeypatch.setattr(worker, "create_credential", lambda *args, **kwargs: ClosableCredential())
    return remote


def session(**options: Any) -> FabricSparkSession:
    settings: dict[str, Any] = {
        "workspace_id": WORKSPACE, "lakehouse_id": LAKEHOUSE, "livy_client": "custom",
        "reattach": "auto", "session_timeout": 3, "execution_timeout": 3,
        "request_timeout": 2, "poll_interval": 0.01, **options,
    }
    return FabricSparkSession(**settings)


# Bridge snapshot (B6) -------------------------------------------------------------


def test_bridge_installs_the_attach_snapshot_before_serving() -> None:
    config = FabricConfig(WORKSPACE, LAKEHOUSE, max_remote_objects=4)
    snapshot = ReattachSnapshot(
        INFO, default_schema="sales", functions=frozenset({"my_udf"}),
        streams=(("a", "b", "q1"), ("c", "d", None)), objects=3,
    )
    bridge = LocalBridge(Mock(), config, snapshot=snapshot)
    try:
        service = bridge._service
        assert service.default_schema == "sales"
        assert service.registered_python_udfs == {"my_udf"}
        assert service.streams == {("a", "b"): "q1", ("c", "d"): None}
        assert service.remote.created == 3
    finally:
        bridge.close()


def test_bridge_detach_never_runs_release_session_and_reverts_on_failure() -> None:
    backend = Mock()
    backend.detach.side_effect = [FabricReattachError("storage"), None]
    bridge = LocalBridge(backend, FabricConfig(WORKSPACE, LAKEHOUSE))
    with pytest.raises(FabricReattachError, match="Cannot access"):
        bridge.detach()
    assert not bridge._service.released and not bridge._closed
    bridge.detach()
    assert bridge._service.released and bridge._closed
    backend.close.assert_not_called()


# In-process FabricSparkSession ------------------------------------------------------


def test_tracked_session_attaches_eagerly_detaches_and_reattaches(
    fabric: FakeFabric, cache: Path,
) -> None:
    spark = session(allow_streaming=True)
    assert fabric.paths()[0] == ("POST", "/sessions")
    info = spark.reattach_info
    assert info is not None and info.created_new and info.livy_session_id == "s1"
    spark.sql("SELECT 1").show()
    spark.detach()
    assert ("DELETE", "/sessions/s1") not in fabric.paths()
    assert record(cache).phase == "ready"
    spark.stop()
    with pytest.raises(FabricReattachError, match="closed or detached"):
        spark.detach()

    with session(reattach="require", allow_streaming=True) as again:
        assert again.reattach_info is not None and again.reattach_info.attached
        assert again.reattach_info.livy_session_id == "s1"
    assert ("DELETE", "/sessions/s1") in fabric.paths()
    assert not list((cache / "fabric-spark-livy-connect" / "reattach").glob("*.json"))


def test_restored_streams_are_visible_before_any_new_start(
    fabric: FakeFabric, cache: Path,
) -> None:
    client = make(allow_streaming=True)
    client.attach()
    query = start(client)
    client.detach()
    with session(reattach="require", allow_streaming=True) as spark:
        assert [item.id for item in spark.streams.active] == [query[0]]
        assert spark.reattach_info is not None
        assert spark.reattach_info.restored.active_streams == 1


@pytest.mark.parametrize("interrupt", [KeyboardInterrupt, SystemExit])
@pytest.mark.parametrize("opt_in", [False, True])
def test_context_manager_detaches_on_interrupt_only_when_opted_in(
    fabric: FakeFabric, cache: Path, interrupt: type[BaseException], opt_in: bool,
) -> None:
    with pytest.raises(interrupt):
        with session(detach_on_interrupt=opt_in):
            raise interrupt()
    deleted = ("DELETE", "/sessions/s1") in fabric.paths()
    assert deleted is not opt_in
    remaining = list((cache / "fabric-spark-livy-connect" / "reattach").glob("*.json"))
    assert bool(remaining) is opt_in


def test_ordinary_exception_and_stop_close_destructively(
    fabric: FakeFabric, cache: Path,
) -> None:
    with pytest.raises(RuntimeError):
        with session(detach_on_interrupt=True):
            raise RuntimeError("user failure")
    assert ("DELETE", "/sessions/s1") in fabric.paths()
    spark = session()
    spark.stop()
    assert ("DELETE", "/sessions/s2") in fabric.paths()


def test_local_failure_after_attach_keeps_an_attached_session(
    fabric: FakeFabric, cache: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    session().detach()

    def unavailable(*args: Any, **kwargs: Any) -> None:
        raise FabricSparkError("Could not bind the local Spark Connect bridge.")

    monkeypatch.setattr("fabric.spark.livy.connect.session.LocalBridge", unavailable)
    with pytest.raises(FabricSparkError, match="Could not bind"):
        session(reattach="require")
    assert ("DELETE", "/sessions/s1") not in fabric.paths()
    assert record(cache).phase == "ready"
    with pytest.raises(FabricSparkError, match="Could not bind"):
        session(reattach="new")
    assert ("DELETE", "/sessions/s2") in fabric.paths()


@pytest.mark.parametrize("high_concurrency", [False, True])
@pytest.mark.parametrize("helper", [False, True])
def test_final_attach_persistence_failure_does_not_adopt_or_delete_existing_resource(
    fabric: FakeFabric, cache: Path, monkeypatch: pytest.MonkeyPatch,
    high_concurrency: bool, helper: bool,
) -> None:
    session(high_concurrency=high_concurrency).detach()
    saved = record(cache)
    persist = livy.LivyClient._persist
    failed = False

    def fail_ready(self: livy.LivyClient, **changes: Any) -> None:
        nonlocal failed
        if changes.get("phase") == "ready" and not failed:
            failed = True
            raise FabricReattachError("storage")
        persist(self, **changes)

    monkeypatch.setattr(livy.LivyClient, "_persist", fail_ready)
    if helper:
        code, messages = serve(request(tracked(
            reattach="require", high_concurrency=high_concurrency,
        )))
        assert code == 1 and messages[-1]["reason"] == "storage"
    else:
        with pytest.raises(FabricReattachError, match="Cannot access"):
            session(reattach="require", high_concurrency=high_concurrency)
    assert failed
    assert not any(method == "DELETE" for method, _ in fabric.paths())
    assert record(cache).phase == "ready"
    assert record(cache).livy_session_id == saved.livy_session_id
    with session(reattach="require", high_concurrency=high_concurrency) as attached:
        assert attached.reattach_info is not None and attached.reattach_info.attached


def test_helper_local_failure_after_attach_keeps_an_attached_session(
    fabric: FakeFabric, cache: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    code, _ = serve(request(tracked()) + control({"op": "detach", "keep_alive_for": None}))
    assert code == 0

    def unavailable(*args: Any, **kwargs: Any) -> None:
        raise RuntimeError("bind failure")

    monkeypatch.setattr(worker, "LocalBridge", unavailable)
    code, messages = serve(request(tracked(reattach="require")))
    assert code == 1 and messages[-1] == {"status": "error", "code": "bridge"}
    assert ("DELETE", "/sessions/s1") not in fabric.paths()
    assert record(cache).phase == "ready"


@pytest.mark.parametrize("debugger_safe", [False, True])
def test_second_same_slot_client_in_one_process_is_refused_immediately(
    fabric: FakeFabric, cache: Path, monkeypatch: pytest.MonkeyPatch, debugger_safe: bool,
) -> None:
    first = session()
    launched = Mock(side_effect=AssertionError("No helper may start for a refused slot."))
    monkeypatch.setattr(process, "ProcessBridge", launched)
    calls = len(fabric.calls)
    try:
        with pytest.raises(FabricReattachError, match="already uses this reattach slot"):
            session(debugger_safe=debugger_safe)
        assert len(fabric.calls) == calls and not launched.called
        other = session(reattach_slot="other")
        other.stop()
    finally:
        first.stop()
    session().stop()


def test_off_mode_session_stays_lazy_and_touches_no_reattach_files(
    fabric: FakeFabric, cache: Path,
) -> None:
    with session(reattach="off") as spark:
        assert fabric.calls == [] and spark.reattach_info is None
        spark.sql("SELECT 1").show()
    assert fabric.calls[0] == ("POST", "/sessions", {"kind": "pyspark"})
    assert all("_fabric_reattach" not in code for code in fabric.codes)
    assert not cache.exists() or not any(cache.rglob("*"))


# Helper worker (real LivyClient on the simulated service) ---------------------------


def request(config: FabricConfig) -> bytes:
    message = process._request(
        config, CredentialOptions(authentication="azure-cli"), None,
    )
    return process._encode_message(message, process._MAX_REQUEST_BYTES)


def control(*messages: dict[str, object]) -> bytes:
    return b"".join(
        process._encode_message(message, process._MAX_CONTROL_BYTES) for message in messages
    )


def tracked(**changes: Any) -> FabricConfig:
    settings: dict[str, Any] = {
        "livy_client": "custom", "reattach": "auto", "session_timeout": 3,
        "execution_timeout": 3, "request_timeout": 2, "poll_interval": 0.01, **changes,
    }
    return FabricConfig(WORKSPACE, LAKEHOUSE, **settings)


def serve(data: bytes) -> tuple[int, list[dict[str, Any]]]:
    sink = io.BytesIO()
    code = worker._serve(io.BytesIO(data), sink)
    return code, [json.loads(line) for line in sink.getvalue().splitlines()]


def test_helper_eof_keeps_the_session_and_freezes_the_record(
    fabric: FakeFabric, cache: Path,
) -> None:
    code, messages = serve(request(tracked()))
    assert code == 0
    assert messages[0] == {"status": "attaching"}
    assert messages[1]["status"] == "ready" and messages[1]["reattach"]["created_new"]
    assert messages[2:] == [{"status": "closed"}]
    assert ("DELETE", "/sessions/s1") not in fabric.paths()
    assert record(cache).phase == "ready"


def test_helper_close_is_destructive_and_detach_is_not(fabric: FakeFabric, cache: Path) -> None:
    code, messages = serve(request(tracked()) + control({"op": "close"}))
    assert code == 0 and messages[-1] == {"status": "closed"}
    assert ("DELETE", "/sessions/s1") in fabric.paths()
    code, messages = serve(request(tracked()) + control(
        {"op": "acknowledge"}, {"op": "detach", "keep_alive_for": None},
    ))
    assert code == 0
    assert messages[2]["status"] == "acknowledged" and messages[3] == {"status": "detached"}
    assert ("DELETE", "/sessions/s2") not in fabric.paths()
    assert record(cache).livy_session_id == "s2"


def test_helper_reports_attach_failures_as_typed_codes(fabric: FakeFabric, cache: Path) -> None:
    code, messages = serve(request(tracked(reattach="require")))
    assert code == 1
    assert messages == [{"status": "attaching"}, reattach_error("no_record")]


def reattach_error(
    reason: str, session_id: str | None = None, **context: object,
) -> dict[str, object]:
    return {
        "status": "error", "code": "reattach", "reason": reason, "session_id": session_id,
        "previous_livy_session_id": None, "previous_operation": None, **context,
    }


@pytest.mark.parametrize("message", [
    {"op": "detach"}, {"op": "detach", "keep_alive_for": True},
    {"op": "detach", "keep_alive_for": 90_000}, {"op": "close", "extra": 1}, {"op": "rm"},
])
def test_helper_rejects_malformed_control_messages(
    fabric: FakeFabric, cache: Path, message: dict[str, object],
) -> None:
    code, messages = serve(request(tracked()) + control(message))
    assert code == 1 and messages[-1] == {"status": "error", "code": "cleanup"}
    # Only an explicit close is destructive.
    assert ("DELETE", "/sessions/s1") not in fabric.paths()
    assert record(cache).phase == "ready"


class InterruptedControl(io.BytesIO):
    """A terminal Ctrl+C arriving while the helper waits for the next control message."""

    def readline(self, size: int | None = -1) -> bytes:
        line = super().readline(-1 if size is None else size)
        if not line:
            raise KeyboardInterrupt
        return line


class BrokenReplies(io.BytesIO):
    """The owner dies after the handshake: later reply writes fail with a broken pipe."""

    def __init__(self, replies: int) -> None:
        super().__init__()
        self.replies = replies

    def write(self, data: Any) -> int:
        if self.replies <= 0:
            raise BrokenPipeError(32, "The pipe has been ended.")
        self.replies -= 1
        return super().write(data)


def assert_session_kept(fabric: FakeFabric, cache: Path, session_id: str = "s1") -> None:
    assert ("DELETE", f"/sessions/{session_id}") not in fabric.paths()
    assert record(cache).phase == "ready" and record(cache).livy_session_id == session_id
    # The lease was released: another client attaches to the same session.
    attached = make("require")
    assert attached.attach().info.livy_session_id == session_id
    attached.detach()


def test_helper_interrupt_after_ready_keeps_the_session(fabric: FakeFabric, cache: Path) -> None:
    sink = io.BytesIO()
    with pytest.raises(KeyboardInterrupt):
        worker._serve(InterruptedControl(request(tracked())), sink)
    assert json.loads(sink.getvalue().splitlines()[1])["status"] == "ready"
    assert_session_kept(fabric, cache)


@pytest.mark.parametrize("operation", [
    {"op": "acknowledge"}, {"op": "detach", "keep_alive_for": None},
])
def test_helper_broken_reply_pipe_is_owner_eof(
    fabric: FakeFabric, cache: Path, operation: dict[str, object],
) -> None:
    # "attaching" and "ready" reach the owner; the control reply does not.
    code = worker._serve(io.BytesIO(request(tracked()) + control(operation)), BrokenReplies(2))
    assert code == 1
    assert_session_kept(fabric, cache)


def test_tracked_helper_runs_in_its_own_process_group(monkeypatch: pytest.MonkeyPatch) -> None:
    child = child_process(ready() + frame({"status": "closed"}))
    calls = install_fake(monkeypatch, child)
    ProcessBridge(tracked(), CredentialOptions()).close()
    options = calls[1]
    assert isinstance(options, dict)
    if sys.platform == "win32":
        assert options["creationflags"] == subprocess.CREATE_NEW_PROCESS_GROUP
    else:
        assert options["start_new_session"] is True


# Parent side of the helper protocol -------------------------------------------------


def frame(value: dict[str, object]) -> bytes:
    return process._encode_message(value, process._MAX_RESPONSE_BYTES)


class KeptInput(io.BytesIO):
    """The parent's requests, still readable after the bridge closes the pipe."""

    kept = b""

    def close(self) -> None:
        if not self.closed:
            self.kept = self.getvalue()
        super().close()


def child_process(output: bytes) -> FakeProcess:
    process_double = FakeProcess(output)
    process_double.stdin = KeptInput()
    return process_double


def sent(child: FakeProcess) -> list[dict[str, Any]]:
    assert isinstance(child.stdin, KeptInput)
    return [json.loads(line) for line in child.stdin.kept.splitlines()]


def ready(info: ReattachInfo = INFO) -> bytes:
    return frame({"status": "attaching"}) + frame(
        {"status": "ready", "connection": CONNECTION, "reattach": info.to_message()},
    )


def test_parent_tracked_handshake_detach_and_close(monkeypatch: pytest.MonkeyPatch) -> None:
    child = child_process(ready() + frame({"status": "detached"}) + frame({"status": "closed"}))
    install_fake(monkeypatch, child)
    bridge = ProcessBridge(tracked(), CredentialOptions())
    assert bridge.reattach_info == INFO and bridge.connection == CONNECTION
    bridge.detach(60)
    with pytest.raises(FabricReattachError, match="closed or detached"):
        bridge.detach(None)
    bridge.close()
    assert sent(child)[1:] == [{"op": "detach", "keep_alive_for": 60}]


def test_parent_close_sends_explicit_close_and_acknowledge_decodes_info(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    acknowledged = ReattachInfo(
        mode="auto", attached=True, created_new=False, livy_session_id="s1",
    )
    child = child_process(ready() + frame(
        {"status": "acknowledged", "reattach": acknowledged.to_message()},
    ) + frame({"status": "closed"}))
    install_fake(monkeypatch, child)
    bridge = ProcessBridge(tracked(), CredentialOptions())
    assert bridge.acknowledge() == acknowledged
    bridge.close()
    assert sent(child)[1:] == [{"op": "acknowledge"}, {"op": "close"}]


@pytest.mark.parametrize("response,expected", [
    (reattach_error("keeper_failed", "s1"), "keepalive process"),
    (reattach_error(
        "cleanup_unconfirmed", "s1", previous_operation={"kind": "write", "outcome": "unknown"},
    ), r"Previous operation: write \(unknown\)\."),
    (reattach_error("creation_not_started", previous_livy_session_id="s1"),
     r"was not sent.*Previous Livy session ID: s1\."),
    (reattach_error("creation_not_started", previous_livy_session_id="../s1"),
     "invalid control response"),
    ({"status": "error", "code": "detach"}, "could not detach"),
    (reattach_error("free text"), "invalid control response"),
    (reattach_error("closed", previous_operation={"kind": "rm", "outcome": "unknown"}),
     "invalid control response"),
    ({"status": "error", "code": "reattach", "reason": "closed", "session_id": None},
     "invalid control response"),
    ({"status": "detached", "extra": 1}, "invalid control response"),
])
def test_parent_detach_errors_are_typed_and_sanitized(
    monkeypatch: pytest.MonkeyPatch, response: dict[str, object], expected: str,
) -> None:
    child = child_process(ready() + frame(response) + frame({"status": "closed"}))
    install_fake(monkeypatch, child)
    bridge = ProcessBridge(tracked(), CredentialOptions())
    with pytest.raises(FabricSparkError, match=expected):
        bridge.detach(None)
    assert bridge._detached is (response.get("reason") == "keeper_failed")
    bridge.close()


@pytest.mark.parametrize("output,expected", [
    (frame({"status": "attaching"}) + frame(reattach_error("marker_mismatch", "s9")),
     "ownership marker"),
    (frame({"status": "attaching"}) + frame({"status": "ready", "connection": CONNECTION}),
     "did not start"),
    (frame({"status": "ready", "connection": CONNECTION}), "did not start"),
    (frame({"status": "attaching"}) + frame({
        "status": "ready", "connection": CONNECTION,
        "reattach": dict(INFO.to_message(), livy_session_id="../x"),
    }), "did not start"),
])
def test_parent_handshake_is_strict(
    monkeypatch: pytest.MonkeyPatch, output: bytes, expected: str,
) -> None:
    child = child_process(output)
    install_fake(monkeypatch, child)
    with pytest.raises(FabricSparkError, match=expected):
        ProcessBridge(tracked(), CredentialOptions())
    assert child.terminated


def test_parent_handshake_uses_a_dedicated_deadline(monkeypatch: pytest.MonkeyPatch) -> None:
    child = child_process(ready() + frame({"status": "closed"}))
    install_fake(monkeypatch, child)
    timeouts: list[float] = []
    receive = ProcessBridge._receive

    def observe(self: ProcessBridge, timeout: float) -> dict[str, object]:
        timeouts.append(timeout)
        return receive(self, timeout)

    monkeypatch.setattr(ProcessBridge, "_receive", observe)
    ProcessBridge(tracked(session_timeout=100, execution_timeout=50), CredentialOptions()).close()
    assert timeouts[0] == process._STARTUP_TIMEOUT
    assert timeouts[1] == process._handshake_timeout(tracked(
        session_timeout=100, execution_timeout=50,
    )) > 200


def test_untracked_parent_protocol_is_unchanged(monkeypatch: pytest.MonkeyPatch) -> None:
    child = child_process(frame({"status": "ready", "connection": CONNECTION}) + frame(
        {"status": "closed"},
    ))
    install_fake(monkeypatch, child)
    bridge = ProcessBridge(FabricConfig(WORKSPACE, LAKEHOUSE), CredentialOptions())
    assert bridge.reattach_info is None
    bridge.close()
    assert len(sent(child)) == 1


@pytest.mark.parametrize("attached", [True, False])
def test_parent_local_failure_after_helper_ready_keeps_only_an_attached_session(
    monkeypatch: pytest.MonkeyPatch, attached: bool,
) -> None:
    info = ReattachInfo(
        mode="auto", attached=attached, created_new=not attached, livy_session_id="s1",
    )
    child = child_process(ready(info) + frame({"status": "closed"}))
    install_fake(monkeypatch, child)

    def unavailable(self: SparkSession, connection: str) -> None:
        raise FabricSparkError("Could not start the Spark Connect client.")

    monkeypatch.setattr(SparkSession, "__init__", unavailable)
    with pytest.raises(FabricSparkError, match="Could not start"):
        session(debugger_safe=True)
    # Owner EOF alone keeps the session; an explicit close is destructive.
    assert sent(child)[1:] == ([] if attached else [{"op": "close"}])
