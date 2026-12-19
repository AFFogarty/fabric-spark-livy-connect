import io
import json
import os
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import FrozenInstanceError
from pathlib import Path
from typing import IO, Any
from uuid import uuid4

import grpc
import pytest
from pyspark.sql.connect.client.core import DefaultChannelBuilder
from pyspark.sql.connect.proto import base_pb2 as pb
from pyspark.sql.connect.proto import base_pb2_grpc as rpc

from fabric.spark.livy.connect import process_bridge as process
from fabric.spark.livy.connect import worker
from fabric.spark.livy.connect.config import FabricConfig
from fabric.spark.livy.connect.errors import FabricSparkError
from fabric.spark.livy.connect.process_bridge import CredentialOptions, ProcessBridge

WORKSPACE = "11111111-1111-4111-8111-111111111111"
LAKEHOUSE = "22222222-2222-4222-8222-222222222222"
SECRET = "opaque-offline-token"
CONNECTION = "sc://localhost:12345/;token=" + "a" * 43
READY: dict[str, object] = {"status": "ready", "connection": CONNECTION}


def config() -> FabricConfig:
    return FabricConfig(WORKSPACE, LAKEHOUSE, livy_client="custom")


def options() -> CredentialOptions:
    return CredentialOptions(authentication="access-token", access_token=SECRET)


def frame(value: dict[str, object]) -> bytes:
    return process._encode_message(value, process._MAX_REQUEST_BYTES)


def test_credentials_are_frozen_and_secrets_redacted() -> None:
    credentials = CredentialOptions(
        client_secret="private-secret", certificate_password="private-password",
        certificate_path="private-path", access_token=SECRET,
    )
    for value in ("private-secret", "private-password", "private-path", SECRET):
        assert value not in repr(credentials)
    with pytest.raises(FrozenInstanceError):
        credentials.authentication = "interactive"  # type: ignore[misc]


@pytest.mark.parametrize("pipelines", [False, True])
def test_only_pipeline_helpers_leave_the_console_process_group(
    monkeypatch: pytest.MonkeyPatch, pipelines: bool,
) -> None:
    """A console Ctrl-C reaches a pipeline run only through the Interrupt RPC.

    Sharing the console group, the helper received the Ctrl-C too: POSIX SIGINT tore the
    bridge down mid-run, and on Windows the pending KeyboardInterrupt fired at close() so
    the helper never confirmed cleanup. Other sessions keep the original spawn exactly.
    """
    launched: list[tuple[tuple[object, ...], dict[str, object]]] = []

    def popen(*args: object, **kwargs: object) -> None:
        launched.append((args, kwargs))
        raise OSError("not launched")

    monkeypatch.setattr(process.subprocess, "Popen", popen)
    settings = FabricConfig(
        WORKSPACE, LAKEHOUSE, livy_client="custom", allow_pipelines=pipelines,
    )
    with pytest.raises(FabricSparkError, match="Could not launch"):
        ProcessBridge(settings, options())
    [(arguments, keywords)] = launched
    assert arguments == ([sys.executable, "-m", "fabric.spark.livy.connect.worker"],)
    spawn: dict[str, object] = {
        "stdin": subprocess.PIPE, "stdout": subprocess.PIPE, "stderr": subprocess.DEVNULL,
        "bufsize": 0, "close_fds": True,
    }
    if pipelines and sys.platform == "win32":
        spawn["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP
    elif pipelines:
        spawn["start_new_session"] = True
    assert keywords == spawn


def test_request_roundtrip_preserves_types_and_all_options() -> None:
    settings = FabricConfig(
        WORKSPACE, LAKEHOUSE, default_schema="dbo", environment_id=WORKSPACE,
        livy_client="sdk",
        livy_session_reuse=True, session_timeout=81, execution_timeout=82.5,
        request_timeout=3.5, poll_interval=0.01, max_display_rows=1,
        max_display_bytes=2, max_result_rows=3, max_result_bytes=16_385, allow_streaming=True,
        allow_pipelines=True, pipeline_error_detail="full",
        allow_fabric_streaming_tables=True,
    )
    credentials = CredentialOptions(
        authentication="client-certificate", tenant_id=WORKSPACE, client_id=LAKEHOUSE,
        client_secret="secret", certificate_path="certificate.pem",
        certificate_password="password", send_certificate_chain=True, access_token=SECRET,
    )
    encoded = frame(process._request(settings, credentials, Path("logs")))
    decoded = process._decode_request(process._read_message(io.BytesIO(encoded), len(encoded)))
    assert decoded == (settings, credentials, "logs")
    assert type(decoded[0].session_timeout) is int
    assert type(decoded[0].execution_timeout) is float
    assert type(decoded[0].livy_session_reuse) is bool
    assert type(decoded[0].max_result_rows) is int
    assert decoded[0].allow_streaming is True
    assert decoded[0].allow_pipelines is True
    assert decoded[0].pipeline_error_detail == "full"
    assert decoded[0].allow_fabric_streaming_tables is True
    assert process._decode_request(process._request(config(), options(), None)) == (
        config(), options(), None,
    )
    enabled = FabricConfig(WORKSPACE, LAKEHOUSE, livy_client="custom", sql_passthrough=True)
    decoded = process._decode_request(process._request(enabled, options(), None))
    assert decoded[0].sql_passthrough is True


@pytest.mark.parametrize("tag", [None, "  Keep Case \t", "\u00e9" * 128])
def test_high_concurrency_request_roundtrip(tag: str | None) -> None:
    settings = FabricConfig(WORKSPACE, LAKEHOUSE, high_concurrency=True, session_tag=tag)
    request = process._request(settings, options(), None)
    values = request["config"]
    assert isinstance(values, dict)
    assert values["high_concurrency"] is True
    assert values["session_tag"] == tag
    encoded = frame(request)
    decoded = process._decode_request(process._read_message(io.BytesIO(encoded), len(encoded)))
    assert decoded == (settings, options(), None)
    assert decoded[0].high_concurrency is True
    assert decoded[0].session_tag == tag


@pytest.mark.parametrize("updates", [
    {"high_concurrency": True, "livy_session_reuse": True},
    {"session_tag": "tag"},
    {"high_concurrency": True, "session_tag": ""},
    {"high_concurrency": True, "session_tag": " \t"},
    {"high_concurrency": True, "session_tag": "\u00e9" * 129},
    {"high_concurrency": True, "allow_streaming": True},
    {"high_concurrency": True, "allow_pipelines": True},
])
def test_helper_rejects_invalid_high_concurrency_combinations(updates: dict[str, object]) -> None:
    request = process._request(config(), options(), None)
    values = request["config"]
    assert isinstance(values, dict)
    values.update(updates)
    with pytest.raises(process._ProtocolError, match="Invalid isolated bridge protocol message"):
        process._decode_request(request)


@pytest.mark.parametrize("data", [
    b"", b'{"status":"ready"}', b'{"status":', b"not-json\n", b"[]\n",
    b'{"a":1,"a":2}\n', b'{"a":NaN}\n', b'{"a":Infinity}\n', b'{"a":"\xff"}\n',
    b"[" * 2000 + b"\n",
])
def test_malformed_truncated_and_invalid_json_is_sanitized(data: bytes) -> None:
    with pytest.raises(process._ProtocolError, match="Invalid isolated bridge"):
        process._read_message(io.BytesIO(data), process._MAX_REQUEST_BYTES)


def test_ipc_size_limits() -> None:
    with pytest.raises(process._ProtocolError):
        process._read_message(io.BytesIO(b"x" * 100 + b"\n"), 100)
    with pytest.raises(process._ProtocolError):
        process._encode_message({"value": SECRET * 10}, 100)
    with pytest.raises(FabricSparkError, match="oversized") as error:
        ProcessBridge(config(), CredentialOptions(access_token=SECRET * 100_000))
    assert SECRET not in str(error.value)


@pytest.mark.parametrize(("section", "key", "value"), [
    ("config", "max_result_rows", True), ("config", "max_result_rows", 2.5),
    ("config", "poll_interval", "2"), ("config", "poll_interval", True),
    ("config", "livy_session_reuse", 1), ("config", "workspace_id", SECRET),
    ("config", "high_concurrency", 1), ("config", "high_concurrency", "true"),
    ("config", "high_concurrency", None), ("config", "session_tag", 1),
    ("config", "livy_client", None), ("config", "livy_client", True),
    ("config", "livy_client", "auto"),
    ("config", "session_tag", False),
    ("config", "sql_passthrough", 1), ("config", "sql_passthrough", "true"),
    ("config", "allow_streaming", 1), ("config", "allow_streaming", None),
    ("config", "allow_pipelines", 1), ("config", "allow_pipelines", "true"),
    ("config", "pipeline_error_detail", None), ("config", "pipeline_error_detail", "verbose"),
    ("config", "allow_fabric_streaming_tables", 1),
    ("config", "allow_fabric_streaming_tables", "true"),
    ("credentials", "send_certificate_chain", 1), ("credentials", "access_token", 12),
    ("credentials", "authentication", None),
])
def test_strict_request_types(section: str, key: str, value: object) -> None:
    request = process._request(config(), options(), None)
    values = request[section]
    assert isinstance(values, dict)
    values[key] = value
    with pytest.raises(process._ProtocolError) as error:
        process._decode_request(request)
    assert SECRET not in str(error.value)


@pytest.mark.parametrize("change", ["extra", "missing", "version", "directory"])
def test_strict_request_shape(change: str) -> None:
    request = process._request(config(), options(), None)
    if change == "extra":
        request["unexpected"] = SECRET
    elif change == "missing":
        del request["credentials"]
    elif change == "version":
        request["version"] = True
    else:
        request["adapter_log_directory"] = []
    with pytest.raises(process._ProtocolError):
        process._decode_request(request)


@pytest.mark.parametrize("value", [
    {"status": "ready", "connection": "sc://remote:12345/;token=" + "a" * 43},
    {"status": "ready", "connection": "sc://localhost:0/;token=" + "a" * 43},
    {"status": "ready", "connection": "sc://localhost:65536/;token=" + "a" * 43},
    {"status": "ready", "connection": CONNECTION + ";extra=bad"},
    {"status": "ready", "connection": CONNECTION, "secret": SECRET},
    {"status": "ready", "connection": 1},
    {"status": "error", "code": SECRET},
    {"status": "error", "code": ["credential"]},
])
def test_strict_handshake(value: dict[str, object]) -> None:
    with pytest.raises(process._ProtocolError) as error:
        process._ready(value)
    assert SECRET not in str(error.value)


class ControlledOutput(io.BytesIO):
    def __init__(self, data: bytes, *, block_after: int = -1) -> None:
        super().__init__(data)
        self.unblock = threading.Event()
        self.block_after = block_after
        self.reads = 0

    def readline(self, size: int | None = -1) -> bytes:
        self.reads += 1
        if self.reads == self.block_after:
            assert self.unblock.wait(5)
        return super().readline(size)


class FakeProcess:
    def __init__(self, output: bytes, *, block_after: int = -1) -> None:
        self.stdin = io.BytesIO()
        self.stdout = ControlledOutput(output, block_after=block_after)
        self.returncode: int | None = None
        self.terminated = False
        self.killed = False
        self.wait_calls = 0
        self.stubborn = False

    def poll(self) -> int | None:
        return self.returncode

    def wait(self, timeout: float | None = None) -> int:
        self.wait_calls += 1
        if self.stubborn and not self.killed:
            assert timeout is not None
            raise subprocess.TimeoutExpired("worker", timeout)
        self.returncode = self.returncode or 0
        return self.returncode

    def terminate(self) -> None:
        self.terminated = True
        self.stdout.unblock.set()

    def kill(self) -> None:
        self.killed = True
        self.stdout.unblock.set()


def install_fake(monkeypatch: pytest.MonkeyPatch, child: FakeProcess) -> list[object]:
    calls: list[object] = []

    def launch(*args: object, **kwargs: object) -> FakeProcess:
        calls.extend([args, kwargs])
        return child

    monkeypatch.setattr(process.subprocess, "Popen", launch)
    return calls


def test_launch_only_inherits_required_handles_and_no_secrets(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    child = FakeProcess(frame(READY) + frame({"status": "closed"}))
    calls = install_fake(monkeypatch, child)
    bridge = ProcessBridge(config(), options())
    assert SECRET not in repr(calls)
    assert calls[0] == ([sys.executable, "-m", "fabric.spark.livy.connect.worker"],)
    assert calls[1] == {
        "stdin": subprocess.PIPE, "stdout": subprocess.PIPE, "stderr": subprocess.DEVNULL,
        "bufsize": 0, "close_fds": True,
    }
    assert json.loads(child.stdin.getvalue())["credentials"]["access_token"] == SECRET
    assert bridge.connection == CONNECTION
    bridge.close()
    bridge.close()
    assert child.stdin.closed and child.stdout.closed
    assert not bridge._reader.is_alive()
    assert child.wait_calls == 1
    assert not child.terminated


def test_missing_worker_is_actionable_and_redacted(monkeypatch: pytest.MonkeyPatch) -> None:
    def missing(*args: object, **kwargs: object) -> None:
        raise FileNotFoundError(SECRET)

    monkeypatch.setattr(process.subprocess, "Popen", missing)
    with pytest.raises(FabricSparkError, match="Verify this Python interpreter") as error:
        ProcessBridge(config(), options())
    assert SECRET not in str(error.value)
    assert error.value.__suppress_context__


@pytest.mark.parametrize("output", [
    b"", b"truncated", b"bad\n", frame({"status": "ready", "connection": SECRET}),
    frame({"status": "error", "code": "credential"}),
])
def test_startup_failure_terminates_owned_worker(
    monkeypatch: pytest.MonkeyPatch, output: bytes,
) -> None:
    child = FakeProcess(output)
    install_fake(monkeypatch, child)
    with pytest.raises(FabricSparkError) as error:
        ProcessBridge(config(), options())
    assert SECRET not in str(error.value)
    assert child.terminated
    assert child.stdin.closed and child.stdout.closed


def test_startup_timeout_is_bounded(monkeypatch: pytest.MonkeyPatch) -> None:
    child = FakeProcess(b"", block_after=1)
    install_fake(monkeypatch, child)
    monkeypatch.setattr(process, "_STARTUP_TIMEOUT", 0.02)
    with pytest.raises(FabricSparkError, match="Timed out"):
        ProcessBridge(config(), options())
    assert child.terminated
    assert child.stdin.closed and child.stdout.closed


def test_startup_timeout_covers_real_blocked_stdin_write(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    launch_process = subprocess.Popen
    write_message = process._write_message
    read_message = process._read_message
    children: list[subprocess.Popen[bytes]] = []
    writers: list[threading.Thread] = []
    write_started = threading.Event()
    write_finished = threading.Event()
    read_started = threading.Event()
    blocked_when_terminated: list[bool] = []

    def launch(*args: object, **kwargs: Any) -> subprocess.Popen[bytes]:
        assert args == ([sys.executable, "-m", "fabric.spark.livy.connect.worker"],)
        child = launch_process(
            [sys.executable, "-c", "import time; time.sleep(10)"], **kwargs,
        )
        children.append(child)
        terminate = child.terminate

        def terminate_owned_child() -> None:
            blocked_when_terminated.append(
                write_started.is_set() and not write_finished.is_set()
                and not read_started.is_set(),
            )
            terminate()

        monkeypatch.setattr(child, "terminate", terminate_owned_child)
        return child

    def observed_write(stream: IO[bytes], value: dict[str, object], limit: int) -> None:
        writers.append(threading.current_thread())
        write_started.set()
        try:
            write_message(stream, value, limit)
        finally:
            write_finished.set()

    def observed_read(stream: IO[bytes], limit: int) -> dict[str, object]:
        read_started.set()
        return read_message(stream, limit)

    settings = FabricConfig(WORKSPACE, LAKEHOUSE, default_schema="schema" * 15_000)
    credentials = CredentialOptions(authentication="access-token", access_token="x" * 32_768)
    size = len(frame(process._request(settings, credentials, None)))
    assert 65_536 < size < process._MAX_REQUEST_BYTES
    monkeypatch.setattr(process.subprocess, "Popen", launch)
    monkeypatch.setattr(process, "_write_message", observed_write)
    monkeypatch.setattr(process, "_read_message", observed_read)
    monkeypatch.setattr(process, "_STARTUP_TIMEOUT", 0.25)
    started = time.monotonic()
    try:
        with pytest.raises(FabricSparkError, match="Timed out"):
            ProcessBridge(settings, credentials)
        assert time.monotonic() - started < 5
        assert blocked_when_terminated == [True]
        assert write_finished.is_set()
        assert writers and all(not thread.is_alive() for thread in writers)
        assert len(children) == 1
        child = children[0]
        assert child.poll() is not None
        assert child.stdin is not None and child.stdin.closed
        assert child.stdout is not None and child.stdout.closed
    finally:
        for child in children:
            if child.poll() is None:
                child.kill()
                child.wait(timeout=5)
            for stream in (child.stdin, child.stdout):
                if stream is not None:
                    stream.close()


@pytest.mark.parametrize("output", [
    b"", b"truncated", b"bad\n", frame({"status": "error", "code": "cleanup"}),
    frame({"status": "closed", "secret": SECRET}),
    frame({"status": "closed"}) + b"extra",
])
def test_unconfirmed_cleanup_is_explicit_and_idempotent(
    monkeypatch: pytest.MonkeyPatch, output: bytes,
) -> None:
    child = FakeProcess(frame(READY) + output)
    install_fake(monkeypatch, child)
    bridge = ProcessBridge(config(), options())
    with pytest.raises(FabricSparkError, match="cleanup could not be confirmed") as error:
        bridge.close()
    bridge.close()
    assert SECRET not in str(error.value)
    assert child.terminated
    assert child.stdin.closed and child.stdout.closed


def test_cleanup_timeout_terminates_then_kills_only_owned_child(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    child = FakeProcess(frame(READY), block_after=2)
    child.stubborn = True
    install_fake(monkeypatch, child)
    monkeypatch.setattr(process, "_CLOSE_TIMEOUT", 0.02)
    bridge = ProcessBridge(config(), options())
    with pytest.raises(FabricSparkError, match="cleanup could not be confirmed"):
        bridge.close()
    assert child.terminated and child.killed
    assert child.stdin.closed and child.stdout.closed
    assert not bridge._reader.is_alive()


def test_dead_worker_is_not_restarted_or_retried(monkeypatch: pytest.MonkeyPatch) -> None:
    child = FakeProcess(frame(READY))
    calls = install_fake(monkeypatch, child)
    bridge = ProcessBridge(config(), options())
    child.returncode = 1
    with pytest.raises(FabricSparkError, match="remote outcome is unknown"):
        bridge.check_alive()
    with pytest.raises(FabricSparkError, match="not running"):
        _ = bridge.connection
    with pytest.raises(FabricSparkError, match="cleanup could not be confirmed"):
        bridge.close()
    assert len(calls) == 2
    assert not child.terminated


def test_closed_handshake_does_not_hide_nonzero_exit(monkeypatch: pytest.MonkeyPatch) -> None:
    child = FakeProcess(frame(READY) + frame({"status": "closed"}))
    install_fake(monkeypatch, child)
    bridge = ProcessBridge(config(), options())
    child.returncode = 1
    with pytest.raises(FabricSparkError, match="cleanup could not be confirmed"):
        bridge.close()


def test_interrupt_during_startup_reaps_worker(monkeypatch: pytest.MonkeyPatch) -> None:
    child = FakeProcess(b"", block_after=1)
    install_fake(monkeypatch, child)

    def interrupt(*args: object) -> dict[str, object]:
        raise KeyboardInterrupt

    monkeypatch.setattr(ProcessBridge, "_receive", interrupt)
    with pytest.raises(KeyboardInterrupt):
        ProcessBridge(config(), options())
    assert child.terminated
    assert child.stdin.closed and child.stdout.closed


def test_real_worker_authenticated_loopback_and_close(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("ADAPTER_LOGGING", raising=False)
    bridge = ProcessBridge(config(), options())
    assert bridge._process.pid != os.getpid()
    builder = DefaultChannelBuilder(bridge.connection)
    channel = builder.toChannel()
    try:
        request = pb.ExecutePlanRequest(session_id=str(uuid4()), operation_id=str(uuid4()))
        request.plan.command.register_function.function_name = "not_supported"
        with pytest.raises(grpc.RpcError) as error:
            list(rpc.SparkConnectServiceStub(channel).ExecutePlan(request, timeout=5))
        assert error.value.code() == grpc.StatusCode.UNIMPLEMENTED
        wrong = DefaultChannelBuilder(bridge.connection.rsplit("=", 1)[0] + "=wrong").toChannel()
        try:
            with pytest.raises(grpc.RpcError) as denied:
                list(rpc.SparkConnectServiceStub(wrong).ExecutePlan(request, timeout=5))
            assert denied.value.code() == grpc.StatusCode.UNAUTHENTICATED
        finally:
            wrong.close()
    finally:
        channel.close()
        bridge.close()
    assert bridge._process.returncode == 0
    assert not bridge._reader.is_alive()


def test_real_worker_startup_exception_is_sanitized() -> None:
    with pytest.raises(FabricSparkError, match="initialize credentials") as error:
        ProcessBridge(config(), CredentialOptions(authentication=SECRET, access_token=SECRET))
    assert SECRET not in str(error.value)


def test_real_worker_death_requires_explicit_cleanup_error() -> None:
    bridge = ProcessBridge(config(), options())
    bridge._process.kill()
    bridge._process.wait(timeout=5)
    with pytest.raises(FabricSparkError, match="not running"):
        bridge.check_alive()
    with pytest.raises(FabricSparkError, match="cleanup could not be confirmed"):
        bridge.close()
    bridge.close()
    assert not bridge._reader.is_alive()


def test_real_worker_parent_eof_exits_and_closes_endpoint() -> None:
    child = subprocess.Popen(
        [sys.executable, "-m", "fabric.spark.livy.connect.worker"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        close_fds=True,
    )
    try:
        assert child.stdin is not None and child.stdout is not None and child.stderr is not None
        process._write_message(
            child.stdin, process._request(config(), options(), None), process._MAX_REQUEST_BYTES,
        )
        connection = process._ready(
            process._read_message(child.stdout, process._MAX_RESPONSE_BYTES),
        )
        child.stdin.close()
        assert process._read_message(child.stdout, process._MAX_RESPONSE_BYTES) == {
            "status": "closed",
        }
        assert child.wait(timeout=10) == 0
        assert child.stderr.read() == b""
        channel = DefaultChannelBuilder(connection).toChannel()
        try:
            with pytest.raises(grpc.FutureTimeoutError):
                grpc.channel_ready_future(channel).result(timeout=0.2)
        finally:
            channel.close()
    finally:
        if child.poll() is None:
            child.kill()
            child.wait(timeout=5)
        for pipe in (child.stdin, child.stdout, child.stderr):
            if pipe is not None:
                pipe.close()


@pytest.mark.parametrize("fail_stage", [
    None, "credential", "backend", "bridge", "cleanup",
    "bridge-close", "credential-close", "control",
])
def test_worker_resources_close_in_order_and_errors_are_redacted(
    monkeypatch: pytest.MonkeyPatch, fail_stage: str | None,
) -> None:
    closed: list[str] = []

    class Resource:
        scopes = ("fake",)
        connection = CONNECTION

        def __init__(self, name: str) -> None:
            self.name = name

        def close(self) -> None:
            closed.append(self.name)
            if (
                fail_stage == f"{self.name}-close"
                or fail_stage == "cleanup" and self.name == "backend"
            ):
                raise RuntimeError(SECRET)

    def make(name: str) -> Any:
        def create(*args: object, **kwargs: object) -> Resource:
            if name == fail_stage:
                raise RuntimeError(SECRET)
            return Resource(name)
        return create

    monkeypatch.setattr(worker, "create_credential", make("credential"))
    monkeypatch.setattr(worker, "LivyClient", make("backend"))
    monkeypatch.setattr(worker, "LocalBridge", make("bridge"))
    monkeypatch.delenv("ADAPTER_LOGGING", raising=False)
    sink = io.BytesIO()
    request = frame(process._request(config(), options(), None))
    result = worker._serve(io.BytesIO(request + (b"x" if fail_stage == "control" else b"")), sink)
    assert SECRET.encode() not in sink.getvalue()
    assert result == (0 if fail_stage is None else 1)
    if fail_stage == "credential":
        assert closed == []
    elif fail_stage == "backend":
        assert closed == ["credential"]
    elif fail_stage == "bridge":
        assert closed == ["backend", "credential"]
    else:
        assert closed == ["bridge", "backend", "credential"]
    messages = [json.loads(line) for line in sink.getvalue().splitlines()]
    if fail_stage in {"credential", "backend", "bridge"}:
        assert messages == [{"status": "error", "code": fail_stage}]
    else:
        assert messages == [
            READY,
            {"status": "closed"} if fail_stage is None else {"status": "error", "code": "cleanup"},
        ]


def test_worker_rejects_malformed_request_without_creating_credentials(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def unexpected(*args: object, **kwargs: object) -> None:
        pytest.fail("Invalid IPC must not create credentials.")

    monkeypatch.setattr(worker, "create_credential", unexpected)
    sink = io.BytesIO()
    assert worker._serve(io.BytesIO(SECRET.encode()), sink) == 1
    assert sink.getvalue() == frame({"status": "error", "code": "request"})


@pytest.mark.parametrize("limit", [process._MAX_REQUEST_BYTES, process._MAX_RESPONSE_BYTES])
def test_frame_limit_includes_newline_and_preserves_next_frame(limit: int) -> None:
    overhead = len(process._encode_message({"value": ""}, limit))
    value = {"value": "x" * (limit - overhead)}
    encoded = process._encode_message(value, limit)
    assert len(encoded) == limit
    stream = io.BytesIO(encoded + b'{"next":true}\n')
    assert process._read_message(stream, limit) == value
    assert process._read_message(stream, limit) == {"next": True}
    with pytest.raises(process._ProtocolError):
        process._encode_message({"value": value["value"] + "x"}, limit)
    with pytest.raises(process._ProtocolError):
        process._read_message(io.BytesIO(encoded), limit - 1)


def test_short_pipe_writes_are_completed_before_flush() -> None:
    class ShortWrites(io.BytesIO):
        flush_count = 0

        def write(self, data: Any) -> int:
            return super().write(data[:3])

        def flush(self) -> None:
            self.flush_count += 1
            super().flush()

    sink = ShortWrites()
    process._write_message(sink, READY, process._MAX_RESPONSE_BYTES)
    assert sink.getvalue() == frame(READY)
    assert sink.flush_count == 1


@pytest.mark.parametrize("written", [None, 0, -1])
def test_nonprogressing_pipe_write_fails_without_looping(written: int | None) -> None:
    class Stalled:
        calls = 0

        def write(self, data: object) -> int | None:
            self.calls += 1
            return written

        def flush(self) -> None:
            pytest.fail("Incomplete frames must not be flushed.")

    sink = Stalled()
    with pytest.raises(process._ProtocolError):
        process._write_message(sink, READY, process._MAX_RESPONSE_BYTES)
    assert sink.calls == 1


@pytest.mark.parametrize("value", [float("nan"), float("inf"), object()])
def test_unencodable_values_are_sanitized(value: object) -> None:
    with pytest.raises(process._ProtocolError, match="Invalid isolated bridge protocol message"):
        process._encode_message({"value": value}, process._MAX_REQUEST_BYTES)


@pytest.mark.parametrize("section", ["config", "credentials"])
@pytest.mark.parametrize("change", ["extra", "missing"])
def test_nested_request_fields_are_exact(section: str, change: str) -> None:
    request = process._request(config(), options(), None)
    fields = request[section]
    assert isinstance(fields, dict)
    if change == "extra":
        fields["unexpected"] = SECRET
    else:
        fields.pop(next(iter(fields)))
    with pytest.raises(process._ProtocolError):
        process._decode_request(request)


@pytest.mark.parametrize("port", [1, 65_535])
def test_ready_connection_accepts_exact_port_bounds(port: int) -> None:
    connection = f"sc://localhost:{port}/;token=" + "a" * 43
    assert process._ready({"status": "ready", "connection": connection}) == connection


def test_failed_control_thread_start_reaps_child(monkeypatch: pytest.MonkeyPatch) -> None:
    child = FakeProcess(b"")
    install_fake(monkeypatch, child)

    def fail_start(thread: threading.Thread) -> None:
        raise RuntimeError(SECRET)

    monkeypatch.setattr(threading.Thread, "start", fail_start)
    with pytest.raises(FabricSparkError, match="did not start successfully") as caught:
        ProcessBridge(config(), options())
    assert SECRET not in str(caught.value)
    assert child.terminated
    assert child.stdin.closed and child.stdout.closed


def test_simultaneous_close_only_waits_for_worker_once(monkeypatch: pytest.MonkeyPatch) -> None:
    child = FakeProcess(frame(READY) + frame({"status": "closed"}))
    install_fake(monkeypatch, child)
    bridge = ProcessBridge(config(), options())
    with ThreadPoolExecutor(max_workers=4) as executor:
        list(executor.map(lambda _: bridge.close(), range(8)))
    assert child.wait_calls == 1
    assert child.stdin.closed and child.stdout.closed
    assert not bridge._reader.is_alive()
    with pytest.raises(FabricSparkError, match="not running"):
        bridge.check_alive()


def test_unreapable_child_failure_is_explicit_and_redacted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    child = FakeProcess(frame(READY))
    install_fake(monkeypatch, child)
    bridge = ProcessBridge(config(), options())
    waits: list[float | None] = []

    def cannot_wait(timeout: float | None = None) -> int:
        waits.append(timeout)
        raise subprocess.TimeoutExpired(SECRET, timeout or 0)

    monkeypatch.setattr(child, "wait", cannot_wait)
    with pytest.raises(FabricSparkError, match="cleanup could not be confirmed") as caught:
        bridge.close()
    assert SECRET not in str(caught.value)
    assert child.terminated and child.killed
    assert waits == [process._TERMINATE_TIMEOUT, process._TERMINATE_TIMEOUT]
    assert child.stdin.closed and child.stdout.closed
    bridge.close()


def test_worker_broken_output_still_closes_all_created_resources(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    closed: list[str] = []

    class Resource:
        scopes = ("fake",)
        connection = CONNECTION

        def __init__(self, name: str) -> None:
            self.name = name

        def close(self) -> None:
            closed.append(self.name)

    class BrokenOutput(io.BytesIO):
        def write(self, data: Any) -> int:
            raise BrokenPipeError(SECRET)

    monkeypatch.setattr(worker, "create_credential", lambda *a, **kw: Resource("credential"))
    monkeypatch.setattr(worker, "LivyClient", lambda *a, **kw: Resource("backend"))
    monkeypatch.setattr(worker, "LocalBridge", lambda *a, **kw: Resource("bridge"))
    source = io.BytesIO(frame(process._request(config(), options(), None)))
    assert worker._serve(source, BrokenOutput()) == 1
    assert closed == ["bridge", "backend", "credential"]
