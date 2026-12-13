"""Second-pass coverage for backend validation and cleanup gaps."""

from __future__ import annotations

import base64
import io
import json
import re
import subprocess
import sys
import textwrap
import threading
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import requests
from azure.core.credentials import AccessToken
from test_livy import SECRET, TABLE, Response, assert_redacted, available, ready, show
from test_livy import setup as setup
from test_livy_analytics import PLAN
from test_livy_hc import EXECUTION_PATH, HC_ID, HC_PATH, idle
from test_process_bridge import CONNECTION, READY, FakeProcess, config, frame, install_fake, options
from test_session_reuse import CONFIG, SCOPES, token

from fabric.spark.livy.connect import process_bridge as process
from fabric.spark.livy.connect import session_reuse, worker
from fabric.spark.livy.connect.auth import (
    FABRIC_RESOURCE_SCOPE,
    FabricCredential,
    normalize_authentication,
)
from fabric.spark.livy.connect.errors import (
    FabricAuthenticationError,
    FabricLivyError,
    FabricResultError,
    FabricSessionReuseError,
    FabricSparkError,
    FabricUnknownOutcomeError,
)
from fabric.spark.livy.connect.livy import LivyClient
from fabric.spark.livy.connect.process_bridge import ProcessBridge
from fabric.spark.livy.connect.session_reuse import SessionLease, reuse_key
from fabric.spark.livy.connect.writes import CompiledWrite


def _operation_envelope(code: str, kind: str, payload: str) -> str:
    match = re.search(rf"FABRIC_{kind}_BEGIN_([a-f0-9]{{32}})", code)
    assert match
    encoded = base64.b64encode(payload.encode("utf-8")).decode("ascii")
    return f"FABRIC_{kind}_BEGIN_{match[1]}\n{encoded}\nFABRIC_{kind}_END_{match[1]}\n"


def _available_operation(transport: Any, kind: str, payload: str) -> Response:
    return Response({
        "state": "available",
        "output": {
            "status": "ok",
            "data": {"text/plain": _operation_envelope(transport.last_code, kind, payload)},
        },
    })


@pytest.mark.parametrize("scopes", [(), ("",), (" \t",), ("scope", " ")])
def test_blank_livy_credential_scopes_fail_before_transport(
    setup: Any, scopes: tuple[str, ...],
) -> None:
    with pytest.raises(ValueError, match="At least one non-empty credential scope"):
        LivyClient(setup.config, setup.credential, scopes=scopes)
    assert setup.transport.calls == []


def test_execute_write_rejects_uncompiled_commands_before_transport(setup: Any) -> None:
    with pytest.raises(ValueError, match="Expected a compiled batch write"):
        setup.client.execute_write(object())  # type: ignore[arg-type]
    assert setup.transport.calls == []


def test_invalid_write_acknowledgement_makes_outcome_unknown_without_replay(setup: Any) -> None:
    command = CompiledWrite(("text = 'mutated'",))
    ready(setup, lambda transport: _available_operation(transport, "WRITE", '{"ok": true}'))

    with pytest.raises(FabricUnknownOutcomeError, match="write outcome") as caught:
        setup.client.execute_write(command)
    assert_redacted(caught.value)
    request_count = len(setup.transport.calls)

    with pytest.raises(FabricUnknownOutcomeError, match="prior operation"):
        setup.client.execute_write(command)
    assert len(setup.transport.calls) == request_count

    setup.transport.events.append(Response({}, 204))
    setup.client.close()
    assert setup.transport.methods() == ["POST", "GET", "POST", "GET", "DELETE"]


@pytest.mark.parametrize(
    ("kind", "payload", "message"),
    [
        ("is_local", '"true"', "The remote analysis did not return a boolean."),
        ("input_files", '["ok.parquet", 1]', "The remote analysis did not return file names."),
    ],
)
def test_analysis_rejects_wrong_remote_value_types(
    setup: Any, kind: str, payload: str, message: str,
) -> None:
    ready(setup, lambda transport: _available_operation(transport, "ANALYZE", payload))

    with pytest.raises(FabricResultError, match=re.escape(message)):
        setup.client.analyze_dataframe(PLAN, kind)


def test_runtime_config_request_size_limit_is_enforced_before_transport(setup: Any) -> None:
    items = (("spark.sql.session.timeZone", "x" * 1_000_001),)
    with pytest.raises(ValueError, match="Runtime configuration request exceeds the size limit"):
        setup.client.get_configs(items, use_defaults=True)
    assert setup.transport.calls == []


def test_collect_rejects_non_compiled_plan_before_transport(setup: Any) -> None:
    with pytest.raises(ValueError, match="Expected a compiled DataFrame plan"):
        setup.client.collect_dataframe(object())  # type: ignore[arg-type]
    assert setup.transport.calls == []


def test_execute_rejects_new_work_after_close_has_started(setup: Any) -> None:
    setup.client._closing.set()
    with pytest.raises(FabricLivyError, match="The Livy client is closing."):
        show(setup)
    assert setup.transport.calls == []


def test_hc_release_without_allocation_is_a_noop(setup: Any) -> None:
    setup.client._release_hc_session()
    assert setup.transport.calls == []


def test_non_retryable_transport_failure_is_explicit_and_redacted(setup: Any) -> None:
    setup.transport.events = [requests.ConnectionError(SECRET)]
    with pytest.raises(FabricLivyError, match="Fabric Livy transport failed") as caught:
        setup.client._request("PUT", "/sessions/owned-session", setup.clock.now + 10, {})
    assert_redacted(caught.value)
    assert setup.transport.methods() == ["PUT"]


def test_retry_after_naive_http_date_falls_back_to_bounded_backoff(setup: Any) -> None:
    assert setup.client._retry_delay("Wed, 21 Oct 2015 07:28:00", 0) == 1


def test_cleanup_post_success_ack_is_not_parsed(setup: Any) -> None:
    response = Response(raw=b"not-json")
    setup.transport.events = [response]

    assert setup.client._request(
        "POST", "/sessions/owned-session/statements/0/cancel",
        setup.clock.now + 10, {}, cleanup=True,
    ) == {}
    assert setup.transport.methods() == ["POST"]
    assert response.closed
    assert not response.read


@pytest.mark.parametrize("high_concurrency", [False, True], ids=["classic", "hc"])
@pytest.mark.parametrize("schema", [None, "sales`\"雪\nschema"], ids=["none", "quoted"])
def test_fabric_session_default_schema_reaches_generated_livy_code(
    setup: Any,
    capsys: pytest.CaptureFixture[str],
    high_concurrency: bool,
    schema: str | None,
) -> None:
    from fabric.spark.livy.connect import FabricSparkSession

    if high_concurrency:
        setup.transport.events.extend([
            Response({"id": HC_ID, "state": "NotStarted"}, 202),
            idle(),
            Response({"id": 0}),
            available,
            Response({}, 200),
        ])
    else:
        ready(setup, available, Response({}, 204))

    with FabricSparkSession(
        workspace_id=setup.config.workspace_id,
        lakehouse_id=setup.config.lakehouse_id,
        livy_client="custom",
        authentication="access-token",
        access_token=SECRET,
        default_schema=schema,
        high_concurrency=high_concurrency,
        session_tag="schema-gap" if high_concurrency else None,
    ) as spark:
        spark.sql("SELECT 1").show(n=5, truncate=False)

    assert capsys.readouterr().out == TABLE + "\n"
    submissions = [
        options["json"]["code"]
        for method, url, options in setup.transport.calls
        if method == "POST" and url.endswith("/statements")
    ]
    assert len(submissions) == 1
    code = submissions[0]
    compile(code, "<generated-livy>", "exec")
    if schema is None:
        assert "setCurrentDatabase" not in code
    else:
        selector = f"    spark.catalog.setCurrentDatabase({schema!r})"
        assert selector in code
        assert code.index(selector) < code.index("spark.sql(")
    if high_concurrency:
        assert setup.transport.calls[2][1].endswith(f"{EXECUTION_PATH}/statements")
        assert all("/sessions/" not in url for _, url, _ in setup.transport.calls)
        assert setup.transport.calls[-1][1].endswith(HC_PATH)
    else:
        assert setup.transport.calls[2][1].endswith("/sessions/owned-session/statements")
        assert setup.transport.calls[-1][1].endswith("/sessions/owned-session")
    assert setup.transport.closed


@pytest.mark.parametrize("exited_after_error", [False, True])
def test_process_terminate_oserror_depends_on_child_liveness(
    monkeypatch: pytest.MonkeyPatch, exited_after_error: bool,
) -> None:
    child = FakeProcess(frame(READY) + frame({"status": "closed"}))
    install_fake(monkeypatch, child)
    bridge = ProcessBridge(config(), options())
    polls = iter([None, 0 if exited_after_error else None])

    def poll() -> int | None:
        return next(polls, 0 if exited_after_error else None)

    def fail_terminate() -> None:
        raise OSError("private-child-error")

    child.poll = poll
    child.terminate = fail_terminate
    try:
        if exited_after_error:
            bridge._terminate()
        else:
            with pytest.raises(FabricSparkError, match="cleanup could not be confirmed"):
                bridge._terminate()
    finally:
        bridge._closed = True
        child.returncode = 0
        bridge._close_pipes()


def test_process_close_pipes_reports_oserror() -> None:
    class FailingClose(io.BytesIO):
        raised = False

        def close(self) -> None:
            if not self.raised:
                self.raised = True
                raise OSError("private-pipe-path")
            super().close()

    bridge = object.__new__(ProcessBridge)
    bridge._process = SimpleNamespace(stdin=FailingClose(), stdout=io.BytesIO())
    bridge._reader = threading.Thread()
    with pytest.raises(FabricSparkError, match="cleanup could not be confirmed"):
        bridge._close_pipes()


@pytest.mark.parametrize("write_result", [0, None])
def test_process_protocol_rejects_nonprogressing_pipe_writes(write_result: int | None) -> None:
    class BrokenSink(io.BytesIO):
        def write(self, data: Any) -> int | None:
            return write_result

    with pytest.raises(process._ProtocolError):
        process._write_message(BrokenSink(), READY, process._MAX_RESPONSE_BYTES)


def test_posix_cache_directory_uses_xdg_cache_home(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(session_reuse.sys, "platform", "linux")
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path))
    assert (
        session_reuse.cache_directory()
        == tmp_path / "fabric-spark-livy-connect" / "sessions"
    )
    monkeypatch.setenv("XDG_CACHE_HOME", "relative-cache")
    with pytest.raises(FabricSessionReuseError, match="absolute path"):
        session_reuse.cache_directory()


def test_posix_try_lock_uses_fcntl_flock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[int, int]] = []

    class FakeFcntl:
        LOCK_EX = 2
        LOCK_NB = 4

        @staticmethod
        def flock(fd: int, flags: int) -> None:
            calls.append((fd, flags))

    monkeypatch.setattr(session_reuse.sys, "platform", "linux")
    monkeypatch.setattr(session_reuse, "fcntl", FakeFcntl, raising=False)
    with (tmp_path / "lease.lock").open("a+b") as stream:
        stream.write(b"x")
        session_reuse._try_lock(stream)
        assert calls == [(stream.fileno(), FakeFcntl.LOCK_EX | FakeFcntl.LOCK_NB)]
        assert stream.tell() == 0


def test_reuse_key_rejects_invalid_application_uuid_without_leaking_token() -> None:
    value = token(appid="not-a-uuid")
    with pytest.raises(FabricAuthenticationError, match="identity-bearing") as caught:
        reuse_key(CONFIG, value, SCOPES)
    assert value not in str(caught.value)


def test_reuse_key_rejects_non_object_claims_without_leaking_token() -> None:
    encoded = base64.urlsafe_b64encode(b'["not", "claims"]').decode("ascii").rstrip("=")
    value = f"e30.{encoded}.synthetic-signature"
    with pytest.raises(FabricAuthenticationError, match="identity-bearing") as caught:
        reuse_key(CONFIG, value, SCOPES)
    assert value not in str(caught.value)


@pytest.mark.parametrize(
    ("operation", "message"),
    [
        ("read", "Cannot read the reusable-session cache."),
        ("discard", "Cannot invalidate the reusable-session cache."),
    ],
)
def test_lease_metadata_io_failures_are_explicit(
    operation: str, message: str,
) -> None:
    class FailingPath:
        def open(self, *args: object, **kwargs: object) -> object:
            raise OSError("private-cache-path")

        def unlink(self, *args: object, **kwargs: object) -> None:
            raise OSError("private-cache-path")

    lease = SessionLease(FailingPath(), io.BytesIO(b"\0"))  # type: ignore[arg-type]
    with pytest.raises(FabricSessionReuseError, match=re.escape(message)) as caught:
        getattr(lease, operation)()
    assert "private-cache-path" not in str(caught.value)


def test_lease_close_failure_is_explicit_and_redacted(tmp_path: Path) -> None:
    class FailingStream(io.BytesIO):
        raised = False

        def close(self) -> None:
            if not self.raised:
                self.raised = True
                raise OSError("private-cache-path")
            super().close()

    lease = SessionLease(tmp_path / "lease.json", FailingStream())
    with pytest.raises(FabricSessionReuseError, match="Cannot close") as caught:
        lease.close()
    assert "private-cache-path" not in str(caught.value)


def test_worker_main_redirects_stdout_noise_away_from_protocol() -> None:
    script = textwrap.dedent(f"""
        from fabric.spark.livy.connect import worker

        CONNECTION = {CONNECTION!r}

        class Credential:
            scopes = ("fake",)

            def close(self):
                print("credential close noise")

        class Backend:
            def __init__(self, *args, **kwargs):
                print("backend construction noise")

            def close(self):
                print("backend close noise")

        class Bridge:
            connection = CONNECTION

            def __init__(self, *args, **kwargs):
                print("bridge construction noise")

            def close(self):
                print("bridge close noise")

        def create_credential(*args, **kwargs):
            print("credential construction noise")
            return Credential()

        worker.create_credential = create_credential
        worker.LivyClient = Backend
        worker.LocalBridge = Bridge
        raise SystemExit(worker.main())
        """)
    request = frame(process._request(config(), options(), None))
    result = subprocess.run(
        [sys.executable, "-c", script],
        input=request,
        capture_output=True,
        timeout=10,
    )
    assert result.returncode == 0
    assert b"noise" not in result.stdout
    assert result.stderr == b""
    assert [json.loads(line) for line in result.stdout.splitlines()] == [
        READY,
        {"status": "closed"},
    ]


def test_worker_error_response_write_failure_returns_failure() -> None:
    class BrokenSink(io.BytesIO):
        def write(self, data: Any) -> int:
            raise OSError("private-pipe")

    assert worker._serve(io.BytesIO(b"invalid request"), BrokenSink()) == 1


def test_authentication_rejects_non_string_method() -> None:
    with pytest.raises(ValueError, match="authentication must be one of"):
        normalize_authentication(1)  # type: ignore[arg-type]


def test_managed_credential_close_tolerates_credentials_without_close_method() -> None:
    class CredentialWithoutClose:
        def get_token(self, *scopes: str) -> AccessToken:
            return AccessToken("token", 2_000_000_000)

    provider = FabricCredential(
        CredentialWithoutClose(), (FABRIC_RESOURCE_SCOPE,), "azure-cli",
    )
    assert provider.get_token(FABRIC_RESOURCE_SCOPE).token == "token"
    provider.close()
    provider.close()
