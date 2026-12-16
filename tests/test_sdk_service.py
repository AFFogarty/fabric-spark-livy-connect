"""Exercise the real SDK's public operations underneath the execution engine."""

from __future__ import annotations

import builtins
import importlib
import json
import os
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pyarrow as pa
import pytest
from test_livy import TABLE, Credential, Response, assert_redacted, available, ready, show
from test_livy_analytics import PLAN, Frame, fake_spark, remote
from test_livy_hc import EXECUTION_PATH, HC_PATH
from test_livy_hc import ready as hc_ready
from test_livy_remote_errors import missing_table
from test_results import typed_fixture
from test_session_reuse import token

from fabric.spark.livy.connect import FabricSparkSession, session_reuse
from fabric.spark.livy.connect.config import FabricConfig
from fabric.spark.livy.connect.errors import (
    FabricAuthenticationError,
    FabricLivyError,
    FabricLivyRequestError,
    FabricResultError,
    FabricTimeoutError,
    FabricUnknownOutcomeError,
)
from fabric.spark.livy.connect.livy import LivyClient
from fabric.spark.livy.connect.process_bridge import CredentialOptions, ProcessBridge
from fabric.spark.livy.connect.writes import CompiledWrite

WORKSPACE = "11111111-1111-4111-8111-111111111111"
LAKEHOUSE = "22222222-2222-4222-8222-222222222222"

if os.environ.get("FABRIC_CONNECT_REQUIRE_SDK_TESTS") == "1":
    importlib.import_module("microsoft.fabric.livy")


@pytest.mark.parametrize("value", [None, True, 1, [], "auto", "SDK", ""])
def test_invalid_implementation_fails_before_resources(value: Any) -> None:
    with pytest.raises(ValueError, match="livy_client"):
        FabricConfig(WORKSPACE, LAKEHOUSE, livy_client=value)
    with pytest.raises(ValueError, match="livy_client"):
        FabricSparkSession(workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE, livy_client=value)


@pytest.mark.parametrize("selection", [{}, {"livy_client": "sdk"}])
def test_missing_sdk_is_explicit_and_never_uses_custom(
    monkeypatch: pytest.MonkeyPatch, selection: dict[str, str],
) -> None:
    original = builtins.__import__

    def blocked(name: str, *args: Any, **kwargs: Any) -> Any:
        if name.startswith("microsoft.fabric.livy"):
            raise ModuleNotFoundError(name)
        return original(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", blocked)
    with pytest.raises(FabricLivyError, match="approved microsoft-fabric-livy"):
        LivyClient(FabricConfig(WORKSPACE, LAKEHOUSE, **selection), Credential())
    LivyClient(FabricConfig(WORKSPACE, LAKEHOUSE, livy_client="custom"), Credential()).close()


@pytest.fixture
def sdk(monkeypatch: pytest.MonkeyPatch) -> Iterator[Any]:
    httpx = pytest.importorskip("httpx")
    pytest.importorskip("microsoft.fabric.livy")
    from microsoft.fabric.livy.transport import HttpxTransport

    state = SimpleNamespace(events=[], calls=[], deadlines=[], last_code="", responses=[])

    @contextmanager
    def stream(
        transport: Any, method: str, url: str, *, headers: Any, params: Any = None,
        json: Any = None, deadline: float | None = None,
    ) -> Iterator[Any]:
        state.calls.append((method, url, {"json": json, "headers": headers}))
        state.deadlines.append((time.monotonic(), deadline))
        if method == "POST" and url.endswith("/statements"):
            state.last_code = json["code"]
        assert state.events, f"Unexpected SDK request: {method} {url}"
        event = state.events.pop(0)
        if isinstance(event, Exception):
            raise event
        if callable(event):
            event = event(state)
        response = httpx.Response(
            event.status_code, stream=httpx.ByteStream(event.raw_bytes),
            headers={"Content-Type": "application/json", **event.headers},
            request=httpx.Request(method, url, headers=headers, json=json),
        )
        state.responses.append(response)
        try:
            yield response
        finally:
            response.close()

    monkeypatch.setattr(HttpxTransport, "stream", stream)
    config = FabricConfig(
        WORKSPACE, LAKEHOUSE, request_timeout=1,
        session_timeout=2, execution_timeout=2, poll_interval=0.01,
    )
    credential = Credential()
    client = LivyClient(config, credential, scopes=("scope-one", "scope-two"))
    assert config.livy_client == "sdk"
    assert client._sdk is not None
    assert client._http is None
    state.methods = lambda: [m for m, _, _ in state.calls]
    context = SimpleNamespace(
        client=client, config=config, credential=credential, transport=state,
    )
    yield context
    if not client._closed:
        # Failed cases may intentionally exhaust the fake response queue.
        state.events.extend([Response({}, 204)] * 4)
        client.close()


def test_classic_wire_contract_and_deadlines(sdk: Any) -> None:
    ready(sdk, available, Response({"state": "idle"}), Response({"id": 1}), available)
    assert show(sdk) == TABLE
    assert show(sdk) == TABLE
    sdk.transport.events.append(Response(raw=b"", status=204))
    sdk.client.close()
    base = sdk.config.livy_url.replace("/livyapi/", "/livyApi/")
    assert [(m, u.removeprefix(base)) for m, u, _ in sdk.transport.calls] == [
        ("POST", "/sessions"), ("GET", "/sessions/owned-session"),
        ("POST", "/sessions/owned-session/statements"),
        ("GET", "/sessions/owned-session/statements/0"),
        ("GET", "/sessions/owned-session"),
        ("POST", "/sessions/owned-session/statements"),
        ("GET", "/sessions/owned-session/statements/1"),
        ("DELETE", "/sessions/owned-session"),
    ]
    assert sdk.transport.calls[0][2]["json"] == {"kind": "pyspark"}
    assert sdk.transport.calls[2][2]["json"]["kind"] == "pyspark"
    assert sdk.credential.calls == [("scope-one", "scope-two")] * 8
    assert all(0 < deadline - started <= 2 for started, deadline in sdk.transport.deadlines)
    assert all(response.is_closed for response in sdk.transport.responses)


def test_hc_uses_backing_ids_but_only_releases_owned_acquisition(sdk: Any) -> None:
    sdk.client._config = replace(sdk.config, high_concurrency=True, session_tag="packing")
    hc_ready(sdk, available, Response({}, 204))
    assert show(sdk) == TABLE
    sdk.client.close()
    base = sdk.config.livy_url.replace("/livyapi/", "/livyApi/")
    assert [(m, u.removeprefix(base)) for m, u, _ in sdk.transport.calls] == [
        ("POST", "/highConcurrencySessions"), ("GET", HC_PATH),
        ("POST", EXECUTION_PATH + "/statements"),
        ("GET", EXECUTION_PATH + "/statements/0"), ("DELETE", HC_PATH),
    ]
    assert sdk.transport.calls[0][2]["json"] == {"sessionTag": "packing"}


def test_hc_failed_read_cancels_then_releases_allocation(sdk: Any) -> None:
    sdk.client._config = replace(sdk.config, high_concurrency=True)
    hc_ready(sdk, Response({}, 403))
    with pytest.raises(FabricAuthenticationError):
        show(sdk)
    sdk.transport.events.extend([Response({"msg": "cancelled"}), Response({}, 204)])
    sdk.client.close()
    base = sdk.config.livy_url.replace("/livyapi/", "/livyApi/")
    assert sdk.transport.calls[-2][0:2] == (
        "POST", base + EXECUTION_PATH + "/statements/0/cancel",
    )
    assert sdk.transport.calls[-2][2]["json"] == {}
    assert sdk.transport.calls[-1][0:2] == ("DELETE", base + HC_PATH)


def test_environment_and_bounded_arrow_are_unchanged(sdk: Any) -> None:
    sdk.client._config = replace(sdk.config, environment_id=WORKSPACE)
    schema, rows = typed_fixture()
    frame = Frame(schema, rows)
    ready(sdk, remote(fake_spark(frame)))
    result = sdk.client.collect_dataframe(PLAN)
    assert result.schema == schema
    assert pa.ipc.open_stream(result.arrow).read_all().to_pylist() == rows
    assert frame.limits == [sdk.config.max_result_rows + 1]
    assert json.loads(sdk.transport.calls[0][2]["json"]["conf"][
        "spark.fabric.environmentDetails"
    ]) == {"id": WORKSPACE}


@pytest.mark.parametrize("high_concurrency", [False, True])
@pytest.mark.parametrize("write", [False, True])
@pytest.mark.parametrize("message", [
    "Fabric result exceeds the configured row limit",
    "Fabric result exceeds the configured byte limit",
    "Fabric schema exceeds the configured byte limit",
    "Fabric Arrow stream exceeds the configured byte limit",
])
def test_sdk_limit_recovery_is_read_only_without_resubmission(
    sdk: Any, high_concurrency: bool, write: bool, message: str,
) -> None:
    sdk.client._config = replace(sdk.config, high_concurrency=high_concurrency)
    (hc_ready if high_concurrency else ready)(sdk, Response({
        "state": "available",
        "output": {"status": "error", "ename": "ValueError", "evalue": message},
    }))
    if write:
        with pytest.raises(FabricUnknownOutcomeError, match="write outcome"):
            sdk.client.execute_sql_write("INSERT INTO target SELECT 1")
        with pytest.raises(FabricUnknownOutcomeError, match="prior operation"):
            show(sdk)
    else:
        with pytest.raises(FabricResultError):
            sdk.client.collect_dataframe(PLAN)
        if not high_concurrency:
            sdk.transport.events.append(Response({"state": "idle"}))
        sdk.transport.events.extend([Response({"id": 1}), available])
        assert show(sdk) == TABLE
        assert not sdk.client._failed
        assert not sdk.client._recovery_pending
    assert sum(
        method == "POST" and url.endswith("/statements")
        for method, url, _ in sdk.transport.calls
    ) == (1 if write else 2)


def test_write_runs_once_with_validated_acknowledgement(sdk: Any) -> None:
    writes: list[str] = []
    ready(sdk, remote(SimpleNamespace(write_once=lambda: writes.append("write"))))
    sdk.client.execute_write(CompiledWrite(("spark.write_once()",)))
    assert writes == ["write"]


@pytest.mark.parametrize("event", [
    Response({"private": "details"}, 503), Response({}, 302),
    Response(raw=b"not-json"), Response({"id": None}),
])
def test_mutations_are_never_replayed_or_fallen_back(sdk: Any, event: Response) -> None:
    sdk.transport.events.extend([
        Response({"id": "owned-session"}), Response({"state": "idle"}), event,
    ])
    with pytest.raises(FabricUnknownOutcomeError) as caught:
        sdk.client.execute_write(CompiledWrite(("spark.write_once()",)))
    assert_redacted(caught.value)
    assert len(sdk.transport.calls) == 3
    with pytest.raises(FabricUnknownOutcomeError, match="prior operation"):
        show(sdk)
    assert len(sdk.transport.calls) == 3


def test_transport_failure_is_unknown_for_post(sdk: Any) -> None:
    import httpx

    sdk.transport.events.append(httpx.ReadTimeout("private-network-detail"))
    with pytest.raises(FabricUnknownOutcomeError) as caught:
        show(sdk)
    assert "private-network-detail" not in str(caught.value)
    assert sdk.transport.methods() == ["POST"]


def test_safe_reads_and_cleanup_retries_remain_bounded(sdk: Any) -> None:
    delays: list[float] = []
    sdk.client._sdk._pause = lambda delay, deadline, **kwargs: delays.append(delay)
    sdk.transport.events.extend([
        Response({}, 429, headers={"Retry-After": "0.05"}),
        Response({"state": "idle"}),
        Response({}, 503), Response({}, 404),
    ])
    deadline = time.monotonic() + 2
    assert sdk.client._request("GET", "/sessions/session", deadline)["state"] == "idle"
    assert sdk.client._request("DELETE", "/sessions/session", deadline, cleanup=True) == {}
    assert sdk.transport.methods() == ["GET", "GET", "DELETE", "DELETE"]
    assert delays == [0.05, sdk.config.poll_interval]


@pytest.mark.parametrize("status", [401, 403, 400, 404])
def test_http_errors_are_safe_and_preserve_status(sdk: Any, status: int) -> None:
    sdk.transport.events.append(Response({"private": "response"}, status))
    expected = FabricAuthenticationError if status in {401, 403} else FabricLivyRequestError
    with pytest.raises(expected) as caught:
        sdk.client._request("GET", "/sessions/session", time.monotonic() + 1)
    assert "response" not in str(caught.value)
    if isinstance(caught.value, FabricLivyRequestError):
        assert caught.value.status_code == status


def test_analysis_errors_stay_detailed_and_recoverable_without_replay(sdk: Any) -> None:
    ready(sdk, missing_table(), Response({"state": "idle"}), Response({"id": 1}), available)
    with pytest.raises(FabricLivyError, match="TABLE_OR_VIEW_NOT_FOUND") as caught:
        show(sdk)
    assert_redacted(caught.value)
    assert show(sdk) == TABLE
    assert sdk.transport.methods().count("POST") == 3


@pytest.mark.parametrize("event", [
    Response(raw=b"[]"), Response(raw=b"{invalid"),
    Response({}, headers={"Content-Encoding": "gzip"}),
    Response({}, headers={"Content-Length": "999999999"}),
])
def test_invalid_and_oversized_results_fail_closed(sdk: Any, event: Response) -> None:
    sdk.transport.events.append(event)
    with pytest.raises(FabricResultError):
        sdk.client._request("GET", "/sessions/session", time.monotonic() + 1)


def test_warm_session_retention_and_identity_check_are_preserved(
    sdk: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(session_reuse, "cache_directory", lambda: tmp_path)
    sdk.credential.token = token()
    sdk.client._config = replace(sdk.config, livy_session_reuse=True)
    ready(sdk, available)
    assert show(sdk) == TABLE
    sdk.client.close()
    assert sdk.transport.methods() == ["POST", "GET", "POST", "GET"]
    assert len(list(tmp_path.glob("*.json"))) == 1


def test_close_in_flight_create_retains_ack_for_cleanup(sdk: Any) -> None:
    def acknowledge(state: Any) -> Response:
        sdk.client._closing.set()
        return Response({"id": "owned-session"}, 202)

    sdk.transport.events.extend([acknowledge, Response({}, 204)])
    with pytest.raises(FabricLivyError, match="closing"):
        show(sdk)
    sdk.client.close()
    assert sdk.transport.methods() == ["POST", "DELETE"]


def test_deadline_expiry_after_submission_remains_unknown(sdk: Any) -> None:
    from microsoft.fabric.livy.errors import LivyTimeoutError

    ready(sdk, LivyTimeoutError("request", 2))
    with pytest.raises(FabricUnknownOutcomeError, match="Data may have changed"):
        sdk.client.execute_write(CompiledWrite(("spark.write_once()",)))
    with pytest.raises(FabricUnknownOutcomeError, match="prior operation"):
        show(sdk)


def test_expired_budget_dispatches_nothing(sdk: Any) -> None:
    with pytest.raises(FabricTimeoutError):
        sdk.client._request("GET", "/sessions/session", time.monotonic() - 1)
    assert sdk.transport.calls == []


def test_closing_wakes_poll_delay(sdk: Any) -> None:
    sdk.client._closing.set()
    started = time.monotonic()
    with pytest.raises(FabricLivyError, match="closing"):
        sdk.client._pause(30, started + 30)
    assert time.monotonic() - started < 1
    assert isinstance(sdk.client._closing, threading.Event)


def test_real_sdk_worker_starts_without_acquiring_remote_credentials() -> None:
    pytest.importorskip("microsoft.fabric.livy")
    config = FabricConfig(WORKSPACE, LAKEHOUSE)
    bridge = ProcessBridge(
        config, CredentialOptions(authentication="access-token", access_token="synthetic-token"),
    )
    try:
        bridge.check_alive()
    finally:
        bridge.close()
    assert bridge._process.returncode == 0


def test_stream_limit_includes_large_echoed_code_without_sdk_default_regression(sdk: Any) -> None:
    padding = "x" * (8 * 1024 * 1024 + 1)
    sdk.transport.events.append(Response({"padding": padding}))
    response = sdk.client._request("GET", "/sessions/session", time.monotonic() + 2)
    assert len(response["padding"]) == len(padding)


def test_stream_limit_is_enforced_without_content_length(sdk: Any) -> None:
    sdk.client._sdk._response_limit = 64
    sdk.transport.events.append(Response({"padding": "x" * 65}))
    with pytest.raises(FabricResultError):
        sdk.client._request("GET", "/sessions/session", time.monotonic() + 1)


def test_get_retry_exhaustion_is_bounded(sdk: Any) -> None:
    sdk.transport.events.extend([Response({}, 503)] * 4)
    with pytest.raises(FabricLivyError, match="read retries were exhausted"):
        sdk.client._request("GET", "/sessions/session", time.monotonic() + 1)
    assert sdk.transport.methods() == ["GET"] * 4


def test_late_post_acknowledgement_is_never_accepted_as_success(sdk: Any) -> None:
    def late(state: Any) -> Response:
        time.sleep(0.03)
        return Response({"id": "maybe-created"})

    sdk.transport.events.append(late)
    with pytest.raises(FabricUnknownOutcomeError):
        sdk.client._request("POST", "/sessions", time.monotonic() + 0.01, {"kind": "pyspark"})
    assert sdk.transport.methods() == ["POST"]


def test_credential_identity_change_prevents_sdk_dispatch(
    sdk: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(session_reuse, "cache_directory", lambda: tmp_path)
    sdk.credential.token = token()
    sdk.client._config = replace(sdk.config, livy_session_reuse=True)
    ready(sdk, available)
    assert show(sdk) == TABLE
    count = len(sdk.transport.calls)
    sdk.credential.token = token(oid="77777777-7777-4777-8777-777777777777")
    with pytest.raises(FabricAuthenticationError, match="identity changed"):
        show(sdk)
    assert len(sdk.transport.calls) == count
    sdk.credential.token = token()
