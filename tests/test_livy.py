"""Offline protocol, boundedness, and redaction tests for the Livy backend."""

from __future__ import annotations

import base64
import io
import json
import re
import runpy
import threading
import traceback
from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stdout
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import requests
from azure.core.credentials import AccessToken
from azure.core.exceptions import ClientAuthenticationError

from fabric.spark.livy.connect import livy
from fabric.spark.livy.connect.adapter_logging import AdapterLog
from fabric.spark.livy.connect.auth import create_credential
from fabric.spark.livy.connect.config import FabricConfig
from fabric.spark.livy.connect.dataframe import compile_dataframe
from fabric.spark.livy.connect.errors import (
    FabricAuthenticationError,
    FabricLivyError,
    FabricLoggingError,
    FabricResultError,
    FabricSessionReuseError,
    FabricTimeoutError,
    FabricUnknownOutcomeError,
)
from fabric.spark.livy.connect.livy import LivyClient
from fabric.spark.livy.connect.session_reuse import SessionLease, reuse_key

SECRET = "private-query-token-data"
TABLE = "+---+\n|  x|\n+---+\n|  é|\n+---+\n"


class Response:
    def __init__(
        self, value: Any = None, status: int = 200, *,
        headers: dict[str, str] | None = None, raw: bytes | None = None,
        read_error: Exception | None = None,
    ) -> None:
        self.status_code = status
        self.headers = headers or {}
        self.raw_bytes = raw if raw is not None else json.dumps(value).encode()
        self.read_error = read_error
        self.closed = False
        self.read = False

    def iter_content(self, chunk_size: int) -> Any:
        self.read = True
        yield self.raw_bytes[:chunk_size]
        if self.read_error:
            raise self.read_error
        for start in range(chunk_size, len(self.raw_bytes), chunk_size):
            yield self.raw_bytes[start:start + chunk_size]

    def close(self) -> None:
        self.closed = True


class Credential:
    def __init__(self) -> None:
        self.calls: list[tuple[str, ...]] = []
        self.error: Exception | None = None
        self.token = SECRET

    def get_token(self, *scopes: str, **kwargs: Any) -> AccessToken:
        self.calls.append(scopes)
        if self.error:
            raise self.error
        return AccessToken(self.token, 2_000_000_000)


class Transport:
    def __init__(self) -> None:
        self.events: list[Any] = []
        self.calls: list[tuple[str, str, dict[str, Any]]] = []
        self.responses: list[Response] = []
        self.closed = False
        self.trust_env = True
        self.last_code = ""

    def request(self, method: str, url: str, **kwargs: Any) -> Response:
        self.calls.append((method, url, kwargs))
        if method == "POST" and url.endswith("/statements"):
            self.last_code = kwargs["json"]["code"]
        assert self.events, f"Unexpected request: {method}"
        event = self.events.pop(0)
        if isinstance(event, Exception):
            raise event
        if callable(event):
            event = event(self)
        self.responses.append(event)
        return event

    def close(self) -> None:
        self.closed = True

    def methods(self) -> list[str]:
        return [method for method, _, _ in self.calls]


class Clock:
    def __init__(self) -> None:
        self.now = 100.0
        self.delays: list[float] = []

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.delays.append(seconds)
        self.now += seconds


@pytest.fixture
def setup(monkeypatch: pytest.MonkeyPatch) -> Any:
    transport = Transport()
    credential = Credential()
    clock = Clock()
    monkeypatch.setattr(livy.requests, "Session", lambda: transport)
    monkeypatch.setattr(livy.time, "monotonic", clock.monotonic)
    monkeypatch.setattr(livy.time, "sleep", clock.sleep)
    config = FabricConfig(
        workspace_id="11111111-1111-1111-1111-111111111111",
        lakehouse_id="22222222-2222-2222-2222-222222222222",
        livy_client="custom",
        session_timeout=10, execution_timeout=10, request_timeout=3,
        poll_interval=1, max_display_rows=10, max_display_bytes=256,
    )
    client = LivyClient(config, credential)
    monkeypatch.setattr(
        client._closing, "wait",
        lambda timeout: clock.sleep(timeout) or client._closing.is_set(),
    )
    return SimpleNamespace(
        transport=transport, credential=credential, clock=clock, config=config,
        client=client,
    )


def envelope(transport: Transport, raw: bytes = TABLE.encode()) -> str:
    nonce = re.search(r"FABRIC_SHOW_BEGIN_([a-f0-9]{32})", transport.last_code)
    assert nonce
    return (
        f"FABRIC_SHOW_BEGIN_{nonce[1]}\n"
        f"{base64.b64encode(raw).decode()}\n"
        f"FABRIC_SHOW_END_{nonce[1]}\n"
    )


def available(transport: Transport) -> Response:
    return Response({
        "state": "available",
        "output": {"status": "ok", "data": {"text/plain": envelope(transport)}},
    })


def ready(setup: Any, *events: Any) -> None:
    setup.transport.events.extend([
        Response({"id": "owned-session"}, 202),
        Response({"state": "idle"}),
        Response({"id": 0}),
        *events,
    ])


def show(setup: Any) -> str:
    return setup.client.show_sql("SELECT 1", 5, 20, False)


def assert_redacted(error: BaseException) -> None:
    assert SECRET not in str(error)
    assert SECRET not in "".join(traceback.format_exception(error))


def test_lazy_create_poll_execute_and_reuse(setup: Any) -> None:
    assert setup.transport.calls == []
    setup.transport.events.extend([
        Response({"id": "owned-session"}, 202),
        Response({"state": "starting"}),
        Response({"state": "idle"}),
        Response({"id": 0}),
        Response({"state": "running", "output": None}),
        available,
        Response({"state": "idle"}),
        Response({"id": 1}),
        available,
    ])
    assert show(setup) == TABLE
    first_code = setup.transport.last_code
    assert show(setup) == TABLE
    assert setup.transport.last_code != first_code
    assert setup.transport.methods() == [
        "POST", "GET", "GET", "POST", "GET", "GET", "GET", "POST", "GET",
    ]
    assert setup.clock.delays == [1, 1]
    assert all(response.closed for response in setup.transport.responses)
    assert not setup.transport.trust_env
    for _, url, options in setup.transport.calls:
        assert url.startswith(setup.config.livy_url + "/sessions")
        assert options["verify"] is True
        assert options["allow_redirects"] is False
        assert options["stream"] is True
        assert 0 < options["timeout"] <= 3
        assert options["headers"]["Authorization"] == "Bearer " + SECRET
    assert all(scopes == ("https://api.fabric.microsoft.com/.default",)
               for scopes in setup.credential.calls)


def test_environment_and_explicit_scopes(setup: Any) -> None:
    from dataclasses import replace

    environment_id = "33333333-3333-3333-3333-333333333333"
    setup.client = LivyClient(
        replace(setup.config, environment_id=environment_id), setup.credential,
        scopes=("scope-one", "scope-two"),
    )
    ready(setup, available)
    assert show(setup) == TABLE
    payload = setup.transport.calls[0][2]["json"]
    assert payload["kind"] == "pyspark"
    assert json.loads(payload["conf"]["spark.fabric.environmentDetails"]) == {
        "id": environment_id,
    }
    assert setup.credential.calls == [("scope-one", "scope-two")] * 4


@pytest.mark.parametrize(("method", "sdk_name", "options"), [
    ("azure-cli", "AzureCliCredential", {}),
    ("interactive", "InteractiveBrowserCredential", {
        "tenant_id": "11111111-1111-4111-8111-111111111111",
        "client_id": "22222222-2222-4222-8222-222222222222",
    }),
    ("client-secret", "ClientSecretCredential", {
        "tenant_id": "11111111-1111-4111-8111-111111111111",
        "client_id": "22222222-2222-4222-8222-222222222222",
        "client_secret": "private-client-secret",
    }),
    ("client-certificate", "CertificateCredential", {
        "tenant_id": "11111111-1111-4111-8111-111111111111",
        "client_id": "22222222-2222-4222-8222-222222222222",
        "certificate_path": "private-certificate-path.pem",
        "certificate_password": "private-certificate-password",
    }),
    ("access-token", None, {"access_token": SECRET}),
])
def test_public_authentication_modes_reach_livy_without_logging_credentials(
    setup: Any, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
    capsys: pytest.CaptureFixture[str], method: str, sdk_name: str | None, options: dict,
) -> None:
    from unittest.mock import Mock

    from fabric.spark.livy.connect import FabricSparkSession

    factory = Mock()
    factory.return_value.get_token.return_value = AccessToken(SECRET, 2_000_000_000)
    if sdk_name:
        monkeypatch.setattr(f"fabric.spark.livy.connect.auth.{sdk_name}", factory)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("ADAPTER_LOGGING", "true")
    ready(setup, available, Response(status=204))
    with FabricSparkSession(
        workspace_id=setup.config.workspace_id, lakehouse_id=setup.config.lakehouse_id,
        livy_client="custom", authentication=method, **options,
    ) as spark:
        spark.sql("SELECT 1").show(truncate=False)
    assert capsys.readouterr().out == TABLE + "\n"
    assert all(
        call[2]["headers"]["Authorization"] == "Bearer " + SECRET
        for call in setup.transport.calls
    )
    assert setup.transport.methods() == ["POST", "GET", "POST", "GET", "DELETE"]
    log = next((tmp_path / "logs").glob("adapter-*.jsonl")).read_text()
    for sensitive in (
        SECRET, "private-client-secret", "private-certificate-path", "private-certificate-password",
    ):
        assert sensitive not in log
    if sdk_name:
        factory.return_value.get_token.assert_called_once()
        factory.return_value.close.assert_called_once()


@pytest.mark.parametrize("status", [401, 403])
def test_supplied_token_rejection_does_not_refresh_or_fall_back(setup: Any, status: int) -> None:
    provider = create_credential("access-token", None, None, access_token=SECRET)
    setup.client = LivyClient(setup.config, provider)
    setup.transport.events.append(Response({"message": SECRET}, status))
    with pytest.raises(FabricAuthenticationError) as error:
        show(setup)
    assert_redacted(error.value)
    assert setup.transport.methods() == ["POST"]
    setup.client.close()
    provider.close()


def test_opaque_supplied_token_cannot_reuse_unscoped_sessions(setup: Any) -> None:
    from dataclasses import replace

    provider = create_credential("access-token", None, None, access_token=SECRET)
    setup.client = LivyClient(replace(setup.config, livy_session_reuse=True), provider)
    with pytest.raises(FabricAuthenticationError, match="identity-bearing"):
        show(setup)
    assert setup.transport.calls == []
    setup.client.close()
    provider.close()


@pytest.mark.parametrize("environment_id", [None, "ABCDEFAB-1234-4234-8234-ABCDEFABCDEF"])
def test_public_session_passes_environment_to_livy_creation(
    setup: Any, monkeypatch: pytest.MonkeyPatch, environment_id: str | None,
    capsys: pytest.CaptureFixture[str],
) -> None:
    from unittest.mock import Mock

    from fabric.spark.livy.connect import FabricSparkSession

    credential = Mock(wraps=setup.credential)
    credential.scopes = ("https://api.fabric.microsoft.com/.default",)
    credential.close = Mock()
    monkeypatch.setattr(
        "fabric.spark.livy.connect.session.create_credential", Mock(return_value=credential),
    )
    ready(setup, available, Response({}, 204))

    with FabricSparkSession(
        workspace_id=setup.config.workspace_id,
        lakehouse_id=setup.config.lakehouse_id,
        livy_client="custom",
        environment_id=environment_id,
    ) as spark:
        assert setup.transport.calls == []
        spark.sql("SELECT 1").show(n=5, truncate=False)

    assert capsys.readouterr().out == TABLE + "\n"
    method, url, options = setup.transport.calls[0]
    assert method == "POST"
    assert url.endswith("/sessions")
    payload = options["json"]
    if environment_id is None:
        assert payload == {"kind": "pyspark"}
    else:
        assert payload == {
            "kind": "pyspark",
            "conf": {"spark.fabric.environmentDetails": json.dumps({"id": environment_id.lower()})},
        }
    assert setup.transport.methods().count("DELETE") == 1
    credential.close.assert_called_once()


def test_generated_workload_preserves_sql_schema_and_show_options(setup: Any) -> None:
    from dataclasses import replace

    query = "SELECT '\\n\\'\"';\nraise RuntimeError('not Python')\n# 雪"
    schema = "db'); raise RuntimeError('not Python'); #\n"
    setup.client = LivyClient(replace(setup.config, default_schema=schema), setup.credential)
    observed: dict[str, Any] = {}

    def sql(value: str) -> Any:
        observed["query"] = value
        return SimpleNamespace(_jdf=SimpleNamespace(showString=show_string))

    def show_string(n: int, truncate: int, vertical: bool) -> str:
        observed["options"] = (n, truncate, vertical)
        return TABLE

    spark = SimpleNamespace(
        sql=sql,
        catalog=SimpleNamespace(setCurrentDatabase=lambda value: observed.update(schema=value)),
    )
    code = setup.client._code(query, 0, 0, True, "abc123")
    namespace = {"spark": spark}
    output = io.StringIO()
    with redirect_stdout(output):
        exec(compile(code, "<preview>", "exec"), namespace)
    assert observed == {"query": query, "schema": schema, "options": (0, 0, True)}
    assert setup.client._decode(output.getvalue(), "abc123") == TABLE
    assert "_fabric_sql_preview" not in namespace
    assert ".collect(" not in code


def test_remote_byte_guard_prints_nothing(setup: Any) -> None:
    spark = SimpleNamespace(sql=lambda query: SimpleNamespace(
        _jdf=SimpleNamespace(showString=lambda *args: "é" * 129),
    ))
    output = io.StringIO()
    with redirect_stdout(output), pytest.raises(ValueError, match="byte limit"):
        exec(setup.client._code("SELECT 1", 1, 0, False, "nonce"), {"spark": spark})
    assert output.getvalue() == ""


@pytest.mark.parametrize(
    ("query", "n", "truncate", "vertical"),
    [
        ("", 1, 20, False), ("  ", 1, 20, False), (None, 1, 20, False),
        ("\ud800", 1, 20, False), ("x" * 1_000_001, 1, 20, False),
        ("SELECT 1", -1, 20, False), ("SELECT 1", 11, 20, False),
        ("SELECT 1", True, 20, False), ("SELECT 1", 1.0, 20, False),
        ("SELECT 1", 1, -1, False), ("SELECT 1", 1, 257, False),
        ("SELECT 1", 1, True, False), ("SELECT 1", 1, 20, 1),
    ],
    ids=[
        "empty", "blank", "not-string", "invalid-unicode", "large-query",
        "negative-rows", "large-rows", "bool-rows", "float-rows",
        "negative-width", "large-width", "bool-width", "not-bool-vertical",
    ],
)
def test_reject_invalid_show_before_network(
    setup: Any, query: Any, n: Any, truncate: Any, vertical: Any,
) -> None:
    with pytest.raises(ValueError):
        setup.client.show_sql(query, n, truncate, vertical)
    assert setup.transport.calls == []


@pytest.mark.parametrize("status", [301, 302, 307, 308, 400, 404, 409, 429])
def test_post_http_rejection_no_retry_or_redirect(setup: Any, status: int) -> None:
    response = Response(
        {"message": SECRET}, status,
        headers={"Location": "http://untrusted.invalid/" + SECRET},
    )
    setup.transport.events = [response]
    with pytest.raises(FabricLivyError) as caught:
        show(setup)
    assert_redacted(caught.value)
    assert setup.transport.methods() == ["POST"]
    assert not response.read
    assert response.closed


@pytest.mark.parametrize("status", [401, 403])
def test_auth_http_rejection(setup: Any, status: int) -> None:
    setup.transport.events = [Response({"message": SECRET}, status)]
    with pytest.raises(FabricAuthenticationError) as caught:
        show(setup)
    assert_redacted(caught.value)
    assert setup.transport.methods() == ["POST"]


@pytest.mark.parametrize(
    "event",
    [
        Response({"message": SECRET}, 500),
        Response({"message": SECRET}, 503),
        Response({"message": SECRET}, 408),
        requests.Timeout(SECRET),
        requests.ConnectionError(SECRET),
        Response(raw=b"not-json-" + SECRET.encode()),
        Response({"id": "../../" + SECRET}),
        Response({"missing": SECRET}),
        Response({"id": True}),
        Response({"id": 0}, read_error=requests.ConnectionError(SECRET)),
    ],
)
def test_ambiguous_create_is_never_repeated(setup: Any, event: Any) -> None:
    setup.transport.events = [event]
    with pytest.raises(FabricUnknownOutcomeError) as caught:
        show(setup)
    assert_redacted(caught.value)
    with pytest.raises(FabricUnknownOutcomeError):
        show(setup)
    setup.client.close()
    assert setup.transport.methods() == ["POST"]
    assert setup.transport.closed


@pytest.mark.parametrize(
    "event", [requests.Timeout(SECRET), Response({}, 503), Response(raw=b"truncated")],
)
def test_ambiguous_statement_is_never_repeated_but_session_is_owned(
    setup: Any, event: Any,
) -> None:
    setup.transport.events = [
        Response({"id": 7}, 202), Response({"state": "idle"}), event,
        Response({}, 204),
    ]
    with pytest.raises(FabricUnknownOutcomeError) as caught:
        show(setup)
    assert_redacted(caught.value)
    with pytest.raises(FabricUnknownOutcomeError):
        show(setup)
    setup.client.close()
    assert setup.transport.methods() == ["POST", "GET", "POST", "DELETE"]
    assert setup.transport.calls[-1][1].endswith("/sessions/7")


def test_credentials_fail_safely_before_sending(setup: Any) -> None:
    setup.credential.error = ClientAuthenticationError(SECRET)
    with pytest.raises(FabricAuthenticationError) as caught:
        show(setup)
    assert_redacted(caught.value)
    assert setup.transport.calls == []


def test_tls_errors_are_not_retried(setup: Any) -> None:
    setup.transport.events = [requests.exceptions.SSLError(SECRET)]
    with pytest.raises(FabricLivyError) as caught:
        show(setup)
    assert_redacted(caught.value)
    assert setup.transport.methods() == ["POST"]


@pytest.mark.parametrize(
    "output",
    [
        {"status": "error", "evalue": SECRET, "traceback": [SECRET]},
        {"status": "cancelled", "evalue": SECRET},
    ],
)
def test_http_success_is_not_statement_success(setup: Any, output: dict[str, Any]) -> None:
    ready(setup, Response({"state": "available", "output": output}))
    with pytest.raises(FabricLivyError, match="remote Spark preview failed") as caught:
        show(setup)
    assert_redacted(caught.value)


@pytest.mark.parametrize("state", ["error", "dead", "killed", "success", None, {}, []])
def test_terminal_or_unknown_session_state_fails(setup: Any, state: Any) -> None:
    setup.transport.events = [
        Response({"id": 0}), Response({"state": state, "evalue": SECRET}),
    ]
    with pytest.raises(FabricLivyError, match="not usable") as caught:
        show(setup)
    assert_redacted(caught.value)
    assert setup.transport.methods() == ["POST", "GET"]


@pytest.mark.parametrize("state", ["error", "cancelled", "cancelling", None, {}, []])
def test_terminal_or_unknown_statement_state_fails(setup: Any, state: Any) -> None:
    ready(setup, Response({"state": state, "error": SECRET}))
    with pytest.raises(FabricLivyError, match="did not complete") as caught:
        show(setup)
    assert_redacted(caught.value)


@pytest.mark.parametrize(
    "output",
    [
        None, {}, {"status": "ok"}, {"status": "unknown"}, {"status": []},
        {"status": "ok", "data": {}},
        {"status": "ok", "data": {"text/plain": []}},
        {"status": "ok", "data": {"text/plain": SECRET}, "truncated": True},
    ],
)
def test_missing_or_malformed_output_is_not_an_empty_table(setup: Any, output: Any) -> None:
    ready(setup, Response({"state": "available", "output": output}))
    with pytest.raises(FabricResultError) as caught:
        show(setup)
    assert_redacted(caught.value)


@pytest.mark.parametrize(
    "transform",
    [
        lambda text: text[:80],
        lambda text: text.replace("FABRIC_SHOW_END", "WRONG_END"),
        lambda text: text + text,
        lambda text: "unrelated\n" + text,
        lambda text: text + "truncated",
        lambda text: text.replace("FABRIC_SHOW_BEGIN_", "FABRIC_SHOW_BEGIN_wrong"),
        lambda text: text.replace(base64.b64encode(TABLE.encode()).decode(), "!!!"),
        lambda text: text.replace(base64.b64encode(TABLE.encode()).decode(), "/w=="),
        lambda text: text.replace(base64.b64encode(TABLE.encode()).decode(), "YR=="),
        lambda text: text.replace(base64.b64encode(TABLE.encode()).decode(), "x" * 400),
        lambda text: text.replace(
            base64.b64encode(TABLE.encode()).decode(), base64.b64encode(b"x" * 257).decode(),
        ),
    ],
)
def test_invalid_truncated_or_oversized_envelope_is_rejected(setup: Any, transform: Any) -> None:
    ready(setup, lambda transport: Response({
        "state": "available",
        "output": {"status": "ok", "data": {"text/plain": transform(envelope(transport))}},
    }))
    with pytest.raises(FabricResultError):
        show(setup)


@pytest.mark.parametrize("flag", ["truncated", "isTruncated"])
def test_explicit_truncation_rejected_even_with_valid_envelope(setup: Any, flag: str) -> None:
    ready(setup, lambda transport: Response({
        "state": "available", flag: True,
        "output": {"status": "ok", "data": {"text/plain": envelope(transport)}},
    }))
    with pytest.raises(FabricResultError, match="truncated"):
        show(setup)


def test_get_retries_transient_status_and_read_error_with_retry_after(setup: Any) -> None:
    setup.transport.events = [
        Response({"id": 3}),
        Response({}, 429, headers={"Retry-After": "2"}),
        Response({}, 503, headers={"Retry-After": "not-a-date"}),
        Response({"state": "idle"}, read_error=requests.ConnectionError(SECRET)),
        Response({"state": "idle"}),
        Response({"id": 4}),
        available,
    ]
    assert show(setup) == TABLE
    assert setup.clock.delays == [2, 2, 4]
    assert setup.transport.methods().count("POST") == 2
    assert all(response.closed for response in setup.transport.responses)


def test_get_retry_exhaustion_is_bounded_and_redacted(setup: Any) -> None:
    setup.transport.events = [Response({"id": 3})] + [
        requests.ConnectionError(SECRET) for _ in range(4)
    ]
    with pytest.raises(FabricLivyError, match="retries were exhausted") as caught:
        show(setup)
    assert_redacted(caught.value)
    assert setup.transport.methods() == ["POST"] + ["GET"] * 4
    assert setup.clock.delays == [1, 2, 4]


@pytest.mark.parametrize("header", ["NaN", "Infinity", "-1", "garbage"])
def test_invalid_retry_after_uses_bounded_backoff(setup: Any, header: str) -> None:
    assert setup.client._retry_delay(header, 0) == 1
    assert setup.client._retry_delay(header, 9) == 30


def test_retry_after_http_date(setup: Any) -> None:
    future = datetime.now(UTC) + timedelta(seconds=20)
    delay = setup.client._retry_delay(format_datetime(future, usegmt=True), 0)
    assert 18 <= delay <= 20


def test_retry_after_cannot_extend_deadline(setup: Any) -> None:
    setup.transport.events = [
        Response({"id": 0}), Response({}, 429, headers={"Retry-After": "9999999"}),
    ]
    with pytest.raises(FabricTimeoutError):
        show(setup)
    assert setup.clock.delays == [10]
    assert setup.transport.methods() == ["POST", "GET"]
    with pytest.raises(FabricUnknownOutcomeError):
        show(setup)


@pytest.mark.parametrize("phase", ["session", "statement"])
def test_polling_deadlines(setup: Any, phase: str) -> None:
    if phase == "session":
        setup.transport.events = [Response({"id": 0})] + [
            Response({"state": "starting"}) for _ in range(10)
        ]
    else:
        ready(setup, *[Response({"state": "running"}) for _ in range(10)])
    with pytest.raises(FabricTimeoutError):
        show(setup)
    assert setup.clock.now == 110
    assert setup.transport.methods().count("POST") == (1 if phase == "session" else 2)
    with pytest.raises(FabricUnknownOutcomeError):
        show(setup)


def test_oversized_http_content_length_rejected_without_reading(setup: Any) -> None:
    response = Response({}, headers={"Content-Length": str(setup.client._response_limit + 1)})
    ready(setup, response)
    with pytest.raises(FabricResultError, match="transport size"):
        show(setup)
    assert not response.read
    assert response.closed


def test_oversized_stream_without_length_is_rejected_and_closed(setup: Any) -> None:
    setup.client._response_limit = 100
    response = Response(raw=b"x" * 101)
    ready(setup, response)
    with pytest.raises(FabricResultError, match="transport size"):
        show(setup)
    assert response.read
    assert response.closed


@pytest.mark.parametrize("raw", [b"[]", b"null", b'{"broken":', b"\xff"])
def test_bad_json_read_failure_is_explicit(setup: Any, raw: bytes) -> None:
    response = Response(raw=raw)
    ready(setup, response)
    with pytest.raises(FabricResultError):
        show(setup)
    assert response.closed
    assert setup.transport.methods().count("GET") == 2


def test_stream_read_deadline_closes_response(setup: Any) -> None:
    response = Response({"state": "running"})
    original = response.iter_content

    def slow_chunks(chunk_size: int) -> Any:
        setup.clock.now += 11
        yield from original(chunk_size)

    response.iter_content = slow_chunks  # type: ignore[method-assign]
    ready(setup, response)
    with pytest.raises(FabricTimeoutError):
        show(setup)
    assert response.closed


def test_close_before_show_is_local_and_idempotent(setup: Any) -> None:
    setup.client.close()
    setup.client.close()
    assert setup.transport.closed
    assert setup.transport.calls == []
    with pytest.raises(FabricLivyError, match="closed"):
        show(setup)


@pytest.mark.parametrize("status", [200, 202, 204, 404])
def test_close_deletes_only_owned_session_once(setup: Any, status: int) -> None:
    ready(setup, available, Response({}, status))
    assert show(setup) == TABLE
    setup.client.close()
    setup.client.close()
    assert setup.transport.methods() == ["POST", "GET", "POST", "GET", "DELETE"]
    assert setup.transport.calls[-1][1].endswith("/sessions/owned-session")
    assert setup.transport.calls[-1][2]["timeout"] <= setup.config.request_timeout
    assert setup.transport.closed


@pytest.mark.parametrize(
    "event", [
        requests.exceptions.SSLError(SECRET),
        Response({"message": SECRET}, 400),
        Response({"message": SECRET}, 403),
    ],
)
def test_permanent_cleanup_failures_surface_safely_without_retry(setup: Any, event: Any) -> None:
    ready(setup, available, event)
    assert show(setup) == TABLE
    with pytest.raises(FabricLivyError, match="cleanup could not be confirmed") as caught:
        setup.client.close()
    assert_redacted(caught.value)
    setup.client.close()
    assert setup.transport.methods().count("DELETE") == 1
    assert setup.transport.closed


def test_credential_cleanup_failure_still_closes_transport(setup: Any) -> None:
    ready(setup, available)
    assert show(setup) == TABLE
    setup.credential.error = ClientAuthenticationError(SECRET)
    with pytest.raises(FabricLivyError, match="cleanup could not be confirmed") as caught:
        setup.client.close()
    assert_redacted(caught.value)
    assert setup.transport.closed


@pytest.mark.parametrize("failure", [
    requests.ConnectionError(SECRET),
    Response({"message": SECRET}, 503, headers={"Retry-After": "0"}),
])
def test_classic_cleanup_retries_only_owned_delete(setup: Any, failure: Any) -> None:
    ready(setup, available, failure, Response({}, 204))
    assert show(setup) == TABLE
    setup.client.close()
    assert setup.transport.methods() == ["POST", "GET", "POST", "GET", "DELETE", "DELETE"]
    assert all(
        url.endswith("/sessions/owned-session")
        for method, url, _ in setup.transport.calls if method == "DELETE"
    )
    assert setup.transport.closed


def test_classic_cleanup_retry_cannot_extend_cleanup_deadline(setup: Any) -> None:
    ready(setup, available, Response({}, 503, headers={"Retry-After": "1000"}))
    show(setup)
    started = setup.clock.now
    with pytest.raises(FabricLivyError, match="cleanup could not be confirmed") as caught:
        setup.client.close()
    assert isinstance(caught.value.__cause__, FabricTimeoutError)
    assert setup.clock.now - started == setup.config.request_timeout
    assert setup.transport.methods().count("DELETE") == 1
    assert setup.transport.closed


def test_classic_cleanup_retry_exhaustion_is_explicit_and_redacted(setup: Any) -> None:
    ready(setup, available, *[
        Response({"message": SECRET}, 503, headers={"Retry-After": "0"}) for _ in range(4)
    ])
    show(setup)
    with pytest.raises(FabricLivyError, match="cleanup retries were exhausted") as caught:
        setup.client.close()
    assert_redacted(caught.value)
    assert setup.transport.methods().count("DELETE") == 4
    assert setup.transport.methods().count("POST") == 2
    assert setup.transport.closed
    setup.client.close()
    assert setup.transport.methods().count("DELETE") == 4


def test_untrusted_endpoint_is_rejected_before_transport(
    setup: Any, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        FabricConfig, "livy_url", property(lambda self: "http://untrusted.invalid"),
    )
    with pytest.raises(ValueError, match="public Fabric HTTPS"):
        LivyClient(setup.config, setup.credential)
    assert setup.transport.calls == []


def test_concurrent_shows_serialize_on_one_session(setup: Any) -> None:
    entered = threading.Event()
    release = threading.Event()

    def blocking_create(transport: Transport) -> Response:
        entered.set()
        assert release.wait(timeout=5)
        return Response({"id": 0})

    setup.transport.events = [
        blocking_create, Response({"state": "idle"}), Response({"id": 0}), available,
        Response({"state": "idle"}), Response({"id": 1}), available,
    ]
    with ThreadPoolExecutor(max_workers=2) as executor:
        first = executor.submit(show, setup)
        assert entered.wait(timeout=5)
        assert not setup.client._lock.acquire(blocking=False)
        second = executor.submit(show, setup)
        release.set()
        assert first.result(timeout=5) == TABLE
        assert second.result(timeout=5) == TABLE
    assert setup.transport.methods() == ["POST", "GET", "POST", "GET", "GET", "POST", "GET"]


@pytest.mark.parametrize("operation", ["show", "close"])
def test_lock_wait_is_bounded(setup: Any, operation: str) -> None:
    waits = []
    setup.client._lock = SimpleNamespace(acquire=lambda *, timeout: waits.append(timeout) or False)
    with pytest.raises(FabricTimeoutError, match="waiting"):
        if operation == "show":
            show(setup)
        else:
            setup.client.close()
    assert waits == [
        setup.config.session_timeout + setup.config.execution_timeout
        if operation == "show" else setup.config.request_timeout,
    ]
    assert setup.transport.calls == []


@pytest.mark.parametrize("token", ["", "line\r\ninjection", "é", "a b", "\x00", "\x7f"])
def test_invalid_credential_token_is_redacted_before_network(
    setup: Any, monkeypatch: pytest.MonkeyPatch, token: str,
) -> None:
    monkeypatch.setattr(setup.credential, "get_token", lambda *args: AccessToken(token, 100))
    with pytest.raises(FabricAuthenticationError, match="invalid token"):
        show(setup)
    assert setup.transport.calls == []


def test_redirect_outcome_prevents_another_create(setup: Any) -> None:
    setup.transport.events = [Response({}, 303, headers={"Location": SECRET})]
    with pytest.raises(FabricUnknownOutcomeError):
        show(setup)
    with pytest.raises(FabricUnknownOutcomeError):
        show(setup)
    assert setup.transport.methods() == ["POST"]


@pytest.mark.parametrize("value", ["bad-length", "-1"])
def test_invalid_content_length_is_rejected(setup: Any, value: str) -> None:
    response = Response({}, headers={"Content-Length": value})
    ready(setup, response)
    with pytest.raises(FabricResultError, match="invalid response length"):
        show(setup)
    assert response.closed
    assert not response.read


@pytest.mark.parametrize("raw", [b"", b"x" * 256])
def test_empty_or_exact_byte_limit_preview_is_preserved(setup: Any, raw: bytes) -> None:
    ready(setup, lambda transport: Response({
        "state": "available",
        "output": {"status": "ok", "data": {"text/plain": envelope(transport, raw)}},
    }))
    assert show(setup) == raw.decode()


def test_statement_error_status_fails_even_while_running(setup: Any) -> None:
    ready(setup, Response({
        "state": "running", "output": {"status": "error", "evalue": SECRET},
    }))
    with pytest.raises(FabricLivyError, match="remote Spark preview failed") as caught:
        show(setup)
    assert_redacted(caught.value)


def test_lost_statement_poll_blocks_another_submission(setup: Any) -> None:
    ready(setup, *[requests.ConnectionError(SECRET) for _ in range(4)])
    with pytest.raises(FabricLivyError, match="retries were exhausted"):
        show(setup)
    with pytest.raises(FabricUnknownOutcomeError):
        show(setup)
    assert setup.transport.methods().count("POST") == 2


@pytest.mark.parametrize("phase", ["create", "poll"])
def test_keyboard_interrupt_blocks_replay_and_releases_operation_lock(
    setup: Any, phase: str,
) -> None:
    interrupted = KeyboardInterrupt()

    def interrupt(transport: Transport) -> Response:
        raise interrupted

    if phase == "create":
        setup.transport.events.append(interrupt)
    else:
        ready(setup, interrupt, Response({}, 204))
    with pytest.raises(KeyboardInterrupt) as caught:
        show(setup)
    assert caught.value is interrupted
    request_count = len(setup.transport.calls)
    with pytest.raises(FabricUnknownOutcomeError, match="prior operation"):
        show(setup)
    assert len(setup.transport.calls) == request_count
    assert setup.client._lock.acquire(blocking=False)
    setup.client._lock.release()
    setup.client.close()
    assert setup.transport.closed
    assert setup.transport.methods() == (
        ["POST"] if phase == "create" else ["POST", "GET", "POST", "GET", "DELETE"]
    )


def test_failed_preview_cannot_be_reexecuted_on_same_client(setup: Any) -> None:
    ready(setup, Response({"state": "available", "output": {"status": "error"}}))
    with pytest.raises(FabricLivyError, match="remote Spark preview failed"):
        show(setup)
    before = len(setup.transport.calls)
    with pytest.raises(FabricLivyError, match="prior operation"):
        show(setup)
    assert len(setup.transport.calls) == before


def test_close_signals_active_polling_and_deletes_session(
    setup: Any, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from dataclasses import replace

    setup.client = LivyClient(
        replace(setup.config, request_timeout=0.2, poll_interval=60), setup.credential,
    )
    entered = threading.Event()
    release = threading.Event()
    monkeypatch.setattr(livy.time, "sleep", lambda seconds: release.wait(timeout=2))

    def running(transport: Transport) -> Response:
        entered.set()
        return Response({"state": "running"})

    ready(setup, running, Response({}, 204))
    with ThreadPoolExecutor(max_workers=1) as executor:
        future = executor.submit(show, setup)
        assert entered.wait(timeout=2)
        try:
            setup.client.close()
        finally:
            release.set()
        with pytest.raises(FabricLivyError, match="closing"):
            future.result(timeout=2)
    assert setup.transport.methods() == ["POST", "GET", "POST", "GET", "DELETE"]
    assert setup.transport.closed


def test_close_signal_during_create_retains_acknowledged_session_for_cleanup(setup: Any) -> None:
    def create_then_close(transport: Transport) -> Response:
        setup.client._closing.set()
        return Response({"id": "created-during-close"}, 202)

    setup.transport.events = [create_then_close, Response({}, 204)]
    with pytest.raises(FabricLivyError, match="closing"):
        show(setup)
    setup.client.close()
    assert setup.transport.methods() == ["POST", "DELETE"]
    assert setup.transport.calls[-1][1].endswith("/sessions/created-during-close")


@pytest.mark.parametrize(
    "event",
    [
        Response({"state": "available", "output": {"status": "ok", "data": {}}}),
        Response({"state": "cancelled"}),
        Response({}, 400),
    ],
)
def test_all_definitive_statement_failures_poison_client(setup: Any, event: Any) -> None:
    ready(setup, event)
    with pytest.raises(FabricLivyError):
        show(setup)
    before = len(setup.transport.calls)
    with pytest.raises(FabricLivyError, match="prior operation"):
        show(setup)
    assert len(setup.transport.calls) == before


@pytest.mark.parametrize("dataframe", [False, True])
@pytest.mark.parametrize("logging_enabled", [False, True])
def test_real_connect_show_reaches_livy_once(
    setup: Any, capsys: pytest.CaptureFixture[str],
    dataframe: bool,
    isolated_example_import: None,
    logging_enabled: bool, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from pyspark.sql.connect.session import SparkSession

    from fabric.spark.livy.connect.bridge import LocalBridge

    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("ADAPTER_LOGGING", str(logging_enabled))
    adapter_log = AdapterLog.from_environment()
    setup.client._adapter_log = adapter_log
    ready(setup, available, Response({}, 204))
    bridge = LocalBridge(setup.client, setup.config, adapter_log=adapter_log)
    session = SparkSession(connection=bridge.connection)
    try:
        if dataframe:
            example = Path(__file__).resolve().parents[1].joinpath(
                "examples", "customer_summary_pyspark.py"
            )
            runpy.run_path(str(example))["run_customer_summary"](session).show(n=5, truncate=False)
        else:
            session.sql("SELECT 1 AS x").show(n=5, truncate=False)
        assert capsys.readouterr().out == TABLE + "\n"
        submissions = [
            options["json"]
            for method, url, options in setup.transport.calls
            if method == "POST" and url.endswith("/statements")
        ]
        assert len(submissions) == 1
        assert submissions[0]["kind"] == "pyspark"
        if dataframe:
            assert "spark.table('sf1.store_sales')" in submissions[0]["code"]
            assert "_f.count('*')" in submissions[0]["code"]
            assert ".desc_nulls_last()" in submissions[0]["code"]
            assert "spark.sql(" not in submissions[0]["code"]
        else:
            assert "spark.sql('SELECT 1 AS x')" in submissions[0]["code"]
        assert ".showString(5, 0, False)" in submissions[0]["code"]
        if logging_enabled:
            files = list((tmp_path / "logs").glob("adapter-*.jsonl"))
            assert len(files) == 1
            text = files[0].read_text(encoding="utf-8")
            records = [json.loads(line) for line in text.splitlines()]
            workloads = [
                record for record in records if record["event"] == "livy_statement_prepared"
            ]
            assert len(workloads) == 1
            workload = workloads[0]
            assert workload["code"] == submissions[0]["code"]
            assert workload["kind"] == submissions[0]["kind"]
            plans = [record for record in records if record["event"] == "logical_plan"]
            assert len(plans) == (1 if dataframe else 2)
            show_plan = plans[-1]
            assert "show_string" in show_plan["plan"]["root"]
            assert show_plan["session_id"] == workload["session_id"] == session.session_id
            assert show_plan["operation_id"] == workload["operation_id"]
            if dataframe:
                assert "sql" not in workload
            else:
                assert workload["sql"] == "SELECT 1 AS x"
            assert SECRET not in text
            assert bridge._token not in text
            assert "Authorization" not in text
            assert TABLE not in text
        else:
            assert not (tmp_path / "logs").exists()
    finally:
        try:
            session.stop()
        finally:
            bridge.close()
    assert setup.transport.closed
    assert setup.transport.methods().count("DELETE") == 1


def test_code_logging_failure_prevents_statement_submission(setup: Any) -> None:
    from unittest.mock import Mock

    adapter_log = Mock(spec=AdapterLog)
    adapter_log.livy_code.side_effect = FabricLoggingError("Cannot write the adapter log.")
    setup.client._adapter_log = adapter_log
    setup.transport.events.extend([
        Response({"id": "owned-session"}, 202),
        Response({"state": "idle"}),
        Response({}, 204),
    ])
    with pytest.raises(FabricLoggingError, match="Cannot write"):
        show(setup)
    assert setup.transport.methods() == ["POST", "GET"]
    setup.client.close()
    assert setup.transport.methods() == ["POST", "GET", "DELETE"]


def test_generated_dataframe_workload_preserves_identifier_and_show_options(setup: Any) -> None:
    from pyspark.sql.connect.proto import relations_pb2 as relations

    identifier = "t'); raise RuntimeError('not Python'); #\n"
    relation = relations.Relation()
    relation.read.named_table.unparsed_identifier = identifier
    program = compile_dataframe(relation)
    observed: dict[str, Any] = {}

    def show_string(n: int, truncate: int, vertical: bool) -> str:
        observed["options"] = (n, truncate, vertical)
        return TABLE

    def table(value: str) -> Any:
        observed["table"] = value
        return SimpleNamespace(_jdf=SimpleNamespace(showString=show_string))

    namespace = {"spark": SimpleNamespace(table=table)}
    output = io.StringIO()
    with redirect_stdout(output):
        exec(setup.client._code(program, 0, 0, True, "abc123"), namespace)
    assert observed == {"table": identifier, "options": (0, 0, True)}
    assert setup.client._decode(output.getvalue(), "abc123") == TABLE
    assert "_df0" not in namespace
    assert "_fabric_sql_preview" not in namespace


@pytest.mark.parametrize(("n", "truncate", "vertical"), [
    (-1, 0, False), (11, 0, False), (True, 0, False),
    (1, -1, False), (1, 257, False), (1, 0, 1),
])
def test_invalid_dataframe_show_options_do_not_contact_fabric(
    setup: Any, n: Any, truncate: Any, vertical: Any,
) -> None:
    from pyspark.sql.connect.proto import relations_pb2 as relations

    relation = relations.Relation()
    relation.read.named_table.unparsed_identifier = "t"
    with pytest.raises(ValueError):
        setup.client.show_dataframe(compile_dataframe(relation), n, truncate, vertical)
    assert setup.transport.calls == []


@pytest.fixture
def reusable(setup: Any, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Any:
    from dataclasses import replace

    setup.config = replace(setup.config, livy_session_reuse=True)
    claims = {
        "tid": "33333333-3333-4333-8333-333333333333",
        "oid": "44444444-4444-4444-8444-444444444444",
    }
    encoded = base64.urlsafe_b64encode(json.dumps(claims).encode()).decode().rstrip("=")
    setup.credential.token = f"e30.{encoded}.synthetic-signature"
    setup.cache = tmp_path / "sessions"
    monkeypatch.setattr(
        "fabric.spark.livy.connect.session_reuse.cache_directory", lambda: setup.cache,
    )
    clients: list[LivyClient] = []

    def new_client() -> LivyClient:
        client = LivyClient(setup.config, setup.credential)
        monkeypatch.setattr(
            client._closing, "wait",
            lambda timeout: setup.clock.sleep(timeout) or client._closing.is_set(),
        )
        clients.append(client)
        return client

    setup.new_client = new_client
    setup.client = new_client()
    setup.key = reuse_key(setup.config, setup.credential.token, setup.client._scopes)
    yield setup
    for client in clients:
        if client._lease is not None:
            client._lease.close()


def cache_session(setup: Any, session_id: str = "cached-session") -> None:
    lease = SessionLease.acquire(setup.key, setup.clock.now + 10, threading.Event())
    try:
        lease.save(session_id)
    finally:
        lease.close()


def test_reuse_survives_client_close_without_another_create(reusable: Any) -> None:
    ready(reusable, available)
    assert show(reusable) == TABLE
    assert not list(reusable.cache.glob("*.json"))
    reusable.client.close()
    saved = json.loads(next(reusable.cache.glob("*.json")).read_text())
    assert saved["session_id"] == "owned-session"
    assert reusable.transport.methods().count("DELETE") == 0

    reusable.client = reusable.new_client()
    reusable.transport.events.extend([
        Response({"id": "owned-session", "kind": "pyspark", "state": "idle"}),
        Response({"id": 1}),
        available,
    ])
    assert show(reusable) == TABLE
    reusable.client.close()
    creates = [
        url for method, url, _ in reusable.transport.calls
        if method == "POST" and url.endswith("/sessions")
    ]
    assert len(creates) == 1
    assert reusable.client._session_id == "owned-session"
    assert reusable.transport.methods().count("DELETE") == 0
    assert reusable.transport.closed


@pytest.mark.parametrize(
    "expired", ["missing", "dead", "error", "killed", "success", "shutting_down"],
)
def test_expired_cached_session_is_replaced_before_submission(reusable: Any, expired: str) -> None:
    cache_session(reusable)
    reusable.transport.events.append(
        Response({}, 404) if expired == "missing" else Response({"state": expired})
    )
    ready(reusable, available)
    assert show(reusable) == TABLE
    reusable.client.close()
    assert reusable.transport.methods() == ["GET", "POST", "GET", "POST", "GET"]
    assert reusable.client._session_id == "owned-session"


def test_session_expiring_between_actions_is_replaced_without_replaying(reusable: Any) -> None:
    ready(reusable, available)
    assert show(reusable) == TABLE
    reusable.transport.events.extend([
        Response({}, 404), Response({"id": "replacement-session"}),
        Response({"state": "idle"}), Response({"id": 0}), available,
    ])
    assert show(reusable) == TABLE
    reusable.client.close()
    assert reusable.client._session_id == "replacement-session"
    assert len([
        url for method, url, _ in reusable.transport.calls
        if method == "POST" and url.endswith("/statements")
    ]) == 2


def test_busy_cached_session_is_waited_for_not_replaced(reusable: Any) -> None:
    cache_session(reusable)
    reusable.transport.events.extend([
        Response({"state": "busy"}), Response({"state": "idle"}),
        Response({"id": 0}), available,
    ])
    assert show(reusable) == TABLE
    reusable.client.close()
    assert reusable.clock.delays == [1]
    assert not any(
        method == "POST" and url.endswith("/sessions")
        for method, url, _ in reusable.transport.calls
    )


@pytest.mark.parametrize("state", ["unknown", None, {"bad": "state"}])
def test_unknown_cached_state_fails_without_cold_fallback(reusable: Any, state: Any) -> None:
    cache_session(reusable)
    reusable.transport.events = [Response({"state": state})]
    with pytest.raises(FabricResultError, match="unknown"):
        show(reusable)
    reusable.client.close()
    assert reusable.transport.methods() == ["GET"]


@pytest.mark.parametrize("details", [{"id": "other-session"}, {"kind": "spark"}])
def test_cached_session_identity_and_kind_are_verified(
    reusable: Any, details: dict[str, str],
) -> None:
    cache_session(reusable)
    reusable.transport.events = [Response({"state": "idle", **details})]
    with pytest.raises(FabricResultError):
        show(reusable)
    reusable.client.close()
    assert reusable.transport.methods() == ["GET"]


@pytest.mark.parametrize("status", [401, 403, 400])
def test_failed_cache_validation_never_falls_back_to_creation(reusable: Any, status: int) -> None:
    cache_session(reusable)
    reusable.transport.events = [Response({}, status)]
    with pytest.raises((FabricAuthenticationError, FabricLivyError)):
        show(reusable)
    reusable.client.close()
    assert reusable.transport.methods() == ["GET"]
    assert len(list(reusable.cache.glob("*.json"))) == 1


def test_transient_cache_probe_failure_exhausts_reads_without_creating(reusable: Any) -> None:
    cache_session(reusable)
    reusable.transport.events = [Response({}, 500) for _ in range(4)]
    with pytest.raises(FabricLivyError, match="retries were exhausted"):
        show(reusable)
    reusable.client.close()
    assert reusable.transport.methods() == ["GET"] * 4


def test_unknown_submission_outcome_is_not_cached_or_replayed(reusable: Any) -> None:
    cache_session(reusable)
    reusable.transport.events.extend([
        Response({"state": "idle"}), requests.Timeout(SECRET), Response({}, 204),
    ])
    with pytest.raises(FabricUnknownOutcomeError):
        show(reusable)
    reusable.client.close()
    assert reusable.transport.methods() == ["GET", "POST", "DELETE"]
    assert not list(reusable.cache.glob("*.json"))


def test_statement_404_does_not_recreate_or_repeat_work(reusable: Any) -> None:
    cache_session(reusable)
    reusable.transport.events.extend([
        Response({"state": "idle"}), Response({"id": 0}), Response({}, 404), Response({}, 204),
    ])
    with pytest.raises(FabricLivyError):
        show(reusable)
    assert reusable.client._uncertain
    reusable.client.close()
    assert reusable.transport.methods() == ["GET", "POST", "GET", "DELETE"]
    assert not list(reusable.cache.glob("*.json"))


def test_reuse_does_not_keep_failed_session(reusable: Any) -> None:
    ready(
        reusable, Response({"state": "available", "output": {"status": "error"}}),
        Response({}, 204),
    )
    with pytest.raises(FabricLivyError):
        show(reusable)
    reusable.client.close()
    assert reusable.transport.methods().count("DELETE") == 1
    assert not list(reusable.cache.glob("*.json"))


def test_retention_failure_deletes_owned_session_and_reports_error(
    reusable: Any, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from unittest.mock import Mock

    ready(reusable, available, Response({}, 204))
    assert show(reusable) == TABLE
    monkeypatch.setattr(
        SessionLease, "save", Mock(side_effect=FabricSessionReuseError("cache full")),
    )
    with pytest.raises(FabricSessionReuseError, match="cache full"):
        reusable.client.close()
    assert reusable.transport.methods().count("DELETE") == 1
    assert reusable.transport.closed
    assert not list(reusable.cache.glob("*.json"))


def test_reuse_requires_identity_before_cache_or_network(reusable: Any) -> None:
    reusable.credential.token = "opaque"
    with pytest.raises(FabricAuthenticationError, match="identity-bearing"):
        show(reusable)
    reusable.client.close()
    assert reusable.transport.calls == []
    assert not reusable.cache.exists()


def test_live_client_wont_switch_token_identity(reusable: Any) -> None:
    from unittest.mock import Mock

    cache_session(reusable)
    changed = json.dumps({
        "tid": "33333333-3333-4333-8333-333333333333",
        "oid": "99999999-9999-4999-8999-999999999999",
    }).encode()
    changed_token = "e30." + base64.urlsafe_b64encode(changed).decode().rstrip("=") + ".signature"
    reusable.credential.get_token = Mock(side_effect=[
        AccessToken(reusable.credential.token, 2_000_000_000),
        AccessToken(changed_token, 2_000_000_000),
    ])
    with pytest.raises(FabricAuthenticationError, match="identity changed"):
        show(reusable)
    reusable.client.close()
    assert reusable.transport.calls == []
