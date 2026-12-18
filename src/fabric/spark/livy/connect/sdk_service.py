"""Public SDK operations underneath the connector's existing execution policies."""

from __future__ import annotations

import re
from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Protocol

from .config import FabricConfig
from .errors import (
    FabricAuthenticationError,
    FabricLivyError,
    FabricLivyRequestError,
    FabricResultError,
    FabricTimeoutError,
    FabricUnknownOutcomeError,
)

if TYPE_CHECKING:
    from microsoft.fabric.livy import LivyClient
    from microsoft.fabric.livy.models import LivyModel

_TRANSIENT_STATUS = {408, 429, 500, 502, 503, 504}
_MAX_RETRIES = 3
_LIST_QUERY = re.compile(r"\$top=([1-9][0-9]{0,2})&\$skip=(0|[1-9][0-9]{0,5})")


class _Remaining(Protocol):
    def __call__(self, deadline: float, *, allow_closing: bool = False) -> float: ...


class _Pause(Protocol):
    def __call__(self, delay: float, deadline: float, *, cleanup: bool = False) -> None: ...


@dataclass(frozen=True)
class _Token:
    token: str


class _Credential:
    def __init__(self, access_token: Callable[[], str], scopes: tuple[str, ...]) -> None:
        self._access_token = access_token
        self._scopes = scopes

    def get_token(self, *scopes: str, **kwargs: Any) -> _Token:
        if scopes != self._scopes or kwargs:
            raise FabricAuthenticationError("Unexpected SDK credential scopes.")
        return _Token(self._access_token())


class SdkLivyService:
    def __init__(
        self, config: FabricConfig, scopes: tuple[str, ...], response_limit: int,
        access_token: Callable[[], str], remaining: _Remaining, pause: _Pause,
        retry_delay: Callable[[str | None, int], float],
    ) -> None:
        try:
            from microsoft.fabric.livy import LivyClient
            from microsoft.fabric.livy.transport import HttpxTransport
        except ImportError:
            raise FabricLivyError(
                "SDK mode requires the approved microsoft-fabric-livy==0.1.0.dev2 package. "
                "Install the verified owner-supplied wheel and its dependencies, or select "
                "livy_client='custom'. See the README SDK installation instructions."
            ) from None
        self._client_type = LivyClient
        self._transport = HttpxTransport(timeout=config.request_timeout)
        self._config = config
        self._scopes = scopes
        self._response_limit = response_limit
        self._credential = _Credential(access_token, scopes)
        self._remaining = remaining
        self._pause = pause
        self._retry_delay = retry_delay
        self._hc_id: str | None = None

    def close(self) -> None:
        self._transport.close()

    def request(
        self, method: str, path: str, deadline: float,
        payload: dict[str, Any] | None = None, *, cleanup: bool = False,
    ) -> dict[str, Any]:
        from microsoft.fabric.livy.errors import (
            LivyHttpError,
            LivyProtocolError,
            LivyTimeoutError,
            LivyTransportError,
        )

        retryable = method == "GET" or (cleanup and method == "DELETE")
        for attempt in range(_MAX_RETRIES + 1):
            budget = self._remaining(deadline, allow_closing=cleanup or method == "DELETE")
            retry_after: str | None = None
            try:
                # Each facade has the caller's remaining budget; the injected transport
                # and its connection pool outlive it and are closed only after cleanup.
                with self._client_type(
                    "https://api.fabric.microsoft.com",
                    workspace_id=self._config.workspace_id,
                    lakehouse_id=self._config.lakehouse_id,
                    api_type="fabric", api_version="2023-12-01",
                    credential=self._credential, credential_scopes=self._scopes,
                    transport=self._transport, max_retries=0,
                    request_timeout=min(self._config.request_timeout, budget),
                    operation_timeout=budget, max_response_bytes=self._response_limit,
                ) as client:
                    result = self._dispatch(client, method, path, payload or {})
                self._remaining(deadline, allow_closing=cleanup or method in {"POST", "DELETE"})
                return result
            except LivyHttpError as error:
                status = error.status_code
                if status in {401, 403}:
                    raise FabricAuthenticationError(
                        "Fabric rejected the supplied credentials."
                    ) from None
                if method == "DELETE" and status == 404:
                    return {}
                if method == "POST" and (
                    300 <= status < 400 or status >= 500 or status == 408
                ):
                    raise FabricUnknownOutcomeError(
                        "Livy submission may have been accepted; it was not retried."
                    ) from None
                if not retryable or status not in _TRANSIENT_STATUS:
                    raise FabricLivyRequestError(status) from None
                retry_after = error.retry_after
            except (LivyTimeoutError, FabricTimeoutError):
                if method == "POST":
                    raise FabricUnknownOutcomeError(
                        "Livy submission acknowledgement is unavailable; its outcome is unknown."
                    ) from None
                raise FabricTimeoutError("The Livy operation deadline expired.") from None
            except LivyProtocolError:
                if method == "POST":
                    raise FabricUnknownOutcomeError(
                        "Livy submission acknowledgement is unavailable; its outcome is unknown."
                    ) from None
                raise FabricResultError("Fabric returned an invalid or oversized JSON response.") \
                    from None
            except LivyTransportError:
                if method == "POST":
                    raise FabricUnknownOutcomeError(
                        "Livy submission transport failed; its outcome is unknown."
                    ) from None
                if not retryable:
                    raise FabricLivyError("Fabric Livy transport failed.") from None
            if attempt == _MAX_RETRIES:
                operation = "cleanup" if cleanup else "read"
                raise FabricLivyError(f"Fabric Livy {operation} retries were exhausted.") from None
            self._pause(self._retry_delay(retry_after, attempt), deadline, cleanup=cleanup)
        raise AssertionError("Unreachable retry state")

    def _dispatch(
        self, client: LivyClient, method: str, path: str, payload: dict[str, Any],
    ) -> dict[str, Any]:
        if "?" in path:
            return self._list_sessions(client, method, path)
        parts = path.strip("/").split("/")
        result: LivyModel
        if parts == ["sessions"] and method == "POST":
            result = client.sessions.create(**payload)
        elif parts == ["highConcurrencySessions"] and method == "POST":
            result = client.high_concurrency_sessions.acquire(**payload)
            identifier = result.id
            if isinstance(identifier, str):
                self._hc_id = identifier
        elif len(parts) == 2 and parts[0] == "highConcurrencySessions":
            acquisition = client.high_concurrency_sessions.get(parts[1])
            if method == "DELETE":
                acquisition.delete()
                return {}
            if method != "GET":
                raise FabricLivyError("Unsupported SDK management operation.")
            result = acquisition.get()
        else:
            if parts[0] == "sessions" and len(parts) >= 2:
                session = client.sessions.get(parts[1])
                if len(parts) == 2:
                    if method == "DELETE":
                        session.delete()
                        return {}
                    if method != "GET":
                        raise FabricLivyError("Unsupported SDK session operation.")
                    return dict(session.get().raw)
                statements = session.statements
                tail = parts[2:]
            elif (
                len(parts) >= 4 and parts[0] == "highConcurrencySessions"
                and parts[2] == "repls" and self._hc_id is not None
            ):
                statements = client.high_concurrency_sessions.get(
                    self._hc_id, livy_session_id=parts[1],
                ).repls.get(parts[3]).statements
                tail = parts[4:]
            else:
                raise FabricLivyError("Unsupported SDK resource operation.")
            if tail == ["statements"] and method == "POST":
                result = statements.submit(payload["code"], kind=payload["kind"])
            elif len(tail) in {2, 3} and tail[0] == "statements":
                if not tail[1].isascii() or not tail[1].isdigit():
                    raise FabricResultError("Fabric returned a nonnumeric SDK statement ID.")
                statement = statements.get(int(tail[1]))
                if len(tail) == 3 and tail[2] == "cancel" and method == "POST":
                    result = statement.cancel()
                elif len(tail) == 2 and method == "GET":
                    result = statement.get()
                else:
                    raise FabricLivyError("Unsupported SDK statement operation.")
            else:
                raise FabricLivyError("Unsupported SDK statement operation.")
        return dict(result.raw)

    @staticmethod
    def _list_sessions(client: LivyClient, method: str, path: str) -> dict[str, Any]:
        """One bounded page of ``GET /sessions``; only exact ``$top``/``$skip`` are accepted."""
        resource, _, query = path.partition("?")
        match = _LIST_QUERY.fullmatch(query)
        if method != "GET" or resource != "/sessions" or match is None:
            raise FabricLivyError("Unsupported SDK resource operation.")
        result = client.sessions.list(top=int(match[1]), skip=int(match[2]))
        return dict(result.raw)
