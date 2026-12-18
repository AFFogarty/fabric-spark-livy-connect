"""Private, bounded pipe protocol for an application-owned bridge subprocess."""

import json
import re
import subprocess
import sys
import threading
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from queue import Empty, Queue
from typing import IO, Any, cast

from fabric.spark.livy.connect.config import FabricConfig
from fabric.spark.livy.connect.errors import REATTACH_REASONS, FabricReattachError, FabricSparkError
from fabric.spark.livy.connect.session_reattach import (
    LIVY_ID,
    ReattachInfo,
    decode_operation,
    encode_operation,
    validate_keep_alive_for,
)

_PROTOCOL_VERSION = 1
_MAX_REQUEST_BYTES = 131_072
_MAX_RESPONSE_BYTES = 4096
_MAX_CONTROL_BYTES = 1024
_STARTUP_TIMEOUT = 30.0
_CLOSE_TIMEOUT = 65.0
_TERMINATE_TIMEOUT = 5.0
_CONNECTION = re.compile(r"sc://localhost:([0-9]{1,5})/;token=[A-Za-z0-9_-]{43}")
_STARTUP_ERRORS = {
    "request": "The isolated bridge rejected its configuration. Check the session options.",
    "credential": (
        "The isolated bridge could not initialize credentials. Check the authentication "
        "method, required options, and certificate access."
    ),
    "backend": "The isolated bridge could not initialize Livy. Check the session configuration.",
    "bridge": "The isolated bridge could not bind its endpoint. Check local loopback access.",
    "reattach": "The isolated bridge could not attach the tracked session.",
}
_CONTROL_ERRORS = {
    "detach": "The isolated bridge could not detach; the session remains open.",
    "acknowledge": "The isolated bridge could not acknowledge the reattach fence.",
}
_CLEANUP_ERROR = (
    "Isolated bridge cleanup could not be confirmed; its Fabric Livy session may remain "
    "active. Check the Fabric session before starting or retrying work."
)


@dataclass(frozen=True)
class CredentialOptions:
    authentication: str = "azure-cli"
    tenant_id: str | None = None
    client_id: str | None = None
    client_secret: str | None = field(default=None, repr=False)
    certificate_path: str | None = field(default=None, repr=False)
    certificate_password: str | None = field(default=None, repr=False)
    send_certificate_chain: bool = False
    access_token: str | None = field(default=None, repr=False)


class _ProtocolError(ValueError):
    def __init__(self) -> None:
        super().__init__("Invalid isolated bridge protocol message.")


def _object(value: object) -> dict[str, object]:
    if not isinstance(value, dict) or not all(isinstance(key, str) for key in value):
        raise _ProtocolError()
    return cast(dict[str, object], value)


def _keys(value: dict[str, object], expected: set[str]) -> None:
    if value.keys() != expected:
        raise _ProtocolError()


def _unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise _ProtocolError()
        result[key] = value
    return result


def _invalid_constant(_value: str) -> object:
    raise _ProtocolError()


def _read_message(stream: IO[bytes], limit: int) -> dict[str, object]:
    return _parse_message(stream.readline(limit + 1), limit)


def _parse_message(raw: bytes, limit: int) -> dict[str, object]:
    if not raw or len(raw) > limit or not raw.endswith(b"\n"):
        raise _ProtocolError()
    try:
        return _object(json.loads(
            raw.decode("utf-8"), object_pairs_hook=_unique_object,
            parse_constant=_invalid_constant,
        ))
    except (ValueError, UnicodeError, RecursionError):
        raise _ProtocolError() from None


def _encode_message(value: dict[str, object], limit: int) -> bytes:
    try:
        result = (json.dumps(value, ensure_ascii=True, allow_nan=False) + "\n").encode("ascii")
    except (ValueError, TypeError, RecursionError):
        raise _ProtocolError() from None
    if len(result) > limit:
        raise _ProtocolError()
    return result


def _write_message(stream: IO[bytes], value: dict[str, object], limit: int) -> None:
    remaining = memoryview(_encode_message(value, limit))
    while remaining:
        written = stream.write(remaining)
        if written is None or written <= 0:
            raise _ProtocolError()
        remaining = remaining[written:]
    stream.flush()


def _string(value: object, *, optional: bool = False) -> str | None:
    if optional and value is None:
        return None
    if not isinstance(value, str):
        raise _ProtocolError()
    return value


def _required_string(value: object) -> str:
    result = _string(value)
    assert result is not None
    return result


def _boolean(value: object) -> bool:
    if type(value) is not bool:
        raise _ProtocolError()
    return cast(bool, value)


def _integer(value: object) -> int:
    if type(value) is not int:
        raise _ProtocolError()
    return cast(int, value)


def _number(value: object) -> float:
    if type(value) not in (int, float):
        raise _ProtocolError()
    return cast(float, value)


def _optional_number(value: object) -> float | None:
    return None if value is None else _number(value)


def _decode_request(
    message: dict[str, object],
) -> tuple[FabricConfig, CredentialOptions, str | None]:
    _keys(message, {"version", "config", "credentials", "adapter_log_directory"})
    if type(message["version"]) is not int or message["version"] != _PROTOCOL_VERSION:
        raise _ProtocolError()
    config = _object(message["config"])
    credentials = _object(message["credentials"])
    _keys(config, set(FabricConfig.__dataclass_fields__))
    _keys(credentials, set(CredentialOptions.__dataclass_fields__))
    try:
        settings = FabricConfig(
            livy_client=_required_string(config["livy_client"]),
            workspace_id=_required_string(config["workspace_id"]),
            lakehouse_id=_required_string(config["lakehouse_id"]),
            default_schema=_string(config["default_schema"], optional=True),
            environment_id=_string(config["environment_id"], optional=True),
            livy_session_reuse=_boolean(config["livy_session_reuse"]),
            high_concurrency=_boolean(config["high_concurrency"]),
            session_tag=_string(config["session_tag"], optional=True),
            checkpoint_storage_root=_string(config["checkpoint_storage_root"], optional=True),
            max_remote_objects=_integer(config["max_remote_objects"]),
            max_remote_plan_bytes=_integer(config["max_remote_plan_bytes"]),
            allow_python_udfs=_boolean(config["allow_python_udfs"]),
            max_python_udf_bytes=_integer(config["max_python_udf_bytes"]),
            sql_passthrough=_boolean(config["sql_passthrough"]),
            allow_streaming=_boolean(config["allow_streaming"]),
            allow_pipelines=_boolean(config["allow_pipelines"]),
            pipeline_error_detail=_required_string(config["pipeline_error_detail"]),
            allow_fabric_streaming_tables=_boolean(config["allow_fabric_streaming_tables"]),
            session_timeout=_number(config["session_timeout"]),
            execution_timeout=_number(config["execution_timeout"]),
            request_timeout=_number(config["request_timeout"]),
            poll_interval=_number(config["poll_interval"]),
            max_display_rows=_integer(config["max_display_rows"]),
            max_display_bytes=_integer(config["max_display_bytes"]),
            max_result_rows=_integer(config["max_result_rows"]),
            max_result_bytes=_integer(config["max_result_bytes"]),
            max_local_rows=_integer(config["max_local_rows"]),
            max_local_bytes=_integer(config["max_local_bytes"]),
            reattach=_required_string(config["reattach"]),
            reattach_slot=_required_string(config["reattach_slot"]),
            keepalive_interval=_optional_number(config["keepalive_interval"]),
            detach_on_interrupt=_boolean(config["detach_on_interrupt"]),
        )
        options = CredentialOptions(
            authentication=_required_string(credentials["authentication"]),
            tenant_id=_string(credentials["tenant_id"], optional=True),
            client_id=_string(credentials["client_id"], optional=True),
            client_secret=_string(credentials["client_secret"], optional=True),
            certificate_path=_string(credentials["certificate_path"], optional=True),
            certificate_password=_string(credentials["certificate_password"], optional=True),
            send_certificate_chain=_boolean(credentials["send_certificate_chain"]),
            access_token=_string(credentials["access_token"], optional=True),
        )
        directory = _string(message["adapter_log_directory"], optional=True)
    except (ValueError, OverflowError):
        raise _ProtocolError() from None
    return settings, options, directory


def _request(
    config: FabricConfig, credentials: CredentialOptions, directory: str | Path | None,
) -> dict[str, object]:
    message: dict[str, object] = {
        "version": _PROTOCOL_VERSION,
        "config": asdict(config),
        "credentials": asdict(credentials),
        "adapter_log_directory": str(directory) if directory is not None else None,
    }
    _decode_request(message)
    return message


def _error(message: dict[str, object], codes: dict[str, str]) -> FabricSparkError:
    """Rebuild a typed error from codes only; free text never crosses the boundary."""
    if set(message) == {
        "status", "code", "reason", "session_id", "previous_livy_session_id",
        "previous_operation",
    }:
        reason = message["reason"]
        session_id, previous_id = message["session_id"], message["previous_livy_session_id"]
        if (
            message["code"] != "reattach" or not isinstance(reason, str)
            or reason not in REATTACH_REASONS
            or any(
                value is not None and (not isinstance(value, str) or not LIVY_ID.fullmatch(value))
                for value in (session_id, previous_id)
            )
        ):
            raise _ProtocolError()
        try:
            operation = decode_operation(message["previous_operation"])
        except ValueError:
            raise _ProtocolError() from None
        return FabricReattachError(
            reason, session_id=cast(str | None, session_id),
            previous_livy_session_id=cast(str | None, previous_id),
            previous_operation=operation,
        )
    _keys(message, {"status", "code"})
    code = message["code"]
    if not isinstance(code, str) or code not in codes:
        raise _ProtocolError()
    return FabricSparkError(codes[code])


def _reattach_error(error: FabricReattachError) -> dict[str, object]:
    return {
        "status": "error", "code": "reattach", "reason": error.reason,
        "session_id": error.session_id,
        "previous_livy_session_id": error.previous_livy_session_id,
        "previous_operation": encode_operation(error.previous_operation),
    }


def _ready(
    message: dict[str, object], *, tracked: bool = False,
) -> str | tuple[str, ReattachInfo]:
    if message.get("status") == "error":
        raise _error(message, _STARTUP_ERRORS)
    _keys(message, {"status", "connection", "reattach"} if tracked else {"status", "connection"})
    connection = message["connection"]
    if message["status"] != "ready" or not isinstance(connection, str):
        raise _ProtocolError()
    match = _CONNECTION.fullmatch(connection)
    if match is None or not 1 <= int(match[1]) <= 65_535:
        raise _ProtocolError()
    if not tracked:
        return connection
    try:
        return connection, ReattachInfo.from_message(message["reattach"])
    except ValueError:
        raise _ProtocolError() from None


def _handshake_timeout(config: FabricConfig) -> float:
    # Attach may wait for the slot, an idle session, an earlier statement and two probes;
    # reattach="new" gives the replacement a full session_timeout after abandoning.
    return (
        2 * config.session_timeout + 2 * config.execution_timeout
        + 4 * config.request_timeout + _STARTUP_TIMEOUT
    )


def _control_timeout(config: FabricConfig) -> float:
    return config.session_timeout + config.execution_timeout + 4 * _STARTUP_TIMEOUT


def _own_process_group() -> dict[str, Any]:
    """Keep a terminal Ctrl+C from a tracked helper; its owner decides close or detach."""
    if sys.platform == "win32":
        return {"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP}
    return {"start_new_session": True}


class ProcessBridge:
    """One bridge per child process; credentials travel only over anonymous pipes."""

    def __init__(
        self, config: FabricConfig, credential_options: CredentialOptions, *,
        adapter_log_directory: str | Path | None = None,
    ) -> None:
        try:
            request = _request(config, credential_options, adapter_log_directory)
            _encode_message(request, _MAX_REQUEST_BYTES)
        except _ProtocolError:
            raise FabricSparkError(
                "Invalid or oversized isolated bridge configuration. Check session options."
            ) from None
        self._closed = False
        self._close_lock = threading.Lock()
        self._responses: Queue[dict[str, object] | None] = Queue()
        self._config = config
        self._tracked = config.reattach != "off"
        self._detached = False
        self._control_lock = threading.Lock()
        self.reattach_info: ReattachInfo | None = None
        try:
            self._process = subprocess.Popen(
                [sys.executable, "-m", "fabric.spark.livy.connect.worker"],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                bufsize=0, close_fds=True,
                # Tracked and pipeline helpers leave the console's process group: Ctrl-C
                # reaches them only through the owner (detach/close or the Interrupt RPC).
                **(_own_process_group() if self._tracked or config.allow_pipelines else {}),
            )
        except (OSError, ValueError):
            raise FabricSparkError(
                "Could not launch the isolated bridge. Verify this Python interpreter "
                "and the fabric-spark-livy-connect installation."
            ) from None
        self._reader = threading.Thread(
            target=self._exchange, args=(request,), name="fabric-bridge-control", daemon=True,
        )
        try:
            self._reader.start()
            if self._tracked:
                # The attach handshake has its own deadline, not the 30-second startup bound.
                started = self._receive(_STARTUP_TIMEOUT)
                if started.get("status") == "error":
                    raise _error(started, _STARTUP_ERRORS)
                _keys(started, {"status"})
                if started["status"] != "attaching":
                    raise _ProtocolError()
                ready = _ready(self._receive(_handshake_timeout(config)), tracked=True)
                assert isinstance(ready, tuple)
                self._connection, self.reattach_info = ready
            else:
                connection = _ready(self._receive(_STARTUP_TIMEOUT))
                assert isinstance(connection, str)
                self._connection = connection
            self.check_alive()
        except FabricSparkError:
            self._closed = True
            try:
                self._terminate()
            finally:
                self._close_pipes()
            raise
        except BaseException as error:
            self._closed = True
            try:
                self._terminate()
            finally:
                self._close_pipes()
            if not isinstance(error, (_ProtocolError, RuntimeError)):
                raise
            raise FabricSparkError(
                "The isolated bridge did not start successfully. Verify the package is installed "
                "in this interpreter, authentication options, and local loopback access."
            ) from None

    def _exchange(self, request: dict[str, object]) -> None:
        stdin, stdout = self._process.stdin, self._process.stdout
        assert stdin is not None and stdout is not None
        try:
            _write_message(stdin, request, _MAX_REQUEST_BYTES)
            request.clear()
            if self._tracked:
                # Tracked helpers answer control requests until they report "closed".
                while raw := stdout.readline(_MAX_RESPONSE_BYTES + 1):
                    self._responses.put(_parse_message(raw, _MAX_RESPONSE_BYTES))
                self._responses.put(None)
                return
            self._responses.put(_read_message(stdout, _MAX_RESPONSE_BYTES))
            closed = _read_message(stdout, _MAX_RESPONSE_BYTES)
            if stdout.read(1):
                raise _ProtocolError()
            self._responses.put(closed)
        except (OSError, ValueError):
            self._responses.put(None)
        finally:
            request.clear()

    def _receive(self, timeout: float) -> dict[str, object]:
        try:
            result = self._responses.get(timeout=max(0.0, timeout))
        except Empty:
            raise FabricSparkError(
                "Timed out waiting for the isolated bridge. Verify the Python installation "
                "and local loopback access."
            ) from None
        if result is None:
            raise FabricSparkError(
                "The isolated bridge disconnected or sent an invalid message. Verify "
                "fabric-spark-livy-connect is installed in this Python interpreter."
            )
        return result

    @property
    def connection(self) -> str:
        self.check_alive()
        return self._connection

    def _control(self, message: dict[str, object]) -> dict[str, object]:
        assert self._process.stdin is not None
        self.check_alive()
        try:
            _write_message(self._process.stdin, message, _MAX_CONTROL_BYTES)
        except (OSError, ValueError):
            raise FabricSparkError(
                "The isolated bridge is not running. Create a new session; do not retry "
                "an action whose remote outcome is unknown."
            ) from None
        return self._receive(_control_timeout(self._config))

    @staticmethod
    def _invalid() -> FabricSparkError:
        return FabricSparkError(
            "The isolated bridge sent an invalid control response. Create a new session."
        )

    def detach(self, keep_alive_for: float | None) -> None:
        """Ask the helper to keep its session; it never runs the destructive close."""
        validate_keep_alive_for(keep_alive_for)
        with self._control_lock:
            if not self._tracked or self._detached:
                raise FabricReattachError("not_tracked" if not self._tracked else "closed")
            response = self._control({"op": "detach", "keep_alive_for": keep_alive_for})
            if response == {"status": "detached"}:
                self._detached = True
                return
            try:
                if response.get("status") != "error":
                    raise _ProtocolError()
                error = _error(response, _CONTROL_ERRORS)
            except _ProtocolError:
                raise self._invalid() from None
            if isinstance(error, FabricReattachError) and error.reason == "keeper_failed":
                self._detached = True
            raise error

    def acknowledge(self) -> ReattachInfo:
        with self._control_lock:
            if not self._tracked or self._detached:
                raise FabricReattachError("not_tracked" if not self._tracked else "closed")
            response = self._control({"op": "acknowledge"})
            try:
                if response.get("status") == "error":
                    error = _error(response, _CONTROL_ERRORS)
                else:
                    _keys(response, {"status", "reattach"})
                    if response["status"] != "acknowledged":
                        raise _ProtocolError()
                    self.reattach_info = ReattachInfo.from_message(response["reattach"])
                    return self.reattach_info
            except ValueError:
                raise self._invalid() from None
            raise error

    def check_alive(self) -> None:
        if self._closed or self._process.poll() is not None:
            raise FabricSparkError(
                "The isolated bridge is not running. Create a new session; do not retry "
                "an action whose remote outcome is unknown."
            )

    def abandon(self) -> None:
        """Close with EOF only: the helper keeps its tracked session without remote cleanup."""
        self._detached = True
        self.close()

    def close(self) -> None:
        with self._close_lock:
            if self._closed:
                return
            self._closed = True
            deadline = time.monotonic() + _CLOSE_TIMEOUT
            try:
                assert self._process.stdin is not None
                if self._tracked and not self._detached:
                    # Explicit close is destructive; EOF alone means the owner went away.
                    _write_message(self._process.stdin, {"op": "close"}, _MAX_CONTROL_BYTES)
                self._process.stdin.close()
                response = self._receive(deadline - time.monotonic())
                if response != {"status": "closed"}:
                    raise _ProtocolError()
                code = self._process.wait(timeout=max(0.0, deadline - time.monotonic()))
                if code != 0:
                    raise _ProtocolError()
            except (FabricSparkError, OSError, ValueError, subprocess.TimeoutExpired):
                try:
                    self._terminate()
                except FabricSparkError:
                    raise FabricSparkError(_CLEANUP_ERROR) from None
                raise FabricSparkError(_CLEANUP_ERROR) from None
            finally:
                self._close_pipes()

    def _terminate(self) -> None:
        if self._process.poll() is not None:
            return
        try:
            self._process.terminate()
            self._process.wait(timeout=_TERMINATE_TIMEOUT)
        except subprocess.TimeoutExpired:
            try:
                self._process.kill()
                self._process.wait(timeout=_TERMINATE_TIMEOUT)
            except (OSError, subprocess.TimeoutExpired):
                raise FabricSparkError(_CLEANUP_ERROR) from None
        except OSError:
            if self._process.poll() is None:
                raise FabricSparkError(_CLEANUP_ERROR) from None

    def _close_pipes(self) -> None:
        failed = False
        for stream in (self._process.stdin, self._process.stdout):
            if stream is not None:
                try:
                    stream.close()
                except OSError:
                    failed = True
        if self._reader.ident is not None:
            self._reader.join(timeout=_TERMINATE_TIMEOUT)
        if failed or self._reader.is_alive():
            raise FabricSparkError(_CLEANUP_ERROR)
