"""Dedicated bridge entry point, never importing or executing the caller's main module."""

import logging
import os
import sys
from contextlib import ExitStack
from typing import IO

from fabric.spark.livy.connect.adapter_logging import AdapterLog
from fabric.spark.livy.connect.auth import create_credential
from fabric.spark.livy.connect.bridge import LocalBridge
from fabric.spark.livy.connect.errors import FabricReattachError, FabricSparkError
from fabric.spark.livy.connect.keeper import keeper_credential
from fabric.spark.livy.connect.livy import LivyClient
from fabric.spark.livy.connect.process_bridge import (
    _MAX_CONTROL_BYTES,
    _MAX_REQUEST_BYTES,
    _MAX_RESPONSE_BYTES,
    _decode_request,
    _keys,
    _parse_message,
    _ProtocolError,
    _read_message,
    _reattach_error,
    _write_message,
)
from fabric.spark.livy.connect.session_reattach import validate_keep_alive_for


def _keep_alive_for(value: object) -> float | None:
    if value is not None and type(value) not in (int, float):
        raise _ProtocolError()
    try:
        validate_keep_alive_for(value)
    except ValueError:
        raise _ProtocolError() from None
    return value  # type: ignore[return-value]


def _control(source: IO[bytes], sink: IO[bytes], bridge: LocalBridge, backend: LivyClient) -> bool:
    """Serve tracked control requests; True only for an explicit close.

    Owner EOF, and a reply the owner can no longer receive, return False.
    """
    while raw := source.readline(_MAX_CONTROL_BYTES + 1):
        message = _parse_message(raw, _MAX_CONTROL_BYTES)
        operation = message.get("op")
        reply: dict[str, object]
        if operation == "close":
            _keys(message, {"op"})
            return True
        if operation == "detach":
            _keys(message, {"op", "keep_alive_for"})
            keep_alive_for = _keep_alive_for(message["keep_alive_for"])
            try:
                bridge.detach(keep_alive_for)
                reply = {"status": "detached"}
            except FabricReattachError as error:
                reply = _reattach_error(error)
            except FabricSparkError:
                reply = {"status": "error", "code": "detach"}
        elif operation == "acknowledge":
            _keys(message, {"op"})
            try:
                reply = {
                    "status": "acknowledged",
                    "reattach": backend.acknowledge_reattach().to_message(),
                }
            except FabricReattachError as error:
                reply = _reattach_error(error)
            except FabricSparkError:
                reply = {"status": "error", "code": "acknowledge"}
        else:
            raise _ProtocolError()
        try:
            _write_message(sink, reply, _MAX_RESPONSE_BYTES)
        except OSError:
            return False
    return False


def _abandon(bridge: LocalBridge, backend: LivyClient) -> None:
    """Stop serving, then end the client without any remote cleanup."""
    try:
        bridge.close()
    finally:
        backend.abandon()


def _serve(source: IO[bytes], sink: IO[bytes]) -> int:
    stage = "request"
    ready = False
    try:
        with ExitStack() as resources:
            config, options, directory = _decode_request(_read_message(source, _MAX_REQUEST_BYTES))
            stage = "credential"
            credential = create_credential(
                options.authentication, options.tenant_id, options.client_id,
                client_secret=options.client_secret,
                certificate_path=options.certificate_path,
                certificate_password=options.certificate_password,
                send_certificate_chain=options.send_certificate_chain,
                access_token=options.access_token,
            )
            keeper = None if config.reattach == "off" else keeper_credential(
                options.authentication, options.tenant_id, options.client_id,
                client_secret=options.client_secret, certificate_path=options.certificate_path,
                certificate_password=options.certificate_password,
                send_certificate_chain=options.send_certificate_chain,
                access_token=options.access_token,
            )
            del options
            resources.callback(credential.close)
            stage = "backend"
            adapter_log = AdapterLog.from_environment(directory)
            backend = LivyClient(
                config, credential, scopes=credential.scopes, adapter_log=adapter_log,
                **({} if keeper is None else {"keeper": keeper}),
            )
            resources.callback(backend.close)
            snapshot = None
            if config.reattach != "off":
                _write_message(sink, {"status": "attaching"}, _MAX_RESPONSE_BYTES)
                stage = "reattach"
                snapshot = backend.attach()
                if snapshot.info.attached:
                    # A local failure before "ready" keeps the session it attached to.
                    resources.callback(lambda: backend.abandon() if not ready else None)
            stage = "bridge"
            bridge = LocalBridge(backend, config, adapter_log=adapter_log, snapshot=snapshot)
            resources.callback(bridge.close)
            message: dict[str, object] = {"status": "ready", "connection": bridge.connection}
            if snapshot is not None:
                message["reattach"] = snapshot.info.to_message()
            _write_message(sink, message, _MAX_RESPONSE_BYTES)
            ready = True
            stage = "cleanup"
            if snapshot is None:
                # EOF is both normal close and abrupt parent death; neither starts remote work.
                if source.read(1):
                    raise ValueError("Unexpected control message.")
            else:
                try:
                    closed = _control(source, sink, bridge, backend)
                except BaseException:
                    # Only an explicit close is destructive: an interrupt or an invalid
                    # control channel keeps the tracked session.
                    _abandon(bridge, backend)
                    raise
                if not closed:
                    # Owner EOF without close keeps the tracked session: no remote cleanup.
                    _abandon(bridge, backend)
        _write_message(sink, {"status": "closed"}, _MAX_RESPONSE_BYTES)
        return 0
    except FabricReattachError as error:
        try:
            if ready:
                _write_message(sink, {"status": "error", "code": "cleanup"}, _MAX_RESPONSE_BYTES)
            else:
                _write_message(sink, _reattach_error(error), _MAX_RESPONSE_BYTES)
        except (OSError, ValueError):
            return 1
        return 1
    except Exception:
        # This is a process boundary: never transmit exception text, traceback, or SDK logs.
        try:
            _write_message(
                sink, {"status": "error", "code": "cleanup" if ready else stage},
                _MAX_RESPONSE_BYTES,
            )
        except (OSError, ValueError):
            return 1
        return 1


def main() -> int:
    logging.disable(logging.CRITICAL)
    # Reserve stdout exclusively for the bounded protocol, even if an SDK writes to fd 1.
    with os.fdopen(os.dup(sys.stdout.fileno()), "wb", buffering=0) as sink:
        with open(os.devnull, "wb") as discarded:
            os.dup2(discarded.fileno(), sys.stdout.fileno())
        return _serve(sys.stdin.buffer, sink)


if __name__ == "__main__":
    raise SystemExit(main())
