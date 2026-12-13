"""Dedicated bridge entry point, never importing or executing the caller's main module."""

import logging
import os
import sys
from contextlib import ExitStack
from typing import IO

from fabric.spark.livy.connect.adapter_logging import AdapterLog
from fabric.spark.livy.connect.auth import create_credential
from fabric.spark.livy.connect.bridge import LocalBridge
from fabric.spark.livy.connect.livy import LivyClient
from fabric.spark.livy.connect.process_bridge import (
    _MAX_REQUEST_BYTES,
    _MAX_RESPONSE_BYTES,
    _decode_request,
    _read_message,
    _write_message,
)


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
            del options
            resources.callback(credential.close)
            stage = "backend"
            adapter_log = AdapterLog.from_environment(directory)
            backend = LivyClient(
                config, credential, scopes=credential.scopes, adapter_log=adapter_log,
            )
            resources.callback(backend.close)
            stage = "bridge"
            bridge = LocalBridge(backend, config, adapter_log=adapter_log)
            resources.callback(bridge.close)
            _write_message(
                sink, {"status": "ready", "connection": bridge.connection}, _MAX_RESPONSE_BYTES,
            )
            ready = True
            stage = "cleanup"
            # EOF is both normal close and abrupt parent death; neither starts remote work.
            if source.read(1):
                raise ValueError("Unexpected control message.")
        _write_message(sink, {"status": "closed"}, _MAX_RESPONSE_BYTES)
        return 0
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
