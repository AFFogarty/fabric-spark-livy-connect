"""Opt-in keeper process: bounded no-op keepalives for a detached tracked session.

Started only by ``detach(keep_alive_for=...)``. It receives non-secret data over a pipe,
acquires its own credential, holds the slot lease, sends journaled no-op statements
until its deadline or a takeover request, then clears its record entry and exits.
It never runs user code and never changes session state beyond keepalives.
"""

from __future__ import annotations

import json
import logging
import os
import re
import subprocess
import sys
import threading
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import IO, Any
from urllib.parse import urlsplit

from .auth import create_credential, normalize_authentication
from .errors import FabricReattachError, FabricSparkError
from .session_reattach import (
    TIMESTAMP,
    Keeper,
    RecordStore,
    is_uuid,
    reattach_key,
    timestamp_seconds,
)
from .session_reuse import reuse_key

DEFAULT_INTERVAL = 300.0
_HANDOVER_BYTES = 8192
_START_TIMEOUT = 90.0
_STOP_TIMEOUT = 5.0
_TAKEOVER_POLL = 1.0
_KEY = re.compile(r"[a-f0-9]{64}\Z")
_SLOT = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}\Z")
# Only what Python, the Azure CLI credential, locale and TLS verification need.
_ALLOWED_ENVIRONMENT = frozenset({
    "PATH", "SYSTEMROOT", "WINDIR", "COMSPEC", "PATHEXT", "TEMP", "TMP", "HOME",
    "USERPROFILE", "HOMEDRIVE", "HOMEPATH", "APPDATA", "LOCALAPPDATA", "XDG_CACHE_HOME",
    "XDG_CONFIG_HOME", "AZURE_CONFIG_DIR", "LANG", "SSL_CERT_FILE", "SSL_CERT_DIR",
    "REQUESTS_CA_BUNDLE", "CURL_CA_BUNDLE",
})
_LOCALE = re.compile(r"LC_[A-Z]+\Z")
_PROXY_OPT_IN = "FABRIC_KEEPER_PROXY"
_PROXIES = frozenset({"HTTPS_PROXY", "HTTP_PROXY"})
_PROXY_HOST = re.compile(r"[A-Za-z0-9.-]{1,253}\Z|[0-9A-Fa-f:.]{2,45}\Z")
_NO_PROXY = re.compile(r"[A-Za-z0-9.,*_:/\[\] -]{1,4096}\Z")


@dataclass(frozen=True)
class KeeperCredential:
    """Non-secret settings that let the keeper recreate the session's credential."""

    authentication: str
    tenant_id: str | None = None
    client_id: str | None = None
    certificate_path: str | None = None
    send_certificate_chain: bool = False

    def to_message(self) -> dict[str, object]:
        return {
            "authentication": self.authentication, "tenant_id": self.tenant_id,
            "client_id": self.client_id, "certificate_path": self.certificate_path,
            "send_certificate_chain": self.send_certificate_chain,
        }


def keeper_credential(
    authentication: str, tenant_id: str | None, client_id: str | None, *,
    client_secret: str | None = None, certificate_path: str | None = None,
    certificate_password: str | None = None, send_certificate_chain: bool = False,
    access_token: str | None = None,
) -> KeeperCredential | None:
    """Return recreatable settings, or None when recreating would require a secret."""
    try:
        method = normalize_authentication(authentication)
    except ValueError:
        return None
    if client_secret is not None or certificate_password is not None or access_token is not None:
        return None
    if method == "azure-cli":
        return KeeperCredential(method, tenant_id)
    if method == "client-certificate" and certificate_path is not None:
        return KeeperCredential(
            method, tenant_id, client_id, certificate_path, send_certificate_chain,
        )
    return None


def keeper_environment() -> dict[str, str]:
    """An allowlisted environment; proxies only on request and without credentials."""
    environment = {
        name: value for name, value in os.environ.items()
        if name.upper() in _ALLOWED_ENVIRONMENT or _LOCALE.match(name.upper())
    }
    if os.environ.get(_PROXY_OPT_IN, "").strip().lower() == "true":
        for name, value in os.environ.items():
            if name.upper() in _PROXIES:
                endpoint = _proxy_endpoint(value)
                if endpoint is not None:
                    environment[name] = endpoint
            elif name.upper() == "NO_PROXY" and _NO_PROXY.fullmatch(value):
                environment[name] = value
    return environment


def _proxy_endpoint(value: str) -> str | None:
    """Scheme, host and port only; userinfo, path and query never reach the keeper."""
    try:
        parsed = urlsplit(value.strip())
        port = parsed.port
    except ValueError:
        return None
    host = parsed.hostname
    if parsed.scheme not in {"http", "https"} or not host or not _PROXY_HOST.fullmatch(host):
        return None
    if ":" in host:
        host = f"[{host}]"
    return f"{parsed.scheme}://{host}" + ("" if port is None else f":{port}")


def start_keeper(
    store: RecordStore, slot: str, deadline: str, interval: float,
    credential: KeeperCredential,
) -> subprocess.Popen[bytes]:
    """Launch a detached keeper; only non-secret data crosses, and only over a pipe."""
    handover = {
        "version": 1, "directory": str(store.directory), "key": store.key, "slot": slot,
        "deadline": deadline, "interval": interval, "credential": credential.to_message(),
    }
    data = (json.dumps(handover, ensure_ascii=True) + "\n").encode("ascii")
    if len(data) > _HANDOVER_BYTES:
        raise FabricReattachError("keeper_failed")
    options: dict[str, Any] = {
        "stdin": subprocess.PIPE, "stdout": subprocess.PIPE, "stderr": subprocess.DEVNULL,
        "close_fds": True, "env": keeper_environment(),
    }
    command = [sys.executable, "-m", "fabric.spark.livy.connect.keeper"]
    try:
        if sys.platform == "win32":
            flags = subprocess.DETACHED_PROCESS | subprocess.CREATE_NEW_PROCESS_GROUP
            try:
                process = subprocess.Popen(
                    command, creationflags=flags | subprocess.CREATE_BREAKAWAY_FROM_JOB,
                    **options,
                )
            except OSError:
                # A job that forbids breakaway still allows a detached, separate group.
                process = subprocess.Popen(command, creationflags=flags, **options)
        else:
            process = subprocess.Popen(command, start_new_session=True, **options)
    except (OSError, ValueError):
        raise FabricReattachError("keeper_failed") from None
    try:
        assert process.stdin is not None
        with process.stdin:
            process.stdin.write(data)
    except OSError:
        _stop_keeper(process)
        if process.stdout is not None:
            process.stdout.close()
        raise FabricReattachError("keeper_failed") from None
    return process


def _stop_keeper(process: subprocess.Popen[bytes]) -> None:
    try:
        if process.poll() is None:
            process.kill()
        process.wait(timeout=_STOP_TIMEOUT)
    except (OSError, subprocess.TimeoutExpired):
        pass


def await_keeper(process: subprocess.Popen[bytes], session_id: str | None) -> None:
    """Wait for the keeper to hold the slot; it must confirm with one bounded line."""
    result: list[bytes] = []
    stdout = process.stdout
    assert stdout is not None
    def read_confirmation() -> None:
        try:
            result.append(stdout.readline(256))
        except OSError:
            pass
        finally:
            try:
                stdout.close()
            except OSError:
                pass

    reader = threading.Thread(
        target=read_confirmation, daemon=True, name="fabric-keeper-start",
    )
    reader.start()
    reader.join(_START_TIMEOUT)
    if not result or result[0] != b'{"status": "keeping"}\n':
        # Closing a buffered pipe from this thread can block behind readline's lock.
        # End the writer first; the reader owns closing its pipe.
        _stop_keeper(process)
        reader.join(_STOP_TIMEOUT)
        raise FabricReattachError("keeper_failed", session_id=session_id)


# Keeper process ----------------------------------------------------------------------


def _handover(raw: bytes) -> dict[str, Any]:
    value = json.loads(raw.decode("ascii"))
    credential = value.get("credential") if isinstance(value, dict) else None
    if (
        not isinstance(value, dict)
        or set(value) != {"version", "directory", "key", "slot", "deadline", "interval",
                          "credential"}
        or value["version"] != 1 or type(value["version"]) is not int
        or not isinstance(value["directory"], str) or not Path(value["directory"]).is_absolute()
        or not isinstance(value["key"], str) or not _KEY.fullmatch(value["key"])
        or not isinstance(value["slot"], str) or not _SLOT.fullmatch(value["slot"])
        or not isinstance(value["deadline"], str) or not TIMESTAMP.fullmatch(value["deadline"])
        or type(value["interval"]) not in (int, float) or not 60 <= value["interval"] <= 1800
        or not isinstance(credential, dict)
        or set(credential) != {"authentication", "tenant_id", "client_id", "certificate_path",
                               "send_certificate_chain"}
        or credential["authentication"] not in {"azure-cli", "client-certificate"}
        or any(
            credential[name] is not None and not is_uuid(credential[name])
            for name in ("tenant_id", "client_id")
        )
        or (credential["certificate_path"] is not None
            and not isinstance(credential["certificate_path"], str))
        or type(credential["send_certificate_chain"]) is not bool
    ):
        raise ValueError("Invalid keeper handover.")
    return value


def keep(handover: dict[str, Any], announce: IO[bytes] | None) -> str:
    """Hold the slot and send keepalives; returns the exit reason."""
    from .config import FabricConfig
    from .livy import LivyClient

    deadline = timestamp_seconds(handover["deadline"])
    option = handover["credential"]
    credential = create_credential(
        option["authentication"], option["tenant_id"], option["client_id"],
        certificate_path=option["certificate_path"],
        send_certificate_chain=option["send_certificate_chain"],
    )
    try:
        store, _ = RecordStore.acquire(
            handover["key"], time.monotonic() + _START_TIMEOUT / 2, threading.Event(),
            directory=Path(handover["directory"]),
        )
        try:
            record = store.read()
            if record is None or record.phase != "ready" or record.livy_session_id is None:
                return "invalid"
            binding = record.binding
            config = FabricConfig(
                binding.workspace_id, binding.lakehouse_id,
                default_schema=binding.default_schema, environment_id=binding.environment_id,
                livy_client=binding.backend, reattach="require", reattach_slot=handover["slot"],
            )
            client = LivyClient(config, credential, scopes=credential.scopes)
            try:
                # The keeper's own identity must derive the same slot key.
                token = credential.get_token(*credential.scopes).token
                if reattach_key(config, token, credential.scopes) != handover["key"]:
                    return "identity"
                client._identity_key = reuse_key(config, token, credential.scopes)
                client.adopt(store, record)
                client.mark_keeper(Keeper(os.getpid(), handover["deadline"]))
                reason = "keepalive_failed"
                try:
                    if announce is not None:
                        announce.write(b'{"status": "keeping"}\n')
                        announce.flush()
                        announce.close()
                    reason = client.keep_alive_until(
                        deadline, float(handover["interval"]), store.takeover_requested,
                        _TAKEOVER_POLL,
                    )
                    return reason
                finally:
                    client.release_keeper(reason)
            finally:
                try:
                    store.takeover_path.unlink(missing_ok=True)
                except OSError:
                    pass
                # Never close(): that would delete the session. Only stop the transport.
                client.abandon()
        finally:
            try:
                store.takeover_path.unlink(missing_ok=True)
            except OSError:
                pass
            store.close()
    except FabricReattachError:
        return "slot"
    finally:
        credential.close()


def main() -> int:
    logging.disable(logging.CRITICAL)
    with os.fdopen(os.dup(sys.stdout.fileno()), "wb", buffering=0) as announce:
        with open(os.devnull, "wb") as discarded:
            os.dup2(discarded.fileno(), sys.stdout.fileno())
        try:
            handover = _handover(sys.stdin.buffer.readline(_HANDOVER_BYTES + 1))
        except (ValueError, UnicodeError, RecursionError):
            return 1
        finally:
            sys.stdin.close()
        try:
            keep(handover, announce)
        except (FabricSparkError, OSError):
            return 1
    return 0


def deadline_after(seconds: float) -> str:
    return datetime.fromtimestamp(time.time() + seconds, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


if __name__ == "__main__":
    raise SystemExit(main())
