"""Identity-scoped metadata and exclusive cross-process leases for warm sessions."""

import base64
import binascii
import errno
import hashlib
import json
import os
import re
import sys
import threading
import time
from contextlib import ExitStack
from pathlib import Path
from typing import BinaryIO
from uuid import UUID

if sys.platform == "win32":
    import msvcrt
else:
    import fcntl

from .config import FabricConfig
from .errors import FabricAuthenticationError, FabricSessionReuseError, FabricTimeoutError


def reuse_key(
    config: FabricConfig, token: str, scopes: tuple[str, ...],
    *, extra: dict[str, str] | None = None,
) -> str:
    # Claims partition a local cache, not an authorization decision. Fabric must
    # still validate this bearer token on every authenticated session request.
    try:
        if len(token) > 65_536:
            raise ValueError
        parts = token.split(".")
        if len(parts) != 3:
            raise ValueError
        encoded = parts[1]
        claims = json.loads(base64.b64decode(
            encoded + "=" * (-len(encoded) % 4), altchars=b"-_", validate=True,
        ))
        if not isinstance(claims, dict):
            raise ValueError
        tenant = str(UUID(claims["tid"]))
        principal = str(UUID(claims["oid"]))
        application = claims.get("azp", claims.get("appid"))
        if application is not None:
            application = str(UUID(application))
    except (
        ValueError, TypeError, KeyError, AttributeError, UnicodeError, binascii.Error,
        RecursionError,
    ):
        raise FabricAuthenticationError(
            "Session reuse requires an identity-bearing Fabric token with tenant and object "
            "IDs. Set livy_session_reuse=False if the credential uses an opaque token."
        ) from None
    scope = {
        "version": 1,
        "endpoint": config.livy_url,
        "environment": config.environment_id,
        "schema": config.default_schema,
        "tenant": tenant,
        "principal": principal,
        "application": application,
        "scopes": sorted(scopes),
    }
    if config.livy_client != "custom":
        scope["livy_client"] = config.livy_client
    if extra is not None:
        if set(extra) & set(scope):
            raise ValueError("Extra key scope must not replace identity fields.")
        scope.update(extra)
    return hashlib.sha256(json.dumps(scope, sort_keys=True).encode("utf-8")).hexdigest()


def cache_directory() -> Path:
    if sys.platform == "win32":
        base = Path(os.environ.get("LOCALAPPDATA") or Path.home() / "AppData" / "Local")
    else:
        base = Path(os.environ.get("XDG_CACHE_HOME") or Path.home() / ".cache")
    if not base.is_absolute():
        raise FabricSessionReuseError("The user cache directory must be an absolute path.")
    return base / "fabric-spark-livy-connect" / "sessions"


def _try_lock(stream: BinaryIO) -> None:
    stream.seek(0)
    if sys.platform == "win32":
        msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
    else:
        fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)


def _unique_metadata(pairs: list[tuple[str, object]]) -> dict[str, object]:
    record: dict[str, object] = {}
    for key, value in pairs:
        if key in record:
            raise ValueError("Duplicate metadata field.")
        record[key] = value
    return record


class SessionLease:
    """Cache access requires an open lease; only a clean client close publishes a reusable ID."""

    def __init__(self, path: Path, stream: BinaryIO) -> None:
        self._path = path
        self._stream = stream

    @classmethod
    def acquire(
        cls, key: str, deadline: float, closing: threading.Event,
        *, directory: Path | None = None,
    ) -> "SessionLease":
        if re.fullmatch(r"[a-f0-9]{64}", key) is None:
            raise ValueError("Invalid session reuse cache key.")
        if directory is None:
            directory = cache_directory()
        try:
            directory.mkdir(parents=True, exist_ok=True, mode=0o700)
            with ExitStack() as resources:
                stream = resources.enter_context((directory / f"{key}.lock").open("a+b"))
                if stream.tell() == 0:
                    stream.write(b"\0")
                    stream.flush()
                while True:
                    if closing.is_set():
                        raise FabricSessionReuseError("Session reuse was cancelled during close.")
                    if time.monotonic() >= deadline:
                        raise FabricTimeoutError(
                            "Timed out waiting for another client to release its reusable session."
                        )
                    try:
                        _try_lock(stream)
                    except OSError as error:
                        if error.errno not in {errno.EACCES, errno.EAGAIN, errno.EDEADLK}:
                            raise
                    else:
                        lease = cls(directory / f"{key}.json", stream)
                        resources.pop_all()
                        return lease
                    closing.wait(min(0.1, max(0, deadline - time.monotonic())))
        except OSError:
            raise FabricSessionReuseError(
                "Cannot acquire the reusable-session cache. Check user-cache permissions "
                "and disk space, or set livy_session_reuse=False."
            ) from None

    def _ensure_open(self) -> None:
        if self._stream.closed:
            raise FabricSessionReuseError("The reusable-session lease is closed.")

    def read(self) -> str | None:
        self._ensure_open()
        try:
            with self._path.open("rb") as stream:
                raw = stream.read(8193)
        except FileNotFoundError:
            return None
        except OSError:
            raise FabricSessionReuseError("Cannot read the reusable-session cache.") from None
        try:
            if len(raw) > 8192:
                raise ValueError
            record = json.loads(raw, object_pairs_hook=_unique_metadata)
            if (
                not isinstance(record, dict)
                or set(record) != {"version", "session_id"}
                or type(record["version"]) is not int
                or record["version"] != 1
                or not isinstance(record["session_id"], str)
                or not record["session_id"]
            ):
                raise ValueError
        except (ValueError, UnicodeError, RecursionError):
            raise FabricSessionReuseError(
                "Invalid reusable-session metadata. Remove the affected user-cache entry "
                "or set livy_session_reuse=False."
            ) from None
        return record["session_id"]

    def discard(self) -> None:
        self._ensure_open()
        try:
            self._path.unlink(missing_ok=True)
        except OSError:
            raise FabricSessionReuseError("Cannot invalidate the reusable-session cache.") from None

    def save(self, session_id: str) -> None:
        self._ensure_open()
        temporary = self._path.with_suffix(".tmp")
        try:
            try:
                with temporary.open("w", encoding="utf-8") as stream:
                    json.dump({"version": 1, "session_id": session_id}, stream)
                    stream.flush()
                    os.fsync(stream.fileno())
                os.replace(temporary, self._path)
            finally:
                temporary.unlink(missing_ok=True)
        except OSError:
            raise FabricSessionReuseError("Cannot save the reusable-session cache.") from None

    def close(self) -> None:
        try:
            self._stream.close()
        except OSError:
            raise FabricSessionReuseError("Cannot close the reusable-session lease.") from None
