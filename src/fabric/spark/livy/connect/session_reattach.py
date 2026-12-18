"""Client-termination-safe reattach: public info, local records and remote ownership.

The local record holds only non-secret reconnection data. Every field is validated before
use, and values reach generated remote Python only as ``repr()`` literals.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
import stat
import sys
import threading
import time
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

from .config import REATTACH_MODES, FabricConfig
from .errors import (
    FabricAuthenticationError,
    FabricReattachError,
    FabricSessionReuseError,
    FabricTimeoutError,
    PreviousOperation,
)
from .session_reuse import SessionLease, cache_directory, reuse_key

LIVY_ID = re.compile(r"[A-Za-z0-9_-]{1,128}\Z")
TIMESTAMP = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z\Z")
OPERATION_KINDS = frozenset({
    "read", "write", "cache", "function", "stream_start", "stream_control", "passthrough",
    "mlv", "verify", "keepalive",
})
NON_MUTATIONS = frozenset({"read", "verify", "keepalive"})
OUTCOMES = frozenset({"succeeded", "failed", "unknown"})
DISCARD_REASONS = frozenset({
    "session_gone", "previous_closed", "abandoned", "left_running", "record_invalid",
    "binding_mismatch", "creation_unresolved", "marker_mismatch", "binding_unverified",
})
KEEPER_EXITS = frozenset({"session_gone", "keepalive_failed"})
PHASES = frozenset({"creating", "created", "ready", "closing", "cleanup"})
HEALTH = frozenset({"ok", "failed", "uncertain"})
SESSION_NAME_PREFIX = "fabric-connect-"
MAX_KEEP_ALIVE_FOR = 86_400
MAX_RECORD_BYTES = 16_384
_REPLACE_ATTEMPTS = 20
_MAX_COUNT = 1_000_000
_HEX32 = re.compile(r"[0-9a-f]{32}\Z")
_VARIABLE = re.compile(r"_fabric_owned_[0-9a-f]{32}\Z")
_FUNCTION = re.compile(r"[a-z_][a-z0-9_]{0,127}\Z")
_QUERY_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,127}\Z")


def validate_keep_alive_for(value: object) -> None:
    """Accept ``None`` or a positive, finite number of seconds up to 24 hours."""
    if value is None:
        return
    try:
        valid = (
            not isinstance(value, bool) and isinstance(value, (int, float))
            and math.isfinite(value) and 0 < value <= MAX_KEEP_ALIVE_FOR
        )
    except OverflowError:
        valid = False
    if not valid:
        raise ValueError("keep_alive_for must be None or 0-86400 seconds (24 hours).")


def encode_operation(operation: PreviousOperation | None) -> dict[str, str] | None:
    return None if operation is None else {"kind": operation.kind, "outcome": operation.outcome}


def decode_operation(value: object) -> PreviousOperation | None:
    """Strictly decode a helper-process operation; any deviation raises ValueError."""
    if value is None:
        return None
    if (
        not isinstance(value, dict) or set(value) != {"kind", "outcome"}
        or value["kind"] not in OPERATION_KINDS or value["outcome"] not in OUTCOMES
    ):
        raise ValueError("Invalid reattach information.")
    return PreviousOperation(value["kind"], value["outcome"])


@dataclass(frozen=True)
class RestoredState:
    """Verified connector-owned remote state restored at attach."""

    objects: int = 0
    functions: int = 0
    active_streams: int = 0
    terminal_streams: int = 0


@dataclass(frozen=True)
class ReattachInfo:
    """How a tracked session was obtained; available before any user work."""

    mode: str
    attached: bool
    created_new: bool
    livy_session_id: str | None
    previous_livy_session_id: str | None = None
    discarded_reason: str | None = None
    previous_operation: PreviousOperation | None = None
    restored: RestoredState = RestoredState()
    fenced: bool = False
    keeper_deadline: str | None = None
    keeper_exit: str | None = None
    keepalive_interval: float | None = None
    hc_allocation_id: str | None = None

    def to_message(self) -> dict[str, object]:
        return {
            "mode": self.mode, "attached": self.attached, "created_new": self.created_new,
            "livy_session_id": self.livy_session_id,
            "previous_livy_session_id": self.previous_livy_session_id,
            "discarded_reason": self.discarded_reason,
            "previous_operation": encode_operation(self.previous_operation),
            "restored": [
                self.restored.objects, self.restored.functions,
                self.restored.active_streams, self.restored.terminal_streams,
            ],
            "fenced": self.fenced, "keeper_deadline": self.keeper_deadline,
            "keeper_exit": self.keeper_exit, "keepalive_interval": self.keepalive_interval,
            "hc_allocation_id": self.hc_allocation_id,
        }

    @classmethod
    def from_message(cls, value: object) -> ReattachInfo:
        """Strictly decode a helper-process message; any deviation raises ValueError."""
        if not isinstance(value, dict) or set(value) != set(_FIELDS):
            raise ValueError("Invalid reattach information.")
        previous = decode_operation(value["previous_operation"])
        restored = value["restored"]
        if (
            not isinstance(restored, list) or len(restored) != 4
            or any(type(item) is not int or not 0 <= item <= _MAX_COUNT for item in restored)
        ):
            raise ValueError("Invalid reattach information.")
        interval = value["keepalive_interval"]
        info = cls(
            mode=value["mode"], attached=value["attached"], created_new=value["created_new"],
            livy_session_id=value["livy_session_id"],
            previous_livy_session_id=value["previous_livy_session_id"],
            discarded_reason=value["discarded_reason"], previous_operation=previous,
            restored=RestoredState(*restored), fenced=value["fenced"],
            keeper_deadline=value["keeper_deadline"], keeper_exit=value["keeper_exit"],
            keepalive_interval=interval, hc_allocation_id=value["hc_allocation_id"],
        )
        info.validate()
        return info

    def validate(self) -> None:
        def optional(value: object, pattern: re.Pattern[str]) -> bool:
            return value is None or (
                isinstance(value, str) and pattern.fullmatch(value) is not None
            )

        interval = self.keepalive_interval
        flags = (self.attached, self.created_new, self.fenced)
        if (
            self.mode not in REATTACH_MODES or self.mode == "off"
            or any(type(flag) is not bool for flag in flags)
            or not optional(self.livy_session_id, LIVY_ID)
            or not optional(self.previous_livy_session_id, LIVY_ID)
            or not optional(self.keeper_deadline, TIMESTAMP)
            or (self.discarded_reason is not None and self.discarded_reason not in DISCARD_REASONS)
            or (self.keeper_exit is not None and self.keeper_exit not in KEEPER_EXITS)
            or (self.hc_allocation_id is not None and not is_uuid(self.hc_allocation_id))
            or (interval is not None and (
                type(interval) not in (int, float) or not 60 <= interval <= 1800
            ))
        ):
            raise ValueError("Invalid reattach information.")


_FIELDS = tuple(ReattachInfo.__dataclass_fields__)


@dataclass(frozen=True)
class ReattachSnapshot:
    """Verified state the bridge installs under its execution lock before serving RPCs."""

    info: ReattachInfo
    default_schema: str | None = None
    functions: frozenset[str] = frozenset()
    streams: tuple[tuple[str, str, str | None], ...] = ()
    objects: int = 0


# Identity, timestamps and identifiers ------------------------------------------------


def now_timestamp() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def timestamp_seconds(value: str) -> float:
    return datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC).timestamp()


def is_uuid4(value: object) -> bool:
    if not isinstance(value, str) or len(value) != 36:
        return False
    try:
        parsed = UUID(value)
    except ValueError:
        return False
    return str(parsed) == value and parsed.version == 4


def is_uuid(value: object) -> bool:
    if not isinstance(value, str) or len(value) != 36:
        return False
    try:
        return str(UUID(value)) == value
    except ValueError:
        return False


def reattach_key(config: FabricConfig, token: str, scopes: tuple[str, ...]) -> str:
    """The reuse identity scope plus this slot; other identities never see the record."""
    extra = {"kind": "reattach", "slot": config.reattach_slot}
    if config.high_concurrency:
        # HC allocations and classic sessions in one slot name are separate records.
        extra["session"] = "hc"
    try:
        return reuse_key(config, token, scopes, extra=extra)
    except FabricAuthenticationError:
        raise FabricReattachError("identity") from None


def process_slot_key(config: FabricConfig) -> str:
    """A credential-free slot key for the owning process; never used to name files."""
    scope = {
        "kind": "reattach-process", "endpoint": config.livy_url,
        "environment": config.environment_id, "schema": config.default_schema,
        "backend": config.livy_client, "slot": config.reattach_slot,
        "hc": config.high_concurrency,
    }
    return hashlib.sha256(json.dumps(scope, sort_keys=True).encode("utf-8")).hexdigest()


def reattach_directory() -> Path:
    try:
        return cache_directory().parent / "reattach"
    except FabricSessionReuseError:
        raise FabricReattachError("storage") from None


def ensure_private_directory(directory: Path) -> None:
    """Create a user-only directory; refuse links and, on POSIX, foreign or open modes."""
    try:
        directory.mkdir(parents=True, exist_ok=True, mode=0o700)
        info = os.lstat(directory)
    except OSError:
        raise FabricReattachError("storage") from None
    reparse = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
    if (
        stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode)
        or getattr(info, "st_file_attributes", 0) & reparse
    ):
        raise FabricReattachError("storage_insecure")
    if sys.platform != "win32" and (
        info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) & 0o077
    ):
        raise FabricReattachError("storage_insecure")


# Record schema ---------------------------------------------------------------------


@dataclass(frozen=True)
class Binding:
    workspace_id: str
    lakehouse_id: str
    environment_id: str | None
    default_schema: str | None
    backend: str

    @classmethod
    def from_config(cls, config: FabricConfig) -> Binding:
        return cls(
            config.workspace_id, config.lakehouse_id, config.environment_id,
            config.default_schema, config.livy_client,
        )


@dataclass(frozen=True)
class Operation:
    """A journaled statement; never its code, plan, SQL or result."""

    op_id: str
    nonce: str
    kind: str
    mutation: bool
    statement_id: int | None
    started_at: str
    outcome: str | None = None


@dataclass(frozen=True)
class Disposition:
    op_id: str
    kind: str
    outcome: str


@dataclass(frozen=True)
class Keeper:
    pid: int
    deadline: str


@dataclass(frozen=True)
class HcIds:
    """The shared Livy session and this client's REPL within one HC allocation."""

    session_id: str
    repl_id: str


@dataclass(frozen=True)
class Record:
    """One slot's record. For ``kind="hc"``, ``livy_session_id`` holds the owned HC
    allocation ID and ``hc`` the shared session and REPL IDs once the allocation is idle.
    """

    phase: str
    creation_id: str
    session_name: str
    livy_session_id: str | None
    attachment_id: str
    binding: Binding
    created_at: str
    updated_at: str
    selected_database: str | None = None
    health: str = "ok"
    python_udfs: bool = False
    streaming: bool = False
    in_flight: Operation | None = None
    previous: Operation | None = None
    last_disposition: Disposition | None = None
    keepalive: Operation | None = None
    keeper: Keeper | None = None
    keeper_exit: str | None = None
    kind: str = "classic"
    hc: HcIds | None = None

    @classmethod
    def creating(cls, binding: Binding, kind: str = "classic") -> Record:
        creation_id = str(uuid4())
        now = now_timestamp()
        return cls(
            "creating", creation_id, SESSION_NAME_PREFIX + creation_id, None, str(uuid4()),
            binding, now, now, kind=kind,
        )

    @property
    def clean(self) -> bool:
        return (
            self.health == "ok" and self.previous is None and self.phase != "creating"
            and (self.in_flight is None or not self.in_flight.mutation)
        )

    def updated(self, **changes: Any) -> Record:
        return replace(self, **changes, updated_at=now_timestamp())

    def to_bytes(self) -> bytes:
        def operation(value: Operation | None, *, outcome: bool = False) -> object:
            if value is None:
                return None
            result: dict[str, object] = {
                "op_id": value.op_id, "nonce": value.nonce, "kind": value.kind,
                "mutation": value.mutation, "statement_id": value.statement_id,
                "started_at": value.started_at,
            }
            if outcome:
                result["outcome"] = value.outcome
            return result

        binding = self.binding
        data = json.dumps({
            "version": 1, "phase": self.phase, "creation_id": self.creation_id,
            "session_name": self.session_name, "livy_session_id": self.livy_session_id,
            "attachment_id": self.attachment_id,
            "binding": {
                "workspace_id": binding.workspace_id, "lakehouse_id": binding.lakehouse_id,
                "environment_id": binding.environment_id,
                "default_schema": binding.default_schema, "backend": binding.backend,
            },
            "selected_database": self.selected_database, "health": self.health,
            "capabilities_used": {"python_udfs": self.python_udfs, "streaming": self.streaming},
            "in_flight": operation(self.in_flight),
            "previous": operation(self.previous, outcome=True),
            "last_disposition": None if self.last_disposition is None else {
                "op_id": self.last_disposition.op_id, "kind": self.last_disposition.kind,
                "outcome": self.last_disposition.outcome,
            },
            "keepalive": operation(self.keepalive),
            "keeper": None if self.keeper is None else {
                "pid": self.keeper.pid, "deadline": self.keeper.deadline,
            },
            "keeper_exit": self.keeper_exit, "kind": self.kind,
            "hc": None if self.hc is None else {
                "session_id": self.hc.session_id, "repl_id": self.hc.repl_id,
            },
            "created_at": self.created_at, "updated_at": self.updated_at,
        }, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False)
        encoded = data.encode("ascii")
        if len(encoded) > MAX_RECORD_BYTES:
            raise FabricReattachError("storage")
        return encoded


_RECORD_KEYS = {
    "version", "phase", "creation_id", "session_name", "livy_session_id", "attachment_id",
    "binding", "selected_database", "health", "capabilities_used", "in_flight", "previous",
    "last_disposition", "keepalive", "keeper", "keeper_exit", "kind", "hc", "created_at",
    "updated_at",
}
_OPERATION_KEYS = {"op_id", "nonce", "kind", "mutation", "statement_id", "started_at"}


class _Invalid(ValueError):
    pass


def _unique(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise _Invalid
        result[key] = value
    return result


def _reject_constant(_value: str) -> object:
    raise _Invalid


def _shape(value: object, keys: set[str]) -> dict[str, Any]:
    if not isinstance(value, dict) or set(value) != keys:
        raise _Invalid
    return value


def _check(condition: bool) -> None:
    if not condition:
        raise _Invalid


def _text(value: object, *, maximum: int = 1024) -> bool:
    return (
        isinstance(value, str) and 0 < len(value) <= maximum
        and all(ord(char) >= 32 and ord(char) != 127 for char in value) and "${" not in value
    )


def _timestamp(value: object) -> str:
    _check(isinstance(value, str) and TIMESTAMP.fullmatch(value) is not None)
    assert isinstance(value, str)
    try:
        timestamp_seconds(value)
    except ValueError:
        raise _Invalid from None
    return value


def _operation(value: object, slot: str) -> Operation | None:
    if value is None:
        return None
    keys = _OPERATION_KEYS | ({"outcome"} if slot == "previous" else set())
    item = _shape(value, keys)
    kind, mutation, statement = item["kind"], item["mutation"], item["statement_id"]
    _check(
        is_uuid4(item["op_id"]) and isinstance(item["nonce"], str)
        and _HEX32.fullmatch(item["nonce"]) is not None
        and kind in OPERATION_KINDS and type(mutation) is bool
        and mutation == (kind not in NON_MUTATIONS)
        and (statement is None or (type(statement) is int and 0 <= statement < 2**63))
        and (kind == "keepalive") == (slot == "keepalive")
    )
    outcome = item.get("outcome")
    if slot == "previous":
        _check(mutation and outcome in {"failed", "unknown"})
    return Operation(
        item["op_id"], item["nonce"], kind, mutation, statement,
        _timestamp(item["started_at"]), outcome,
    )


def parse_record(raw: bytes) -> Record:
    """Strictly decode one record; tampering, oversize and unknown fields are invalid."""
    try:
        if len(raw) > MAX_RECORD_BYTES:
            raise _Invalid
        value = _shape(json.loads(
            raw.decode("utf-8"), object_pairs_hook=_unique, parse_constant=_reject_constant,
        ), _RECORD_KEYS)
        _check(type(value["version"]) is int and value["version"] == 1)
        phase, session_id = value["phase"], value["livy_session_id"]
        _check(phase in PHASES)
        _check(is_uuid4(value["creation_id"]) and is_uuid4(value["attachment_id"]))
        _check(value["session_name"] == SESSION_NAME_PREFIX + value["creation_id"])
        _check(session_id is None or (
            isinstance(session_id, str) and bool(LIVY_ID.fullmatch(session_id))
        ))
        _check((session_id is None) == (phase == "creating"))
        binding = _shape(value["binding"], {
            "workspace_id", "lakehouse_id", "environment_id", "default_schema", "backend",
        })
        schema = binding["default_schema"]
        _check(
            is_uuid(binding["workspace_id"]) and is_uuid(binding["lakehouse_id"])
            and (binding["environment_id"] is None or is_uuid(binding["environment_id"]))
            and (schema is None or _text(schema, maximum=4096))
            and binding["backend"] in {"sdk", "custom"}
        )
        database = value["selected_database"]
        _check(database is None or _text(database))
        _check(value["health"] in HEALTH)
        capabilities = _shape(value["capabilities_used"], {"python_udfs", "streaming"})
        _check(all(type(item) is bool for item in capabilities.values()))
        disposition = value["last_disposition"]
        if disposition is not None:
            disposition = _shape(disposition, {"op_id", "kind", "outcome"})
            _check(
                is_uuid4(disposition["op_id"]) and disposition["kind"] in OPERATION_KINDS
                and disposition["outcome"] in {"succeeded", "failed"}
            )
            disposition = Disposition(
                disposition["op_id"], disposition["kind"], disposition["outcome"],
            )
        keeper = value["keeper"]
        if keeper is not None:
            keeper = _shape(keeper, {"pid", "deadline"})
            _check(type(keeper["pid"]) is int and 0 < keeper["pid"] < 2**32)
            keeper = Keeper(keeper["pid"], _timestamp(keeper["deadline"]))
        _check(value["keeper_exit"] is None or value["keeper_exit"] in KEEPER_EXITS)
        kind, hc = value["kind"], value["hc"]
        _check(kind in {"classic", "hc"})
        if kind == "classic":
            _check(hc is None)
        else:
            # HC IDs are UUIDs; the shared session and REPL are known once the allocation is idle.
            _check(session_id is None or is_uuid(session_id))
            if hc is not None:
                hc = _shape(hc, {"session_id", "repl_id"})
                _check(is_uuid(hc["session_id"]) and is_uuid(hc["repl_id"]))
                hc = HcIds(hc["session_id"], hc["repl_id"])
            # A usable record knows both; an allocation that never became idle may still be
            # closing or awaiting cleanup.
            _check(hc is not None or phase != "ready")
        return Record(
            phase, value["creation_id"], value["session_name"], session_id,
            value["attachment_id"],
            Binding(
                binding["workspace_id"], binding["lakehouse_id"], binding["environment_id"],
                binding["default_schema"], binding["backend"],
            ),
            _timestamp(value["created_at"]), _timestamp(value["updated_at"]),
            database, value["health"], capabilities["python_udfs"], capabilities["streaming"],
            _operation(value["in_flight"], "in_flight"),
            _operation(value["previous"], "previous"),
            disposition, _operation(value["keepalive"], "keepalive"), keeper,
            value["keeper_exit"], kind, hc,
        )
    except (_Invalid, ValueError, TypeError, UnicodeError, RecursionError, AttributeError):
        raise FabricReattachError("record_invalid") from None


# Process-wide slot guard, OS lease and atomic storage --------------------------------

_ACTIVE_SLOTS: set[str] = set()
_ACTIVE_LOCK = threading.Lock()


class SlotGuard:
    """Refuse a second client on one slot in this process before touching the OS lease."""

    def __init__(self, key: str) -> None:
        with _ACTIVE_LOCK:
            if key in _ACTIVE_SLOTS:
                raise FabricReattachError("slot_in_use")
            _ACTIVE_SLOTS.add(key)
        self._key: str | None = key

    def release(self) -> None:
        with _ACTIVE_LOCK:
            if self._key is not None:
                _ACTIVE_SLOTS.discard(self._key)
                self._key = None


def pid_alive(pid: int) -> bool:
    """Probe a process without signalling it; Windows os.kill would terminate it."""
    if pid <= 0:
        return False
    if sys.platform == "win32":
        import ctypes

        kernel = ctypes.windll.kernel32  # type: ignore[attr-defined]
        handle = kernel.OpenProcess(0x1000, False, pid)
        if not handle:
            return False
        try:
            code = ctypes.c_ulong()
            if not kernel.GetExitCodeProcess(handle, ctypes.byref(code)):
                return False
            return code.value == 259
        finally:
            kernel.CloseHandle(handle)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
    return True


def keeper_active(record: Record | None) -> bool:
    """A keeper is honored only while its process lives and its deadline has not passed."""
    if record is None or record.keeper is None:
        return False
    if timestamp_seconds(record.keeper.deadline) <= time.time():
        return False
    return pid_alive(record.keeper.pid)


class RecordStore:
    """One slot's record; every access requires the slot's held OS lease."""

    def __init__(self, directory: Path, key: str, lease: SessionLease) -> None:
        self.directory = directory
        self.key = key
        self.path = directory / f"{key}.json"
        self.takeover_path = directory / f"{key}.takeover"
        self._lease: SessionLease | None = lease

    @classmethod
    def acquire(
        cls, key: str, deadline: float, closing: threading.Event,
        *, directory: Path | None = None,
    ) -> tuple[RecordStore, Keeper | None]:
        """Take the slot lease, asking an active keeper to hand it over first."""
        if re.fullmatch(r"[a-f0-9]{64}", key) is None:
            raise ValueError("Invalid reattach key.")
        directory = reattach_directory() if directory is None else directory
        ensure_private_directory(directory)
        path = directory / f"{key}.json"
        takeover = directory / f"{key}.takeover"
        keeper: Keeper | None = None
        try:
            try:
                lease = SessionLease.acquire(
                    key, min(deadline, time.monotonic() + 0.5), closing, directory=directory,
                )
            except FabricTimeoutError:
                peeked = peek_record(path)
                if keeper_active(peeked):
                    assert peeked is not None
                    keeper = peeked.keeper
                    _atomic_write(takeover, b"takeover")
                lease = SessionLease.acquire(key, deadline, closing, directory=directory)
        except FabricTimeoutError:
            raise FabricReattachError("slot_busy") from None
        except FabricSessionReuseError:
            raise FabricReattachError("storage") from None
        store = cls(directory, key, lease)
        try:
            takeover.unlink(missing_ok=True)
        except OSError:
            store.close()
            raise FabricReattachError("storage") from None
        return store, keeper

    def _ensure_open(self) -> None:
        if self._lease is None:
            raise FabricReattachError("closed")

    def read(self) -> Record | None:
        raw = self.read_bytes()
        return None if raw is None else parse_record(raw)

    def read_bytes(self) -> bytes | None:
        self._ensure_open()
        try:
            with self.path.open("rb") as stream:
                return stream.read(MAX_RECORD_BYTES + 1)
        except FileNotFoundError:
            return None
        except OSError:
            raise FabricReattachError("storage") from None

    def write(self, record: Record) -> None:
        self._ensure_open()
        _atomic_write(self.path, record.to_bytes())

    def restore(self, raw: bytes | None) -> None:
        """Put back exactly what ``read_bytes`` returned, or remove a record that was absent."""
        if raw is None:
            self.remove()
            return
        self._ensure_open()
        _atomic_write(self.path, raw)

    def remove(self) -> None:
        self._ensure_open()
        try:
            self.path.unlink(missing_ok=True)
        except OSError:
            raise FabricReattachError("storage") from None

    def takeover_requested(self) -> bool:
        return self.takeover_path.exists()

    def close(self) -> None:
        lease, self._lease = self._lease, None
        if lease is not None:
            try:
                lease.close()
            except FabricSessionReuseError:
                raise FabricReattachError("storage") from None


def peek_record(path: Path) -> Record | None:
    """Read without the lease only to detect a keeper; writes are atomic replacements."""
    try:
        with path.open("rb") as stream:
            return parse_record(stream.read(MAX_RECORD_BYTES + 1))
    except (OSError, FabricReattachError):
        return None


def _atomic_write(path: Path, data: bytes) -> None:
    temporary = path.with_name(f"{path.name}.{uuid4().hex}.tmp")
    created = False
    try:
        try:
            descriptor = os.open(
                temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0),
                0o600,
            )
            created = True
            with os.fdopen(descriptor, "wb") as stream:
                stream.write(data)
                stream.flush()
                os.fsync(stream.fileno())
            _replace(temporary, path)
        finally:
            if created:
                temporary.unlink(missing_ok=True)
    except OSError:
        raise FabricReattachError("storage") from None


def _replace(source: Path, target: Path) -> None:
    """Replace ``target``, retrying briefly on Windows while another process reads it.

    Windows refuses to replace a file that is open elsewhere, for example while a
    reattaching client peeks for a keeper; such reads take milliseconds.
    """
    for attempt in range(_REPLACE_ATTEMPTS):
        try:
            os.replace(source, target)
            return
        except PermissionError:
            if sys.platform != "win32" or attempt == _REPLACE_ATTEMPTS - 1:
                raise
            time.sleep(0.005 * (attempt + 1))


# Remote marker and ownership registry -------------------------------------------------
# Generated lines run inside the connector's operation function on the Fabric driver.
# Every embedded value is validated first and appears only as a repr() literal.


def _registry(indent: str) -> list[str]:
    return [
        f"{indent}_fabric_registry = globals().get('_fabric_reattach')",
        f"{indent}if isinstance(_fabric_registry, dict):",
    ]


def registry_object(
    op_id: str, variable: str, checkpoint: bool, local: bool, indent: str = "",
) -> list[str]:
    if not is_uuid4(op_id) or not _VARIABLE.fullmatch(variable):
        raise ValueError("Invalid ownership registry entry.")
    return [
        *_registry(indent),
        f"{indent}    _fabric_items = _fabric_registry['objects']",
        f"{indent}    for _fabric_key in [_k for _k, _v in _fabric_items.items() "
        f"if _v[0] == {variable!r}]:",
        f"{indent}        del _fabric_items[_fabric_key]",
        f"{indent}    _fabric_items[{op_id!r}] = ({variable!r}, {bool(checkpoint)!r}, "
        f"{bool(local)!r})",
    ]


def registry_object_removed(variable: str, indent: str = "") -> list[str]:
    if not _VARIABLE.fullmatch(variable):
        raise ValueError("Invalid ownership registry entry.")
    return [
        *_registry(indent),
        f"{indent}    _fabric_items = _fabric_registry['objects']",
        f"{indent}    for _fabric_key in [_k for _k, _v in _fabric_items.items() "
        f"if _v[0] == {variable!r}]:",
        f"{indent}        del _fabric_items[_fabric_key]",
    ]


def registry_function(op_id: str, name: str, indent: str = "") -> list[str]:
    if not is_uuid4(op_id) or not _FUNCTION.fullmatch(name):
        raise ValueError("Invalid ownership registry entry.")
    return [
        *_registry(indent),
        f"{indent}    _fabric_items = _fabric_registry['functions']",
        f"{indent}    for _fabric_key in [_k for _k, _v in _fabric_items.items() "
        f"if _v == {name!r}]:",
        f"{indent}        del _fabric_items[_fabric_key]",
        f"{indent}    _fabric_items[{op_id!r}] = {name!r}",
    ]


def registry_cleared(indent: str = "") -> list[str]:
    return [
        *_registry(indent),
        f"{indent}    _fabric_registry['objects'].clear()",
        f"{indent}    _fabric_registry['functions'].clear()",
    ]


def registry_stream(op_id: str, indent: str = "") -> list[str]:
    """Record the run started by ``_query``/``_key`` in the same statement as start()."""
    if not is_uuid4(op_id):
        raise ValueError("Invalid ownership registry entry.")
    return [
        *_registry(indent),
        f"{indent}    _fabric_registry['streams'][{op_id!r}] = "
        "(_key[0], _key[1], _query.name, False)",
    ]


def registry_stream_stopped(query: tuple[str, str] | None, indent: str = "") -> list[str]:
    if query is not None and not (is_uuid(query[0]) and is_uuid(query[1])):
        raise ValueError("Invalid ownership registry entry.")
    match = "True" if query is None else f"(_v[0], _v[1]) == {tuple(query)!r}"
    return [
        *_registry(indent),
        f"{indent}    _fabric_items = _fabric_registry['streams']",
        f"{indent}    for _fabric_key, _v in list(_fabric_items.items()):",
        f"{indent}        if {match}:",
        f"{indent}            _fabric_items[_fabric_key] = (_v[0], _v[1], _v[2], True)",
    ]


def marker_probe(attachment_id: str | None) -> list[str]:
    """Return the stored marker and registries; create the marker only for a new session.

    The expected attachment ID is never sent for comparison; it is compared locally.
    """
    if attachment_id is not None and not is_uuid4(attachment_id):
        raise ValueError("Invalid attachment identifier.")
    lines = ["_marker = globals().get('_fabric_reattach')"]
    if attachment_id is not None:
        lines.extend([
            "if _marker is None:",
            f"    _marker = {{'attachment_id': {attachment_id!r}, 'objects': {{}}, "
            "'functions': {}, 'streams': {}}",
            "    globals()['_fabric_reattach'] = _marker",
        ])
    lines.extend([
        "if not isinstance(_marker, dict):",
        "    _probe = {'marker': None}",
        "else:",
        "    _registered = globals().get('_fabric_streams', {})",
        "    _objects = [[_k, _v[0], bool(_v[1]), bool(_v[2]), _v[0] in globals()]",
        "                for _k, _v in _marker['objects'].items()]",
        "    _functions = [[_k, _v, bool(spark.catalog.functionExists(_v))]",
        "                  for _k, _v in _marker['functions'].items()]",
        "    _streams = []",
        "    for _k, _v in _marker['streams'].items():",
        "        _query = _registered.get((_v[0], _v[1]))",
        "        _streams.append([_k, _v[0], _v[1], _v[2], bool(_v[3]), _query is not None,",
        "                         bool(_query is not None and _query.isActive)])",
        "    _probe = {'marker': _marker.get('attachment_id'), 'objects': _objects,",
        "              'functions': _functions, 'streams': _streams}",
        "text = json.dumps(_probe, separators=(',', ':'))",
    ])
    return lines


@dataclass(frozen=True)
class ProbedObject:
    op_id: str
    variable: str
    checkpoint: bool
    local: bool
    exists: bool


@dataclass(frozen=True)
class ProbedStream:
    op_id: str
    query_id: str
    run_id: str
    name: str | None
    stopped: bool
    registered: bool
    active: bool


@dataclass(frozen=True)
class Probe:
    marker: str | None
    objects: tuple[ProbedObject, ...] = ()
    functions: tuple[tuple[str, str, bool], ...] = ()
    streams: tuple[ProbedStream, ...] = field(default=())


def parse_probe(value: object, *, max_objects: int, max_streams: int) -> Probe:
    """Strictly validate the bounded marker probe; any deviation is an unreadable marker."""
    try:
        if not isinstance(value, dict):
            raise _Invalid
        if set(value) == {"marker"} and value["marker"] is None:
            return Probe(None)
        item = _shape(value, {"marker", "objects", "functions", "streams"})
        marker = item["marker"]
        _check(is_uuid4(marker))
        objects, functions, streams = item["objects"], item["functions"], item["streams"]
        _check(
            isinstance(objects, list) and len(objects) <= max_objects
            and isinstance(functions, list) and len(functions) <= max_objects
            and isinstance(streams, list) and len(streams) <= max_streams
        )
        parsed_objects = []
        for entry in objects:
            _check(
                isinstance(entry, list) and len(entry) == 5 and is_uuid4(entry[0])
                and isinstance(entry[1], str) and bool(_VARIABLE.fullmatch(entry[1]))
                and all(type(flag) is bool for flag in entry[2:])
            )
            parsed_objects.append(ProbedObject(*entry))
        parsed_functions = []
        for entry in functions:
            _check(
                isinstance(entry, list) and len(entry) == 3 and is_uuid4(entry[0])
                and isinstance(entry[1], str) and bool(_FUNCTION.fullmatch(entry[1]))
                and type(entry[2]) is bool
            )
            parsed_functions.append((entry[0], entry[1], entry[2]))
        parsed_streams = []
        for entry in streams:
            _check(
                isinstance(entry, list) and len(entry) == 7 and is_uuid4(entry[0])
                and is_uuid(entry[1]) and is_uuid(entry[2])
                and (entry[3] is None or (
                    isinstance(entry[3], str) and bool(_QUERY_NAME.fullmatch(entry[3]))
                ))
                and all(type(flag) is bool for flag in entry[4:])
            )
            parsed_streams.append(ProbedStream(*entry))
        _check(len({entry.variable for entry in parsed_objects}) == len(parsed_objects))
        _check(len({entry[1] for entry in parsed_functions}) == len(parsed_functions))
        return Probe(marker, tuple(parsed_objects), tuple(parsed_functions), tuple(parsed_streams))
    except (_Invalid, TypeError, KeyError):
        raise FabricReattachError("marker_mismatch") from None