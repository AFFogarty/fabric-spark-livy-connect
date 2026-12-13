import base64
import errno
import json
import subprocess
import sys
import threading
import time
from dataclasses import replace
from pathlib import Path
from typing import BinaryIO

import pytest

from fabric.spark.livy.connect import session_reuse
from fabric.spark.livy.connect.config import FabricConfig
from fabric.spark.livy.connect.errors import (
    FabricAuthenticationError,
    FabricSessionReuseError,
    FabricTimeoutError,
)
from fabric.spark.livy.connect.session_reuse import SessionLease, reuse_key

CONFIG = FabricConfig(
    "11111111-1111-4111-8111-111111111111", "22222222-2222-4222-8222-222222222222",
)
SCOPES = ("scope",)


def token(**changes: object) -> str:
    claims = {
        "tid": "33333333-3333-4333-8333-333333333333",
        "oid": "44444444-4444-4444-8444-444444444444",
        "appid": "55555555-5555-4555-8555-555555555555",
        **changes,
    }
    encoded = base64.urlsafe_b64encode(json.dumps(claims).encode()).decode().rstrip("=")
    return f"e30.{encoded}.synthetic-signature"


def test_cache_key_ignores_token_renewal_but_partitions_identity_and_configuration() -> None:
    key = reuse_key(CONFIG, token(exp=100), SCOPES)
    assert key == reuse_key(CONFIG, token(exp=200), SCOPES)
    assert len(key) == 64
    for claim in ("tid", "oid", "appid"):
        assert reuse_key(CONFIG, token(**{
            claim: "66666666-6666-4666-8666-666666666666",
        }), SCOPES) != key
    for field in ("workspace_id", "lakehouse_id", "environment_id"):
        changed = replace(CONFIG, **{field: "77777777-7777-4777-8777-777777777777"})
        assert reuse_key(changed, token(), SCOPES) != key
    assert reuse_key(replace(CONFIG, default_schema="sales"), token(), SCOPES) != key
    assert reuse_key(CONFIG, token(), ("other-scope",)) != key
    assert reuse_key(replace(CONFIG, livy_client="custom"), token(), SCOPES) != key


@pytest.mark.parametrize("value", [
    "opaque-token", "x.%%%.y", "x.e30.y", token(tid=None), token(oid="bad"),
    token(appid=[]), token(azp="bad"), "x" * 65_537,
], ids=["opaque", "encoding", "missing-identity", "tenant", "object", "app", "azp", "size"])
def test_identity_must_be_available_for_cache_partitioning(value: str) -> None:
    with pytest.raises(FabricAuthenticationError, match="identity-bearing") as caught:
        reuse_key(CONFIG, value, SCOPES)
    assert value not in str(caught.value)


def test_lease_persists_only_session_metadata_and_discard_removes_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(session_reuse, "cache_directory", lambda: tmp_path)
    key = reuse_key(CONFIG, token(), SCOPES)
    lease = SessionLease.acquire(key, time.monotonic() + 10, threading.Event())
    try:
        assert lease.read() is None
        lease.save("warm-session")
        assert lease.read() == "warm-session"
    finally:
        lease.close()
    data = (tmp_path / f"{key}.json").read_text()
    assert json.loads(data) == {"version": 1, "session_id": "warm-session"}
    assert token() not in data
    assert "44444444" not in data
    assert not list(tmp_path.glob("*.tmp"))
    next_lease = SessionLease.acquire(key, time.monotonic() + 10, threading.Event())
    try:
        assert next_lease.read() == "warm-session"
        next_lease.discard()
        assert next_lease.read() is None
    finally:
        next_lease.close()


def test_lease_is_exclusive_across_processes_and_reusable_after_close(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(session_reuse, "cache_directory", lambda: tmp_path)
    key = "a" * 64
    lease = SessionLease.acquire(key, time.monotonic() + 10, threading.Event())
    script = """
import sys, threading, time
from pathlib import Path
from fabric.spark.livy.connect import session_reuse
from fabric.spark.livy.connect.errors import FabricTimeoutError
session_reuse.cache_directory = lambda: Path(sys.argv[1])
try:
    lease = session_reuse.SessionLease.acquire(sys.argv[2], time.monotonic() + 0.3,
                                              threading.Event())
except FabricTimeoutError:
    print("LOCKED")
else:
    try:
        print(lease.read())
    finally:
        lease.close()
"""
    try:
        lease.save("warm-session")
        result = subprocess.run(
            [sys.executable, "-c", script, str(tmp_path), key],
            check=True, capture_output=True, text=True, timeout=30,
        )
        assert result.stdout.strip() == "LOCKED"
    finally:
        lease.close()
    result = subprocess.run(
        [sys.executable, "-c", script, str(tmp_path), key],
        check=True, capture_output=True, text=True, timeout=30,
    )
    assert result.stdout.strip() == "warm-session"


def test_lease_is_exclusive_between_clients_in_one_process(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(session_reuse, "cache_directory", lambda: tmp_path)
    lease = SessionLease.acquire("c" * 64, time.monotonic() + 10, threading.Event())
    try:
        with pytest.raises(FabricTimeoutError, match="another client"):
            SessionLease.acquire("c" * 64, time.monotonic() + 0.2, threading.Event())
    finally:
        lease.close()


@pytest.mark.parametrize("content", [
    "bad json", "[]", '{"version":2,"session_id":"x"}',
    '{"version":1,"session_id":null}', '{"version":1,"session_id":""}', "x" * 8193,
])
def test_corrupt_cache_is_an_explicit_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, content: str,
) -> None:
    monkeypatch.setattr(session_reuse, "cache_directory", lambda: tmp_path)
    key = "b" * 64
    (tmp_path / f"{key}.json").write_text(content)
    lease = SessionLease.acquire(key, time.monotonic() + 10, threading.Event())
    try:
        with pytest.raises(FabricSessionReuseError, match="Invalid"):
            lease.read()
    finally:
        lease.close()


def test_cache_io_failure_is_not_silenced(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    path = tmp_path / "cache-file"
    path.write_text("not a directory")
    monkeypatch.setattr(session_reuse, "cache_directory", lambda: path)
    with pytest.raises(FabricSessionReuseError, match="Cannot acquire"):
        SessionLease.acquire("a" * 64, time.monotonic() + 10, threading.Event())


def test_close_cancels_wait_for_lease(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(session_reuse, "cache_directory", lambda: tmp_path)
    closing = threading.Event()
    closing.set()
    with pytest.raises(FabricSessionReuseError, match="cancelled"):
        SessionLease.acquire("a" * 64, time.monotonic() + 10, closing)


def test_cache_identity_normalizes_uuids_scopes_and_prefers_authorized_party() -> None:
    identity = token(appid="abcdefab-1234-4567-89ab-abcdefabcdef")
    normalized = token(appid="ABCDEFAB-1234-4567-89AB-ABCDEFABCDEF")
    assert reuse_key(CONFIG, identity, ("b", "a")) == reuse_key(CONFIG, normalized, ("a", "b"))
    assert reuse_key(CONFIG, token(azp=CONFIG.workspace_id), SCOPES) == reuse_key(
        CONFIG, token(azp=CONFIG.workspace_id, appid=CONFIG.lakehouse_id), SCOPES,
    )
    assert reuse_key(CONFIG, token(appid=None), SCOPES) != reuse_key(CONFIG, token(), SCOPES)


@pytest.mark.parametrize("content", [
    b'{"version":true,"session_id":"x"}',
    b'{"version":1,"session_id":"x","extra":"private-metadata"}',
    b'{"version":1,"session_id":"x","session_id":"y"}',
    b'{"version":2,"version":1,"session_id":"x"}',
    b'{"version":1,"session_id":"\xff"}',
])
def test_malformed_metadata_shape_and_encoding_fail_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, content: bytes,
) -> None:
    monkeypatch.setattr(session_reuse, "cache_directory", lambda: tmp_path)
    key = "d" * 64
    (tmp_path / f"{key}.json").write_bytes(content)
    lease = SessionLease.acquire(key, time.monotonic() + 10, threading.Event())
    try:
        with pytest.raises(FabricSessionReuseError, match="Invalid") as caught:
            lease.read()
        assert "private-metadata" not in str(caught.value)
    finally:
        lease.close()


@pytest.mark.parametrize("operation", ["read", "save", "discard"])
def test_closed_lease_cannot_access_next_owners_metadata(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, operation: str,
) -> None:
    monkeypatch.setattr(session_reuse, "cache_directory", lambda: tmp_path)
    key = "e" * 64
    old = SessionLease.acquire(key, time.monotonic() + 10, threading.Event())
    old.close()
    current = SessionLease.acquire(key, time.monotonic() + 10, threading.Event())
    try:
        current.save("current-owner-session")
        with pytest.raises(FabricSessionReuseError, match="closed"):
            if operation == "save":
                old.save("stale-owner-session")
            else:
                getattr(old, operation)()
        assert current.read() == "current-owner-session"
        old.close()
    finally:
        current.close()


def test_failed_atomic_publish_preserves_prior_metadata_and_cleans_staging_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(session_reuse, "cache_directory", lambda: tmp_path)
    lease = SessionLease.acquire("f" * 64, time.monotonic() + 10, threading.Event())
    try:
        lease.save("previous")

        def fail_replace(source: Path, target: Path) -> None:
            assert json.loads(source.read_text())["session_id"] == "next"
            assert json.loads(target.read_text())["session_id"] == "previous"
            raise PermissionError("private-cache-path")

        monkeypatch.setattr(session_reuse.os, "replace", fail_replace)
        with pytest.raises(FabricSessionReuseError, match="Cannot save") as caught:
            lease.save("next")
        assert "private-cache-path" not in str(caught.value)
        assert lease.read() == "previous"
        assert not list(tmp_path.glob("*.tmp"))
    finally:
        lease.close()


def test_expired_acquisition_releases_opened_file_without_attempting_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(session_reuse, "cache_directory", lambda: tmp_path)
    monkeypatch.setattr(session_reuse.time, "monotonic", lambda: 10)
    key = "a" * 64
    with monkeypatch.context() as patch:
        def unexpected_lock(stream: object) -> None:
            pytest.fail("An expired deadline must not acquire a lease.")

        patch.setattr(session_reuse, "_try_lock", unexpected_lock)
        with pytest.raises(FabricTimeoutError, match="another client"):
            SessionLease.acquire(key, 10, threading.Event())
    lease = SessionLease.acquire(key, 11, threading.Event())
    lease.close()


@pytest.mark.parametrize("key", ["../private", "A" * 64, "0" * 63, "0" * 65])
def test_invalid_cache_key_is_rejected_before_touching_disk(
    monkeypatch: pytest.MonkeyPatch, key: str,
) -> None:
    def unexpected_directory() -> Path:
        pytest.fail("Invalid keys must not resolve or create a cache directory.")

    monkeypatch.setattr(session_reuse, "cache_directory", unexpected_directory)
    with pytest.raises(ValueError, match="Invalid session reuse cache key"):
        SessionLease.acquire(key, time.monotonic() + 10, threading.Event())


@pytest.mark.parametrize("error_number", [errno.EACCES, errno.EAGAIN, errno.EDEADLK, errno.EIO])
def test_lock_contention_can_be_cancelled_but_unexpected_io_errors_fail_immediately(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, error_number: int,
) -> None:
    monkeypatch.setattr(session_reuse, "cache_directory", lambda: tmp_path)
    closing = threading.Event()
    streams: list[BinaryIO] = []
    waits: list[float | None] = []

    def fail_lock(stream: BinaryIO) -> None:
        streams.append(stream)
        raise OSError(error_number, "private-cache-path")

    def cancel_wait(timeout: float | None = None) -> bool:
        waits.append(timeout)
        closing.set()
        return True

    monkeypatch.setattr(session_reuse, "_try_lock", fail_lock)
    monkeypatch.setattr(closing, "wait", cancel_wait)
    with pytest.raises(FabricSessionReuseError) as caught:
        SessionLease.acquire("a" * 64, time.monotonic() + 10, closing)
    assert len(streams) == 1 and streams[0].closed
    assert "private-cache-path" not in str(caught.value)
    if error_number == errno.EIO:
        assert "Cannot acquire" in str(caught.value)
        assert waits == []
    else:
        assert "cancelled" in str(caught.value)
        assert waits == [0.1]


def test_cache_directory_requires_absolute_environment_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    variable = "LOCALAPPDATA" if sys.platform == "win32" else "XDG_CACHE_HOME"
    monkeypatch.setenv(variable, "relative-cache")
    with pytest.raises(FabricSessionReuseError, match="absolute path"):
        session_reuse.cache_directory()
    monkeypatch.setenv(variable, str(tmp_path))
    assert session_reuse.cache_directory() == tmp_path / "fabric-spark-livy-connect" / "sessions"
