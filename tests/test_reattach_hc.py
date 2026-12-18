"""Offline HC reattach tests: allocations and REPLs, never the shared Livy session."""

from __future__ import annotations

from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from test_livy import Response
from test_reattach_livy import (
    FakeFabric,
    SimulatedCrash,
    Transport,
    crash_after_writes,
    kill,
    make,
    record,
    register,
    write,
)

from fabric.spark.livy.connect import livy, session_reattach, session_reuse
from fabric.spark.livy.connect.errors import (
    FabricReattachError,
    FabricSparkError,
    FabricUnknownOutcomeError,
)
from fabric.spark.livy.connect.session_reattach import PreviousOperation, parse_record


@pytest.fixture(autouse=True)
def isolated_slot_guard(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(session_reattach, "_ACTIVE_SLOTS", set())


@pytest.fixture
def cache(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    root = tmp_path / "cache"
    sessions = root / "fabric-spark-livy-connect" / "sessions"
    monkeypatch.setattr(session_reuse, "cache_directory", lambda: sessions)
    monkeypatch.setattr(session_reattach, "cache_directory", lambda: sessions)
    return root


@pytest.fixture
def fabric(monkeypatch: pytest.MonkeyPatch, cache: Path) -> FakeFabric:
    remote = FakeFabric()
    monkeypatch.setattr(livy.requests, "Session", lambda: Transport(remote))
    return remote


def hc(mode: str = "auto", **changes: Any) -> livy.LivyClient:
    return make(mode, high_concurrency=True, **changes)


def only_allocation(fabric: FakeFabric) -> str:
    assert len(fabric.allocations) >= 1
    return next(iter(fabric.allocations))


def shared_deletes(fabric: FakeFabric) -> list[str]:
    return [path for method, path in fabric.paths() if method == "DELETE" and "/sessions" in path
            and not path.startswith("/highConcurrencySessions")]


def test_hc_auto_creates_journals_and_marks_only_its_repl(
    fabric: FakeFabric, cache: Path,
) -> None:
    client = hc(session_tag="pack")
    info = client.attach().info
    allocation = only_allocation(fabric)
    entry = fabric.allocations[allocation]
    assert (info.created_new, info.hc_allocation_id, info.livy_session_id) == (
        True, allocation, entry["sessionId"],
    )
    saved = record(cache)
    assert (saved.kind, saved.phase, saved.livy_session_id) == ("hc", "ready", allocation)
    assert saved.hc is not None and saved.hc.repl_id == entry["replId"]
    post = next(payload for method, path, payload in fabric.calls if method == "POST"
                and path == "/highConcurrencySessions")
    assert post == {"sessionTag": "pack"}
    marker = fabric.repl(allocation).namespace["_fabric_reattach"]
    assert marker["attachment_id"] == saved.attachment_id
    client.close()
    assert ("DELETE", f"/highConcurrencySessions/{allocation}") in fabric.paths()
    assert shared_deletes(fabric) == []
    assert not list((cache / "fabric-spark-livy-connect" / "reattach").glob("*.json"))


def test_hc_detach_then_require_reattaches_the_same_repl_regardless_of_tag(
    fabric: FakeFabric, cache: Path,
) -> None:
    client = hc(session_tag="first", allow_python_udfs=True)
    client.attach()
    register(client)
    write(client)
    client.detach()
    allocation = only_allocation(fabric)
    attached = hc("require", session_tag="other", allow_python_udfs=True)
    snapshot = attached.attach()
    assert snapshot.info.attached and snapshot.info.hc_allocation_id == allocation
    assert snapshot.functions == {"my_udf"}
    assert attached._hc_allocation is not None and attached._session_id is None
    write(attached)
    assert fabric.repl(allocation).namespace["_writes"] == [1, 1]
    assert len(fabric.allocations) == 1
    attached.close()
    assert shared_deletes(fabric) == []


@pytest.mark.parametrize("point", ["before_post", "lost_reply"])
def test_hc_unresolved_acquisition_fails_closed_without_a_listing(
    fabric: FakeFabric, cache: Path, monkeypatch: pytest.MonkeyPatch, point: str,
) -> None:
    def crash(method: str, path: str, payload: Any) -> Response | None:
        if (method, path) == ("POST", "/highConcurrencySessions"):
            if point == "lost_reply":
                fabric.route(method, path, payload)
            raise SimulatedCrash()
        return None

    client = hc()
    fabric.hooks.append(crash)
    with crash_after_writes(monkeypatch, 1), pytest.raises(SimulatedCrash):
        client.attach()
    fabric.hooks.clear()
    kill(client)
    assert record(cache).phase == "creating"
    with pytest.raises(FabricReattachError, match="unconfirmed outcome"):
        hc().attach()
    assert not any("?" in path for _, path in fabric.paths())
    replacement = hc("new")
    info = replacement.attach().info
    assert info.discarded_reason == "creation_unresolved" and info.created_new
    replacement.close()


def test_hc_crash_before_repl_ids_resolves_them_and_writes_the_marker(
    fabric: FakeFabric, cache: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = hc()
    with crash_after_writes(monkeypatch, 2), pytest.raises(SimulatedCrash):
        client.attach()
    kill(client)
    saved = record(cache)
    assert saved.phase == "created" and saved.hc is None
    attached = hc()
    info = attached.attach().info
    assert info.attached and info.hc_allocation_id == saved.livy_session_id
    assert record(cache).hc is not None
    attached.close()


def test_hc_unknown_write_outcome_fences_and_is_never_reexecuted(
    fabric: FakeFabric, cache: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = hc()
    client.attach()
    allocation = only_allocation(fabric)

    def lose_ack(method: str, path: str, payload: Any) -> Response | None:
        if method == "POST" and path.endswith("/statements"):
            fabric.route(method, path, payload)
            raise SimulatedCrash()
        return None

    fabric.hooks.append(lose_ack)
    with crash_after_writes(monkeypatch, 1), pytest.raises(SimulatedCrash):
        write(client)
    fabric.hooks.clear()
    kill(client)
    attached = hc()
    info = attached.attach().info
    assert info.previous_operation == PreviousOperation("write", "unknown") and info.fenced
    with pytest.raises(FabricUnknownOutcomeError, match="fenced"):
        write(attached)
    attached.acknowledge_reattach()
    write(attached)
    assert fabric.repl(allocation).namespace["_writes"] == [1, 1]
    attached.close()


def test_hc_marker_mismatch_never_releases_and_new_releases_only_a_verified_allocation(
    fabric: FakeFabric, cache: Path,
) -> None:
    client = hc()
    client.attach()
    client.detach()
    first = only_allocation(fabric)
    fabric.repl(first).namespace["_fabric_reattach"]["attachment_id"] = str(uuid4())
    refused = hc("require")
    with pytest.raises(FabricReattachError, match="ownership marker") as error:
        refused.attach()
    assert error.value.session_id == first
    refused.close()
    assert ("DELETE", f"/highConcurrencySessions/{first}") not in fabric.paths()
    replacement = hc("new")
    info = replacement.attach().info
    assert (info.discarded_reason, info.previous_livy_session_id) == ("marker_mismatch", first)
    assert ("DELETE", f"/highConcurrencySessions/{first}") not in fabric.paths()
    replacement.detach()
    second = info.hc_allocation_id
    assert second is not None
    final = hc("new")
    info = final.attach().info
    assert (info.discarded_reason, info.previous_livy_session_id) == ("abandoned", second)
    assert fabric.allocations[second]["state"] == "Deleting"
    assert fabric.allocations[first]["state"] == "Idle"
    assert shared_deletes(fabric) == []
    final.close()


def test_hc_new_on_a_busy_allocation_reports_it_and_acquires_within_its_own_budget(
    fabric: FakeFabric, cache: Path,
) -> None:
    client = hc()
    client.attach()
    client.detach()
    first = only_allocation(fabric)
    fabric.allocations[first]["state"] = "Busy"
    replacement = hc("new")
    info = replacement.attach().info
    assert (info.discarded_reason, info.previous_livy_session_id) == ("left_running", first)
    assert info.created_new and info.hc_allocation_id not in {None, first}
    assert ("DELETE", f"/highConcurrencySessions/{first}") not in fabric.paths()
    replacement.close()
    assert shared_deletes(fabric) == []


def test_hc_gone_allocation_and_unconfirmed_release_follow_the_mode_rules(
    fabric: FakeFabric, cache: Path,
) -> None:
    client = hc()
    client.attach()
    allocation = only_allocation(fabric)
    fabric.delete_status = 500
    with pytest.raises(Exception, match="cleanup could not be confirmed"):
        client.close()
    assert record(cache).phase == "cleanup"
    with pytest.raises(FabricReattachError, match="retry its cleanup"):
        hc().attach()
    fabric.delete_status = 200
    fabric.allocations[allocation]["state"] = "Failed"
    with pytest.raises(FabricReattachError, match="no longer exists"):
        hc("require").attach()
    info = hc("auto").attach().info
    assert (info.discarded_reason, info.previous_livy_session_id) == (
        "previous_closed", allocation,
    )


def test_hc_allocation_that_never_became_idle_leaves_a_readable_cleanup_record(
    fabric: FakeFabric, cache: Path,
) -> None:
    def starting(method: str, path: str, payload: Any) -> Response | None:
        if (method, path) == ("POST", "/highConcurrencySessions"):
            response = fabric.route(method, path, payload)
            fabric.allocations[only_allocation(fabric)]["state"] = "Starting"
            return response
        return None

    client = hc()
    fabric.hooks.append(starting)
    with pytest.raises(FabricSparkError):
        client.attach()
    fabric.hooks.clear()
    allocation = only_allocation(fabric)
    fabric.delete_status = 500
    with pytest.raises(FabricSparkError):
        client.close()
    saved = record(cache)
    assert (saved.phase, saved.livy_session_id, saved.hc) == ("cleanup", allocation, None)
    fabric.delete_status = 200
    fabric.allocations[allocation]["state"] = "Idle"
    deletes = fabric.paths().count(("DELETE", f"/highConcurrencySessions/{allocation}"))
    replacement = hc("new")
    info = replacement.attach().info
    # Its marker was never written, so the allocation is reported, not released.
    assert (info.discarded_reason, info.previous_livy_session_id) == ("left_running", allocation)
    assert fabric.paths().count(("DELETE", f"/highConcurrencySessions/{allocation}")) == deletes
    replacement.close()


def test_hc_record_and_keeper_rules(fabric: FakeFabric, cache: Path) -> None:
    client = hc()
    client.attach()
    with pytest.raises(FabricReattachError, match="unavailable with high_concurrency"):
        client.detach(keep_alive_for=60)
    assert not client._detached
    client.detach()
    path = next((cache / "fabric-spark-livy-connect" / "reattach").glob("*.json"))
    data = path.read_bytes()
    assert parse_record(data).kind == "hc"
    for old, new in (
        (b'"kind":"hc"', b'"kind":"classic"'), (b'"repl_id":"', b'"repl_id":"x'),
    ):
        with pytest.raises(FabricReattachError, match="invalid"):
            parse_record(data.replace(old, new, 1))
    classic = make("auto")
    assert classic.attach().info.created_new
    assert len(list(path.parent.glob("*.json"))) == 2
    classic.close()
