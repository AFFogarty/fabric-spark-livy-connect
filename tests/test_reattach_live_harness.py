"""Offline checks for live reattach harness bounds; never authenticate or submit work."""

from __future__ import annotations

import threading
from contextlib import ExitStack
from pathlib import Path
from unittest.mock import Mock

import pytest
import test_live_reattach as live


def target(tmp_path: Path) -> live.Target:
    return live.Target("workspace", "lakehouse", None, "custom", tmp_path)


@pytest.mark.parametrize("value", ["", "999", "1000001", "-1", " 1000", "1.5", "١٠٠٠", "1" * 5000])
def test_live_write_size_is_strictly_bounded(
    monkeypatch: pytest.MonkeyPatch, value: str,
) -> None:
    monkeypatch.setenv("FABRIC_CONNECT_LIVE_REATTACH_WRITE_ROWS", value)
    with pytest.raises(ValueError, match="must be 1000-1000000"):
        live.write_rows()


@pytest.mark.parametrize("value", ["1000", "10000", "1000000"])
def test_live_write_size_accepts_explicit_bounds(
    monkeypatch: pytest.MonkeyPatch, value: str,
) -> None:
    monkeypatch.setenv("FABRIC_CONNECT_LIVE_REATTACH_WRITE_ROWS", value)
    assert live.write_rows() == int(value)


def test_live_write_default_and_child_code_are_bounded(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("FABRIC_CONNECT_LIVE_REATTACH_WRITE_ROWS", raising=False)
    assert live.write_rows() == 10_000
    compile(live.CHILD, "<live-reattach-child>", "exec")
    assert "_live_time.sleep(15)" in live.CHILD
    assert 'print("ACCEPTED", flush=True)' in live.CHILD


def test_hc_cleanup_waits_through_deleting(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    resource = target(tmp_path)
    state = Mock(side_effect=["deleting", "deleting", "deleted"])
    monkeypatch.setattr(resource, "allocation_state", state)
    monkeypatch.setattr(live.time, "sleep", lambda seconds: None)
    assert resource.allocation_gone("owned-allocation")
    assert state.call_count == 3


def test_hc_cleanup_accepts_killed_as_confirmed_release(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    resource = target(tmp_path)
    state = Mock(side_effect=["deleting", "killed", "deleted"])
    monkeypatch.setattr(resource, "allocation_state", state)
    monkeypatch.setattr(live.time, "sleep", lambda seconds: None)
    assert resource.allocation_gone("owned-allocation")
    assert state.call_count == 2


def test_hc_cleanup_does_not_repeat_delete_for_a_killed_allocation(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    resource = target(tmp_path)
    client = Mock()
    client._request.return_value = {"state": "Killed"}
    monkeypatch.setattr(resource, "raw", lambda: (ExitStack(), client))
    resource.release("owned-allocation")
    assert client._request.call_count == 2
    assert all(
        call.args[:2] == ("GET", "/highConcurrencySessions/owned-allocation")
        for call in client._request.call_args_list
    )


def test_hc_cleanup_deletes_only_the_owned_allocation_and_confirms_absence(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    resource = target(tmp_path)
    client = Mock()
    monkeypatch.setattr(resource, "raw", lambda: (ExitStack(), client))
    monkeypatch.setattr(resource, "allocation_state", Mock(side_effect=["idle", "deleting", None]))
    monkeypatch.setattr(live.time, "sleep", lambda seconds: None)
    resource.release("owned-allocation")
    request = client._request.call_args
    assert request.args[:2] == ("DELETE", "/highConcurrencySessions/owned-allocation")
    assert request.kwargs == {"cleanup": True}
    client._request.assert_called_once()


def test_hc_cleanup_never_treats_a_missing_state_as_confirmed_absence(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    resource = target(tmp_path)
    client = Mock()
    client._request.return_value = {}
    monkeypatch.setattr(resource, "raw", lambda: (ExitStack(), client))
    with pytest.raises(AssertionError, match="no usable state"):
        resource.allocation_state("owned-allocation")


def test_hc_cleanup_does_not_accept_dead_or_failed_as_deleted(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    resource = target(tmp_path)
    state = Mock(side_effect=["dead", "failed", None])
    monkeypatch.setattr(resource, "allocation_state", state)
    monkeypatch.setattr(live.time, "sleep", lambda seconds: None)
    assert resource.allocation_gone("owned-allocation")
    assert state.call_count == 3


def test_hc_cleanup_is_bounded_and_never_resubmits_delete_while_deleting(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    resource = target(tmp_path)
    clock = [0.0]
    monkeypatch.setattr(live.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(
        live.time, "sleep", lambda seconds: clock.__setitem__(0, clock[0] + seconds),
    )
    monkeypatch.setattr(resource, "allocation_state", Mock(return_value="deleting"))
    raw = Mock(side_effect=AssertionError("Must not repeat a DELETE already in progress."))
    monkeypatch.setattr(resource, "raw", raw)
    assert not resource.allocation_gone("owned-allocation", timeout=3)
    assert clock[0] == 3
    with pytest.raises(AssertionError, match="deletion was not confirmed"):
        resource.release("owned-allocation")
    raw.assert_not_called()
    assert clock[0] == 303


def test_active_stream_gate_holds_a_finite_batch_until_reattaching_client_releases_it() -> None:
    writer = Mock()
    writer.option.return_value = writer
    writer.trigger.return_value = writer
    writer.foreachBatch.return_value = writer
    spark = Mock()
    spark.readStream.table.return_value.writeStream = writer
    plan = live.active_stream_plan("source", "sink", "Files/checkpoint")
    namespace = {"spark": spark}
    exec(compile("\n".join(plan.statements), "<live-stream-gate>", "exec"), namespace)
    callback = writer.foreachBatch.call_args.args[0]
    frame = Mock()
    worker = threading.Thread(target=callback, args=(frame, 0), daemon=True)
    worker.start()
    try:
        assert namespace["_fabric_live_entered"].wait(5)
        assert worker.is_alive()
        frame.write.format.assert_not_called()
    finally:
        namespace["_fabric_live_gate"].set()
        worker.join(5)
    assert not worker.is_alive()
    frame.write.format.return_value.mode.return_value.saveAsTable.assert_called_once_with("sink")
    writer.trigger.assert_called_once_with(availableNow=True)
