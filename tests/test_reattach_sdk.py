"""Reattach through the real SDK facade with an entirely simulated Fabric service."""

from __future__ import annotations

import importlib
import os
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any
from urllib.parse import unquote

import pytest
from test_reattach_livy import (
    LAKEHOUSE,
    SCOPES,
    WORKSPACE,
    Credential,
    FakeFabric,
    SimulatedCrash,
    kill,
    lose_write_acknowledgement,
    persist,
    register,
    start,
    write,
)

from fabric.spark.livy.connect import session_reattach, session_reuse
from fabric.spark.livy.connect.config import FabricConfig
from fabric.spark.livy.connect.errors import FabricUnknownOutcomeError
from fabric.spark.livy.connect.livy import LivyClient

if os.environ.get("FABRIC_CONNECT_REQUIRE_SDK_TESTS") == "1":
    importlib.import_module("microsoft.fabric.livy")


@pytest.fixture
def fabric(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> FakeFabric:
    httpx = pytest.importorskip("httpx")
    pytest.importorskip("microsoft.fabric.livy")
    from microsoft.fabric.livy.transport import HttpxTransport

    remote = FakeFabric()
    sessions = tmp_path / "cache" / "sessions"
    monkeypatch.setattr(session_reuse, "cache_directory", lambda: sessions)
    monkeypatch.setattr(session_reattach, "cache_directory", lambda: sessions)
    monkeypatch.setattr(session_reattach, "_ACTIVE_SLOTS", set())

    @contextmanager
    def stream(
        transport: Any, method: str, url: str, *, headers: Any, params: Any = None,
        json: Any = None, deadline: float | None = None,
    ) -> Iterator[Any]:
        request = httpx.Request(method, url, params=params, headers=headers, json=json)
        endpoint = unquote(str(request.url)).replace("/livyApi/", "/livyapi/")
        result = remote.request(method, endpoint, json=json)
        response = httpx.Response(
            result.status_code, content=result.raw_bytes,
            headers={"Content-Type": "application/json", **result.headers}, request=request,
        )
        try:
            yield response
        finally:
            response.close()

    monkeypatch.setattr(HttpxTransport, "stream", stream)
    return remote


def client(mode: str = "auto", **options: Any) -> LivyClient:
    return LivyClient(
        FabricConfig(
            WORKSPACE, LAKEHOUSE, livy_client="sdk", reattach=mode,
            session_timeout=3, execution_timeout=3, request_timeout=2, poll_interval=0.01,
            **options,
        ),
        Credential(), scopes=SCOPES,
    )


@pytest.mark.parametrize("high_concurrency", [False, True])
def test_sdk_reattaches_existing_resource_and_releases_only_what_it_owns(
    fabric: FakeFabric, high_concurrency: bool,
) -> None:
    original = client(high_concurrency=high_concurrency)
    first = original.attach().info
    write(original)
    original.detach()
    attached = client("require", high_concurrency=high_concurrency)
    try:
        info = attached.attach().info
        assert info.attached and info.livy_session_id == first.livy_session_id
        assert info.hc_allocation_id == first.hc_allocation_id
        write(attached)
        resource = f"/highConcurrencySessions/{info.hc_allocation_id}" if high_concurrency else (
            f"/sessions/{info.livy_session_id}"
        )
    finally:
        attached.close()
    creates = [path for method, path in fabric.paths() if method == "POST"
               and path in {"/sessions", "/highConcurrencySessions"}]
    assert len(creates) == 1
    assert [path for method, path in fabric.paths() if method == "DELETE"] == [resource]


@pytest.mark.parametrize("high_concurrency", [False, True])
def test_sdk_lost_write_reply_is_fenced_without_replaying(
    fabric: FakeFabric, monkeypatch: pytest.MonkeyPatch, high_concurrency: bool,
) -> None:
    original = client(high_concurrency=high_concurrency)
    original.attach()
    lose_write_acknowledgement(fabric, monkeypatch, original)
    attached = client("require", high_concurrency=high_concurrency)
    try:
        info = attached.attach().info
        assert info.previous_operation is not None
        assert info.previous_operation.outcome == "unknown" and info.fenced
        with pytest.raises(FabricUnknownOutcomeError, match="fenced"):
            write(attached)
        attached.acknowledge_reattach()
        write(attached)
        remote = fabric.repl(info.hc_allocation_id) if high_concurrency else fabric.session()
        assert remote.namespace["_writes"] == [1, 1]
    finally:
        attached.close()


def test_sdk_lost_creation_reply_uses_the_bounded_session_listing(
    fabric: FakeFabric,
) -> None:
    def lost_reply(method: str, path: str, payload: Any) -> None:
        if (method, path) == ("POST", "/sessions"):
            fabric.route(method, path, payload)
            raise SimulatedCrash()

    original = client()
    fabric.hooks.append(lost_reply)
    with pytest.raises(SimulatedCrash):
        original.attach()
    fabric.hooks.clear()
    kill(original)
    attached = client("require")
    try:
        assert attached.attach().info.attached
        assert ("GET", "/sessions?$top=100&$skip=0") in fabric.paths()
    finally:
        attached.close()


def test_sdk_restores_owned_state_and_can_keep_the_session_alive(fabric: FakeFabric) -> None:
    original = client(allow_python_udfs=True, allow_streaming=True)
    original.attach()
    persist(original)
    register(original)
    query = start(original)
    original.detach()
    attached = client("require", allow_python_udfs=True, allow_streaming=True)
    try:
        snapshot = attached.attach()
        assert snapshot.objects == 1 and snapshot.functions == {"my_udf"}
        assert snapshot.streams == (query,)
        assert snapshot.info.restored.active_streams == 1
        assert attached._keepalive_tick()
        assert any("FABRIC_KEEPALIVE_BEGIN_" in code for code in fabric.codes)
    finally:
        attached.close()
