"""HC ownership, public wire contract, and compatibility with existing result paths."""

import json
import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
import requests
from pyspark.errors import PySparkException
from pyspark.sql.connect.session import SparkSession
from pyspark.sql.types import LongType, StructField, StructType
from test_livy import SECRET, TABLE, Response, Transport, assert_redacted, available, show
from test_livy import setup as setup
from test_livy_analytics import PLAN, Frame, fake_spark, remote

from fabric.spark.livy.connect.adapter_logging import AdapterLog
from fabric.spark.livy.connect.bridge import LocalBridge
from fabric.spark.livy.connect.errors import (
    FabricLivyError,
    FabricTimeoutError,
    FabricUnknownOutcomeError,
)
from fabric.spark.livy.connect.livy import LivyClient
from fabric.spark.livy.connect.writes import CompiledWrite

HC_ID = "33333333-3333-4333-8333-333333333333"
SPARK_ID = "44444444-4444-4444-8444-444444444444"
REPL_ID = "55555555-5555-4555-8555-555555555555"
HC_PATH = f"/highConcurrencySessions/{HC_ID}"
EXECUTION_PATH = f"/highConcurrencySessions/{SPARK_ID}/repls/{REPL_ID}"


def idle(**changes: Any) -> Response:
    return Response({
        "id": HC_ID, "state": "Idle", "sessionId": SPARK_ID, "replId": REPL_ID, **changes,
    })


@pytest.fixture
def hc(setup: Any, monkeypatch: pytest.MonkeyPatch) -> Any:
    setup.config = replace(setup.config, high_concurrency=True, session_tag="private-tag")
    setup.client = LivyClient(setup.config, setup.credential)
    monkeypatch.setattr(
        setup.client._closing, "wait",
        lambda timeout: setup.clock.sleep(timeout) or setup.client._closing.is_set(),
    )
    return setup


def ready(hc: Any, *events: Any) -> None:
    hc.transport.events.extend([
        Response({"id": HC_ID, "state": "NotStarted"}, 202),
        idle(),
        Response({"id": 0}),
        *events,
    ])


def test_raw_hc_lifecycle_uses_distinct_ids_and_does_not_wait_for_shared_idle(hc: Any) -> None:
    assert not hc.transport.calls
    ready(hc, available, Response({"id": 1}), available, Response({}, 200))
    assert show(hc) == TABLE
    assert show(hc) == TABLE
    hc.client.close()
    hc.client.close()
    base = hc.config.livy_url
    assert [(method, url.removeprefix(base)) for method, url, _ in hc.transport.calls] == [
        ("POST", "/highConcurrencySessions"),
        ("GET", HC_PATH),
        ("POST", f"{EXECUTION_PATH}/statements"),
        ("GET", f"{EXECUTION_PATH}/statements/0"),
        ("POST", f"{EXECUTION_PATH}/statements"),
        ("GET", f"{EXECUTION_PATH}/statements/1"),
        ("DELETE", HC_PATH),
    ]
    assert hc.transport.calls[0][2]["json"] == {"sessionTag": "private-tag"}
    assert hc.transport.calls[2][2]["json"] == {
        "kind": "pyspark", "code": hc.transport.calls[2][2]["json"]["code"],
    }
    assert hc.client._session_id is None
    assert hc.client._lease is None
    assert hc.transport.closed
    assert all(response.closed for response in hc.transport.responses)


def test_hc_environment_conf_and_optional_tag_use_public_shape(hc: Any) -> None:
    environment = "66666666-6666-4666-8666-666666666666"
    hc.client._config = replace(hc.config, environment_id=environment, session_tag=None)
    ready(hc, available, Response({}, 204))
    show(hc)
    hc.client.close()
    assert hc.transport.calls[0][2]["json"] == {
        "conf": {"spark.fabric.environmentDetails": json.dumps({"id": environment})},
    }


def test_idle_without_execution_ids_keeps_polling_until_both_are_available(hc: Any) -> None:
    hc.transport.events.extend([
        Response({"id": HC_ID}, 202),
        idle(state="AcquiringHighConcurrencySession", sessionId=None, replId=None),
        idle(replId=None),
        idle(),
        Response({"id": 0}), available, Response({}, 200),
    ])
    assert show(hc) == TABLE
    assert hc.clock.delays == [1, 1]
    hc.client.close()


@pytest.mark.parametrize("changes", [
    {"id": REPL_ID}, {"id": None}, {"sessionId": "../bad"}, {"replId": 1},
    {"state": "Failed"}, {"state": "Deleting"}, {"state": "unknown"}, {"state": []},
])
def test_invalid_hc_readiness_fails_and_releases_only_owned_allocation(
    hc: Any, changes: dict[str, Any],
) -> None:
    hc.transport.events.extend([Response({"id": HC_ID}, 202), idle(**changes), Response({}, 200)])
    with pytest.raises(FabricLivyError):
        show(hc)
    hc.client.close()
    assert hc.transport.methods() == ["POST", "GET", "DELETE"]
    assert hc.transport.calls[-1][1].endswith(HC_PATH)


@pytest.mark.parametrize("state,label", [
    ("Failed", "Failed"), ("fAiLeD", "Failed"), ("Deleting", "Deleting"),
    (SECRET + "\nprivate-tag", "unrecognized"),
], ids=["failed", "mixed-case", "deleting", "redacted-unknown"])
@pytest.mark.parametrize("write", [False, True], ids=["read", "write"])
def test_hc_startup_error_explains_state_and_recovery_without_submission(
    hc: Any, state: str, label: str, write: bool,
) -> None:
    hc.transport.events.extend([
        Response({"id": HC_ID}, 202),
        idle(state=state, errorMessage=SECRET),
        Response({}, 200),
    ])
    with pytest.raises(FabricLivyError) as caught:
        if write:
            hc.client.execute_write(CompiledWrite(("spark.write_once()",)))
        else:
            show(hc)
    message = str(caught.value)
    assert "could not start your high-concurrency (HC) session" in message
    assert f"state: {label}" in message
    assert "requested Spark operation was not submitted" in message
    assert "Fabric Monitoring hub" in message
    assert "published Fabric Environment" in message
    assert "Close this client" in message
    assert "new FabricSparkSession" in message
    assert "No automatic retry" in message
    assert f"HC allocation ID: {HC_ID}" in message
    assert SPARK_ID not in message and REPL_ID not in message
    assert "private-tag" not in message
    assert_redacted(caught.value)
    with pytest.raises(FabricLivyError, match="prior operation failed"):
        show(hc)
    hc.client.close()
    assert hc.transport.methods() == ["POST", "GET", "DELETE"]
    assert hc.transport.calls[-1][1].endswith(HC_PATH)


def test_hc_startup_error_reaches_real_connect_client(hc: Any) -> None:
    hc.transport.events.extend([
        Response({"id": HC_ID}, 202), idle(state="Failed"), Response({}, 200),
    ])
    bridge = LocalBridge(hc.client, hc.config)
    spark = SparkSession(bridge.connection)
    try:
        with pytest.raises(PySparkException) as caught:
            spark.range(1).count()
        message = str(caught.value)
        assert "state: Failed" in message
        assert "requested Spark operation was not submitted" in message
        assert "Fabric Monitoring hub" in message
        assert HC_ID in message
    finally:
        spark.stop()
        bridge.close()
    assert hc.transport.methods() == ["POST", "GET", "DELETE"]


def test_acquisition_timeout_still_releases_acknowledged_allocation(hc: Any) -> None:
    hc.transport.events.extend([
        Response({"id": HC_ID}, 202),
        *[idle(replId=None) for _ in range(10)],
        Response({}, 200),
    ])
    with pytest.raises(FabricTimeoutError):
        show(hc)
    hc.client.close()
    assert hc.transport.calls[-1][1].endswith(HC_PATH)
    assert hc.transport.methods().count("POST") == 1


@pytest.mark.parametrize("event", [
    requests.Timeout("private-query-token-data"),
    Response({"id": "../bad"}, 202),
    Response({}, 500),
])
def test_ambiguous_acquire_is_not_retried_or_fallen_back(hc: Any, event: Any) -> None:
    hc.transport.events.append(event)
    with pytest.raises(FabricUnknownOutcomeError) as caught:
        show(hc)
    assert_redacted(caught.value)
    with pytest.raises(FabricUnknownOutcomeError, match="prior operation"):
        show(hc)
    hc.client.close()
    assert hc.transport.methods() == ["POST"]


def test_close_during_acquire_retains_owner_for_cleanup(hc: Any) -> None:
    def acquire(transport: Any) -> Response:
        hc.client._closing.set()
        return Response({"id": HC_ID}, 202)

    hc.transport.events.extend([acquire, Response({}, 200)])
    with pytest.raises(FabricLivyError, match="closing"):
        show(hc)
    hc.client.close()
    assert hc.transport.methods() == ["POST", "DELETE"]
    assert hc.transport.calls[-1][1].endswith(HC_PATH)


def test_timeout_cancels_known_statement_then_releases_allocation(hc: Any) -> None:
    def timeout(transport: Any) -> Response:
        hc.clock.now += 11
        return Response({"state": "running"})

    ready(hc, timeout, Response(raw=b""), Response({}, 200))
    with pytest.raises(FabricTimeoutError):
        show(hc)
    hc.client.close()
    assert hc.transport.methods() == ["POST", "GET", "POST", "GET", "POST", "DELETE"]
    assert hc.transport.calls[-2][1].endswith(f"{EXECUTION_PATH}/statements/0/cancel")
    assert hc.transport.calls[-2][2]["json"] == {}
    assert hc.transport.calls[-1][1].endswith(HC_PATH)
    assert hc.transport.calls[-2][2]["timeout"] <= hc.config.request_timeout / 2


@pytest.mark.parametrize("cancel", [
    Response({}, 500), Response({}, 404), requests.Timeout("private-query-token-data"),
])
def test_cancel_failure_is_surfaced_but_does_not_prevent_release(hc: Any, cancel: Any) -> None:
    ready(hc, Response({}, 404), cancel, Response({}, 200))
    with pytest.raises(FabricLivyError):
        show(hc)
    with pytest.raises(FabricLivyError, match="cancellation could not be confirmed") as caught:
        hc.client.close()
    assert_redacted(caught.value)
    assert hc.transport.calls[-1][1].endswith(HC_PATH)
    assert hc.transport.closed


def test_release_failure_is_explicit_and_does_not_delete_shared_compute(hc: Any) -> None:
    ready(hc, available, Response({"secret": "private-query-token-data"}, 403))
    show(hc)
    with pytest.raises(FabricLivyError, match="HC cleanup could not be confirmed") as caught:
        hc.client.close()
    assert_redacted(caught.value)
    assert hc.transport.calls[-1][1].endswith(HC_PATH)
    assert hc.transport.closed
    hc.client.close()
    assert hc.transport.methods().count("DELETE") == 1


@pytest.mark.parametrize("failure", [
    requests.ConnectionError("private-query-token-data"),
    Response({}, 503, headers={"Retry-After": "0"}),
])
def test_hc_release_retries_only_the_owned_idempotent_delete(hc: Any, failure: Any) -> None:
    ready(hc, available, failure, Response({}, 200))
    show(hc)
    hc.client.close()
    assert hc.transport.methods() == ["POST", "GET", "POST", "GET", "DELETE", "DELETE"]
    assert all(call[1].endswith(HC_PATH) for call in hc.transport.calls[-2:])


def test_hc_release_retries_are_bounded_and_report_exhaustion(hc: Any) -> None:
    ready(hc, available, *[Response({}, 503, headers={"Retry-After": "0"}) for _ in range(4)])
    show(hc)
    with pytest.raises(FabricLivyError, match="HC cleanup could not be confirmed") as caught:
        hc.client.close()
    assert "cleanup retries were exhausted" in str(caught.value.__cause__)
    assert hc.transport.methods().count("DELETE") == 4


def test_hc_statement_404_never_refreshes_route_or_replays_write(hc: Any) -> None:
    ready(hc, Response({}, 404), Response(raw=b""), Response({}, 200))
    command = CompiledWrite(("spark.write_once()",))
    with pytest.raises(FabricUnknownOutcomeError, match="Data may have changed"):
        hc.client.execute_write(command)
    with pytest.raises(FabricUnknownOutcomeError, match="prior operation"):
        hc.client.execute_write(command)
    hc.client.close()
    submissions = [
        url for method, url, _ in hc.transport.calls
        if method == "POST" and url.endswith("/statements")
    ]
    assert submissions == [hc.config.livy_url + f"{EXECUTION_PATH}/statements"]


@pytest.mark.parametrize("kind", ["collect", "schema", "config", "write"])
def test_existing_analytics_analysis_config_and_write_paths_run_in_hc(hc: Any, kind: str) -> None:
    frame = Frame(StructType([StructField("x", LongType())]), [{"x": 1}])
    spark = fake_spark(frame)
    writes: list[str] = []
    spark.write_once = lambda: writes.append("done")
    ready(hc, remote(spark), Response({}, 200))
    if kind == "collect":
        assert hc.client.collect_dataframe(PLAN).row_count == 1
    elif kind == "schema":
        assert hc.client.analyze_dataframe(PLAN, "schema") == frame.schema.json()
    elif kind == "config":
        assert hc.client.get_configs((("zone", None),)) == ("UTC",)
    else:
        hc.client.execute_write(CompiledWrite(("spark.write_once()",)))
        assert writes == ["done"]
    hc.client.close()
    assert hc.transport.calls[2][1].endswith(f"{EXECUTION_PATH}/statements")
    assert hc.transport.methods().count("POST") == 2


def test_hc_lifecycle_logging_distinguishes_ids_and_omits_session_tag(
    hc: Any, tmp_path: Path,
) -> None:
    hc.client._adapter_log = AdapterLog(tmp_path)
    ready(hc, available, Response({}, 200))
    show(hc)
    hc.client.close()
    text = next(tmp_path.glob("adapter-*.jsonl")).read_text()
    assert "private-tag" not in text
    events = [json.loads(line) for line in text.splitlines()]
    ready_event = next(event for event in events if event["event"] == "livy_hc_ready")
    assert ready_event["hc_session_id"] == HC_ID
    assert ready_event["livy_session_id"] == SPARK_ID
    assert ready_event["repl_id"] == REPL_ID
    assert events[-1]["event"] == "livy_hc_release_requested"


def test_malformed_statement_state_is_redacted_and_allocation_can_be_released(hc: Any) -> None:
    ready(hc, Response({"state": []}), Response(raw=b""), Response({}, 200))
    with pytest.raises(FabricLivyError):
        show(hc)
    hc.client.close()


@pytest.mark.parametrize("write", [False, True], ids=["read", "write"])
@pytest.mark.parametrize("failure", [
    requests.ConnectionError(SECRET),
    requests.exceptions.ConnectTimeout(SECRET),
    requests.exceptions.ReadTimeout(SECRET),
    requests.exceptions.SSLError(SECRET),
    Response({}, 503),
    Response({"id": 1}, read_error=requests.ConnectionError(SECRET)),
])
def test_ambiguous_hc_submission_after_warmup_is_not_replayed_and_peer_survives(
    hc: Any, monkeypatch: pytest.MonkeyPatch, failure: Any, write: bool,
) -> None:
    peer_transport = Transport()
    monkeypatch.setattr("fabric.spark.livy.connect.livy.requests.Session", lambda: peer_transport)
    peer = LivyClient(hc.config, hc.credential)
    peer_id = "66666666-6666-4666-8666-666666666666"
    peer_repl = "77777777-7777-4777-8777-777777777777"
    peer_path = f"/highConcurrencySessions/{SPARK_ID}/repls/{peer_repl}"
    peer_transport.events.extend([
        Response({"id": peer_id}, 202), idle(id=peer_id, replId=peer_repl),
        Response({"id": 0}), available, Response({"id": 1}), available,
        Response({}, 200),
    ])
    ready(hc, available, failure, Response({}, 200))
    command = CompiledWrite(("spark.write_once()",))

    def execute() -> None:
        if write:
            hc.client.execute_write(command)
        else:
            show(hc)

    try:
        assert show(hc) == TABLE
        assert peer.show_sql("SELECT 1", 5, 20, False) == TABLE
        with pytest.raises(FabricUnknownOutcomeError) as caught:
            execute()
        assert_redacted(caught.value)
        request_count = len(hc.transport.calls)
        with pytest.raises(FabricUnknownOutcomeError, match="prior operation"):
            execute()
        assert len(hc.transport.calls) == request_count
        hc.client.close()
        assert peer.show_sql("SELECT 2", 5, 20, False) == TABLE
    finally:
        hc.client.close()
        peer.close()

    assert hc.transport.methods() == ["POST", "GET", "POST", "GET", "POST", "DELETE"]
    assert hc.transport.calls[-1][1].endswith(HC_PATH)
    assert peer_transport.calls[-1][1].endswith(f"/highConcurrencySessions/{peer_id}")
    assert [
        url for method, url, _ in peer_transport.calls
        if method == "POST" and url.endswith("/statements")
    ] == [hc.config.livy_url + peer_path + "/statements"] * 2
    assert all(
        "/sessions/" not in url and not url.endswith("/cancel")
        for method, url, _ in hc.transport.calls + peer_transport.calls
    )
    assert hc.transport.closed and peer_transport.closed
    assert all(response.closed for response in hc.transport.responses + peer_transport.responses)
    assert not hc.transport.events and not peer_transport.events


@pytest.mark.parametrize("failure", [
    requests.ConnectionError(SECRET),
    requests.exceptions.ReadTimeout(SECRET),
    Response({}, 503, headers={"Retry-After": "0"}),
    Response({"state": "running"}, read_error=requests.ConnectionError(SECRET)),
])
def test_hc_statement_poll_retries_same_id_without_resubmission(hc: Any, failure: Any) -> None:
    ready(hc, failure, available, Response({}, 200))
    assert show(hc) == TABLE
    hc.client.close()
    assert hc.transport.methods() == ["POST", "GET", "POST", "GET", "GET", "DELETE"]
    assert all(
        call[1].endswith(f"{EXECUTION_PATH}/statements/0")
        for call in hc.transport.calls[3:5]
    )
    assert hc.transport.closed
    assert all(response.closed for response in hc.transport.responses)


def test_hc_poll_transport_exhaustion_still_cancels_known_work_and_releases(hc: Any) -> None:
    ready(
        hc, *[requests.ConnectionError(SECRET) for _ in range(4)],
        Response(raw=b""), Response({}, 200),
    )
    with pytest.raises(FabricLivyError, match="read retries were exhausted") as caught:
        show(hc)
    assert_redacted(caught.value)
    request_count = len(hc.transport.calls)
    with pytest.raises(FabricUnknownOutcomeError, match="prior operation has an unknown outcome"):
        show(hc)
    assert len(hc.transport.calls) == request_count
    hc.client.close()
    assert hc.transport.methods() == [
        "POST", "GET", "POST", "GET", "GET", "GET", "GET", "POST", "DELETE",
    ]
    assert hc.transport.calls[-2][1].endswith(f"{EXECUTION_PATH}/statements/0/cancel")
    assert hc.transport.calls[-2][2]["json"] == {}
    assert hc.transport.calls[-1][1].endswith(HC_PATH)
    assert hc.transport.closed


@pytest.mark.parametrize("budget, attempts", [(3, 2), (10, 4)])
def test_hc_cleanup_connection_failures_exhaust_without_deleting_shared_compute(
    hc: Any, budget: int, attempts: int,
) -> None:
    hc.client._config = replace(hc.config, request_timeout=budget)
    ready(hc, available, *[requests.ConnectionError(SECRET) for _ in range(4)])
    show(hc)
    started = hc.clock.now
    with pytest.raises(FabricLivyError, match="cleanup could not be confirmed") as caught:
        hc.client.close()
    assert_redacted(caught.value)
    if attempts == 4:
        assert "cleanup retries were exhausted" in str(caught.value.__cause__)
    else:
        assert isinstance(caught.value.__cause__, FabricTimeoutError)
    assert hc.clock.now - started <= budget
    assert hc.transport.methods().count("DELETE") == attempts
    assert all(
        url.endswith(HC_PATH)
        for method, url, _ in hc.transport.calls if method == "DELETE"
    )
    assert hc.transport.closed
    request_count = len(hc.transport.calls)
    hc.client.close()
    assert len(hc.transport.calls) == request_count


def test_hc_uuid_normalization_preserves_distinct_allocation_and_execution_routes(hc: Any) -> None:
    owner = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
    session = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
    repl = "cccccccc-cccc-4ccc-8ccc-cccccccccccc"
    hc.transport.events.extend([
        Response({"id": owner.upper()}, 202),
        idle(
            id=owner.replace("-", ""), state="iDlE",
            sessionId=session.upper(), replId=repl.replace("-", ""),
        ),
        Response({"id": 7}), available, Response({}, 204),
    ])
    assert show(hc) == TABLE
    hc.client.close()
    assert [(method, url.removeprefix(hc.config.livy_url))
            for method, url, _ in hc.transport.calls] == [
        ("POST", "/highConcurrencySessions"),
        ("GET", f"/highConcurrencySessions/{owner}"),
        ("POST", f"/highConcurrencySessions/{session}/repls/{repl}/statements"),
        ("GET", f"/highConcurrencySessions/{session}/repls/{repl}/statements/7"),
        ("DELETE", f"/highConcurrencySessions/{owner}"),
    ]


def test_hc_cancel_and_release_failures_still_close_transport_and_never_retry_cancel(
    hc: Any,
) -> None:
    ready(hc, Response({}, 404), requests.Timeout(SECRET), Response({"message": SECRET}, 403))
    with pytest.raises(FabricLivyError):
        show(hc)
    with pytest.raises(FabricLivyError, match="owned allocation may remain active") as caught:
        hc.client.close()
    assert_redacted(caught.value)
    assert hc.transport.methods() == ["POST", "GET", "POST", "GET", "POST", "DELETE"]
    assert hc.transport.calls[-2][1].endswith(f"{EXECUTION_PATH}/statements/0/cancel")
    assert hc.transport.calls[-1][1].endswith(HC_PATH)
    assert hc.transport.closed
    assert all(response.closed for response in hc.transport.responses)
    hc.client.close()
    assert len(hc.transport.calls) == 6


def test_hc_close_wakes_active_poll_then_cancels_only_its_statement(
    hc: Any, monkeypatch: pytest.MonkeyPatch,
) -> None:
    hc.client = LivyClient(replace(hc.config, poll_interval=60), hc.credential)
    waiting = threading.Event()
    original_wait = hc.client._closing.wait

    def wait(timeout: float) -> bool:
        waiting.set()
        return original_wait(timeout)

    monkeypatch.setattr(hc.client._closing, "wait", wait)
    ready(hc, Response({"state": "running"}), Response(raw=b""), Response({}, 204))
    with ThreadPoolExecutor(max_workers=1) as executor:
        future = executor.submit(show, hc)
        try:
            assert waiting.wait(10), "Statement never entered the poll wait"
            hc.client.close()
        finally:
            hc.client._closing.set()
        with pytest.raises(FabricLivyError, match="closing"):
            future.result(timeout=10)
    assert hc.transport.methods() == ["POST", "GET", "POST", "GET", "POST", "DELETE"]
    assert hc.transport.calls[-2][1].endswith(f"{EXECUTION_PATH}/statements/0/cancel")
    assert hc.transport.calls[-1][1].endswith(HC_PATH)
    assert hc.transport.closed
    assert all(response.closed for response in hc.transport.responses)
