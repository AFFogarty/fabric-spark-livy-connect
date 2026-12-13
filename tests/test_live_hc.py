"""Explicitly authorized, generated-data-only HC checks; no table writes."""

import json
import os
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest
from dotenv import dotenv_values

from fabric.spark.livy.connect import FabricSparkSession
from fabric.spark.livy.connect.adapter_logging import AdapterLog
from fabric.spark.livy.connect.auth import create_credential
from fabric.spark.livy.connect.config import FabricConfig
from fabric.spark.livy.connect.errors import FabricLivyError, FabricLivyRequestError
from fabric.spark.livy.connect.livy import LivyClient

pytestmark = pytest.mark.skipif(
    os.getenv("FABRIC_CONNECT_LIVE_HC_TESTS") != "1",
    reason="Set FABRIC_CONNECT_LIVE_HC_TESTS=1 to authorize read-only HC execution.",
)


def execute(client: LivyClient, code: str) -> Any:
    return client._execute(lambda nonce: code, lambda text, nonce: json.loads(text))


@pytest.fixture(scope="module")
def hc_clients(tmp_path_factory: pytest.TempPathFactory) -> Iterator[SimpleNamespace]:
    settings = dotenv_values(Path(__file__).resolve().parents[1] / ".env")

    def setting(name: str) -> str | None:
        return os.getenv(name) or settings.get(name)

    workspace = setting("FABRIC_WORKSPACE_ID")
    lakehouse = setting("FABRIC_LAKEHOUSE_ID")
    if not workspace or not lakehouse:
        pytest.fail("HC checks require FABRIC_WORKSPACE_ID and FABRIC_LAKEHOUSE_ID.")
    config = FabricConfig(
        livy_client=os.getenv("FABRIC_CONNECT_LIVE_LIVY_CLIENT", "sdk"),
        workspace_id=workspace, lakehouse_id=lakehouse,
        environment_id=setting("FABRIC_ENVIRONMENT_ID") or None,
        high_concurrency=True, session_tag=f"fabric-connect-hc-test-{uuid4().hex}",
        poll_interval=1, execution_timeout=120,
    )
    log_directory = tmp_path_factory.mktemp("hc-live-logs")
    log = AdapterLog(log_directory)
    credential = create_credential("azure-cli", None, None)
    observer = LivyClient(config, credential, scopes=credential.scopes)
    try:
        try:
            with ExitStack() as resources:
                first = LivyClient(config, credential, scopes=credential.scopes, adapter_log=log)
                resources.callback(first.close)
                second = LivyClient(config, credential, scopes=credential.scopes, adapter_log=log)
                resources.callback(second.close)
                # Warm first: cold acquire races may create separate Spark sessions.
                first.show_sql("SELECT 1", 1, 20, False)
                second.show_sql("SELECT 1", 1, 20, False)
                yield SimpleNamespace(
                    first=first, second=second, config=config, credential=credential,
                    log=log, log_directory=log_directory,
                )
        finally:
            owned = {
                event["hc_session_id"]
                for path in log_directory.glob("adapter-*.jsonl")
                for line in path.read_text().splitlines()
                if (event := json.loads(line))["event"] == "livy_hc_acquired"
            }
            deadline = time.monotonic() + 120
            while owned:
                for hc_id in tuple(owned):
                    try:
                        state = observer._request(
                            "GET", f"/highConcurrencySessions/{hc_id}", deadline,
                        ).get("state")
                    except FabricLivyRequestError as error:
                        if error.status_code != 404:
                            raise
                        owned.remove(hc_id)
                    else:
                        if state in {"Killed", "Dead", "Failed"}:
                            owned.remove(hc_id)
                if owned:
                    observer._pause(2, deadline)
    finally:
        observer.close()
        credential.close()


def test_live_hc_warm_packing_and_repl_isolation(hc_clients: SimpleNamespace) -> None:
    first, second = hc_clients.first, hc_clients.second
    a, b = first._hc_allocation, second._hc_allocation
    assert a is not None and b is not None
    assert a.execution is not None and b.execution is not None
    assert a.id != b.id
    assert a.execution.repl_id != b.execution.repl_id
    assert a.execution.session_id == b.execution.session_id, (
        "Fabric did not pack the controlled warm clients; shared-compute isolation is unverified."
    )
    assert execute(first, "import json\n_fabric_hc_probe_state = 42\nprint(json.dumps(True))")
    assert execute(
        second, "import json\nprint(json.dumps('_fabric_hc_probe_state' not in globals()))",
    )
    original_a = first.get_configs((("spark.sql.session.timeZone", None),))[0]
    original_b = second.get_configs((("spark.sql.session.timeZone", None),))[0]
    assert original_a is not None and original_b is not None
    try:
        execute(first, "import json\nspark.conf.set('spark.sql.session.timeZone', 'UTC')\n"
                "print(json.dumps(True))")
        execute(second, "import json\n"
                "spark.conf.set('spark.sql.session.timeZone', 'America/Los_Angeles')\n"
                "print(json.dumps(True))")
        assert first.get_configs((("spark.sql.session.timeZone", None),)) == ("UTC",)
        assert second.get_configs((("spark.sql.session.timeZone", None),)) == (
            "America/Los_Angeles",
        )
    finally:
        execute(first, "import json\nspark.conf.set('spark.sql.session.timeZone', "
                f"{original_a!r})\nprint(json.dumps(True))")
        execute(second, "import json\nspark.conf.set('spark.sql.session.timeZone', "
                f"{original_b!r})\nprint(json.dumps(True))")


def test_live_hc_execution_intervals_overlap(hc_clients: SimpleNamespace) -> None:
    code = (
        "import json, time\n"
        "_hc_start = time.time()\n"
        "time.sleep(5)\n"
        "print(json.dumps({'start': _hc_start, 'end': time.time()}))"
    )
    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(execute, hc_clients.first, code)
        second = pool.submit(execute, hc_clients.second, code)
        a, b = first.result(timeout=120), second.result(timeout=120)
    assert max(a["start"], b["start"]) < min(a["end"], b["end"])


@pytest.mark.parametrize("debugger_safe", [False, True])
def test_live_hc_public_client_local_data_and_typed_results(
    hc_clients: SimpleNamespace, debugger_safe: bool, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ADAPTER_LOGGING", "true")
    config = hc_clients.config
    with FabricSparkSession(
        livy_client=os.getenv("FABRIC_CONNECT_LIVE_LIVY_CLIENT", "sdk"),
        workspace_id=config.workspace_id, lakehouse_id=config.lakehouse_id,
        environment_id=config.environment_id, authentication="azure-cli",
        high_concurrency=True, session_tag=config.session_tag, livy_session_reuse=False,
        debugger_safe=debugger_safe, adapter_log_directory=hc_clients.log_directory,
    ) as spark:
        assert [row.id for row in spark.range(3).collect()] == [0, 1, 2]
        frame = spark.createDataFrame([(1, "one"), (2, "two")], "id long, label string")
        assert frame.orderBy("id").toArrow().to_pylist() == [
            {"id": 1, "label": "one"}, {"id": 2, "label": "two"},
        ]
        assert frame.orderBy("id").toPandas()["label"].tolist() == ["one", "two"]
        assert frame.columns == ["id", "label"]
    assert hc_clients.second.show_sql("SELECT 2", 1, 20, False)


def test_live_hc_cancel_and_close_do_not_break_other_client(hc_clients: SimpleNamespace) -> None:
    first = LivyClient(
        hc_clients.config, hc_clients.credential, scopes=hc_clients.credential.scopes,
        adapter_log=hc_clients.log,
    )
    code = "import json, time\ntime.sleep(20)\nprint(json.dumps(True))"
    try:
        first.show_sql("SELECT 1", 1, 20, False)
        with ThreadPoolExecutor(max_workers=1) as pool:
            running = pool.submit(execute, first, code)
            deadline = time.monotonic() + 30
            while first._hc_statement_path is None and not running.done():
                assert time.monotonic() < deadline, "Timed out waiting for the owned statement ID."
                time.sleep(0.1)
            assert first._hc_statement_path is not None
            first.close()
            with pytest.raises(FabricLivyError):
                running.result(timeout=30)
    finally:
        first.close()
    assert hc_clients.second.show_sql("SELECT 3", 1, 20, False)


def test_live_hc_failed_work_does_not_break_other_client(hc_clients: SimpleNamespace) -> None:
    failed = LivyClient(
        hc_clients.config, hc_clients.credential, scopes=hc_clients.credential.scopes,
        adapter_log=hc_clients.log,
    )
    try:
        with pytest.raises(FabricLivyError, match="remote Spark"):
            execute(failed, "raise ValueError('generated HC failure test')")
    finally:
        failed.close()
    assert hc_clients.second.show_sql("SELECT 4", 1, 20, False)
