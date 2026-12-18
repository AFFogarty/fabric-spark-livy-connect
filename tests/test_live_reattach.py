"""Opt-in live validation of client-termination-safe reattach and keepalives.

Every Livy session is created through the connector under a UUID-named slot and is
deleted in teardown; only UUID-named tables and one UUID-named ``Files/`` folder are
created. Child processes are ended with ``Process.kill()`` (no cleanup code runs).
The two keepalive cases each idle for about 25 minutes and additionally require
``FABRIC_CONNECT_LIVE_REATTACH_SLOW_TESTS=1``.
"""

import json
import os
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Iterator
from contextlib import ExitStack
from dataclasses import dataclass, field
from pathlib import Path
from typing import IO, Any
from uuid import uuid4

import pytest
from dotenv import dotenv_values
from pyspark.errors import PySparkException

from fabric.spark.livy.connect import FabricSparkSession, session_reattach
from fabric.spark.livy.connect.auth import create_credential
from fabric.spark.livy.connect.config import FabricConfig
from fabric.spark.livy.connect.errors import FabricLivyRequestError, FabricReattachError
from fabric.spark.livy.connect.livy import LivyClient
from fabric.spark.livy.connect.streaming import CompiledStreamStart
from fabric.spark.livy.connect.writes import CompiledWrite

pytestmark = pytest.mark.skipif(
    os.getenv("FABRIC_CONNECT_LIVE_REATTACH_TESTS") != "1",
    reason=(
        "Set FABRIC_CONNECT_LIVE_REATTACH_TESTS=1 to authorize disposable Fabric sessions "
        "that outlive killed client processes."
    ),
)
slow = pytest.mark.skipif(
    os.getenv("FABRIC_CONNECT_LIVE_REATTACH_SLOW_TESTS") != "1",
    reason="Set FABRIC_CONNECT_LIVE_REATTACH_SLOW_TESTS=1 for the 25-minute keepalive cases.",
)
IDLE_MINUTES = 25
WRITE_ROWS_DEFAULT = 10_000
KEEPER_EXPIRY_SECONDS = 75


def write_rows() -> int:
    value = os.getenv("FABRIC_CONNECT_LIVE_REATTACH_WRITE_ROWS", str(WRITE_ROWS_DEFAULT))
    if (
        len(value) > 7 or not value.isascii() or not value.isdecimal()
        or not 1_000 <= int(value) <= 1_000_000
    ):
        raise ValueError("FABRIC_CONNECT_LIVE_REATTACH_WRITE_ROWS must be 1000-1000000.")
    return int(value)


def active_stream_plan(source: str, sink: str, checkpoint: str) -> CompiledStreamStart:
    """Test-only driver callback: hold six rows, not a large or unbounded workload."""
    return CompiledStreamStart((
        "import threading",
        "globals()['_fabric_live_gate'] = threading.Event()",
        "globals()['_fabric_live_entered'] = threading.Event()",
        "def _held_batch(frame, batch_id):\n"
        "    globals()['_fabric_live_entered'].set()\n"
        "    if not globals()['_fabric_live_gate'].wait(300):\n"
        "        raise RuntimeError('Live reattach stream gate expired')\n"
        f"    frame.write.format('delta').mode('append').saveAsTable({sink!r})",
        f"_writer = spark.readStream.table({source!r}).writeStream"
        f".option('checkpointLocation', {checkpoint!r})"
        ".trigger(availableNow=True).foreachBatch(_held_batch)",
    ), "_writer.start()")


CHILD = """
import json, os, sys, time
from dataclasses import replace
from fabric.spark.livy.connect import FabricSparkSession
from fabric.spark.livy.connect.livy import LivyClient

spec = json.loads(sys.argv[1])
armed = [False]
execute_write = LivyClient.execute_write

def bounded_write_delay(self, plan):
    if armed[0]:
        plan = replace(plan, statements=(
            "globals()['_fabric_live_write_calls'] = "
            "globals().get('_fabric_live_write_calls', 0) + 1",
            "import time as _live_time", "_live_time.sleep(15)", *plan.statements,
        ))
    return execute_write(self, plan)

LivyClient.execute_write = bounded_write_delay
persist = LivyClient._persist_quietly

def crash_after_acknowledged_post(self, **changes):
    operation = changes.get("in_flight")
    if (
        armed[0] and operation is not None and operation.kind == "write"
        and operation.statement_id is not None
    ):
        if spec.get("lost_ack"):
            os._exit(9)  # The statement was accepted; nothing records its ID or outcome.
        persist(self, **changes)
        print("ACCEPTED", flush=True)
        return
    persist(self, **changes)

LivyClient._persist_quietly = crash_after_acknowledged_post
spark = FabricSparkSession(
    workspace_id=os.environ["FABRIC_WORKSPACE_ID"],
    lakehouse_id=os.environ["FABRIC_LAKEHOUSE_ID"],
    environment_id=os.environ.get("FABRIC_ENVIRONMENT_ID") or None,
    authentication="azure-cli", livy_client=spec["backend"], reattach="auto",
    reattach_slot=spec["slot"], allow_streaming=not spec.get("hc", False),
    high_concurrency=spec.get("hc", False), debugger_safe=spec["debugger_safe"],
)
print("ATTACHED", spark.reattach_info.livy_session_id, flush=True)
print("ALLOCATION", spark.reattach_info.hc_allocation_id, flush=True)
spark.sql(f"CREATE OR REPLACE TEMPORARY VIEW {spec['view']} AS SELECT 42 AS answer")
if spec["scenario"] == "idle":
    cached = spark.range(5).cache()
    cached.count()
    for batch in range(spec["batches"]):
        spark.range(batch * 10, batch * 10 + 10).write.format("delta").mode("append") \\
            .saveAsTable(spec["source"])
    query = (
        spark.readStream.option("maxFilesPerTrigger", "1").table(spec["source"])
        .writeStream.option("checkpointLocation", spec["checkpoint"])
        .trigger(availableNow=True).toTable(spec["sink"])
    )
    print("STREAM", query.id, flush=True)
elif spec["scenario"] == "active_stream":
    from fabric.spark.livy.connect.streaming import CompiledStreamStart
    from fabric.spark.livy.connect.writes import CompiledWrite

    spark.range(6).write.format("delta").saveAsTable(spec["source"])
    backend = spark._fabric_control._backend
    query = backend.start_stream(CompiledStreamStart(
        tuple(spec["stream_statements"]), spec["stream_start"],
    ))
    backend.execute_write(CompiledWrite((
        "if not globals()['_fabric_live_entered'].wait(120):",
        "    raise RuntimeError('Live reattach stream did not enter its bounded gate')",
    )))
    print("STREAM", query[0], flush=True)
    print("ACTIVE", flush=True)
elif spec["scenario"] == "write":
    print("WRITING", flush=True)
    armed[0] = True
    spark.range(0, spec["rows"]).selectExpr(
        "id % 1000 AS bucket", "sha2(cast(id AS string), 256) AS h",
    ).groupBy("bucket").count().write.format("delta").mode("overwrite") \\
        .saveAsTable(spec["table"])
    print("WROTE", flush=True)
print("READY", flush=True)
time.sleep(3600)
"""


@dataclass
class Target:
    workspace: str
    lakehouse: str
    environment: str | None
    backend: str
    cache: Path
    rows: int = WRITE_ROWS_DEFAULT
    sessions: set[str] = field(default_factory=set)
    allocations: set[str] = field(default_factory=set)
    tables: list[str] = field(default_factory=list)
    folder: str = field(default_factory=lambda: "Files/fabric_connect_reattach_" + uuid4().hex)

    def session(self, **options: Any) -> FabricSparkSession:
        spark = FabricSparkSession(
            workspace_id=self.workspace, lakehouse_id=self.lakehouse,
            environment_id=self.environment, authentication="azure-cli",
            livy_client=self.backend, **options,
        )
        info = spark.reattach_info
        if info is not None and info.hc_allocation_id is not None:
            # An HC session ID is shared compute: only the allocation is ever released.
            self.allocations.add(info.hc_allocation_id)
        elif info is not None and info.livy_session_id is not None:
            self.sessions.add(info.livy_session_id)
        return spark

    def table(self) -> str:
        name = "fabric_connect_reattach_" + uuid4().hex
        self.tables.append(name)
        return name

    def config(self) -> FabricConfig:
        return FabricConfig(
            self.workspace, self.lakehouse, environment_id=self.environment,
            livy_client=self.backend,
        )

    def raw(self) -> tuple[ExitStack, LivyClient]:
        """An independent connector client that never owns or deletes a session itself."""
        stack = ExitStack()
        credential = create_credential("azure-cli", None, None)
        stack.callback(credential.close)
        client = LivyClient(self.config(), credential, scopes=credential.scopes)

        def release() -> None:
            client._session_id = None
            client.close()

        stack.callback(release)
        return stack, client

    def state(self, session_id: str) -> str | None:
        stack, client = self.raw()
        with stack:
            try:
                state = client._request(
                    "GET", f"/sessions/{session_id}", time.monotonic() + 120,
                ).get("state")
            except FabricLivyRequestError as error:
                if error.status_code == 404:
                    return None
                raise
        return state if isinstance(state, str) else None

    def delete(self, session_id: str) -> None:
        stack, client = self.raw()
        with stack:
            client._request(
                "DELETE", f"/sessions/{session_id}", time.monotonic() + 120, cleanup=True,
            )
        assert self.gone(session_id), "Session deletion was not confirmed."

    def allocation_state(self, allocation_id: str, deadline: float | None = None) -> str | None:
        stack, client = self.raw()
        with stack:
            try:
                state = client._request(
                    "GET", f"/highConcurrencySessions/{allocation_id}",
                    time.monotonic() + 120 if deadline is None else deadline,
                ).get("state")
            except FabricLivyRequestError as error:
                if error.status_code == 404:
                    return None
                raise
        assert isinstance(state, str) and state, "HC allocation returned no usable state."
        return state.casefold()

    def release(self, allocation_id: str) -> None:
        state = self.allocation_state(allocation_id)
        if state not in {None, "deleted", "killed", "deleting"}:
            stack, client = self.raw()
            with stack:
                client._request(
                    "DELETE", f"/highConcurrencySessions/{allocation_id}",
                    time.monotonic() + 120, cleanup=True,
                )
        assert self.allocation_gone(allocation_id), (
            f"HC allocation {allocation_id} deletion was not confirmed."
        )

    def allocation_gone(self, allocation_id: str, timeout: float = 300) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.allocation_state(allocation_id, deadline) in {None, "deleted", "killed"}:
                return True
            time.sleep(min(2, max(0, deadline - time.monotonic())))
        return False

    def gone(self, session_id: str, timeout: float = 300) -> bool:
        """Fabric completes an accepted DELETE asynchronously."""
        deadline = time.monotonic() + timeout
        while self.state(session_id) not in {None, "dead", "killed", "error", "success"}:
            if time.monotonic() >= deadline:
                return False
            time.sleep(5)
        return True

    def run(self, session_id: str, statement: str) -> None:
        """Run one statement in an existing session without taking ownership of it."""
        stack, client = self.raw()
        with stack:
            client._session_id = session_id
            client.execute_write(CompiledWrite((statement,)))

    def spawn(self, scenario: str, slot: str, **spec: Any) -> subprocess.Popen[str]:
        environment = dict(os.environ)
        environment.update({
            "FABRIC_WORKSPACE_ID": self.workspace, "FABRIC_LAKEHOUSE_ID": self.lakehouse,
            "FABRIC_ENVIRONMENT_ID": self.environment or "", "PYTHONPATH": "",
            # Children keep reattach records in the same private test directory.
            "LOCALAPPDATA": str(self.cache), "XDG_CACHE_HOME": str(self.cache),
        })
        payload = {
            "scenario": scenario, "slot": slot, "backend": self.backend,
            "debugger_safe": False, "view": "fabric_connect_view_" + uuid4().hex, **spec,
        }
        return subprocess.Popen(
            [sys.executable, "-c", CHILD, json.dumps(payload)], stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT, text=True, env=environment,
        )


def read_until(child: subprocess.Popen[str], marker: str, timeout: float = 1200) -> dict[str, str]:
    """Collect ``KEY value`` lines from a child until ``marker`` appears."""
    seen: dict[str, str] = {}
    deadline = time.monotonic() + timeout
    stream: IO[str] | None = child.stdout
    assert stream is not None
    while time.monotonic() < deadline:
        result: list[str] = []
        reader = threading.Thread(target=lambda: result.append(stream.readline()), daemon=True)
        reader.start()
        reader.join(max(0, deadline - time.monotonic()))
        if reader.is_alive():
            pytest.fail(f"Timed out waiting for {marker}: {seen}")
        line = result[0]
        if not line:
            pytest.fail(f"Child exited before {marker}: {seen}")
        key, _, value = line.strip().partition(" ")
        if key.isupper():
            seen[key] = value
        if key == marker:
            return seen
    pytest.fail(f"Timed out waiting for {marker}.")


def kill(child: subprocess.Popen[str]) -> None:
    child.kill()
    child.wait(60)
    if child.stdout is not None:
        child.stdout.close()


def slot() -> str:
    return "live-" + uuid4().hex[:16]


@pytest.fixture(scope="module")
def target(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Target]:
    settings = dotenv_values(Path(__file__).resolve().parents[1] / ".env")

    def setting(key: str) -> str | None:
        return os.getenv(key) or settings.get(key)

    workspace, lakehouse = setting("FABRIC_WORKSPACE_ID"), setting("FABRIC_LAKEHOUSE_ID")
    if not workspace or not lakehouse:
        pytest.fail("Live reattach requires FABRIC_WORKSPACE_ID and FABRIC_LAKEHOUSE_ID.")
    cache = Path(tempfile.mkdtemp(prefix="fabric-reattach-", dir=tmp_path_factory.getbasetemp()))
    directory = cache / "fabric-spark-livy-connect" / "reattach"
    original = session_reattach.reattach_directory
    session_reattach.reattach_directory = lambda: directory  # type: ignore[assignment]
    resource = Target(
        workspace, lakehouse, setting("FABRIC_ENVIRONMENT_ID"),
        os.getenv("FABRIC_CONNECT_LIVE_LIVY_CLIENT", "sdk"), cache, rows=write_rows(),
    )
    try:
        yield resource
    finally:
        session_reattach.reattach_directory = original  # type: ignore[assignment]
        failures: list[str] = []
        # A child can fail after creation but before printing READY.
        for path in directory.glob("*.json"):
            try:
                record = session_reattach.parse_record(path.read_bytes())
                identifier = record.livy_session_id
                if identifier is None and record.kind == "classic":
                    stack, client = resource.raw()
                    with stack:
                        identifier = client._find_by_name(
                            record.session_name, time.monotonic() + 120,
                        )
                if identifier is None:
                    failures.append(f"{record.session_name}: unresolved creation")
                elif record.kind == "hc":
                    resource.allocations.add(identifier)
                else:
                    resource.sessions.add(identifier)
            except Exception as error:  # noqa: BLE001 - continue cleanup of other resources
                failures.append(f"record {path.stem}: {type(error).__name__}")
        if resource.tables:
            # A fresh untracked session removes only the exact generated names.
            try:
                stack, client = resource.raw()
                with stack:
                    statements = [
                        line for name in resource.tables for line in (
                            f"spark.sql('DROP TABLE IF EXISTS `{name}`').collect()",
                        )
                    ]
                    statements.extend([
                        "from notebookutils import fs as _test_fs",
                        f"if _test_fs.exists({resource.folder!r}):",
                        f"    _test_fs.rm({resource.folder!r}, True)",
                    ])
                    client._session_id = None
                    try:
                        client.execute_write(CompiledWrite(tuple(statements)))
                    finally:
                        created = client._session_id
                        if created is not None:
                            resource.sessions.add(created)
            except Exception as error:  # noqa: BLE001 - report every cleanup failure
                failures.append(f"tables: {type(error).__name__}")
        for allocation_id in sorted(resource.allocations):
            try:
                resource.release(allocation_id)
            except Exception as error:  # noqa: BLE001 - report every cleanup failure
                failures.append(f"{allocation_id}: {type(error).__name__}")
        for session_id in sorted(resource.sessions):
            try:
                if resource.state(session_id) not in {None, "dead", "killed", "error", "success"}:
                    resource.delete(session_id)
            except Exception as error:  # noqa: BLE001 - report every cleanup failure
                failures.append(f"{session_id}: {type(error).__name__}")
        assert not failures, f"Live reattach cleanup failed: {failures}"


def test_live_idle_kill_reattaches_with_view_cache_and_stream(target: Target) -> None:
    name, source, sink = slot(), target.table(), target.table()
    view = "fabric_connect_view_" + uuid4().hex
    child = target.spawn(
        "idle", name, source=source, sink=sink, batches=5, view=view,
        checkpoint=f"{target.folder}/checkpoint_{uuid4().hex}",
    )
    try:
        seen = read_until(child, "READY")
        session_id = seen["ATTACHED"]
        target.sessions.add(session_id)
    finally:
        kill(child)
    with target.session(reattach="auto", reattach_slot=name, allow_streaming=True) as spark:
        info = spark.reattach_info
        assert info is not None
        assert (info.attached, info.created_new, info.livy_session_id) == (
            True, False, session_id,
        )
        assert not info.fenced and info.restored.objects == 1
        assert info.restored.active_streams + info.restored.terminal_streams == 1
        answer = spark.sql(f"SELECT answer FROM {view}").first()
        assert answer is not None and answer.answer == 42
        active = {query.id for query in spark.streams.active}
        if active:
            assert active == {seen["STREAM"]}
            query = spark.streams.get(seen["STREAM"])
            assert query is not None and query.awaitTermination(900) is True
        assert spark.table(sink).count() == 50
    assert target.gone(session_id)


def test_live_active_finite_stream_survives_process_crash(target: Target) -> None:
    name, source, sink = slot(), target.table(), target.table()
    plan = active_stream_plan(source, sink, f"{target.folder}/checkpoint_{uuid4().hex}")
    child = target.spawn(
        "active_stream", name, source=source, stream_statements=plan.statements,
        stream_start=plan.start,
    )
    try:
        seen = read_until(child, "READY")
        session_id = seen["ATTACHED"]
        target.sessions.add(session_id)
        assert "ACTIVE" in seen
    finally:
        kill(child)
    with target.session(reattach="require", reattach_slot=name, allow_streaming=True) as spark:
        info = spark.reattach_info
        assert info is not None and info.restored.active_streams == 1
        query = spark.streams.get(seen["STREAM"])
        assert query is not None and query.isActive
        target.run(session_id, "globals()['_fabric_live_gate'].set()")
        assert query.awaitTermination(180) is True
        assert spark.table(sink).count() == 6
    assert target.gone(session_id)


@pytest.mark.parametrize("crash", ["kill", "lost_ack"])
def test_live_kill_during_write_reports_the_outcome_and_fences_uncertainty(
    target: Target, crash: str,
) -> None:
    name, table = slot(), target.table()
    child = target.spawn(
        "write", name, table=table, rows=target.rows, lost_ack=crash == "lost_ack",
    )
    try:
        seen = read_until(child, "WRITING")
        target.sessions.add(seen["ATTACHED"])
        if crash == "kill":
            read_until(child, "ACCEPTED")
        else:
            assert child.wait(600) == 9
    finally:
        kill(child)
    with target.session(reattach="auto", reattach_slot=name) as spark:
        info = spark.reattach_info
        assert info is not None and info.livy_session_id == seen["ATTACHED"]
        operation = info.previous_operation
        assert operation is not None and operation.kind == "write"
        assert operation.outcome in {"succeeded", "unknown"}
        if crash == "lost_ack":
            assert operation.outcome == "unknown"
        assert info.fenced is (operation.outcome != "succeeded")
        print(f"Write outcome after {crash}: {operation.outcome}")
        if info.fenced:
            with pytest.raises(PySparkException, match="fenced"):
                spark.range(1).count()
            spark.acknowledge_reattach()
            assert spark.reattach_info is not None and not spark.reattach_info.fenced
        exists = spark.catalog.tableExists(table)
        assert exists or operation.outcome == "unknown"
        if crash == "lost_ack":
            assert exists and spark.table(table).count() == 1000
        # A deterministic overwrite's row count alone cannot detect replay.
        target.run(
            seen["ATTACHED"],
            "if globals().get('_fabric_live_write_calls') != 1:\n"
            "    raise RuntimeError('Live reattach write submission was replayed')",
        )
        assert spark.range(3).count() == 3


def test_live_helper_parent_kill_keeps_the_session(target: Target) -> None:
    name, view = slot(), "fabric_connect_view_" + uuid4().hex
    child = target.spawn("helper", name, debugger_safe=True, view=view)
    try:
        seen = read_until(child, "READY")
        target.sessions.add(seen["ATTACHED"])
    finally:
        kill(child)
    with target.session(reattach="require", reattach_slot=name) as spark:
        info = spark.reattach_info
        assert info is not None and info.livy_session_id == seen["ATTACHED"]
        answer = spark.sql(f"SELECT answer FROM {view}").first()
        assert answer is not None and answer.answer == 42


def test_live_detach_require_new_and_gone_session_rules(target: Target) -> None:
    name = slot()
    first = target.session(reattach="auto", reattach_slot=name)
    info = first.reattach_info
    assert info is not None and info.created_new
    original = info.livy_session_id
    assert original is not None
    first.sql("CREATE OR REPLACE TEMPORARY VIEW reattach_probe AS SELECT 7 AS n")
    first.detach()

    second = target.session(reattach="require", reattach_slot=name)
    assert second.reattach_info is not None and second.reattach_info.livy_session_id == original
    probe = second.sql("SELECT n FROM reattach_probe").first()
    assert probe is not None and probe.n == 7
    second.detach()

    # A session whose marker no longer verifies is never deleted, only reported.
    target.run(
        original,
        "globals()['_fabric_reattach']['attachment_id'] = str(__import__('uuid').uuid4())",
    )
    third = target.session(reattach="new", reattach_slot=name)
    info = third.reattach_info
    assert info is not None and info.created_new
    assert (info.discarded_reason, info.previous_livy_session_id) == ("marker_mismatch", original)
    assert target.state(original) == "idle"
    target.delete(original)
    replacement = info.livy_session_id
    assert replacement is not None
    third.detach()

    fourth = target.session(reattach="new", reattach_slot=name)
    info = fourth.reattach_info
    assert info is not None
    assert (info.discarded_reason, info.previous_livy_session_id) == ("abandoned", replacement)
    assert target.gone(replacement)
    gone = info.livy_session_id
    assert gone is not None
    fourth.detach()
    target.delete(gone)

    with pytest.raises(FabricReattachError, match="no longer exists") as error:
        target.session(reattach="require", reattach_slot=name)
    assert error.value.session_id == gone

    with target.session(reattach="auto", reattach_slot=name) as fifth:
        info = fifth.reattach_info
        assert info is not None and info.created_new
        assert (info.discarded_reason, info.previous_livy_session_id) == ("session_gone", gone)
        assert fifth.range(2).count() == 2
        created = info.livy_session_id
    assert created is not None and target.gone(created)


def test_live_hc_kill_reattach_and_new_release_only_the_allocation(target: Target) -> None:
    name, view = slot(), "fabric_connect_view_" + uuid4().hex
    child = target.spawn("helper", name, view=view, hc=True)
    try:
        seen = read_until(child, "READY")
        allocation, shared = seen["ALLOCATION"], seen["ATTACHED"]
        target.allocations.add(allocation)
    finally:
        kill(child)
    assert target.allocation_state(allocation) == "idle"
    spark = target.session(reattach="require", reattach_slot=name, high_concurrency=True)
    info = spark.reattach_info
    assert info is not None and info.attached
    assert (info.hc_allocation_id, info.livy_session_id) == (allocation, shared)
    answer = spark.sql(f"SELECT answer FROM {view}").first()
    assert answer is not None and answer.answer == 42
    spark.detach()

    with target.session(reattach="new", reattach_slot=name, high_concurrency=True) as fresh:
        info = fresh.reattach_info
        assert info is not None and info.created_new
        assert (info.discarded_reason, info.previous_livy_session_id) == ("abandoned", allocation)
        assert target.allocation_gone(allocation)
        # Only the allocation was released; Fabric alone manages the shared HC session.
        print(f"Shared HC session state after release: {target.state(shared)}")
        assert fresh.range(2).count() == 2


@slow
def test_live_keepalive_keeps_an_idle_client_session(target: Target) -> None:
    with target.session(keepalive_interval=120) as spark:
        assert spark.range(1).count() == 1
        time.sleep(IDLE_MINUTES * 60)
        assert spark.range(3).count() == 3


@slow
def test_live_keeper_keeps_a_detached_session_until_takeover(target: Target) -> None:
    name = slot()
    first = target.session(reattach="auto", reattach_slot=name)
    assert first.reattach_info is not None
    original = first.reattach_info.livy_session_id
    first.detach(keep_alive_for=1800)
    time.sleep(IDLE_MINUTES * 60)
    with target.session(reattach="require", reattach_slot=name) as spark:
        info = spark.reattach_info
        assert info is not None and info.livy_session_id == original
        assert info.keeper_deadline is not None
        assert spark.range(4).count() == 4


def tracked_record(target: Target, session_id: str) -> session_reattach.Record:
    """Read this session's record without the lease; a keeper may be replacing it."""
    directory = target.cache / "fabric-spark-livy-connect" / "reattach"
    for _ in range(50):
        try:
            for path in directory.glob("*.json"):
                record = session_reattach.parse_record(path.read_bytes())
                if record.livy_session_id == session_id:
                    return record
        except (OSError, FabricReattachError):
            pass
        time.sleep(0.1)
    pytest.fail("The tracked record was not readable.")


def test_live_short_keeper_sends_keepalives_and_is_taken_over(target: Target) -> None:
    """The keeper's allowlisted environment still lets it authenticate and keep the session."""
    name = slot()
    first = target.session(reattach="auto", reattach_slot=name, keepalive_interval=60)
    assert first.reattach_info is not None
    original = first.reattach_info.livy_session_id
    assert original is not None
    first.detach(keep_alive_for=300)
    started = tracked_record(target, original)
    assert started.keeper is not None and started.keeper_exit is None
    time.sleep(150)
    later = tracked_record(target, original)
    # Each keepalive journals itself, so the record was rewritten by the keeper.
    assert later.keeper == started.keeper and later.keeper_exit is None
    assert later.updated_at > started.updated_at
    with target.session(reattach="require", reattach_slot=name) as spark:
        info = spark.reattach_info
        assert info is not None and info.livy_session_id == original
        assert info.keeper_deadline == started.keeper.deadline and info.keeper_exit is None
        assert spark.range(4).count() == 4


def test_live_keeper_naturally_expires_without_deleting_the_session(target: Target) -> None:
    name = slot()
    first = target.session(reattach="auto", reattach_slot=name, keepalive_interval=60)
    assert first.reattach_info is not None
    original = first.reattach_info.livy_session_id
    assert original is not None
    first.detach(keep_alive_for=KEEPER_EXPIRY_SECONDS)
    started = tracked_record(target, original)
    assert started.keeper is not None
    deadline = time.monotonic() + KEEPER_EXPIRY_SECONDS + 30
    observed_keepalive = False
    try:
        while time.monotonic() < deadline:
            later = tracked_record(target, original)
            if later.keeper == started.keeper and later.updated_at > started.updated_at:
                observed_keepalive = True
            if later.keeper is None and not session_reattach.pid_alive(started.keeper.pid):
                break
            time.sleep(1)
        else:
            pytest.fail("The keeper did not naturally expire within its bounded lifetime.")
        assert observed_keepalive and later.keeper_exit is None
        assert target.state(original) == "idle"
    finally:
        # Also takes over a keeper if an assertion fails before natural expiry.
        with target.session(reattach="require", reattach_slot=name) as spark:
            assert spark.reattach_info is not None
            assert spark.reattach_info.livy_session_id == original
            assert spark.range(2).count() == 2
    assert target.gone(original)
