"""Offline generated-data coverage; never acquires Fabric capacity."""

import json
import re
import runpy
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path
from threading import Barrier, Lock
from types import SimpleNamespace
from typing import Any, NoReturn

import pandas as pd
import pyarrow as pa
import pytest
from pyspark.errors import PySparkException
from pyspark.errors.exceptions.connect import SparkConnectGrpcException
from pyspark.sql import Row
from pyspark.sql.connect.session import SparkSession
from pyspark.sql.types import LongType, StructField, StructType

from fabric.spark.livy.connect import FabricSparkSession
from fabric.spark.livy.connect.bridge import LocalBridge
from fabric.spark.livy.connect.config import FabricConfig
from fabric.spark.livy.connect.errors import (
    FabricAuthenticationError,
    FabricLivyError,
    FabricLivyRequestError,
    FabricRemoteAnalysisError,
    FabricSparkError,
    FabricTimeoutError,
    FabricUnknownOutcomeError,
)

SOURCE = Path(__file__).resolve().parents[1] / "examples" / "high_concurrency_extended.py"
WORKSPACE = "11111111-1111-4111-8111-111111111111"
LAKEHOUSE = "22222222-2222-4222-8222-222222222222"
REMOTE_FAILURE = "The remote Spark preview failed."
MISSING_COLUMN_SUMMARY = "Check column names against the input schema."
MISSING_COLUMN_FAILURE = str(FabricRemoteAnalysisError(
    "UNRESOLVED_COLUMN.WITH_SUGGESTION", MISSING_COLUMN_SUMMARY, terminal=True,
))


@pytest.fixture
def settings(monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    state = SimpleNamespace(
        loads=[], values={"FABRIC_WORKSPACE_ID": WORKSPACE, "FABRIC_LAKEHOUSE_ID": LAKEHOUSE},
    )
    for key in (*state.values, "FABRIC_ENVIRONMENT_ID", "FABRIC_DEBUGGER_SAFE_MODE"):
        monkeypatch.delenv(key, raising=False)

    def load(path: Path, *, override: bool) -> None:
        import os

        state.loads.append((path, override))
        for key, value in state.values.items():
            if override or key not in os.environ:
                monkeypatch.setenv(key, value)

    monkeypatch.setattr("dotenv.load_dotenv", load)
    return state


@pytest.fixture
def backend(monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    state = SimpleNamespace(
        sessions=[], calls=[], faults={}, invalid_error=SparkConnectGrpcException(REMOTE_FAILURE),
        acquire=None, close=set(), lock=Lock(),
    )

    def record(event: tuple[Any, ...]) -> None:
        with state.lock:
            state.calls.append(event)

    def check(index: int, kind: str, value: Any) -> Any:
        fault = state.faults.get((index, kind))
        if isinstance(fault, Exception):
            raise fault
        return fault if fault is not None else value

    class Frame:
        def __init__(
            self, session: "Session", kind: str, data: list[Row], schema: StructType,
        ) -> None:
            self.session, self.kind, self.data, self.expected_schema = session, kind, data, schema

        def orderBy(self, name: str) -> "Frame":
            assert name == "id"
            self.data.sort(key=lambda row: row.id)
            return self

        def count(self) -> int:
            record(("warm", self.session.index))
            return check(self.session.index, "warm", len(self.data))

        @property
        def schema(self) -> StructType:
            record(("schema", self.session.index))
            return check(self.session.index, "schema", self.expected_schema)

        def collect(self) -> list[Row]:
            record((self.kind, self.session.index))
            return check(self.session.index, self.kind, self.data)

        def toArrow(self) -> pa.Table:
            record(("arrow", self.session.index))
            data = check(self.session.index, "arrow", [row.asDict() for row in self.data])
            return pa.Table.from_pylist(data)

        def toPandas(self) -> pd.DataFrame:
            record(("pandas", self.session.index))
            data = check(self.session.index, "pandas", [row.asDict() for row in self.data])
            return pd.DataFrame(data)

    class Session:
        __exit__ = FabricSparkSession.__exit__

        def __init__(self, **kwargs: Any) -> None:
            self.options = kwargs
            self.index = len(state.sessions)
            self.closed = False
            self.entered = False
            state.sessions.append(self)
            record(("create", self.index))
            if state.acquire == self.index:
                raise FabricLivyError("Generated acquisition failure")

        def __enter__(self) -> "Session":
            self.entered = True
            return self

        def range(self, start: int, end: int | None = None) -> Frame:
            assert not self.closed
            if end is None:
                start, end = 0, start
            return Frame(
                self, "range", [Row(id=i) for i in range(start, end)],
                StructType([StructField("id", LongType(), False)]),
            )

        def sql(self, query: str) -> Frame:
            assert not self.closed
            if "hc_deliberately_missing_column" in query:
                record(("invalid", self.index))
                if state.invalid_error is not None:
                    raise state.invalid_error
                return Frame(self, "unexpected-success", [], StructType())
            match = re.search(r"FROM range\((\d+), (\d+)\)$", query)
            if match:
                start, end = map(int, match.groups())
                return Frame(
                    self, "aggregate",
                    [Row(n=end - start, total=sum(range(start, end)), lo=start, hi=end - 1)],
                    StructType(),
                )
            match = re.fullmatch(r"SELECT (\d+) AS value", query)
            assert match, query
            record(("probe", self.index, tuple(s.closed for s in state.sessions)))
            return Frame(self, "survivor", [Row(value=int(match.group(1)))], StructType())

        def createDataFrame(self, data: list[tuple[int, str]], schema: StructType) -> Frame:
            assert not self.closed
            assert schema.fieldNames() == ["id", "label"]
            record(("local", self.index, tuple(data)))
            return Frame(
                self, "local", [Row(id=i, label=label) for i, label in data], schema,
            )

        def stop(self) -> None:
            if self.closed:
                return
            self.closed = True
            record(("close", self.index))
            if self.index in state.close:
                raise FabricLivyError(f"Generated cleanup failure {self.index}")

    monkeypatch.setattr("fabric.spark.livy.connect.FabricSparkSession", Session)
    return state


@pytest.fixture
def example(settings: SimpleNamespace, backend: SimpleNamespace) -> dict[str, Any]:
    return runpy.run_path(str(SOURCE))


def leaves(error: BaseException) -> Iterator[BaseException]:
    if isinstance(error, BaseExceptionGroup):
        for child in error.exceptions:
            yield from leaves(child)
    else:
        yield error


def assert_closed_without_success(backend: SimpleNamespace, output: str) -> None:
    assert all(session.closed for session in backend.sessions if session.entered)
    assert "Extended HC checks passed" not in output


def test_import_is_inert(
    example: dict[str, Any], backend: SimpleNamespace, settings: SimpleNamespace,
) -> None:
    assert not settings.loads
    assert not backend.sessions


@pytest.mark.parametrize(
    "args,rounds,rows", [([], 3, 10), (["--rounds", "1", "--rows", "1"], 1, 1)],
)
def test_success_exact_results_warm_order_and_survivor_independence(
    example: dict[str, Any], backend: SimpleNamespace, settings: SimpleNamespace,
    capsys: pytest.CaptureFixture[str], args: list[str], rounds: int, rows: int,
) -> None:
    example["main"](args)
    sessions = backend.sessions
    assert len(sessions) == 3
    assert sessions[0].options == sessions[1].options == sessions[2].options
    assert sessions[0].options == {
        "workspace_id": WORKSPACE, "lakehouse_id": LAKEHOUSE, "environment_id": None,
        "authentication": "azure-cli", "high_concurrency": True, "livy_session_reuse": False,
        "session_tag": sessions[0].options["session_tag"], "debugger_safe": None,
    }
    assert sessions[0].options["session_tag"].startswith("fabric-connect-hc-extended-")
    assert backend.calls[:6] == [
        ("create", 0), ("warm", 0), ("create", 1), ("warm", 1), ("create", 2), ("warm", 2),
    ]
    for index in range(3):
        for kind in ("range", "schema", "aggregate", "arrow", "pandas"):
            assert backend.calls.count((kind, index)) == rounds
        inputs = [call[2] for call in backend.calls if call[:2] == ("local", index)]
        assert inputs == [
            (((number * 3 + index) * rows + 1, f"client {'ABC'[index]}, round {number}-one"),
             ((number * 3 + index) * rows, f"client {'ABC'[index]}, round {number}-zero"))
            for number in range(1, rounds + 1)
        ]
    probes = [call for call in backend.calls if call[0] == "probe"]
    assert probes == [
        ("probe", 1, (False, False, False)), ("probe", 2, (False, False, False)),
        ("probe", 1, (True, False, False)), ("probe", 2, (True, False, False)),
        ("probe", 2, (True, True, False)),
    ]
    assert backend.calls.count(("invalid", 0)) == 1
    assert all(session.closed for session in sessions)
    assert settings.loads == [(SOURCE.parents[1] / ".env", False)]
    output = capsys.readouterr().out
    assert "Extended HC checks passed; all three clients closed." in output
    assert "do not prove physical packing, remote overlap, or full isolation" in output


@pytest.mark.parametrize("debugger", [None, "true", "false"])
@pytest.mark.parametrize("flag", [False, True])
def test_env_precedence_root_path_and_debugger_opt_in(
    example: dict[str, Any], settings: SimpleNamespace, backend: SimpleNamespace,
    monkeypatch: pytest.MonkeyPatch, debugger: str | None, flag: bool,
) -> None:
    monkeypatch.chdir(SOURCE.parent)
    monkeypatch.setenv("FABRIC_WORKSPACE_ID", "process-workspace")
    monkeypatch.setenv("FABRIC_ENVIRONMENT_ID", "process-environment")
    if debugger is not None:
        monkeypatch.setenv("FABRIC_DEBUGGER_SAFE_MODE", debugger)
    settings.values["FABRIC_ENVIRONMENT_ID"] = "file-environment"
    example["main"](["--rounds", "1"] + (["--debugger-safe"] if flag else []))
    assert settings.loads == [(SOURCE.parents[1] / ".env", False)]
    for session in backend.sessions:
        assert session.options["workspace_id"] == "process-workspace"
        assert session.options["environment_id"] == "process-environment"
        assert session.options["debugger_safe"] is (True if flag else None)
    import os

    assert os.getenv("FABRIC_DEBUGGER_SAFE_MODE") == debugger


@pytest.mark.parametrize("option,value", [
    ("--rounds", "0"), ("--rounds", "-1"), ("--rounds", "11"), ("--rounds", "1.5"),
    ("--rows", "0"), ("--rows", "-1"), ("--rows", "1001"), ("--rows", "abc"),
])
def test_invalid_cli_never_loads_configuration_or_opens_clients(
    example: dict[str, Any], settings: SimpleNamespace, backend: SimpleNamespace,
    option: str, value: str,
) -> None:
    with pytest.raises(SystemExit) as caught:
        example["main"]([option, value])
    assert caught.value.code == 2
    assert not settings.loads and not backend.sessions


def test_cli_maxima_and_entrypoint(
    example: dict[str, Any], backend: SimpleNamespace, monkeypatch: pytest.MonkeyPatch,
) -> None:
    parsed = example["options"](["--rounds", "10", "--rows", "1000"])
    assert (parsed.rounds, parsed.rows, parsed.debugger_safe) == (10, 1000, None)
    monkeypatch.setattr("sys.argv", [str(SOURCE), "--rounds", "1"])
    runpy.run_path(str(SOURCE), run_name="__main__")
    assert all(session.closed for session in backend.sessions)


def test_missing_configuration_fails_before_acquisition(
    example: dict[str, Any], settings: SimpleNamespace, backend: SimpleNamespace,
    capsys: pytest.CaptureFixture[str],
) -> None:
    settings.values.clear()
    with pytest.raises(KeyError, match="FABRIC_WORKSPACE_ID"):
        example["main"]([])
    assert not backend.sessions
    assert "Extended HC checks passed" not in capsys.readouterr().out


def test_each_invocation_generates_a_fresh_tag(
    example: dict[str, Any], backend: SimpleNamespace,
) -> None:
    example["main"](["--rounds", "1"])
    first_tag = backend.sessions[0].options["session_tag"]
    backend.sessions.clear()
    backend.calls.clear()
    example["main"](["--rounds", "1"])
    assert backend.sessions[0].options["session_tag"] != first_tag


@pytest.mark.parametrize("kind,value", [
    ("range", [Row(id=-1)]), ("range", [Row(id=i) for i in reversed(range(40, 50))]),
    ("schema", StructType([StructField("id", LongType(), True)])),
    ("aggregate", [Row(n=10, total=-1, lo=30, hi=39)]),
    ("aggregate", [Row(n=9, total=445, lo=40, hi=49)]),
    ("aggregate", [Row(n=10, total=445, lo=41, hi=49)]),
    ("aggregate", [Row(n=10, total=445, lo=40, hi=48)]),
    ("aggregate", []), ("arrow", [{"id": -1, "label": "wrong"}]),
    ("pandas", [{"id": -1, "label": "wrong"}]),
])
def test_each_result_mismatch_aborts_without_later_rounds(
    example: dict[str, Any], backend: SimpleNamespace, capsys: pytest.CaptureFixture[str],
    kind: str, value: Any,
) -> None:
    backend.faults[(1, kind)] = value
    with pytest.raises(ExceptionGroup) as caught:
        example["main"]([])
    assert any(isinstance(e, example["ValidationError"]) for e in leaves(caught.value))
    assert not any(call[0] == "invalid" for call in backend.calls)
    assert backend.calls.count(("range", 0)) == 1
    assert_closed_without_success(backend, capsys.readouterr().out)


def test_all_concurrent_failures_are_retained_with_client_labels(
    example: dict[str, Any], backend: SimpleNamespace, capsys: pytest.CaptureFixture[str],
) -> None:
    errors = [
        FabricUnknownOutcomeError("Submission outcome unknown; do not retry."),
        SparkConnectGrpcException("Fabric Livy transport failed."),
        FabricTimeoutError("Execution deadline expired."),
    ]
    for index, error in enumerate(errors):
        backend.faults[(index, "range")] = error
    with pytest.raises(ExceptionGroup) as caught:
        example["main"]([])
    assert list(leaves(caught.value)) == errors
    for index, error in enumerate(errors):
        assert getattr(error, "__notes__") == [f"HC client {'ABC'[index]}, round 1"]
        assert backend.calls.count(("range", index)) == 1
    assert not any(call[0] == "invalid" for call in backend.calls)
    assert_closed_without_success(backend, capsys.readouterr().out)


@pytest.mark.parametrize("error", [
    FabricLivyError(REMOTE_FAILURE), SparkConnectGrpcException(REMOTE_FAILURE),
    FabricRemoteAnalysisError(
        "UNRESOLVED_COLUMN.WITH_SUGGESTION", MISSING_COLUMN_SUMMARY, terminal=True,
    ),
    FabricRemoteAnalysisError(
        "UNRESOLVED_COLUMN.WITHOUT_SUGGESTION", MISSING_COLUMN_SUMMARY, terminal=False,
    ),
])
def test_only_deliberate_remote_execution_failure_is_expected(
    example: dict[str, Any], backend: SimpleNamespace, error: Exception,
) -> None:
    backend.invalid_error = error
    example["main"](["--rounds", "1"])
    assert all(session.closed for session in backend.sessions)


@pytest.mark.parametrize("error", [
    FabricLivyError("Fabric Livy transport failed."),
    FabricUnknownOutcomeError("Submission outcome unknown."),
    FabricTimeoutError("Timed out."),
    FabricAuthenticationError("Rejected token."),
    FabricLivyRequestError(503),
    FabricRemoteAnalysisError("TABLE_OR_VIEW_NOT_FOUND", "Missing table.", terminal=True),
    PySparkException(REMOTE_FAILURE),
    SparkConnectGrpcException("Fabric Livy transport failed."),
    SparkConnectGrpcException("The remote Spark statement did not complete."),
    FabricTimeoutError(REMOTE_FAILURE),
    FabricTimeoutError(MISSING_COLUMN_FAILURE),
    FabricAuthenticationError(MISSING_COLUMN_FAILURE),
    FabricUnknownOutcomeError(MISSING_COLUMN_FAILURE),
    FabricLivyError(MISSING_COLUMN_FAILURE),
    SparkConnectGrpcException("prefix " + REMOTE_FAILURE),
    RuntimeError("Unexpected programming error."),
    None,
])
def test_unexpected_failure_or_success_never_counts_as_expected_query_failure(
    example: dict[str, Any], backend: SimpleNamespace, capsys: pytest.CaptureFixture[str],
    error: Exception | None,
) -> None:
    backend.invalid_error = error
    with pytest.raises(type(error) if error is not None else example["ValidationError"]):
        example["main"](["--rounds", "1"])
    assert not any(call[0] == "probe" for call in backend.calls)
    output = capsys.readouterr().out
    assert "expected remote query failure observed" not in output
    assert_closed_without_success(backend, output)


@pytest.mark.parametrize("stage", ["acquire", "warm", "survivor", "close-a", "close-b", "close-c"])
def test_acquisition_work_and_cleanup_failures_close_entered_clients(
    example: dict[str, Any], backend: SimpleNamespace, capsys: pytest.CaptureFixture[str],
    stage: str,
) -> None:
    if stage == "acquire":
        backend.acquire = 1
    elif stage == "warm":
        backend.faults[(1, "warm")] = 0
    elif stage == "survivor":
        backend.faults[(1, "survivor")] = []
    else:
        backend.close.add("abc".index(stage[-1]))
    with pytest.raises((FabricSparkError, example["ValidationError"])):
        example["main"](["--rounds", "1"])
    assert_closed_without_success(backend, capsys.readouterr().out)


def test_work_and_multiple_cleanup_errors_are_preserved(
    example: dict[str, Any], backend: SimpleNamespace, capsys: pytest.CaptureFixture[str],
) -> None:
    primary = FabricUnknownOutcomeError("Ambiguous submission.")
    backend.faults[(0, "range")] = primary
    backend.close = {0, 1, 2}
    with pytest.raises(ExceptionGroup) as caught:
        example["main"](["--rounds", "1"])
    errors = list(leaves(caught.value))
    assert errors[0] is primary
    assert [str(error) for error in errors[1:]] == [
        "Generated cleanup failure 2", "Generated cleanup failure 1", "Generated cleanup failure 0",
    ]
    assert_closed_without_success(backend, capsys.readouterr().out)


@pytest.mark.parametrize("error,expected", [
    (FabricLivyError(REMOTE_FAILURE), True),
    (FabricLivyError("Fabric Livy transport failed."), False),
    (FabricUnknownOutcomeError("Ambiguous submission."), False),
    (FabricTimeoutError(REMOTE_FAILURE), False),
    (FabricAuthenticationError(REMOTE_FAILURE), False),
    (FabricRemoteAnalysisError(
        "UNRESOLVED_COLUMN.WITH_SUGGESTION", MISSING_COLUMN_SUMMARY, terminal=True,
    ), True),
    (FabricRemoteAnalysisError(
        "UNRESOLVED_COLUMN.WITHOUT_SUGGESTION", MISSING_COLUMN_SUMMARY, terminal=False,
    ), True),
    (FabricRemoteAnalysisError(
        "TABLE_OR_VIEW_NOT_FOUND", "Missing table.", terminal=True,
    ), False),
])
def test_real_local_connect_error_representation_is_classified_strictly(
    example: dict[str, Any], error: FabricSparkError, expected: bool,
) -> None:
    # Isolate the pinned client's process-global release executor and finalizers.
    code = (
        "import json, runpy, sys; "
        "probe = runpy.run_path(sys.argv[1])['_classify_local_connect_error']; "
        "print(json.dumps(probe(sys.argv[2], sys.argv[3])))"
    )
    completed = subprocess.run(
        [
            sys.executable, "-c", code, str(Path(__file__).resolve()),
            type(error).__name__,
            json.dumps([error.condition, MISSING_COLUMN_SUMMARY, error.terminal])
            if isinstance(error, FabricRemoteAnalysisError) else str(error),
        ],
        cwd=SOURCE.parents[1], capture_output=True, text=True, timeout=30, check=False,
    )
    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert json.loads(completed.stdout) is expected


def _classify_local_connect_error(error_type: str, message: str) -> bool:
    classes = {
        cls.__name__: cls for cls in (
            FabricLivyError, FabricUnknownOutcomeError,
            FabricTimeoutError, FabricAuthenticationError,
        )
    }
    if error_type == "FabricRemoteAnalysisError":
        condition, summary, terminal = json.loads(message)
        error = FabricRemoteAnalysisError(condition, summary, terminal=terminal)
    else:
        error = classes[error_type](message)
    module = runpy.run_path(str(SOURCE))

    class FailingBackend:
        def collect_dataframe(self, plan: Any) -> NoReturn:
            raise error

        def close(self) -> None:
            pass

    backend: Any = FailingBackend()
    bridge = LocalBridge(backend, FabricConfig(WORKSPACE, LAKEHOUSE))
    session = SparkSession(bridge.connection)
    try:
        with pytest.raises(PySparkException) as caught:
            session.sql("SELECT hc_deliberately_missing_column FROM range(1)").collect()
        return bool(module["is_expected_query_failure"](caught.value))
    finally:
        session.stop()
        bridge.close()


@pytest.mark.parametrize("message", [
    f'<_InactiveRpcError of RPC that terminated with:\n'
    f'\tstatus = StatusCode.UNAVAILABLE\n\tdetails = "{REMOTE_FAILURE}"\n'
    f'\tdebug_error_string = "offline"\n>',
    '<_MultiThreadedRendezvous of RPC that terminated with:\n'
    '\tstatus = StatusCode.INTERNAL\n\tdetails = "Fabric Livy transport failed."\n'
    f'\tdebug_error_string = "{REMOTE_FAILURE}"\n>',
    f"The request failed; {REMOTE_FAILURE}",
    str(FabricRemoteAnalysisError("TABLE_OR_VIEW_NOT_FOUND", "Missing table.", terminal=True)),
    f'<_InactiveRpcError of RPC that terminated with:\n'
    f'\tstatus = StatusCode.UNAVAILABLE\n\tdetails = "{MISSING_COLUMN_FAILURE}"\n'
    f'\tdebug_error_string = "offline"\n>',
    "prefix " + MISSING_COLUMN_FAILURE,
    '<_MultiThreadedRendezvous of RPC that terminated with:\n'
    '\tstatus = StatusCode.INTERNAL\n\tdetails = "Fabric Livy transport failed."\n'
    f'\tdebug_error_string = "{MISSING_COLUMN_FAILURE}"\n>',
])
def test_transport_errors_cannot_pass_by_embedding_the_expected_text(
    example: dict[str, Any], message: str,
) -> None:
    assert not example["is_expected_query_failure"](SparkConnectGrpcException(message))


def test_round_preserves_conversion_errors_from_every_concurrent_client(
    example: dict[str, Any], monkeypatch: pytest.MonkeyPatch,
) -> None:
    ready = Barrier(3)
    errors = [
        ValueError("Generated Arrow conversion failure"),
        TypeError("Generated pandas conversion failure"),
        FabricUnknownOutcomeError("Unknown submission outcome"),
    ]

    def fail(spark: Any, index: int, round_number: int, rows: int) -> str:
        ready.wait(timeout=5)
        raise errors[index]

    monkeypatch.setitem(example["run_round"].__globals__, "validate_client", fail)
    with pytest.raises(ExceptionGroup) as caught:
        example["run_round"]([object(), object(), object()], 2, 10)
    assert list(leaves(caught.value)) == errors
    for index, error in enumerate(errors):
        assert error.__notes__ == [f"HC client {'ABC'[index]}, round 2"]


@pytest.mark.parametrize("index", [0, 1, 2])
def test_warmup_failure_at_each_position_never_acquires_later_clients(
    example: dict[str, Any], backend: SimpleNamespace,
    capsys: pytest.CaptureFixture[str], index: int,
) -> None:
    failure = FabricTimeoutError("Generated warm-up timeout")
    backend.faults[(index, "warm")] = failure
    with pytest.raises(FabricTimeoutError) as caught:
        example["main"](["--rounds", "1"])
    assert caught.value is failure
    assert len(backend.sessions) == index + 1
    assert [call for call in backend.calls if call[0] == "close"] == [
        ("close", i) for i in reversed(range(index + 1))
    ]
    assert not any(call[0] in {"range", "invalid", "probe"} for call in backend.calls)
    assert_closed_without_success(backend, capsys.readouterr().out)


@pytest.mark.parametrize("index", [0, 2])
def test_first_and_last_acquisition_failures_close_only_entered_clients(
    example: dict[str, Any], backend: SimpleNamespace,
    capsys: pytest.CaptureFixture[str], index: int,
) -> None:
    backend.acquire = index
    with pytest.raises(FabricLivyError, match="acquisition"):
        example["main"]([])
    assert len(backend.sessions) == index + 1
    assert not backend.sessions[-1].entered
    assert [call for call in backend.calls if call[0] == "close"] == [
        ("close", i) for i in reversed(range(index))
    ]
    assert_closed_without_success(backend, capsys.readouterr().out)


def test_later_round_failure_does_not_repeat_completed_rounds_or_start_failure_phase(
    example: dict[str, Any], backend: SimpleNamespace, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    original = example["validate_client"]
    seen: list[tuple[int, int]] = []
    lock = Lock()
    error = FabricUnknownOutcomeError("Round two submission lost")

    def work(spark: Any, index: int, round_number: int, rows: int) -> str:
        with lock:
            seen.append((index, round_number))
        if index == 1 and round_number == 2:
            raise error
        return original(spark, index, round_number, rows)

    monkeypatch.setitem(example["run_round"].__globals__, "validate_client", work)
    with pytest.raises(ExceptionGroup) as caught:
        example["main"](["--rounds", "3"])
    assert list(leaves(caught.value)) == [error]
    assert sorted(seen) == [(index, number) for index in range(3) for number in (1, 2)]
    assert not any(call[0] in {"invalid", "probe"} for call in backend.calls)
    assert_closed_without_success(backend, capsys.readouterr().out)


@pytest.mark.parametrize("completed_probes", range(5))
def test_each_survivor_probe_failure_aborts_and_closes_remaining_clients(
    example: dict[str, Any], backend: SimpleNamespace, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str], completed_probes: int,
) -> None:
    original = example["probe"]
    probes: list[tuple[int, str]] = []
    error = FabricLivyError("Generated survivor failure")

    def fail(spark: Any, index: int, phase: str) -> None:
        probes.append((index, phase))
        if len(probes) == completed_probes + 1:
            raise error
        original(spark, index, phase)

    monkeypatch.setitem(example["main"].__globals__, "probe", fail)
    with pytest.raises(FabricLivyError) as caught:
        example["main"](["--rounds", "1"])
    assert caught.value is error
    assert len(probes) == completed_probes + 1
    assert_closed_without_success(backend, capsys.readouterr().out)


def test_maximum_workload_bounds_are_executed_not_only_parsed(
    example: dict[str, Any], backend: SimpleNamespace,
) -> None:
    example["main"](["--rounds", "10", "--rows", "1000"])
    for index in range(3):
        assert backend.calls.count(("range", index)) == 10
        assert backend.calls.count(("arrow", index)) == 10
        assert backend.calls.count(("pandas", index)) == 10
    assert all(session.closed for session in backend.sessions)


@pytest.mark.parametrize("argv", [["--help"], ["--unknown"], ["--rows"], ["--rounds"]])
def test_help_and_cli_shape_errors_have_no_configuration_side_effects(
    example: dict[str, Any], settings: SimpleNamespace, backend: SimpleNamespace,
    argv: list[str],
) -> None:
    with pytest.raises(SystemExit) as caught:
        example["main"](argv)
    assert caught.value.code == (0 if argv == ["--help"] else 2)
    assert not settings.loads and not backend.sessions


def test_missing_lakehouse_fails_before_any_client_is_created(
    example: dict[str, Any], settings: SimpleNamespace, backend: SimpleNamespace,
) -> None:
    del settings.values["FABRIC_LAKEHOUSE_ID"]
    with pytest.raises(KeyError, match="FABRIC_LAKEHOUSE_ID"):
        example["main"]([])
    assert not backend.sessions


def test_worker_interruption_and_peer_failure_are_preserved_during_cleanup(
    example: dict[str, Any], backend: SimpleNamespace, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    interrupted = KeyboardInterrupt("Generated worker interruption")
    peer_error = FabricUnknownOutcomeError("Generated peer failure")

    def fail(spark: Any, index: int, round_number: int, rows: int) -> str:
        if index == 0:
            raise interrupted
        if index == 1:
            raise peer_error
        return "Client C completed"

    monkeypatch.setitem(example["run_round"].__globals__, "validate_client", fail)
    backend.close = {2}
    with pytest.raises(BaseExceptionGroup) as caught:
        example["main"](["--rounds", "1"])
    errors = list(leaves(caught.value))
    assert errors[:2] == [interrupted, peer_error]
    assert str(errors[2]) == "Generated cleanup failure 2"
    assert not any(call[0] in {"invalid", "probe"} for call in backend.calls)
    assert_closed_without_success(backend, capsys.readouterr().out)
