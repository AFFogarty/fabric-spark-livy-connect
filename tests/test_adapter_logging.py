import errno
import json
import subprocess
import sys
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import BinaryIO
from unittest.mock import Mock

import pytest
from google.protobuf.json_format import MessageToDict
from pyspark.sql.connect.proto import base_pb2 as pb

from fabric.spark.livy.connect import adapter_logging
from fabric.spark.livy.connect.adapter_logging import AdapterLog
from fabric.spark.livy.connect.errors import FabricLoggingError

_PROCESS_WRITER = r"""
import sys
import time
from pathlib import Path

from fabric.spark.livy.connect.adapter_logging import AdapterLog

directory, worker = Path(sys.argv[1]), int(sys.argv[2])
(directory / f"ready-{worker}").touch()
deadline = time.monotonic() + 45
while len(list(directory.glob("ready-*"))) != 4:
    if time.monotonic() >= deadline:
        raise RuntimeError("Other log writers did not become ready")
    time.sleep(0.01)
log = AdapterLog(directory / "logs")
for index in range(80):
    payload = f"{worker}:{index}:" + "snowman:\u2603\r\n" * (4096 if index % 3 else 32)
    with log.operation(f"session-{worker}", f"operation-{index}"):
        log.livy_code(payload)
"""


def plan() -> pb.Plan:
    value = pb.Plan()
    value.root.sql.query = "SELECT 'customer\\nvalue'"
    return value


@pytest.mark.parametrize("flag", [None, "", "false", "False", "FALSE", "0", "1", "yes"])
def test_disabled_logging_does_not_serialize_or_touch_files(
    flag: str | None, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.chdir(tmp_path)
    if flag is not None:
        monkeypatch.setenv("ADAPTER_LOGGING", flag)
    serialize = Mock(side_effect=AssertionError("Disabled logging must not serialize"))
    cwd = Mock(side_effect=AssertionError("Disabled logging must not resolve paths"))
    monkeypatch.setattr(adapter_logging, "MessageToDict", serialize)
    monkeypatch.setattr(Path, "cwd", cwd)
    monkeypatch.setattr(
        adapter_logging, "_checkout_root",
        Mock(side_effect=AssertionError("Disabled logging must not inspect the checkout")),
    )
    log = AdapterLog.from_environment()
    custom_log = AdapterLog.from_environment(tmp_path / "custom")
    custom_log.livy_code("disabled")
    with log.operation("session", "operation"):
        log.logical_plan(plan())
        log.livy_code("spark.sql('SELECT 1')", "SELECT 1")
    assert list(tmp_path.iterdir()) == []
    serialize.assert_not_called()
    cwd.assert_not_called()


@pytest.mark.parametrize("as_string", [False, True])
def test_explicit_directory_is_captured_independently_of_later_working_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, as_string: bool,
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("ADAPTER_LOGGING", "true")
    destination = Path("central-logs")
    log = AdapterLog.from_environment(str(destination) if as_string else destination)
    examples = tmp_path / "examples"
    examples.mkdir()
    monkeypatch.chdir(examples)
    log.livy_code("test")
    files = list((tmp_path / destination).glob("adapter-*.jsonl"))
    assert len(files) == 1
    assert json.loads(files[0].read_text())["code"] == "test"
    assert not (examples / destination).exists()
    assert not (examples / "logs").exists()


def test_directory_resolution_failure_is_explicit(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ADAPTER_LOGGING", "true")
    monkeypatch.setattr(Path, "absolute", Mock(side_effect=OSError("private path")))
    with pytest.raises(FabricLoggingError, match="Cannot resolve") as error:
        AdapterLog.from_environment("custom")
    assert "private path" not in str(error.value)
    assert error.value.__suppress_context__


@pytest.mark.parametrize("launch_from", ["root", "examples", "elsewhere"])
def test_source_install_always_uses_checkout_logs(
    connector_checkout: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, launch_from: str,
) -> None:
    package = connector_checkout / "src" / "fabric" / "spark" / "livy" / "connect"
    monkeypatch.setattr(adapter_logging, "_MODULE_DIRECTORY", package)
    directory = {
        "root": connector_checkout,
        "examples": connector_checkout / "examples",
        "elsewhere": tmp_path,
    }[launch_from]
    monkeypatch.chdir(directory)
    monkeypatch.setenv("ADAPTER_LOGGING", "true")
    log = AdapterLog.from_environment()
    log.livy_code("test")
    assert len(list((connector_checkout / "logs").glob("adapter-*.jsonl"))) == 1
    assert not (connector_checkout / "examples" / "logs").exists()
    assert not (tmp_path / "logs").exists()


def test_installed_package_finds_checkout_above_working_directory(
    connector_checkout: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    examples = connector_checkout / "examples"
    (examples / "pyproject.toml").write_text('[project]\nname = "unrelated"\n')
    monkeypatch.chdir(examples)
    monkeypatch.setenv("ADAPTER_LOGGING", "true")
    log = AdapterLog.from_environment()
    log.livy_code("test")
    assert len(list((connector_checkout / "logs").glob("adapter-*.jsonl"))) == 1
    assert not (examples / "logs").exists()


@pytest.mark.parametrize("flag", ["true", "True", "TRUE", "TrUe", " true "])
def test_enabled_logging_records_exact_plan_and_code(
    flag: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("ADAPTER_LOGGING", flag)
    log = AdapterLog.from_environment()
    value = plan()
    code = "def workload():\n    text = '\\u2603'\n    print(text)\n"
    with log.operation("session", "operation"):
        log.logical_plan(value)
        log.livy_code(code, value.root.sql.query)
    files = list(tmp_path.joinpath("logs").glob("adapter-*.jsonl"))
    assert len(files) == 1
    records = [json.loads(line) for line in files[0].read_text(encoding="utf-8").splitlines()]
    assert len(records) == 2
    assert records[0]["event"] == "logical_plan"
    assert records[0]["plan"] == MessageToDict(value, preserving_proto_field_name=True)
    assert records[1]["event"] == "livy_statement_prepared"
    assert records[1]["kind"] == "pyspark"
    assert records[1]["code"] == code
    assert records[1]["sql"] == value.root.sql.query
    for record in records:
        assert record["session_id"] == "session"
        assert record["operation_id"] == "operation"
        timestamp = datetime.fromisoformat(record["timestamp"])
        assert timestamp.tzinfo is not None
        assert files[0].name == f"adapter-{timestamp:%Y-%m-%d}.jsonl"


def test_daily_rollover_appends_and_uses_original_working_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("ADAPTER_LOGGING", "true")
    log = AdapterLog.from_environment()
    second_log = AdapterLog.from_environment()
    clock = Mock()
    clock.now.side_effect = [
        datetime(2026, 9, 18, 23, 59, 58).astimezone(),
        datetime(2026, 9, 18, 23, 59, 59).astimezone(),
        datetime(2026, 9, 19, 0, 0, 1).astimezone(),
    ]
    monkeypatch.setattr(adapter_logging, "datetime", clock)
    other_directory = tmp_path / "other"
    other_directory.mkdir()
    monkeypatch.chdir(other_directory)
    log.livy_code("first")
    second_log.livy_code("second")
    log.livy_code("third")
    directory = tmp_path / "logs"
    assert sorted(path.name for path in directory.glob("*.jsonl")) == [
        "adapter-2026-09-18.jsonl", "adapter-2026-09-19.jsonl",
    ]
    assert sorted(path.name for path in directory.iterdir() if path.suffix != ".jsonl") == [
        ".adapter.lock",
    ]
    assert [
        json.loads(line)["code"]
        for line in (directory / "adapter-2026-09-18.jsonl").read_text().splitlines()
    ] == ["first", "second"]
    assert json.loads((directory / "adapter-2026-09-19.jsonl").read_text())["code"] == "third"
    assert not (other_directory / "logs").exists()


def test_concurrent_operations_keep_context_and_records_separate(tmp_path: Path) -> None:
    log = AdapterLog(tmp_path / "logs")

    def emit(index: int) -> None:
        with log.operation(f"session-{index}", f"operation-{index}"):
            log.logical_plan(plan())
            log.livy_code(str(index))

    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(emit, range(40)))
    log.livy_code("outside")
    records = [
        json.loads(line)
        for path in (tmp_path / "logs").glob("*.jsonl")
        for line in path.read_text().splitlines()
    ]
    assert len(records) == 81
    for index in range(40):
        operation = [record for record in records if record["operation_id"] == f"operation-{index}"]
        assert [record["event"] for record in operation] == [
            "logical_plan", "livy_statement_prepared",
        ]
        assert {record["session_id"] for record in operation} == {f"session-{index}"}
        assert operation[1]["code"] == str(index)
    assert records[-1]["session_id"] is None
    assert records[-1]["operation_id"] is None


def test_operation_context_is_reset_after_failure(tmp_path: Path) -> None:
    log = AdapterLog(tmp_path / "logs")
    with pytest.raises(RuntimeError, match="failed"), log.operation("session", "operation"):
        raise RuntimeError("failed")
    log.livy_code("outside")
    record = json.loads(next((tmp_path / "logs").glob("*.jsonl")).read_text())
    assert record["session_id"] is None
    assert record["operation_id"] is None


def test_processes_append_complete_records_to_the_same_daily_file(tmp_path: Path) -> None:
    def write(worker: int) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, "-c", _PROCESS_WRITER, str(tmp_path), str(worker)],
            capture_output=True, text=True, timeout=90, check=False,
        )

    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(write, range(4)))
    assert all(result.returncode == 0 for result in results), [
        result.stderr for result in results if result.returncode
    ]
    records = [
        json.loads(line)
        for path in (tmp_path / "logs").glob("adapter-*.jsonl")
        for line in path.read_text(encoding="utf-8").splitlines()
    ]
    assert len(records) == 320
    assert len({record["process_id"] for record in records}) == 4
    actual = {
        (record["session_id"], record["operation_id"]): record["code"] for record in records
    }
    assert actual == {
        (f"session-{worker}", f"operation-{index}"):
        f"{worker}:{index}:" + "snowman:\u2603\r\n" * (4096 if index % 3 else 32)
        for worker in range(4) for index in range(80)
    }


def test_log_lock_retries_contention_before_appending(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    original_lock = adapter_logging._try_lock
    attempts = 0

    def contend_once(stream: BinaryIO) -> None:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise BlockingIOError(errno.EACCES, "Another process owns the log lock")
        original_lock(stream)

    pause = Mock()
    monkeypatch.setattr(adapter_logging, "_try_lock", contend_once)
    monkeypatch.setattr(adapter_logging.time, "sleep", pause)
    AdapterLog(tmp_path).livy_code("after contention")
    assert attempts == 2
    pause.assert_called_once_with(0.01)
    assert json.loads(next(tmp_path.glob("*.jsonl")).read_text())["code"] == "after contention"


def test_log_lock_timeout_is_bounded_redacted_and_recoverable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    log = AdapterLog(tmp_path)
    with monkeypatch.context() as patch:
        patch.setattr(
            adapter_logging, "_try_lock",
            Mock(side_effect=BlockingIOError(errno.EACCES, "private path and workload")),
        )
        patch.setattr(adapter_logging.time, "monotonic", Mock(side_effect=[0, 11]))
        with pytest.raises(FabricLoggingError, match="Timed out waiting") as caught:
            log.livy_code("private workload")
    assert "private" not in str(caught.value)
    assert caught.value.__suppress_context__
    log.livy_code("after timeout")
    assert json.loads(next(tmp_path.glob("*.jsonl")).read_text())["code"] == "after timeout"


def test_unexpected_log_lock_failure_is_not_retried(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    lock = Mock(side_effect=OSError(errno.EIO, "private-path"))
    pause = Mock()
    monkeypatch.setattr(adapter_logging, "_try_lock", lock)
    monkeypatch.setattr(adapter_logging.time, "sleep", pause)
    with pytest.raises(FabricLoggingError, match="Cannot write") as caught:
        AdapterLog(tmp_path).livy_code("private query")
    assert "private" not in str(caught.value)
    lock.assert_called_once()
    pause.assert_not_called()


def test_log_lock_is_released_after_an_exception_with_the_file_still_open(tmp_path: Path) -> None:
    path = tmp_path / "log.jsonl"
    with path.open("a+b") as first:
        with pytest.raises(RuntimeError, match="generated"), adapter_logging._record_lock(first):
            raise RuntimeError("generated")
        with path.open("a+b") as second, adapter_logging._record_lock(second):
            second.write(b'{"event":"next"}\n')
            second.flush()
    assert json.loads(path.read_text()) == {"event": "next"}


def test_log_remains_readable_while_the_writer_holds_its_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    log = AdapterLog(tmp_path)
    log.livy_code("first")
    original_lock = adapter_logging._record_lock
    reads = []

    @contextmanager
    def read_while_locked(stream: BinaryIO) -> Iterator[None]:
        with original_lock(stream):
            yield
            reads.append([
                json.loads(line)["code"]
                for path in tmp_path.glob("adapter-*.jsonl")
                for line in path.read_text(encoding="utf-8").splitlines()
            ])

    monkeypatch.setattr(adapter_logging, "_record_lock", read_while_locked)
    log.livy_code("second")
    assert reads == [["first", "second"]]


def test_log_write_failure_is_explicit_and_does_not_expose_workload(tmp_path: Path) -> None:
    directory = tmp_path / "logs"
    directory.write_text("Not a directory")
    log = AdapterLog(directory)
    with pytest.raises(FabricLoggingError, match="Cannot write the adapter log") as caught:
        log.livy_code("private workload")
    assert "private workload" not in str(caught.value)


def test_nested_operation_failure_restores_parent_without_cross_logger_leakage(
    tmp_path: Path,
) -> None:
    log = AdapterLog(tmp_path)
    other = AdapterLog(tmp_path)
    with log.operation("outer-session", "outer-operation"):
        log.livy_code("outer-before")
        with pytest.raises(ValueError), log.operation("inner-session", "inner-operation"):
            log.livy_code("inner")
            other.livy_code("separate-logger")
            raise ValueError("nested failure")
        log.livy_code("outer-after")
    log.livy_code("outside")
    records = [json.loads(line) for line in next(tmp_path.glob("*.jsonl")).read_text().splitlines()]
    assert [
        (record["code"], record["session_id"], record["operation_id"]) for record in records
    ] == [
        ("outer-before", "outer-session", "outer-operation"),
        ("inner", "inner-session", "inner-operation"),
        ("separate-logger", None, None),
        ("outer-after", "outer-session", "outer-operation"),
        ("outside", None, None),
    ]


def test_hc_and_classic_lifecycle_records_keep_remote_and_local_ids_distinct(
    tmp_path: Path,
) -> None:
    log = AdapterLog(tmp_path)
    with log.operation("local-session", "local-operation"):
        log.hc_session("acquired", "owned-hc")
        log.hc_session(
            "ready", "owned-hc", livy_session_id="shared-compute",
            repl_id="owned-repl", elapsed_seconds=1.25,
        )
    log.hc_session("release_requested", "owned-hc")
    log.session_reuse("retained", "classic-session")
    records = [json.loads(line) for line in next(tmp_path.glob("*.jsonl")).read_text().splitlines()]
    assert [entry["event"] for entry in records] == [
        "livy_hc_acquired", "livy_hc_ready", "livy_hc_release_requested", "livy_session_retained",
    ]
    ready = records[1]
    assert ready["session_id"] == "local-session"
    assert ready["operation_id"] == "local-operation"
    assert ready["hc_session_id"] == "owned-hc"
    assert ready["livy_session_id"] == "shared-compute"
    assert ready["repl_id"] == "owned-repl"
    assert ready["elapsed_seconds"] == 1.25
    assert records[0]["livy_session_id"] is None
    assert records[2]["session_id"] is None
    assert records[3]["livy_session_id"] == "classic-session"
    assert "hc_session_id" not in records[3]
    assert all("session_tag" not in record for record in records)


def test_open_failure_is_redacted_and_next_operation_can_log(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    log = AdapterLog(tmp_path)
    original_open = Path.open
    with monkeypatch.context() as patch:
        patch.setattr(Path, "open", Mock(side_effect=PermissionError("private-path-and-token")))
        with pytest.raises(FabricLoggingError) as caught, log.operation("failed", "failed"):
            log.livy_code("private query")
        assert "private" not in str(caught.value)
        assert caught.value.__suppress_context__
    assert Path.open is original_open
    log.livy_code("next")
    record = json.loads(next(tmp_path.glob("*.jsonl")).read_text())
    assert record["code"] == "next"
    assert record["session_id"] is None


def test_disabled_lifecycle_logging_never_resolves_time_or_creates_files(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = Mock()
    clock.now.side_effect = AssertionError("Disabled logging must not read the clock")
    monkeypatch.setattr(adapter_logging, "datetime", clock)
    log = AdapterLog()
    log.hc_session("ready", "hc", livy_session_id="shared", repl_id="repl")
    log.session_reuse("retained", "classic")
    clock.now.assert_not_called()
