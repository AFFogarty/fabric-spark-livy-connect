"""Opt-in daily diagnostic files containing potentially sensitive workload text."""

import errno
import json
import os
import sys
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime
from pathlib import Path
from typing import BinaryIO

from google.protobuf.json_format import MessageToDict
from pyspark.sql.connect.proto import base_pb2 as pb

from fabric.spark.livy.connect.errors import FabricLoggingError

if sys.platform == "win32":
    import msvcrt
else:
    import fcntl

_WRITE_LOCK = threading.Lock()
_LOCK_TIMEOUT_SECONDS = 10.0
_MODULE_DIRECTORY = Path(__file__).parent


def _try_lock(stream: BinaryIO) -> None:
    stream.seek(0)
    if sys.platform == "win32":
        msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
    else:
        fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)


@contextmanager
def _record_lock(stream: BinaryIO) -> Iterator[None]:
    deadline = time.monotonic() + _LOCK_TIMEOUT_SECONDS
    while True:
        try:
            _try_lock(stream)
        except OSError as error:
            if error.errno not in {errno.EACCES, errno.EAGAIN, errno.EDEADLK}:
                raise
            if time.monotonic() >= deadline:
                raise FabricLoggingError(
                    "Timed out waiting to write the shared adapter log. "
                    "Close other log writers or disable ADAPTER_LOGGING."
                ) from None
            time.sleep(0.01)
        else:
            break
    try:
        yield
    finally:
        stream.seek(0)
        if sys.platform == "win32":
            msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            fcntl.flock(stream.fileno(), fcntl.LOCK_UN)


def _checkout_root(directory: Path) -> Path | None:
    for candidate in (directory, *directory.parents):
        module = candidate / "src" / "fabric" / "spark" / "livy" / "connect" / "adapter_logging.py"
        if (
            (candidate / "pyproject.toml").is_file()
            and module.is_file()
        ):
            return candidate
    return None


def _default_log_directory() -> Path:
    source_root = _checkout_root(_MODULE_DIRECTORY.resolve())
    if source_root is not None:
        return source_root / "logs"
    working_directory = Path.cwd()
    return (_checkout_root(working_directory) or working_directory) / "logs"


class AdapterLog:
    def __init__(self, directory: Path | None = None) -> None:
        self._directory = directory
        self._operation: ContextVar[tuple[str, str] | None] = ContextVar(
            "fabric_adapter_operation", default=None,
        )

    @classmethod
    def from_environment(cls, directory: str | Path | None = None) -> "AdapterLog":
        if os.environ.get("ADAPTER_LOGGING", "").strip().lower() != "true":
            return cls()
        try:
            path = Path(directory).absolute() if directory is not None else _default_log_directory()
        except OSError:
            raise FabricLoggingError("Cannot resolve the adapter log directory.") from None
        return cls(path)

    @contextmanager
    def operation(self, session_id: str, operation_id: str) -> Iterator[None]:
        if self._directory is None:
            yield
            return
        token = self._operation.set((session_id, operation_id))
        try:
            yield
        finally:
            self._operation.reset(token)

    def logical_plan(self, plan: pb.Plan) -> None:
        if self._directory is not None:
            self._write(
                "logical_plan",
                {"plan": MessageToDict(plan, preserving_proto_field_name=True)},
            )

    def livy_code(self, code: str, sql: str | None = None) -> None:
        if self._directory is not None:
            details: dict[str, object] = {"kind": "pyspark", "code": code}
            if sql is not None:
                details["sql"] = sql
            self._write("livy_statement_prepared", details)

    def session_reuse(self, action: str, session_id: str) -> None:
        self._write(f"livy_session_{action}", {"livy_session_id": session_id})

    def keepalive(self, action: str, session_id: str | None, reason: str | None = None) -> None:
        # Never code or results; only the event, the session and a fixed reason.
        self._write(f"keepalive_{action}", {"livy_session_id": session_id, "reason": reason})

    def hc_session(
        self, action: str, hc_id: str, *, livy_session_id: str | None = None,
        repl_id: str | None = None, elapsed_seconds: float | None = None,
    ) -> None:
        self._write(f"livy_hc_{action}", {
            "hc_session_id": hc_id,
            "livy_session_id": livy_session_id,
            "repl_id": repl_id,
            "elapsed_seconds": elapsed_seconds,
        })

    def _write(self, event: str, details: dict[str, object]) -> None:
        if self._directory is None:
            return
        context = self._operation.get()
        try:
            with _WRITE_LOCK:
                now = datetime.now().astimezone()
                entry = {
                    "timestamp": now.isoformat(),
                    "event": event,
                    "process_id": os.getpid(),
                    "session_id": context[0] if context is not None else None,
                    "operation_id": context[1] if context is not None else None,
                    **details,
                }
                text = json.dumps(entry, ensure_ascii=False, allow_nan=False) + "\n"
                self._directory.mkdir(parents=True, exist_ok=True)
                path = self._directory / f"adapter-{now:%Y-%m-%d}.jsonl"
                # Lock a stable sidecar so Windows readers can still open the JSONL file.
                with (self._directory / ".adapter.lock").open("a+b") as lock, _record_lock(lock):
                    with path.open("ab") as stream:
                        stream.write(text.encode("utf-8"))
                        stream.flush()
        except OSError:
            raise FabricLoggingError(
                "Cannot write the adapter log. Check the logs directory permissions and "
                "available disk space, or disable ADAPTER_LOGGING."
            ) from None
