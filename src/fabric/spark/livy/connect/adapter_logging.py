"""Opt-in daily diagnostic files containing potentially sensitive workload text."""

import errno
import json
import os
import re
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
_KAFKA = re.compile(r"kafka", re.IGNORECASE)
_OPTIONS = re.compile(r"options", re.IGNORECASE)
_SENSITIVE = re.compile(
    r"sasl|jaas|passw(?:or)?d|secret|token|credential|key|keystore|truststore|certificate|cert",
    re.IGNORECASE,
)
# A sensitive key embedded in a literal, e.g. JAAS `password="..."` or `sasl.x=...`.
_EMBEDDED = re.compile(
    r"(?:sasl|jaas|passw(?:or)?d|secret|token|credential|keystore|truststore|certificate)"
    r"[\w.\-]*\s*[=:]",
    re.IGNORECASE,
)
_PEM = "-----BEGIN"
_TOKEN = re.compile(
    r"""(?P<comment>/\*.*?(?:\*/|\Z)|--[^\n]*)
      | (?P<string>[rRbBuUfF]{0,2}(?:'(?:[^'\\]|\\.|'')*(?:'|\Z)|"(?:[^"\\]|\\.|"")*(?:"|\Z)))
      | (?P<quoted>`(?:[^`]|``)*(?:`|\Z))
      | (?P<word>[A-Za-z_][\w.\-]*)
      | (?P<number>[0-9][\w.]*)
      | (?P<space>\s+)
      | (?P<other>=>|.)""",
    re.VERBOSE | re.DOTALL,
)
_SEPARATORS = frozenset({"=", "=>", ":", ","})
_REDACTED = "[REDACTED]"


def _redact_values(text: str) -> str:
    """Blank values that follow a sensitive key, and literals that embed one."""
    tokens = [(match.lastgroup, match.group()) for match in _TOKEN.finditer(text)]
    output = [value for _, value in tokens]
    significant = [index for index, (kind, _) in enumerate(tokens)
                   if kind not in ("space", "comment")]
    for position, index in enumerate(significant):
        kind, value = tokens[index]
        if kind == "string" and (_EMBEDDED.search(value) or _PEM in value):
            output[index] = _REDACTED
        if kind not in ("string", "quoted", "word") or not _SENSITIVE.search(value):
            continue
        cursor = position + 1
        separated = cursor < len(significant) and tokens[significant[cursor]][1] in _SEPARATORS
        cursor += separated
        if cursor < len(significant) and tokens[significant[cursor]][0] == "number" and separated:
            output[significant[cursor]] = _REDACTED
        # Adjacent literals concatenate in Spark SQL, so blank the whole run.
        while cursor < len(significant) and tokens[significant[cursor]][0] == "string":
            output[significant[cursor]] = _REDACTED
            cursor += 1
    return "".join(output)


def redact_sql(text: str) -> str:
    """Redact credentials from logged SQL, generated code or plan strings.

    Values that follow a key naming a SASL, JAAS, password, secret, token or credential
    setting (quoted or bare, with or without ``=``/``:``, across comments) and literals
    that embed such a key are blanked. Kafka options can hold credentials under any key,
    so in text that mentions Kafka in any case everything from the first ``OPTIONS`` (in
    any case and position, even inside a comment) to the end is redacted; no comment,
    hint, quoting or spacing between ``OPTIONS`` and its list can expose a value.
    """
    if not isinstance(text, str):
        return text
    kafka = _KAFKA.search(text) is not None
    text = _redact_values(text)
    if kafka:
        match = _OPTIONS.search(text)
        if match is not None:
            text = text[:match.end()] + " " + _REDACTED
    return text


def _mentions_kafka(value: dict[object, object], options: dict[object, object]) -> bool:
    texts = [item for item in value.values() if isinstance(item, str)]
    texts += [item for pair in options.items() for item in pair if isinstance(item, str)]
    return any(_KAFKA.search(text) is not None for text in texts)


def _redact(value: object) -> object:
    """Redact one logged plan node (``MessageToDict`` output) or string.

    A data source, read, write or stream start whose format or any string value
    mentions Kafka has every ``options`` value blanked: Kafka keeps credentials (keystore
    PEMs, truststore passwords, custom keys) under arbitrary option names.
    """
    if isinstance(value, str):
        if value.lstrip().startswith(_PEM):
            return _REDACTED
        return redact_sql(value)
    if isinstance(value, dict):
        options = value.get("options")
        kafka = isinstance(options, dict) and _mentions_kafka(value, options)
        result: dict[object, object] = {}
        for key, item in value.items():
            if kafka and key == "options" and isinstance(item, dict):
                result[key] = dict.fromkeys(item, _REDACTED)
            elif isinstance(key, str) and _SENSITIVE.search(key):
                result[key] = _REDACTED
            else:
                result[key] = _redact(item)
        return result
    if isinstance(value, list):
        return [_redact(item) for item in value]
    return value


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
                {"plan": _redact(MessageToDict(plan, preserving_proto_field_name=True))},
            )

    def livy_code(self, code: str, sql: str | None = None) -> None:
        if self._directory is not None:
            details: dict[str, object] = {"kind": "pyspark", "code": redact_sql(code)}
            if sql is not None:
                details["sql"] = redact_sql(sql)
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
