"""Bounded, application-owned Livy execution of Spark previews and typed analytics."""

from __future__ import annotations

import base64
import binascii
import json
import math
import re
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import TYPE_CHECKING, Any, TypeVar
from uuid import UUID, uuid4

import requests
from azure.core.exceptions import AzureError
from pyspark.sql.types import DataType

from .adapter_logging import AdapterLog
from .auth import BearerTokenProvider
from .catalog import CatalogPlan
from .config import FabricConfig
from .dataframe import DataFramePreview
from .errors import (
    FabricAuthenticationError,
    FabricLivyError,
    FabricLivyRequestError,
    FabricPythonError,
    FabricRemoteAnalysisError,
    FabricRemoteError,
    FabricResultError,
    FabricResultLimitError,
    FabricSparkError,
    FabricStreamingQueryError,
    FabricTimeoutError,
    FabricUnknownOutcomeError,
    UnsupportedOperationError,
)
from .ml import MlHelper
from .python_execution import PYTHON_CONTROLLED_ERRORS
from .remote_state import RemoteObject
from .results import DataFrameResult, decode_dataframe_result, load_json, parse_schema
from .session_reuse import SessionLease, reuse_key
from .streaming import (
    MAX_STREAM_RUNS,
    STREAM_HELPERS,
    STREAMING_PYTHON_ERRORS,
    STREAMING_REJECTIONS,
    STREAMING_START_REJECTED,
    CompiledStreamStart,
    StreamCommand,
    command_body,
    condition,
    exception_name,
    validate_result,
)
from .writes import CompiledWrite, validate_sql_write

if TYPE_CHECKING:
    from .sdk_service import SdkLivyService

_MAX_QUERY_BYTES = 1_000_000
_MAX_GET_RETRIES = 3
_TRANSIENT_STATUS = {408, 429, 500, 502, 503, 504}
_IDENTIFIER = re.compile(r"[A-Za-z0-9_-]{1,128}\Z")
_ANALYSIS_ERRORS = {
    "TABLE_OR_VIEW_NOT_FOUND": "Check the table or view name and current catalog/schema.",
    "SCHEMA_NOT_FOUND": "Check the schema name and current catalog.",
    "UNRESOLVED_COLUMN.WITH_SUGGESTION": "Check column names against the input schema.",
    "UNRESOLVED_COLUMN.WITHOUT_SUGGESTION": "Check column names against the input schema.",
    "AMBIGUOUS_REFERENCE": "Qualify ambiguous column references.",
    "UNRESOLVED_ROUTINE": "Check the function name and its availability in the remote runtime.",
}
_ANALYSIS_EXCEPTION_NAMES = {
    "AnalysisException",
    "pyspark.errors.exceptions.captured.AnalysisException",
    "org.apache.spark.sql.AnalysisException",
}
_REMOTE_ERROR_SUMMARIES = {
    "AnalysisException": "Check names, types, and supported operations in the query.",
    "ParseException": "Check the SQL or schema syntax.",
    "ArithmeticException": "Check arithmetic overflow and division by zero.",
    "NumberFormatException": "Check input values and numeric casts.",
    "IllegalArgumentException": "Check operation arguments and input types.",
    "PythonException": "Check the Python worker function and its remote dependencies.",
    "SparkRuntimeException": "The Spark computation failed during execution.",
    "StreamingQueryException": "The remote streaming query failed.",
}
_RESULT_LIMIT_ERRORS = {
    "Fabric result exceeds the configured row limit":
        "The remote typed result exceeds max_result_rows; no rows were returned.",
    "Fabric result exceeds the configured byte limit":
        "The remote result exceeds max_result_bytes; no result was returned.",
    "Fabric schema exceeds the configured byte limit":
        "The remote result schema exceeds max_result_bytes; no result was returned.",
    "Fabric Arrow stream exceeds the configured byte limit":
        "The remote Arrow stream exceeds max_result_bytes; no rows were returned.",
}
_CONTROLLED_RESULT_ERRORS = {
    **PYTHON_CONTROLLED_ERRORS,
    **_RESULT_LIMIT_ERRORS,
    "Fabric Python UDF registration name already exists":
        "Python UDF registration cannot replace a pre-existing remote function. "
        "Choose a new name or replace a function registered by this adapter session.",
    "Fabric catalog metadata is invalid":
        "The remote catalog returned invalid metadata.",
    "Fabric catalog namespace metadata is invalid":
        "The remote catalog returned invalid or inconsistent logical namespace metadata.",
}
_T = TypeVar("_T")


@dataclass(frozen=True)
class _HcExecution:
    session_id: str
    repl_id: str

    @property
    def path(self) -> str:
        return f"/highConcurrencySessions/{self.session_id}/repls/{self.repl_id}"


@dataclass
class _HcAllocation:
    id: str
    execution: _HcExecution | None = None

    @property
    def path(self) -> str:
        return f"/highConcurrencySessions/{self.id}"


class LivyClient:
    """One lazy, optionally reusable session; POSTs are never retried or redirected.

    The caller validates SQL or compiles an allowlisted DataFrame plan. This layer
    bounds previews, typed results, and read-only analysis/configuration responses.
    Recognized, terminal read-analysis errors permit a new operation after a health check.
    Other failures block further execution rather than risking duplicate side effects.
    Close signals cancellation of active polls.
    """

    def __init__(
        self,
        config: FabricConfig,
        credential: BearerTokenProvider,
        *,
        scopes: tuple[str, ...] = ("https://api.fabric.microsoft.com/.default",),
        adapter_log: AdapterLog | None = None,
    ) -> None:
        expected = (
            "https://api.fabric.microsoft.com/v1/workspaces/"
            f"{config.workspace_id}/lakehouses/{config.lakehouse_id}"
            "/livyapi/versions/2023-12-01"
        )
        if config.livy_url != expected:
            raise ValueError("Only the public Fabric HTTPS Livy endpoint is supported.")
        if not scopes or any(
            not isinstance(scope, str) or not scope.strip() for scope in scopes
        ):
            raise ValueError("At least one non-empty credential scope is required.")
        self._config = config
        self._selected_database: str | None = None
        self._credential = credential
        self._scopes = scopes
        self._adapter_log = adapter_log or AdapterLog()
        self._base_url = expected
        self._http: requests.Session | None = None
        self._sdk: SdkLivyService | None = None
        self._lock = threading.Lock()
        self._closing = threading.Event()
        self._session_id: str | None = None
        self._hc_allocation: _HcAllocation | None = None
        self._hc_statement_path: str | None = None
        self._closed = False
        self._uncertain = False
        self._failed = False
        self._recovery_pending = False
        self._had_analysis_error = False
        self._reuse_key: str | None = None
        self._lease: SessionLease | None = None
        self._successful_preview = False
        self._owned_objects: dict[str, RemoteObject] = {}
        self._state_touched = False
        self._owned_functions: set[str] = set()
        self._stream_session = False
        self._stream_runs: set[tuple[str, str]] = set()
        # Statement responses may echo source as well as base64-encoded output.
        self._response_limit = (
            6 * max(
                _MAX_QUERY_BYTES,
                256_000 + 4 * ((config.max_local_bytes + config.max_python_udf_bytes + 2) // 3),
            )
            + 4 * ((max(config.max_display_bytes, config.max_result_bytes) + 2) // 3)
            + 65_536
        )
        if config.livy_client == "sdk":
            from .sdk_service import SdkLivyService

            self._sdk = SdkLivyService(
                config, scopes, self._response_limit, self._access_token,
                self._remaining, self._pause, self._retry_delay,
            )
        else:
            self._http = requests.Session()
            self._http.trust_env = False

    @property
    def _default_schema(self) -> str | None:
        return (
            self._selected_database
            if self._selected_database is not None else self._config.default_schema
        )

    def show_sql(self, query: str, n: int, truncate: int, vertical: bool) -> str:
        """Execute a validated SQL preview and return its unmodified display text."""
        self._validate_show(query, n, truncate, vertical)
        return self._show(query, n, truncate, vertical)

    def show_dataframe(
        self, plan: DataFramePreview, n: int, truncate: int, vertical: bool,
    ) -> str:
        """Execute a plan produced by the local allowlisted DataFrame compiler."""
        self._validate_show_options(n, truncate, vertical)
        return self._show(plan, n, truncate, vertical)

    def _show(
        self, query: str | DataFramePreview, n: int, truncate: int, vertical: bool,
    ) -> str:
        return self._execute(
            lambda nonce: self._code(query, n, truncate, vertical, nonce),
            self._decode,
            sql=query if isinstance(query, str) else None,
        )

    def collect_dataframe(self, plan: DataFramePreview) -> DataFrameResult:
        """Collect typed rows without truncation.

        The byte budget includes the JSON envelope, schema, and base64 Arrow stream.
        """
        return self._collect_dataframe(plan)

    def _collect_dataframe(
        self, plan: DataFramePreview, *, write: bool = False, apply_default_schema: bool = True,
        database: str | None = None,
    ) -> DataFrameResult:
        self._validate_plan(plan)

        def decode(text: Any, nonce: str) -> DataFrameResult:
            result = decode_dataframe_result(
                self._decode(text, nonce, "RESULT", self._config.max_result_bytes),
                self._config.max_result_rows, self._config.max_result_bytes,
            )
            if database is not None:
                self._selected_database = database
            return result

        return self._execute(
            lambda nonce: self._collect_code(
                plan, nonce, apply_default_schema=apply_default_schema,
            ),
            decode, write=write,
        )

    def collect_catalog(self, plan: CatalogPlan) -> DataFrameResult:
        """Execute bounded metadata/setup and adopt a namespace only after success."""
        return self._collect_dataframe(
            plan, write=plan.write, apply_default_schema=plan.apply_default_schema,
            database=plan.database,
        )

    def execute_write(self, command: CompiledWrite) -> None:
        """Execute a validated write once; an uncertain outcome must not be retried."""
        if not isinstance(command, CompiledWrite):
            raise ValueError("Expected a compiled batch write.")

        def decode(text: Any, nonce: str) -> None:
            if self._decode(text, nonce, "WRITE", self._config.max_result_bytes) != "{}":
                raise FabricResultError("The remote write acknowledgement is invalid.")

        self._execute(
            lambda nonce: self._operation_code(
                None, ["text = '{}'"], nonce, "WRITE", statements=command.statements,
            ),
            decode, write=True,
        )

    def execute_sql_write(self, query: str) -> DataFrameResult:
        """Materialize a command's result, never its original side-effecting SQL plan."""
        validate_sql_write(query)
        plan = DataFramePreview((f"_df0 = spark.sql({query!r})",), "_df0")
        return self._collect_dataframe(plan, write=True)

    def register_python_function(self, name: str, plan: DataFramePreview) -> None:
        if not self._config.allow_python_udfs:
            raise UnsupportedOperationError("Python registration requires allow_python_udfs=True.")
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,127}", name):
            raise UnsupportedOperationError("Python registration requires a simple function name.")
        self._validate_plan(plan)
        guard = () if name.lower() in self._owned_functions else (
            f"if spark.catalog.functionExists({name!r}):",
            "    raise ValueError('Fabric Python UDF registration name already exists')",
        )
        guarded = replace(plan, statements=(*guard, *plan.statements))

        def decode(text: Any, nonce: str) -> None:
            if self._decode(text, nonce, "PYTHON_REGISTER", self._config.max_result_bytes) != "{}":
                raise FabricResultError("Python function registration was not acknowledged.")

        def build(nonce: str) -> str:
            self._state_touched = True
            return self._operation_code(
                guarded, ["text = '{}'"], nonce, "PYTHON_REGISTER", apply_default_schema=False,
            )

        self._execute(build, decode, write=True)
        self._owned_functions.add(name.lower())

    def execute_ml_helper(self, plan: MlHelper) -> str:
        """Read only a defaults helper selected by the allowlisted ML compiler."""
        if not isinstance(plan, MlHelper):
            raise ValueError("Expected a compiled ML defaults helper.")
        return self._execute(
            lambda nonce: self._operation_code(
                None, [f"text = json.dumps({plan.expression})"], nonce, "ML_HELPER",
                apply_default_schema=False,
            ),
            lambda text, nonce: self._decode(
                text, nonce, "ML_HELPER", self._config.max_result_bytes,
            ),
        )

    def _streaming_guard(self) -> None:
        if not self._config.allow_streaming:
            raise UnsupportedOperationError("Structured Streaming requires allow_streaming=True.")
        if self._config.high_concurrency:
            raise UnsupportedOperationError(
                "Structured Streaming is unsupported in high-concurrency sessions."
            )

    def start_stream(self, plan: CompiledStreamStart) -> tuple[str, str, str | None]:
        """Start one finite-trigger query once; an unconfirmed start is never retried."""
        if not isinstance(plan, CompiledStreamStart):
            raise ValueError("Expected a compiled streaming start.")
        self._streaming_guard()
        markers = tuple(sorted({
            *PYTHON_CONTROLLED_ERRORS, *STREAMING_PYTHON_ERRORS, *STREAMING_REJECTIONS,
        }))
        body = [
            "def _fabric_prepare():",
            f"    if len(_streams) >= {MAX_STREAM_RUNS}:",
            "        raise ValueError('Fabric streaming query limit reached')",
        ]
        if plan.query_name is not None:
            body.extend([
                f"    if any(_active.name == {plan.query_name!r}",
                "           for _active in spark.streams.active):",
                "        raise ValueError('Fabric streaming query name is active')",
            ])
        if self._default_schema is not None:
            body.append(f"    spark.catalog.setCurrentDatabase({self._default_schema!r})")
        body.append("    from pyspark.sql import functions as _f")
        body.extend(
            f"    {line}" for statement in plan.statements for line in statement.splitlines()
        )
        body.extend([
            "    return _writer",
            "try:",
            "    _writer = _fabric_prepare()",
            "except Exception as _error:",
            f"    _result = _fabric_rejection(_error, {markers!r})",
            "else:",
            "    from pyspark.errors import (",
            "        AnalysisException as _FabricAnalysisException,",
            "        IllegalArgumentException as _FabricIllegalArgumentException,",
            "    )",
            "    try:",
            f"        _query = {plan.start}",
            "    except (_FabricAnalysisException, _FabricIllegalArgumentException) as _error:",
            # Spark raises these synchronously, before it registers or starts the run.
            "        _result = dict(",
            f"            _fabric_rejection(_error, ()), marker={STREAMING_START_REJECTED!r},",
            "        )",
            "    else:",
            "        _key = (str(_query.id), str(_query.runId))",
            "        _streams[_key] = _query",
            "        _result = {'ok': True, 'id': _key[0], 'run_id': _key[1], 'name': _query.name}",
        ])

        def build(nonce: str) -> str:
            # A started query outlives this statement; never offer the session for reuse.
            self._state_touched = True
            self._stream_session = True
            return self._stream_code(body, nonce)

        result = self._execute(
            build,
            lambda text, nonce: validate_result(
                "start", self._stream_decode(text, nonce), query_name=plan.query_name,
            ),
            write=True,
        )
        if result["ok"]:
            self._stream_runs.add((result["id"], result["run_id"]))
            return result["id"], result["run_id"], result["name"]
        raise self._stream_rejection(result)

    @staticmethod
    def _stream_rejection(result: dict[str, Any]) -> FabricSparkError:
        """Translate a typed rejection; no query run was started or registered."""
        marker = result["marker"]
        if marker == STREAMING_START_REJECTED:
            kind = exception_name(result["error"]) or "Exception"
            found = condition(result["condition"])
            tag = f" [{found}]" if found else ""
            return FabricRemoteError(
                f"The streaming query was not started; Spark rejected it at start "
                f"({kind}){tag}. Check the output mode, aggregation, watermark and query "
                "name against the plan; a toTable target may already have been created. "
                "See the Fabric Spark driver logs for full diagnostics."
            )
        if marker in PYTHON_CONTROLLED_ERRORS:
            return FabricPythonError(
                f"{PYTHON_CONTROLLED_ERRORS[marker]} No streaming query was started."
            )
        if marker in STREAMING_PYTHON_ERRORS:
            return FabricPythonError(STREAMING_PYTHON_ERRORS[marker])
        if marker in STREAMING_REJECTIONS:
            return FabricRemoteError(
                f"The streaming query was not started. {STREAMING_REJECTIONS[marker]}"
            )
        state = condition(result["condition"])
        name = exception_name(result["error"])
        if state in _ANALYSIS_ERRORS:
            return FabricRemoteAnalysisError(
                state, f"{_ANALYSIS_ERRORS[state]} The streaming query was not started.",
                terminal=True,
            )
        detail = f" ({name})" if name in _REMOTE_ERROR_SUMMARIES else ""
        summary = f" {_REMOTE_ERROR_SUMMARIES[name]}" if name in _REMOTE_ERROR_SUMMARIES else ""
        tag = f" [{state}]" if state else ""
        return FabricRemoteError(
            f"The streaming query was not started; remote preparation failed{detail}{tag}."
            f"{summary} See the Fabric Spark driver logs for full diagnostics."
        )

    def stream_command(self, command: StreamCommand) -> dict[str, Any]:
        """Run one owned query/manager control statement; query failures are typed data."""
        if not isinstance(command, StreamCommand):
            raise ValueError("Expected a validated streaming command.")
        self._streaming_guard()
        if command.query is not None and command.query not in self._stream_runs:
            raise UnsupportedOperationError("Unknown streaming query handle for this session.")
        body = command_body(command, self._config.max_result_bytes)
        result = self._execute(
            lambda nonce: self._stream_code(body, nonce),
            lambda text, nonce: validate_result(
                command.operation, self._stream_decode(text, nonce),
            ),
        )
        # Translated outside _execute: query failures never poison this client.
        if result["ok"]:
            if "queries" in result:
                result["queries"] = [
                    item for item in result["queries"]
                    if (item[0], item[1]) in self._stream_runs
                ]
            if result.get("failed"):
                result["error_class"] = condition(result["error_class"])
                result["cause"] = condition(result["cause"])
            return result
        if result.get("failed"):
            raise FabricStreamingQueryError(
                condition(result["error_class"]), condition(result["cause"]),
            )
        if result.get("too_large"):
            raise FabricResultError(
                "The streaming result exceeds max_result_bytes; no result was returned."
            )
        raise FabricResultError("The owned streaming query is not registered remotely.")

    def _stream_code(self, body: list[str], nonce: str) -> str:
        """Wrap streaming statements; one write keeps the result envelope contiguous."""
        lines = [
            "def _fabric_operation():",
            "    import base64",
            "    import json",
            "    import sys",
            "    from pyspark.errors import (",
            "        StreamingQueryException as _FabricStreamingQueryException,",
            "    )",
            "    _streams = globals().setdefault('_fabric_streams', {})",
        ]
        lines.extend(
            f"    {line}" for statement in (*STREAM_HELPERS, *body)
            for line in statement.splitlines()
        )
        lines.extend([
            "    data = json.dumps(_result, separators=(',', ':')).encode('utf-8')",
            f"    if len(data) > {self._config.max_result_bytes}:",
            "        raise ValueError('Fabric result exceeds the configured byte limit')",
            "    sys.stdout.write(",
            f"        'FABRIC_STREAM_BEGIN_{nonce}\\n' + base64.b64encode(data).decode('ascii')",
            f"        + '\\nFABRIC_STREAM_END_{nonce}\\n'",
            "    )",
            "    sys.stdout.flush()",
            "_fabric_operation()",
            "del _fabric_operation",
        ])
        return "\n".join(lines)

    def _stream_decode(self, text: Any, nonce: str) -> Any:
        """Extract one nonce envelope; concurrent callback output may surround it."""
        if not isinstance(text, str):
            raise FabricResultError("The remote streaming payload is not text.")
        begin, end = f"FABRIC_STREAM_BEGIN_{nonce}\n", f"\nFABRIC_STREAM_END_{nonce}"
        if text.count(begin) != 1 or text.count(end) != 1:
            raise FabricResultError("The remote streaming envelope is incomplete or invalid.")
        start, stop = text.index(begin) + len(begin), text.index(end)
        if stop < start or text[stop + len(end):stop + len(end) + 1] not in {"", "\n"}:
            raise FabricResultError("The remote streaming envelope is incomplete or invalid.")
        return load_json(self._decode(
            begin + text[start:stop] + end, nonce, "STREAM", self._config.max_result_bytes,
        ))

    def _stop_owned_streams(self) -> None:
        """Stop owned active runs in-band; only called on a healthy, idle client."""
        path = f"/sessions/{self._session_id}"
        nonce = uuid4().hex
        code = self._stream_code(
            command_body(StreamCommand("stop_all"), self._config.max_result_bytes), nonce,
        )
        deadline = time.monotonic() + self._config.request_timeout
        response = self._request(
            "POST", f"{path}/statements", deadline, {"kind": "pyspark", "code": code}, cleanup=True,
        )
        statement_id = self._identifier(response.get("id"))
        result = self._wait_statement(
            f"{path}/statements/{statement_id}", deadline, nonce,
            lambda text, nonce: validate_result("stop_all", self._stream_decode(text, nonce)),
            cleanup=True,
        )
        if result != {"ok": True}:
            raise FabricResultError("Owned streaming query shutdown was not acknowledged.")
        self._stream_runs.clear()

    def parse_ddl(self, ddl: str) -> DataType:
        if not isinstance(ddl, str) or not ddl.strip() or len(ddl.encode("utf-8")) > 256_000:
            raise FabricResultError("Supply a non-empty schema DDL within the 256 KB limit.")

        def decode(text: Any, nonce: str) -> DataType:
            data_type = load_json(
                self._decode(text, nonce, "SCHEMA", self._config.max_result_bytes)
            )
            wrapper = {
                "type": "struct", "fields": [
                    {"name": "value", "type": data_type, "nullable": True, "metadata": {}},
                ],
            }
            return parse_schema(json.dumps(wrapper)).fields[0].dataType

        return self._execute(
            lambda nonce: self._operation_code(None, [
                "from pyspark.sql.types import _parse_datatype_string",
                f"text = _parse_datatype_string({ddl!r}).json()",
            ], nonce, "SCHEMA"),
            decode,
        )

    def analyze_dataframe(
        self, plan: DataFramePreview, kind: str, mode: str = "simple",
        *, level: int | None = None,
    ) -> str:
        """Return bounded classic Spark analysis without materializing rows."""
        self._validate_plan(plan)
        if level is not None and (
            kind != "tree_string" or type(level) is not int or not 0 <= level <= 2**31 - 1
        ):
            raise ValueError("Schema tree level must be a nonnegative 32-bit integer.")
        expressions = {
            "schema": "df.schema.json()",
            "tree_string": f"df._jdf.schema().treeString({'' if level is None else level})",
            "is_local": "json.dumps(df.isLocal())",
            "is_streaming": "json.dumps(df.isStreaming)",
            "input_files": "json.dumps(df.inputFiles())",
            "spark_version": "spark.version",
            "explain": (
                "spark._jvm.PythonSQLUtils.explainString"
                f"(df._jdf.queryExecution(), {mode!r})"
            ),
        }
        if kind not in expressions:
            raise ValueError("Unsupported DataFrame analysis kind.")
        if mode not in {"simple", "extended", "codegen", "cost", "formatted"}:
            raise ValueError("Unsupported DataFrame explain mode.")

        def decode(text: Any, nonce: str) -> str:
            value = self._decode(text, nonce, "ANALYZE", self._config.max_result_bytes)
            if kind == "schema":
                parse_schema(value)
            elif kind in {"is_local", "is_streaming"}:
                if type(load_json(value)) is not bool:
                    raise FabricResultError("The remote analysis did not return a boolean.")
            elif kind == "input_files":
                files = load_json(value)
                if not isinstance(files, list) or any(not isinstance(f, str) for f in files):
                    raise FabricResultError("The remote analysis did not return file names.")
            return value

        return self._execute(
            lambda nonce: self._operation_code(
                plan, [f"text = {expressions[kind]}"], nonce, "ANALYZE",
            ),
            decode,
        )

    def get_configs(
        self, items: tuple[tuple[str, str | None], ...],
        *, use_defaults: bool = False,
    ) -> tuple[str | None, ...]:
        """Read effective remote configs, or explicit GetWithDefault fallbacks.

        Omitting Spark's default argument preserves registered SQLConf defaults.
        Explicit None is passed only when use_defaults is true.
        """
        if (
            type(use_defaults) is not bool
            or not isinstance(items, tuple) or len(items) > 64
            or any(
                not isinstance(item, tuple) or len(item) != 2
                or not isinstance(item[0], str) or not item[0]
                or (item[1] is not None and not isinstance(item[1], str))
                for item in items
            )
        ):
            raise ValueError("Invalid runtime configuration read.")
        if len(repr(items).encode("utf-8")) > _MAX_QUERY_BYTES:
            raise ValueError("Runtime configuration request exceeds the size limit.")

        def decode(text: Any, nonce: str) -> tuple[str | None, ...]:
            values = load_json(
                self._decode(text, nonce, "CONFIG", self._config.max_result_bytes)
            )
            if (
                not isinstance(values, list) or len(values) != len(items)
                or any(value is not None and not isinstance(value, str) for value in values)
            ):
                raise FabricResultError("The remote configuration response is invalid.")
            return tuple(values)

        getter = "spark.conf.get(k, v)" if use_defaults else "spark.conf.get(k)"
        return self._execute(
            lambda nonce: self._operation_code(
                None,
                [f"text = json.dumps([{getter} for k, v in {items!r}])"],
                nonce, "CONFIG",
            ),
            decode,
        )

    def update_configs(self, items: tuple[tuple[str, str | None], ...]) -> None:
        from .runtime_config import UNREGISTERED_SQL_CONFIG_KEYS, validate_config_updates

        validate_config_updates(items)

        def decode(text: Any, nonce: str) -> None:
            if self._decode(text, nonce, "CONFIG_WRITE", self._config.max_result_bytes) != "{}":
                raise FabricResultError("The configuration acknowledgement is invalid.")

        self._execute(
            lambda nonce: self._operation_code(
                None, ["text = '{}'"], nonce, "CONFIG_WRITE",
                statements=(
                    f"_updates = {items!r}",
                    f"_unregistered = {tuple(sorted(UNREGISTERED_SQL_CONFIG_KEYS))!r}",
                    "for key, value in _updates:\n"
                    "    if key not in _unregistered and not spark.conf.isModifiable(key):\n"
                    "        raise ValueError('Spark SQL setting is not modifiable')",
                    "for key, value in _updates:\n"
                    "    if value is None:\n"
                    "        spark.conf.unset(key)\n"
                    "    else:\n"
                    "        spark.conf.set(key, value)",
                ),
                apply_default_schema=False,
            ),
            decode, write=True,
        )

    def modifiable_configs(self, keys: tuple[str, ...]) -> tuple[str, ...]:
        from .runtime_config import validate_config_updates

        validate_config_updates(tuple((key, None) for key in keys))

        def decode(text: Any, nonce: str) -> tuple[str, ...]:
            values = load_json(
                self._decode(text, nonce, "CONFIG", self._config.max_result_bytes),
            )
            if (
                not isinstance(values, list) or len(values) != len(keys)
                or any(type(value) is not bool for value in values)
            ):
                raise FabricResultError("The configuration modifiability response is invalid.")
            return tuple("true" if value else "false" for value in values)

        return self._execute(
            lambda nonce: self._operation_code(
                None, [f"text = json.dumps([spark.conf.isModifiable(k) for k in {keys!r}])"],
                nonce, "CONFIG",
            ),
            decode,
        )

    @staticmethod
    def _validate_plan(plan: DataFramePreview) -> None:
        if not isinstance(plan, DataFramePreview):
            raise ValueError("Expected a compiled DataFrame plan.")

    def remote_state(
        self, action: str, obj: RemoteObject, plan: DataFramePreview | None = None, *,
        level: tuple[bool, bool, bool, bool, int] | None = None,
        blocking: bool = False, local: bool = False, eager: bool = True,
    ) -> tuple[bool, bool, bool, bool, int] | None:
        """Mutate only a generated, application-owned DataFrame variable."""
        if not re.fullmatch(r"_fabric_owned_[0-9a-f]{32}", obj.variable):
            raise ValueError("Invalid owned remote variable.")
        if action not in {"persist", "unpersist", "storage", "checkpoint", "remove"}:
            raise ValueError("Invalid remote-state operation.")
        if self._config.high_concurrency and action in {"persist", "unpersist", "storage"}:
            raise UnsupportedOperationError("Cache operations are classic-session-only.")
        if action == "checkpoint" and not local:
            if self._config.checkpoint_storage_root is None:
                raise ValueError("Durable checkpoint requires checkpoint_storage_root.")
            if self._config.high_concurrency:
                raise ValueError(
                    "Durable checkpoint cannot mutate a shared HC checkpoint directory."
                )
        existing = obj.handle in self._owned_objects
        if action in {"persist", "checkpoint"}:
            if plan is None:
                raise ValueError("A compiled input is required.")
            self._validate_plan(plan)
        target = f"globals()[{obj.variable!r}]"
        body = ["from pyspark import StorageLevel"]
        if action == "persist":
            if not existing:
                body.append(f"{target} = df")
            body.append(f"{target}.persist(StorageLevel(*{level!r}))")
        elif action == "checkpoint":
            if local:
                argument = "" if level is None else f", storageLevel=StorageLevel(*{level!r})"
                body.append(f"{target} = df.localCheckpoint(eager={eager!r}{argument})")
                body.append(
                    f"globals()[{(obj.variable + '_checkpoint_rdd')!r}]"
                    f" = {target}._jdf.logicalPlan().rdd()"
                )
            else:
                assert self._config.checkpoint_storage_root is not None
                root = f"{self._config.checkpoint_storage_root.rstrip('/')}/{obj.handle}"
                body.extend([
                    "_sc = spark.sparkContext",
                    "_prior = _sc._jsc.sc().checkpointDir()",
                    "try:",
                    f"    _sc.setCheckpointDir({root!r})",
                    f"    {target} = df.checkpoint(eager={eager!r})",
                    "finally:",
                    "    getattr(_sc._jsc.sc(), 'checkpointDir_$eq')(_prior)",
                ])
        elif action in {"unpersist", "remove"}:
            # Checkpoint parents may still back another owned checkpoint or a view.
            # Retire their public handle now; free the backing RDD only at session close.
            if action != "remove" or not obj.checkpoint:
                body.append(f"{target}.unpersist(blocking={blocking!r})")
                if action == "remove":
                    body.append(f"del globals()[{obj.variable!r}]")
        if action == "storage":
            body.extend([
                f"_level = {target}.storageLevel",
                "text = json.dumps([_level.useDisk, _level.useMemory, _level.useOffHeap,",
                "                   _level.deserialized, _level.replication])",
            ])
        else:
            body.append("text = '{}'")

        def decode(text: Any, nonce: str) -> tuple[bool, bool, bool, bool, int] | None:
            value = load_json(self._decode(text, nonce, "STATE", self._config.max_result_bytes))
            if action != "storage":
                if value != {}:
                    raise FabricResultError("Invalid remote-state acknowledgement.")
                if action == "remove" and not obj.checkpoint:
                    self._owned_objects.pop(obj.handle, None)
                return None
            if (
                not isinstance(value, list) or len(value) != 5
                or any(type(v) is not bool for v in value[:4])
                or type(value[4]) is not int or not 1 <= value[4] <= 3
            ):
                raise FabricResultError("Invalid remote storage level.")
            return value[0], value[1], value[2], value[3], value[4]

        def build(nonce: str) -> str:
            if action in {"persist", "checkpoint"}:
                self._owned_objects[obj.handle] = obj
                self._state_touched = True
            return self._operation_code(plan, body, nonce, "STATE")

        return self._execute(build, decode, write=action != "storage")

    def _cleanup_owned(self) -> None:
        if not self._owned_objects and not self._owned_functions:
            return
        if self._failed or self._uncertain:
            raise FabricUnknownOutcomeError(
                "Owned state cleanup cannot safely run after an unconfirmed or failed operation."
            )
        path = (
            self._hc_allocation.execution.path
            if self._hc_allocation is not None and self._hc_allocation.execution is not None
            else f"/sessions/{self._session_id}"
        )
        nonce = uuid4().hex
        names = tuple(
            (obj.variable, obj.local_checkpoint) for obj in self._owned_objects.values()
        )
        code = self._operation_code(None, [
            f"for name, local in {names!r}:",
            "    if name in globals():",
            "        globals()[name].unpersist(blocking=True)",
            "        if local:",
            "            globals()[name + '_checkpoint_rdd'].unpersist(True)",
            "            del globals()[name + '_checkpoint_rdd']",
            "        del globals()[name]",
            f"for name in {tuple(sorted(self._owned_functions))!r}:",
            "    spark.sql('DROP TEMPORARY FUNCTION IF EXISTS `' + name + '`').collect()",
            "text = '{}'",
        ], nonce, "STATE")
        deadline = time.monotonic() + self._config.request_timeout
        response = self._request(
            "POST", f"{path}/statements", deadline, {"kind": "pyspark", "code": code}, cleanup=True,
        )
        statement_id = self._identifier(response.get("id"))
        text = self._wait_statement(
            f"{path}/statements/{statement_id}", deadline, nonce,
            lambda text, nonce: self._decode(text, nonce, "STATE"), cleanup=True,
        )
        if text != "{}":
            raise FabricResultError("Owned remote-object cleanup was not acknowledged.")
        self._owned_objects.clear()
        self._owned_functions.clear()

    def _execute(
        self, build: Callable[[str], str], decode: Callable[[Any, str], _T],
        *, sql: str | None = None, write: bool = False,
    ) -> _T:
        wait = self._config.session_timeout + self._config.execution_timeout
        if not self._lock.acquire(timeout=wait):
            raise FabricTimeoutError("Timed out waiting for another Livy operation to finish.")
        submitted = False
        try:
            if self._closed:
                raise FabricLivyError("The Livy client is closed.")
            if self._closing.is_set():
                raise FabricLivyError("The Livy client is closing.")
            if self._uncertain:
                raise FabricUnknownOutcomeError(
                    "A prior operation has an unknown outcome; close this client."
                )
            if self._failed:
                raise FabricLivyError("A prior operation failed; close this client.")
            try:
                session_deadline = time.monotonic() + self._config.session_timeout
                session_path = (
                    self._prepare_recovery_session(session_deadline)
                    if self._recovery_pending else self._prepare_session(session_deadline)
                )
                nonce = uuid4().hex
                code = build(nonce)
                self._adapter_log.livy_code(code, sql=sql)
                deadline = time.monotonic() + self._config.execution_timeout
                statement = self._request(
                    "POST", f"{session_path}/statements", deadline,
                    {"kind": "pyspark", "code": code},
                )
                submitted = True
                statement_id = self._identifier(statement.get("id"))
                path = f"{session_path}/statements/{statement_id}"
                if self._config.high_concurrency:
                    self._hc_statement_path = path
                result = self._wait_statement(path, deadline, nonce, decode)
                self._successful_preview = True
                return result
            except (FabricTimeoutError, FabricUnknownOutcomeError):
                self._uncertain = True
                if write and submitted:
                    raise FabricUnknownOutcomeError(
                        "The write outcome could not be confirmed. Data may have changed; "
                        "check the destination before retrying."
                    ) from None
                raise
            except (KeyboardInterrupt, SystemExit):
                self._uncertain = True
                raise
            except FabricSparkError as error:
                if (
                    isinstance(error, FabricResultLimitError)
                    and submitted and not write and not self._uncertain
                ):
                    raise
                if (
                    isinstance(error, FabricRemoteAnalysisError) and error.terminal
                    and submitted and not write and not self._uncertain
                    and not self._config.allow_python_udfs and not self._state_touched
                ):
                    self._recovery_pending = True
                    self._had_analysis_error = True
                    raise
                self._failed = True
                if write and submitted:
                    if isinstance(error, FabricPythonError):
                        raise FabricPythonError(
                            f"{error} Remote state may have changed; close this client "
                            "before retrying."
                        ) from None
                    if self._uncertain or isinstance(error, FabricResultError):
                        self._uncertain = True
                        raise FabricUnknownOutcomeError(
                            "The write outcome could not be confirmed. Data may have changed; "
                            "check the destination before retrying."
                        ) from None
                    raise FabricLivyError(
                        ("The remote Spark write failed. " + (
                            f"{error} " if isinstance(error, FabricRemoteError) else ""
                        )) + "Data may have changed; "
                        "check the destination before retrying."
                    ) from None
                raise
        finally:
            self._lock.release()

    def _prepare_recovery_session(self, deadline: float) -> str:
        allocation = self._hc_allocation
        if allocation is not None and allocation.execution is not None:
            execution = allocation.execution
            response = self._request("GET", allocation.path, deadline)
            state = response.get("state")
            if (
                not isinstance(state, str) or state.casefold() != "idle"
                or self._hc_identifier(response.get("id")) != allocation.id
                or self._hc_identifier(response.get("sessionId")) != execution.session_id
                or self._hc_identifier(response.get("replId")) != execution.repl_id
            ):
                raise FabricLivyError("The owned HC execution is not usable for recovery.")
            path = execution.path
        elif self._session_id is not None:
            path = f"/sessions/{self._session_id}"
            self._wait_idle(path, deadline)
        else:
            raise FabricLivyError("No owned Livy session is available for recovery.")
        self._recovery_pending = False
        return path

    def _prepare_session(self, deadline: float) -> str:
        if self._config.high_concurrency:
            return self._prepare_hc_session(deadline)
        if self._config.livy_session_reuse:
            if self._lease is None:
                self._reuse_key = reuse_key(self._config, self._access_token(), self._scopes)
                self._lease = SessionLease.acquire(self._reuse_key, deadline, self._closing)
            candidate = self._session_id or self._lease.read()
            if candidate is not None:
                candidate = self._identifier(candidate)
                if self._wait_reusable_idle(candidate, deadline):
                    # Removing the entry before use prevents crash/unknown-outcome recovery
                    # from silently making the same session available to the next process.
                    self._lease.discard()
                    self._session_id = candidate
                    self._adapter_log.session_reuse("reused", candidate)
                    return f"/sessions/{candidate}"
                self._adapter_log.session_reuse("expired", candidate)
                self._lease.discard()
                self._session_id = None
                self._successful_preview = False
        if self._session_id is None:
            payload: dict[str, Any] = {"kind": "pyspark", **self._session_options()}
            created = self._request("POST", "/sessions", deadline, payload)
            self._session_id = self._identifier(created.get("id"))
        path = f"/sessions/{self._session_id}"
        self._wait_idle(path, deadline)
        return path

    def _session_options(self) -> dict[str, Any]:
        if self._config.environment_id is None:
            return {}
        return {"conf": {
            "spark.fabric.environmentDetails": json.dumps({"id": self._config.environment_id})
        }}

    @staticmethod
    def _hc_identifier(value: Any) -> str:
        if isinstance(value, str):
            try:
                return str(UUID(value))
            except ValueError:
                pass
        raise FabricResultError("Fabric returned an invalid high-concurrency identifier.")

    def _prepare_hc_session(self, deadline: float) -> str:
        started = time.monotonic()
        if self._hc_allocation is None:
            payload = self._session_options()
            if self._config.session_tag is not None:
                payload["sessionTag"] = self._config.session_tag
            created = self._request("POST", "/highConcurrencySessions", deadline, payload)
            try:
                hc_id = self._hc_identifier(created.get("id"))
            except FabricResultError:
                raise FabricUnknownOutcomeError(
                    "HC acquisition was accepted without a usable identifier; "
                    "it was not retried and may require cleanup in Fabric."
                ) from None
            self._hc_allocation = _HcAllocation(hc_id)
            self._adapter_log.hc_session("acquired", hc_id)
        allocation = self._hc_allocation
        while allocation.execution is None:
            response = self._request("GET", allocation.path, deadline)
            if self._hc_identifier(response.get("id")) != allocation.id:
                raise FabricResultError("The high-concurrency allocation identity does not match.")
            state = response.get("state")
            if not isinstance(state, str):
                raise FabricResultError("Fabric returned an invalid high-concurrency state.")
            state = state.casefold()
            if state == "idle":
                session_id, repl_id = response.get("sessionId"), response.get("replId")
                if session_id is not None and repl_id is not None:
                    allocation.execution = _HcExecution(
                        self._hc_identifier(session_id), self._hc_identifier(repl_id),
                    )
                    self._adapter_log.hc_session(
                        "ready", allocation.id,
                        livy_session_id=allocation.execution.session_id,
                        repl_id=allocation.execution.repl_id,
                        elapsed_seconds=time.monotonic() - started,
                    )
                    break
            elif state not in {"notstarted", "acquiringhighconcurrencysession", "starting"}:
                label = {"failed": "Failed", "deleting": "Deleting"}.get(state, "unrecognized")
                raise FabricLivyError(
                    "Fabric could not start your high-concurrency (HC) session "
                    f"(state: {label}). The requested Spark operation was not submitted. "
                    "Check the Fabric Monitoring hub for startup details, Spark capacity "
                    "availability, and any selected published Fabric Environment. "
                    "Close this client and create a new FabricSparkSession after resolving "
                    "the issue. No automatic retry was attempted. "
                    f"HC allocation ID: {allocation.id}."
                )
            self._pause(self._config.poll_interval, deadline)
        return allocation.execution.path

    def _wait_reusable_idle(self, session_id: str, deadline: float) -> bool:
        while True:
            try:
                response = self._request("GET", f"/sessions/{session_id}", deadline)
            except FabricLivyRequestError as error:
                if error.status_code == 404:
                    return False
                raise
            if "id" in response and self._identifier(response["id"]) != session_id:
                raise FabricResultError("The cached Livy session identity does not match.")
            if "kind" in response and response["kind"] != "pyspark":
                raise FabricResultError("The cached Livy session is not a PySpark session.")
            state = response.get("state")
            if state == "idle":
                return True
            if isinstance(state, str) and state in {
                "dead", "error", "killed", "success", "shutting_down",
            }:
                return False
            if not isinstance(state, str) or state not in {
                "not_started", "starting", "busy", "recovering",
            }:
                raise FabricResultError("Fabric returned an unknown reusable-session state.")
            self._pause(self._config.poll_interval, deadline)

    def close(self) -> None:
        """Retain a healthy reusable session, or delete the owned session, then close.

        Reuse retains only successful, certain sessions under an exclusive lease.
        A failed cleanup is reported, not retried on subsequent close calls.
        The credential belongs to the caller and is never closed here.
        """
        self._closing.set()
        if not self._lock.acquire(timeout=self._config.request_timeout):
            raise FabricTimeoutError("Timed out waiting to close the Livy client.")
        try:
            if self._closed:
                return
            self._closed = True
            try:
                cleanup_error: FabricSparkError | None = None
                if (
                    self._stream_runs and self._session_id is not None
                    and not self._failed and not self._uncertain
                ):
                    try:
                        self._stop_owned_streams()
                    except FabricSparkError:
                        # Session deletion below still stops every query left running.
                        self._failed = True
                try:
                    self._cleanup_owned()
                except FabricSparkError as error:
                    self._failed = True
                    cleanup_error = error
                try:
                    if self._hc_allocation is not None:
                        self._release_hc_session()
                    elif self._session_id is not None:
                        if (
                            self._lease is not None and self._successful_preview
                            and not self._failed and not self._uncertain and not self._state_touched
                            and not self._had_analysis_error
                        ):
                            try:
                                self._adapter_log.session_reuse("retained", self._session_id)
                                self._lease.save(self._session_id)
                            except FabricSparkError:
                                self._delete_session()
                                raise
                        else:
                            self._delete_session()
                except FabricSparkError as release_error:
                    if cleanup_error is not None:
                        raise FabricLivyError(
                            "Both owned remote-state cleanup and session/allocation release "
                            "failed; "
                            "owned resources may remain active."
                        ) from ExceptionGroup(
                            "Remote-state cleanup and resource release failures",
                            [cleanup_error, release_error],
                        )
                    raise
                if cleanup_error is not None:
                    raise FabricLivyError("Owned remote-object cleanup could not be confirmed.") \
                        from cleanup_error
            finally:
                try:
                    if self._sdk is not None:
                        self._sdk.close()
                    elif self._http is not None:
                        self._http.close()
                finally:
                    if self._lease is not None:
                        self._lease.close()
        finally:
            self._lock.release()

    def _release_hc_session(self) -> None:
        allocation = self._hc_allocation
        if allocation is None:
            return
        deadline = time.monotonic() + self._config.request_timeout
        cancel_error: FabricSparkError | None = None
        if self._hc_statement_path is not None:
            try:
                self._request(
                    "POST", f"{self._hc_statement_path}/cancel",
                    time.monotonic() + self._config.request_timeout / 2, {}, cleanup=True,
                )
            except FabricSparkError as error:
                cancel_error = error
            finally:
                self._hc_statement_path = None
        try:
            self._request("DELETE", allocation.path, deadline, cleanup=True)
        except FabricSparkError as error:
            raise FabricLivyError(
                "HC cleanup could not be confirmed; the owned allocation may remain active."
            ) from error
        self._adapter_log.hc_session("release_requested", allocation.id)
        if cancel_error is not None:
            raise FabricLivyError(
                "HC statement cancellation could not be confirmed; "
                "release of the owned allocation was requested."
            ) from cancel_error

    def _delete_session(self) -> None:
        try:
            self._request(
                "DELETE", f"/sessions/{self._session_id}",
                time.monotonic() + self._config.request_timeout, cleanup=True,
            )
        except FabricSparkError as error:
            owned = (
                f" {self._session_id} and its streaming queries" if self._stream_session else ""
            )
            raise FabricLivyError(
                f"Livy cleanup could not be confirmed ({error}); "
                f"the owned session{owned} may remain active."
            ) from error

    def _validate_show(self, query: str, n: int, truncate: int, vertical: bool) -> None:
        if not isinstance(query, str) or not query.strip():
            raise ValueError("SQL must be a non-empty string.")
        try:
            query_size = len(query.encode("utf-8"))
        except UnicodeError:
            raise ValueError("SQL must be valid UTF-8.") from None
        if query_size > _MAX_QUERY_BYTES:
            raise ValueError("SQL exceeds the request size limit.")
        self._validate_show_options(n, truncate, vertical)

    def _validate_show_options(self, n: int, truncate: int, vertical: bool) -> None:
        if type(n) is not int or not 0 <= n <= self._config.max_display_rows:
            raise ValueError("Preview row count exceeds the configured bounds.")
        if type(truncate) is not int or not 0 <= truncate <= self._config.max_display_bytes:
            raise ValueError("Preview column width exceeds the configured bounds.")
        if type(vertical) is not bool:
            raise ValueError("Preview vertical mode must be boolean.")

    def _code(
        self, query: str | DataFramePreview, n: int, truncate: int, vertical: bool, nonce: str,
    ) -> str:
        # A function avoids retaining the result in the long-lived interpreter.
        schema = self._default_schema
        lines = ["def _fabric_sql_preview():", "    import base64"]
        if schema is not None:
            lines.append(f"    spark.catalog.setCurrentDatabase({schema!r})")
        if isinstance(query, DataFramePreview):
            lines.append("    from pyspark.sql import functions as _f")
            lines.extend(
                f"    {line}"
                for statement in (*query.preamble, *query.statements)
                for line in statement.splitlines()
            )
            dataframe = query.result
        else:
            dataframe = f"spark.sql({query!r})"
        lines.extend([
            f"    text = {dataframe}._jdf.showString({n}, {truncate}, {vertical!r})",
            "    data = text.encode('utf-8')",
            f"    if len(data) > {self._config.max_display_bytes}:",
            "        raise ValueError('Fabric preview exceeds the configured byte limit')",
            f"    print('FABRIC_SHOW_BEGIN_{nonce}')",
            "    print(base64.b64encode(data).decode('ascii'))",
            f"    print('FABRIC_SHOW_END_{nonce}')",
            "_fabric_sql_preview()",
            "del _fabric_sql_preview",
        ])
        return "\n".join(lines)

    def _operation_code(
        self, plan: DataFramePreview | None, body: list[str], nonce: str, kind: str,
        *, statements: tuple[str, ...] = (), apply_default_schema: bool = True,
    ) -> str:
        lines = ["def _fabric_operation():", "    import base64", "    import json"]
        if plan is not None or statements:
            if apply_default_schema and self._default_schema is not None:
                lines.append(
                    f"    spark.catalog.setCurrentDatabase({self._default_schema!r})"
                )
            lines.append("    from pyspark.sql import functions as _f")
            source = (*plan.preamble, *plan.statements) if plan is not None else statements
            lines.extend(f"    {line}" for statement in source for line in statement.splitlines())
        if plan is not None:
            lines.append(f"    df = {plan.result}")
        lines.extend(f"    {line}" for line in body)
        lines.extend([
            "    data = text.encode('utf-8')",
            f"    if len(data) > {self._config.max_result_bytes}:",
            "        raise ValueError('Fabric result exceeds the configured byte limit')",
            f"    print('FABRIC_{kind}_BEGIN_{nonce}')",
            "    print(base64.b64encode(data).decode('ascii'))",
            f"    print('FABRIC_{kind}_END_{nonce}')",
            "_fabric_operation()",
            "del _fabric_operation",
        ])
        return "\n".join(lines)

    def _collect_code(
        self, plan: DataFramePreview, nonce: str, *, apply_default_schema: bool = True,
    ) -> str:
        return self._operation_code(plan, [
            "import io",
            "import pyarrow as pa",
            "from pyspark.sql.pandas.types import to_arrow_schema",
            "schema_json = df.schema.json()",
            f"if len(schema_json.encode('utf-8')) > {self._config.max_result_bytes}:",
            "    raise ValueError('Fabric schema exceeds the configured byte limit')",
            "schema = to_arrow_schema(df.schema)",
            f"batches = df.limit({self._config.max_result_rows + 1})._collect_as_arrow()",
            "row_count = sum(batch.num_rows for batch in batches)",
            f"if row_count > {self._config.max_result_rows}:",
            "    raise ValueError('Fabric result exceeds the configured row limit')",
            "table = pa.Table.from_batches(batches) if batches else schema.empty_table()",
            "if len(schema):",
            "    table = table.cast(schema)",
            "if table.num_rows != row_count:",
            "    raise ValueError('Fabric Arrow conversion changed the result row count')",
            "del batches",
            f"if table.nbytes > {self._config.max_result_bytes}:",
            "    raise ValueError('Fabric result exceeds the configured byte limit')",
            "class BoundedBuffer(io.BytesIO):",
            "    def write(self, data):",
            f"        if self.tell() + len(data) > {self._config.max_result_bytes}:",
            "            raise ValueError('Fabric Arrow stream exceeds the configured byte limit')",
            "        return super().write(data)",
            "with BoundedBuffer() as output:",
            "    with pa.ipc.new_stream(output, schema) as writer:",
            "        if row_count:",
            "            writer.write_table(table)",
            "        else:",
            "            arrays = [pa.array([], type=field.type) for field in schema]",
            "            writer.write_batch(pa.RecordBatch.from_arrays(arrays, schema=schema))",
            "    encoded = base64.b64encode(output.getvalue()).decode('ascii')",
            "text = json.dumps({'schema': schema_json, 'arrow': encoded, 'row_count': row_count},",
            "                  ensure_ascii=True, separators=(',', ':'))",
        ], nonce, "RESULT", apply_default_schema=apply_default_schema)

    def _wait_idle(self, path: str, deadline: float) -> None:
        while True:
            state = self._request("GET", path, deadline).get("state")
            if state == "idle":
                return
            if not isinstance(state, str) or state not in {
                "not_started", "starting", "busy", "recovering",
            }:
                raise FabricLivyError("The owned Livy session is not usable.")
            self._pause(self._config.poll_interval, deadline)

    def _wait_statement(
        self, path: str, deadline: float, nonce: str, decode: Callable[[Any, str], _T],
        *, cleanup: bool = False,
    ) -> _T:
        while True:
            try:
                statement = self._request("GET", path, deadline, cleanup=cleanup)
            except FabricSparkError:
                # Submission succeeded, but execution could still be running.
                self._uncertain = True
                raise
            state = statement.get("state")
            if (
                self._hc_statement_path == path and isinstance(state, str)
                and state in {"available", "error", "cancelled"}
            ):
                self._hc_statement_path = None
            output = statement.get("output")
            if isinstance(output, dict) and output.get("status") in ("error", "cancelled"):
                terminal = (
                    isinstance(state, str) and state in {"available", "error"}
                    and all(
                        container.get(key) in (None, False)
                        for container in (statement, output)
                        for key in ("truncated", "isTruncated")
                    )
                )
                if (
                    output.get("status") == "error"
                    and output.get("ename") == "ValueError"
                    and isinstance(output.get("evalue"), str)
                    and output["evalue"] in _CONTROLLED_RESULT_ERRORS
                ):
                    marker = output["evalue"]
                    if (
                        marker in PYTHON_CONTROLLED_ERRORS
                        or marker == "Fabric Python UDF registration name already exists"
                    ):
                        raise FabricPythonError(_CONTROLLED_RESULT_ERRORS[marker])
                    if marker in _RESULT_LIMIT_ERRORS and terminal:
                        raise FabricResultLimitError(_RESULT_LIMIT_ERRORS[marker])
                    raise FabricResultError(_CONTROLLED_RESULT_ERRORS[marker])
                value = output.get("evalue")
                name = output.get("ename")
                if (
                    output.get("status") == "error"
                    and isinstance(name, str) and name in _ANALYSIS_EXCEPTION_NAMES
                    and isinstance(value, str)
                ):
                    # Only the allowlisted condition is retained, never SQL, names or parameters.
                    match = re.match(r"\[([A-Z_]+(?:\.[A-Z_]+)?)\]", value[:128])
                    if match and match[1] in _ANALYSIS_ERRORS:
                        raise FabricRemoteAnalysisError(
                            match[1], _ANALYSIS_ERRORS[match[1]], terminal=terminal,
                        )
                if isinstance(name, str) and name in _REMOTE_ERROR_SUMMARIES:
                    raise FabricRemoteError(
                        f"The remote Spark preview failed ({name}). "
                        f"{_REMOTE_ERROR_SUMMARIES[name]} "
                        "See the Fabric Spark driver logs for full diagnostics; "
                        "close this client before retrying."
                    )
                raise FabricLivyError(
                    "The remote Spark preview failed. See the Fabric Spark driver logs "
                    "for full diagnostics; close this client before retrying."
                )
            if state == "available":
                if not isinstance(output, dict) or output.get("status") != "ok":
                    raise FabricResultError("The remote preview has no successful output.")
                if any(
                    container.get(key) not in (None, False)
                    for container in (statement, output)
                    for key in ("truncated", "isTruncated")
                ):
                    raise FabricResultError("The remote preview output was truncated.")
                data = output.get("data")
                if not isinstance(data, dict):
                    raise FabricResultError("The remote preview has no display payload.")
                return decode(data.get("text/plain"), nonce)
            if not isinstance(state, str) or state not in {"waiting", "running"}:
                if state not in ("error", "cancelled"):
                    self._uncertain = True
                raise FabricLivyError("The remote Spark statement did not complete.")
            self._pause(self._config.poll_interval, deadline, cleanup=cleanup)

    def _decode(
        self, text: Any, nonce: str, kind: str = "SHOW", max_bytes: int | None = None,
    ) -> str:
        if max_bytes is None:
            max_bytes = self._config.max_display_bytes
        if not isinstance(text, str):
            raise FabricResultError("The remote preview display payload is not text.")
        begin = f"FABRIC_{kind}_BEGIN_{nonce}\n"
        end = f"\nFABRIC_{kind}_END_{nonce}"
        # print adds one final newline. No other text, repeated markers, or
        # transport truncation warnings may be mistaken for the requested table.
        if text.endswith("\n"):
            text = text[:-1]
        if not text.startswith(begin) or not text.endswith(end):
            raise FabricResultError("The remote preview envelope is incomplete or invalid.")
        encoded = text[len(begin):-len(end)]
        if len(encoded) > 4 * ((max_bytes + 2) // 3):
            raise FabricResultError("The remote preview exceeds the configured byte limit.")
        try:
            raw = base64.b64decode(encoded, validate=True)
            if base64.b64encode(raw).decode("ascii") != encoded:
                raise FabricResultError("The remote preview encoding is not canonical.")
            if len(raw) > max_bytes:
                raise FabricResultError("The remote preview exceeds the configured byte limit.")
            return raw.decode("utf-8")
        except (ValueError, binascii.Error, UnicodeError):
            raise FabricResultError("The remote preview encoding is invalid.") from None

    @staticmethod
    def _identifier(value: Any) -> str:
        if type(value) is int and value >= 0:
            return str(value)
        if isinstance(value, str) and _IDENTIFIER.fullmatch(value):
            return value
        raise FabricUnknownOutcomeError(
            "Livy accepted a submission without a usable identifier; its outcome is unknown."
        )

    def _remaining(self, deadline: float, *, allow_closing: bool = False) -> float:
        if self._closing.is_set() and not allow_closing:
            raise FabricLivyError("The Livy client is closing.")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise FabricTimeoutError("The Livy operation deadline expired.")
        return remaining

    def _pause(self, delay: float, deadline: float, *, cleanup: bool = False) -> None:
        remaining = self._remaining(deadline, allow_closing=cleanup)
        if cleanup:
            time.sleep(min(delay, remaining))
        else:
            self._closing.wait(min(delay, remaining))
        self._remaining(deadline, allow_closing=cleanup)

    def _retry_delay(self, value: str | None, attempt: int) -> float:
        if value is not None:
            try:
                seconds = float(value)
                if math.isfinite(seconds) and seconds >= 0:
                    return seconds
            except ValueError:
                pass
            try:
                date = parsedate_to_datetime(value)
                if date.tzinfo is not None:
                    return max(0.0, (date - datetime.now(UTC)).total_seconds())
            except (ValueError, TypeError, OverflowError):
                pass
        return min(self._config.poll_interval * 2**attempt, 30.0)

    def _access_token(self) -> str:
        try:
            token = self._credential.get_token(*self._scopes).token
        except AzureError:
            raise FabricAuthenticationError("Fabric credential acquisition failed.") from None
        if (
            not isinstance(token, str) or not token
            or any(not 33 <= ord(char) <= 126 for char in token)
        ):
            raise FabricAuthenticationError("Fabric credential returned an invalid token.")
        if self._reuse_key is not None and reuse_key(
            self._config, token, self._scopes,
        ) != self._reuse_key:
            raise FabricAuthenticationError(
                "The credential identity changed during session reuse; create a new client."
            )
        return token

    def _request(
        self, method: str, path: str, deadline: float, payload: dict[str, Any] | None = None,
        *, cleanup: bool = False,
    ) -> dict[str, Any]:
        if self._sdk is not None:
            return self._sdk.request(method, path, deadline, payload, cleanup=cleanup)
        assert self._http is not None
        retryable = method == "GET" or (cleanup and method == "DELETE")
        for attempt in range(_MAX_GET_RETRIES + 1):
            self._remaining(deadline, allow_closing=cleanup or method == "DELETE")
            token = self._access_token()
            timeout = min(
                self._config.request_timeout,
                self._remaining(deadline, allow_closing=cleanup or method == "DELETE"),
            )
            response: requests.Response | None = None
            retry_after: str | None = None
            try:
                response = self._http.request(
                    method, self._base_url + path, json=payload,
                    headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
                    timeout=timeout, allow_redirects=False, stream=True, verify=True,
                )
                status = response.status_code
                if status in {401, 403}:
                    raise FabricAuthenticationError("Fabric rejected the supplied credentials.")
                if method == "DELETE" and (200 <= status < 300 or status == 404):
                    return {}
                if not 200 <= status < 300:
                    if method == "POST" and (
                        300 <= status < 400 or status >= 500 or status == 408
                    ):
                        raise FabricUnknownOutcomeError(
                            "Livy submission may have been accepted; it was not retried."
                        )
                    if not retryable or status not in _TRANSIENT_STATUS:
                        raise FabricLivyRequestError(status)
                    retry_after = response.headers.get("Retry-After")
                else:
                    if cleanup and method == "POST" and path.endswith("/cancel"):
                        return {}
                    # Retain a successful create acknowledgement even if close
                    # was signalled in flight, so cleanup can delete its session.
                    return self._read_json(
                        response, deadline, allow_closing=cleanup or method == "POST",
                    )
            except requests.exceptions.SSLError:
                if method == "POST":
                    raise FabricUnknownOutcomeError(
                        "Livy submission HTTPS transport failed; its outcome is unknown."
                    ) from None
                raise FabricLivyError("Fabric HTTPS verification or negotiation failed.") from None
            except requests.RequestException:
                if method == "POST":
                    raise FabricUnknownOutcomeError(
                        "Livy submission transport failed; its outcome is unknown."
                    ) from None
                if not retryable:
                    raise FabricLivyError("Fabric Livy transport failed.") from None
            except (FabricResultError, FabricTimeoutError):
                if method == "POST":
                    raise FabricUnknownOutcomeError(
                        "Livy submission acknowledgement is unavailable; its outcome is unknown."
                    ) from None
                raise
            finally:
                if response is not None:
                    response.close()
            if attempt == _MAX_GET_RETRIES:
                operation = "cleanup" if cleanup else "read"
                raise FabricLivyError(f"Fabric Livy {operation} retries were exhausted.") from None
            self._pause(self._retry_delay(retry_after, attempt), deadline, cleanup=cleanup)
        raise AssertionError("Unreachable retry state")

    def _read_json(
        self, response: requests.Response, deadline: float, *, allow_closing: bool = False,
    ) -> dict[str, Any]:
        length = response.headers.get("Content-Length")
        if length is not None:
            try:
                size = int(length)
            except ValueError:
                raise FabricResultError("Fabric returned an invalid response length.") from None
            if size < 0:
                raise FabricResultError("Fabric returned an invalid response length.")
            if size > self._response_limit:
                raise FabricResultError("Fabric response exceeds the transport size limit.")
        raw = bytearray()
        for chunk in response.iter_content(chunk_size=8192):
            self._remaining(deadline, allow_closing=allow_closing)
            if len(raw) + len(chunk) > self._response_limit:
                raise FabricResultError("Fabric response exceeds the transport size limit.")
            raw.extend(chunk)
        self._remaining(deadline, allow_closing=allow_closing)
        try:
            result = json.loads(raw)
        except (ValueError, UnicodeError, RecursionError):
            raise FabricResultError("Fabric returned an invalid JSON response.") from None
        if not isinstance(result, dict):
            raise FabricResultError("Fabric returned an invalid Livy response.")
        return result
