"""Authenticated, application-owned Spark Connect bridge for bounded previews."""

import hashlib
import json
import re
import secrets
import threading
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Protocol
from uuid import UUID, uuid4

import grpc
import pyarrow as pa
from pyspark.sql.connect.proto import base_pb2 as pb
from pyspark.sql.connect.proto import base_pb2_grpc as rpc
from pyspark.sql.connect.proto.common_pb2 import StorageLevel
from pyspark.sql.connect.proto.relations_pb2 import Relation
from pyspark.sql.connect.types import pyspark_types_to_proto_types
from pyspark.sql.types import DataType

from fabric.spark.livy.connect.adapter_logging import AdapterLog
from fabric.spark.livy.connect.catalog import CatalogPlan, compile_catalog, compile_namespace_sql
from fabric.spark.livy.connect.config import FabricConfig
from fabric.spark.livy.connect.dataframe import (
    DataFramePreview,
    compile_dataframe,
    compile_python_udf_registration,
)
from fabric.spark.livy.connect.errors import (
    FabricAuthenticationError,
    FabricPythonError,
    FabricResultError,
    FabricSparkError,
    FabricTimeoutError,
    FabricUnknownOutcomeError,
    UnsupportedOperationError,
)
from fabric.spark.livy.connect.lifecycle import compile_lifecycle_sql, compile_view_command
from fabric.spark.livy.connect.materialized_views import compile_materialized_view_sql
from fabric.spark.livy.connect.ml import MlHelper, compile_ml_helper, ml_helper_result
from fabric.spark.livy.connect.passthrough import compile_passthrough_sql
from fabric.spark.livy.connect.query import (
    is_sql_write_candidate,
    query_from_relation,
    validate_read_query,
)
from fabric.spark.livy.connect.remote_state import (
    RemoteObject,
    RemoteState,
    storage_tuple,
    validate_protocol,
)
from fabric.spark.livy.connect.results import DataFrameResult, parse_schema
from fabric.spark.livy.connect.runtime_config import (
    MUTABLE_SQL_CONFIG_KEYS,
    validate_config_updates,
)
from fabric.spark.livy.connect.writes import CompiledWrite, compile_write, validate_sql_write

_RESULT_CONFIG_KEYS = {
    "spark.sql.execution.arrow.pyspark.selfDestruct.enabled",
    "spark.sql.execution.pyspark.binaryAsBytes",
    "spark.sql.session.timeZone",
    "spark.sql.execution.pandas.structHandlingMode",
    "spark.sql.repl.eagerEval.enabled",
    "spark.sql.repl.eagerEval.maxNumRows",
    "spark.sql.repl.eagerEval.truncate",
    "spark.sql.timestampType",
    "spark.sql.session.localRelationCacheThreshold",
    "spark.sql.session.localRelationChunkSizeRows",
    "spark.sql.session.localRelationChunkSizeBytes",
    "spark.sql.session.localRelationBatchOfChunksSizeBytes",
    "spark.sql.execution.pandas.convertToArrowArraySafely",
    "spark.sql.execution.pandas.inferPandasDictAsMap",
    "spark.sql.pyspark.inferNestedDictAsStruct.enabled",
    "spark.sql.pyspark.legacy.inferArrayTypeFromFirstElement.enabled",
    "spark.sql.pyspark.legacy.inferMapTypeFromFirstPair.enabled",
    "spark.sql.execution.arrow.useLargeVarTypes",
    "spark.python.sql.dataFrameDebugging.enabled",
    "spark.connect.session.planCompression.threshold",
    "spark.connect.session.planCompression.defaultAlgorithm",
}


class PreviewBackend(Protocol):
    def register_python_function(self, name: str, plan: DataFramePreview) -> None: ...

    def execute_ml_helper(self, plan: MlHelper) -> str: ...

    def remote_state(
        self, action: str, obj: RemoteObject, plan: DataFramePreview | None = None, *,
        level: tuple[bool, bool, bool, bool, int] | None = None,
        blocking: bool = False, local: bool = False, eager: bool = True,
    ) -> tuple[bool, bool, bool, bool, int] | None: ...

    def execute_write(self, command: CompiledWrite) -> None: ...

    def execute_sql_write(self, query: str) -> DataFrameResult: ...

    def parse_ddl(self, ddl: str) -> DataType: ...

    def show_sql(self, query: str, n: int, truncate: int, vertical: bool) -> str: ...

    def show_dataframe(
        self, plan: DataFramePreview, n: int, truncate: int, vertical: bool,
    ) -> str: ...

    def collect_dataframe(self, plan: DataFramePreview) -> DataFrameResult: ...

    def collect_catalog(self, plan: CatalogPlan) -> DataFrameResult: ...

    def analyze_dataframe(
        self, plan: DataFramePreview, kind: str, mode: str = "simple", *,
        level: int | None = None,
    ) -> str: ...

    def get_configs(
        self, items: tuple[tuple[str, str | None], ...], *, use_defaults: bool = False,
    ) -> tuple[str | None, ...]: ...

    def update_configs(self, items: tuple[tuple[str, str | None], ...]) -> None: ...

    def modifiable_configs(self, keys: tuple[str, ...]) -> tuple[str, ...]: ...

    def close(self) -> None: ...


@dataclass
class _Operation:
    digest: bytes
    ready: threading.Event = field(default_factory=threading.Event)
    responses: tuple[pb.ExecutePlanResponse, ...] = ()
    error: tuple[grpc.StatusCode, str] | None = None
    released: bool = False
    released_until: str = ""


def _failure(error: FabricSparkError) -> tuple[grpc.StatusCode, str]:
    if isinstance(error, FabricPythonError):
        return grpc.StatusCode.FAILED_PRECONDITION, str(error)
    if isinstance(error, UnsupportedOperationError):
        return grpc.StatusCode.UNIMPLEMENTED, str(error)
    if isinstance(error, FabricAuthenticationError):
        return grpc.StatusCode.UNAUTHENTICATED, str(error)
    if isinstance(error, FabricTimeoutError):
        return grpc.StatusCode.DEADLINE_EXCEEDED, str(error)
    if isinstance(error, FabricResultError):
        return grpc.StatusCode.DATA_LOSS, str(error)
    if isinstance(error, FabricUnknownOutcomeError):
        return grpc.StatusCode.FAILED_PRECONDITION, str(error)
    return grpc.StatusCode.INTERNAL, str(error)


class _Service(rpc.SparkConnectServiceServicer):
    def __init__(
        self, backend: PreviewBackend, config: FabricConfig, token: str,
        adapter_log: AdapterLog,
    ) -> None:
        self.backend = backend
        self.adapter_log = adapter_log
        self.config = config
        self.default_schema = config.default_schema
        self.token = token
        self.server_session_id = str(uuid4())
        self.session_id: str | None = None
        self.released = False
        self.operations: dict[str, _Operation] = {}
        self.lock = threading.RLock()
        self.execution_lock = threading.Lock()
        self.remote = RemoteState(config.max_remote_objects, config.max_remote_plan_bytes)
        self.registered_python_udfs: set[str] = set()

    def _check(
        self,
        context: grpc.ServicerContext,
        session_id: str,
        observed_id: str,
        *,
        allow_released: bool = False,
    ) -> None:
        supplied = dict(context.invocation_metadata()).get("authorization", "")
        if not isinstance(supplied, str) or not secrets.compare_digest(
            supplied, f"Bearer {self.token}"
        ):
            context.abort(grpc.StatusCode.UNAUTHENTICATED, "Invalid local bridge credential.")
        with self.lock:
            if not session_id:
                context.abort(grpc.StatusCode.INVALID_ARGUMENT, "A session ID is required.")
            if self.session_id is None:
                self.session_id = session_id
            if self.session_id != session_id:
                context.abort(
                    grpc.StatusCode.PERMISSION_DENIED,
                    "This bridge belongs to a different application session.",
                )
            if observed_id and observed_id != self.server_session_id:
                context.abort(grpc.StatusCode.FAILED_PRECONDITION, "Session identity has changed.")
            if self.released and not allow_released:
                context.abort(grpc.StatusCode.FAILED_PRECONDITION, "The session is closed.")

    def _response(self, operation_id: str) -> pb.ExecutePlanResponse:
        assert self.session_id is not None
        return pb.ExecutePlanResponse(
            session_id=self.session_id,
            server_side_session_id=self.server_session_id,
            operation_id=operation_id,
            response_id=str(uuid4()),
        )

    def _compile(self, relation: Relation) -> DataFramePreview:
        return compile_dataframe(
            self.remote.resolve(relation), max_local_rows=self.config.max_local_rows,
            max_local_bytes=self.config.max_local_bytes,
            remote_relations=self.remote.variables,
            allow_python_udfs=self.config.allow_python_udfs,
            max_python_udf_bytes=self.config.max_python_udf_bytes,
            registered_python_udfs=frozenset(self.registered_python_udfs),
        )

    def _execute(self, request: pb.ExecutePlanRequest) -> tuple[pb.ExecutePlanResponse, ...]:
        response = self._response(request.operation_id)
        obj: RemoteObject | None
        kind = request.plan.WhichOneof("op_type")
        if kind == "command":
            known = pb.Plan()
            known.CopyFrom(request.plan)
            known.DiscardUnknownFields()
            if known.SerializeToString(deterministic=True) != request.plan.SerializeToString(
                deterministic=True,
            ):
                raise UnsupportedOperationError("Unknown fields in the command protocol version.")
        command_kind = (
            request.plan.command.WhichOneof("command_type") if kind == "command" else None
        )
        if command_kind in {"checkpoint_command", "remove_cached_remote_relation_command"}:
            validate_protocol(request)
        if command_kind == "register_function":
            registration = compile_python_udf_registration(
                request.plan.command, allow_python_udfs=self.config.allow_python_udfs,
                max_python_udf_bytes=self.config.max_python_udf_bytes,
            )
            name = request.plan.command.register_function.function_name
            if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,127}", name):
                raise UnsupportedOperationError(
                    "Registered Python functions require an unqualified identifier "
                    "of at most 128 ASCII characters."
                )
            if (
                name.lower() not in self.registered_python_udfs
                and len(self.registered_python_udfs) >= self.config.max_remote_objects
            ):
                raise UnsupportedOperationError("The owned Python function limit was reached.")
            self.backend.register_python_function(name, registration)
            self.registered_python_udfs.add(name.lower())
        elif command_kind == "ml_command":
            helper = compile_ml_helper(request.plan.command.ml_command)
            text = self.backend.execute_ml_helper(helper)
            if (
                not isinstance(text, str)
                or len(text.encode("utf-8")) > self.config.max_result_bytes
            ):
                raise FabricResultError("The ML helper result exceeds the configured byte limit.")
            response.ml_command_result.param.CopyFrom(ml_helper_result(helper, text))
        elif command_kind == "checkpoint_command":
            command = request.plan.command.checkpoint_command
            if not command.HasField("relation"):
                raise UnsupportedOperationError("Checkpoint requires an input relation.")
            level = (
                storage_tuple(command.storage_level) if command.HasField("storage_level") else None
            )
            if level is not None and not command.local:
                raise UnsupportedOperationError("Storage levels apply only to local checkpoints.")
            if not command.local:
                if self.config.checkpoint_storage_root is None:
                    raise UnsupportedOperationError(
                        "Durable checkpoint requires an explicit checkpoint_storage_root."
                    )
                if self.config.high_concurrency:
                    raise UnsupportedOperationError(
                        "Durable checkpoint is unsupported in HC: shared checkpoint "
                        "directory mutation is forbidden. Use localCheckpoint()."
                    )
            compiled = self._compile(command.relation)
            obj = self.remote.reserve(command.relation, checkpoint=True, local=command.local)
            self.backend.remote_state(
                "checkpoint", obj, compiled, local=command.local, eager=command.eager, level=level,
            )
            self.remote.confirm(obj)
            response.checkpoint_command_result.relation.relation_id = obj.handle
        elif command_kind == "remove_cached_remote_relation_command":
            relation = Relation()
            relation.cached_remote_relation.CopyFrom(
                request.plan.command.remove_cached_remote_relation_command.relation
            )
            obj = self.remote.find(relation)
            assert obj is not None
            self.remote.pending.add(obj.handle)
            self.backend.remote_state("remove", obj, blocking=True)
            self.remote.objects.pop(obj.handle)
            self.remote.pending.discard(obj.handle)
        elif command_kind == "sql_command":
            command = request.plan.command.sql_command
            if not command.HasField("input") or any(
                field.name != "input" and bool(value) for field, value in command.ListFields()
            ):
                raise UnsupportedOperationError("Only non-parameterized SQL is supported.")
            if command.input.WhichOneof("rel_type") != "sql" or any(
                field.name != "query" for field, _ in command.input.sql.ListFields()
            ):
                raise UnsupportedOperationError("Only non-parameterized SQL is supported.")
            query = command.input.sql.query
            try:
                validate_read_query(query)
            except UnsupportedOperationError as read_error:
                namespace = compile_namespace_sql(query)
                if namespace is not None:
                    result = self.backend.collect_catalog(namespace)
                    if namespace.database is not None:
                        self.default_schema = namespace.database
                else:
                    plan: CatalogPlan | None = None
                    write_query: str | None = None
                    # Only local validation may fall back to pass-through; execution
                    # happens once below, so a failed write is never replayed. With
                    # the sql_passthrough opt-in, MLV statements the grammar rejects
                    # fall back too; otherwise every rejection here is final.
                    try:
                        lifecycle = compile_lifecycle_sql(query)
                        if lifecycle is None:
                            lifecycle = compile_materialized_view_sql(query)
                        if lifecycle is not None:
                            plan = CatalogPlan(
                                lifecycle.statements, lifecycle.result,
                                apply_default_schema=True, write=True,
                            )
                        else:
                            if not is_sql_write_candidate(query):
                                raise read_error
                            validate_sql_write(query)
                            write_query = query
                    except UnsupportedOperationError:
                        if not self.config.sql_passthrough:
                            raise
                        plan = compile_passthrough_sql(query)
                    if write_query is not None:
                        result = self.backend.execute_sql_write(write_query)
                    else:
                        assert plan is not None
                        result = self.backend.collect_catalog(plan)
                if (
                    not 0 <= result.row_count <= self.config.max_result_rows
                    or len(result.arrow) > self.config.max_result_bytes
                ):
                    raise FabricResultError("The SQL command result exceeds the configured bounds.")
                relation = response.sql_command_result.relation.local_relation
                relation.data = result.arrow
                relation.schema = result.schema.json()
            else:
                response.sql_command_result.relation.CopyFrom(command.input)
        elif kind == "command":
            command = type(request.plan.command)()
            command.CopyFrom(request.plan.command)
            if command_kind in {
                "write_operation", "write_operation_v2", "create_dataframe_view",
            }:
                source = getattr(command, command_kind).input
                source.CopyFrom(self.remote.resolve(source))
            write = compile_view_command(
                command, max_local_rows=self.config.max_local_rows,
                max_local_bytes=self.config.max_local_bytes,
                remote_relations=self.remote.variables,
                allow_python_udfs=self.config.allow_python_udfs,
                max_python_udf_bytes=self.config.max_python_udf_bytes,
                registered_python_udfs=frozenset(self.registered_python_udfs),
            )
            if write is None:
                write = compile_write(
                    command, max_local_rows=self.config.max_local_rows,
                    max_local_bytes=self.config.max_local_bytes,
                    remote_relations=self.remote.variables,
                    allow_python_udfs=self.config.allow_python_udfs,
                    max_python_udf_bytes=self.config.max_python_udf_bytes,
                    registered_python_udfs=frozenset(self.registered_python_udfs),
                )
            self.backend.execute_write(write)
        elif kind == "root" and request.plan.root.WhichOneof("rel_type") == "show_string":
            show = request.plan.root.show_string
            if show.num_rows < 0 or show.num_rows > self.config.max_display_rows:
                raise UnsupportedOperationError(
                    f"show() requires between 0 and {self.config.max_display_rows} rows."
                )
            if not 0 <= show.truncate <= self.config.max_display_bytes:
                raise UnsupportedOperationError("show() truncation exceeds the configured bounds.")
            if (
                show.input.WhichOneof("rel_type") == "sql"
                and self.remote.find(show.input) is None
            ):
                text = self.backend.show_sql(
                    query_from_relation(show.input), show.num_rows, show.truncate, show.vertical,
                )
            else:
                text = self.backend.show_dataframe(
                    self._compile(show.input), show.num_rows, show.truncate, show.vertical,
                )
            if len(text.encode("utf-8")) > self.config.max_display_bytes:
                raise FabricResultError("The formatted preview exceeds the configured byte limit.")
            schema = pa.schema([pa.field("show_string", pa.string(), nullable=False)])
            table = pa.Table.from_arrays([pa.array([text], type=pa.string())], schema=schema)
            sink = pa.BufferOutputStream()
            with pa.ipc.new_stream(sink, schema) as writer:
                writer.write_table(table)
            response.arrow_batch.data = sink.getvalue().to_pybytes()
            response.arrow_batch.row_count = 1
            response.arrow_batch.start_offset = 0
            field = response.schema.struct.fields.add(name="show_string", nullable=False)
            field.data_type.string.SetInParent()
        elif kind == "root":
            if request.plan.root.WhichOneof("rel_type") == "catalog":
                plan = compile_catalog(
                    request.plan.root, default_schema=self.default_schema,
                    max_rows=self.config.max_result_rows,
                )
                result = self.backend.collect_catalog(plan)
                if plan.database is not None:
                    self.default_schema = plan.database
            else:
                result = self.backend.collect_dataframe(self._compile(request.plan.root))
            if (
                not 0 <= result.row_count <= self.config.max_result_rows
                or len(result.arrow) > self.config.max_result_bytes
            ):
                raise FabricResultError("The typed result exceeds the configured bounds.")
            response.schema.CopyFrom(pyspark_types_to_proto_types(result.schema))
            # Spark 4.1 expects one record batch per Arrow response, not a multi-batch stream.
            with pa.ipc.open_stream(result.arrow) as reader:
                table = reader.read_all().combine_chunks()
            if table.num_rows != result.row_count:
                raise FabricResultError("The typed result row count does not match its Arrow data.")
            batches = table.to_batches()
            if len(batches) > 1:
                raise FabricResultError("The typed result cannot fit in one Arrow record batch.")
            batch = batches[0] if batches else pa.RecordBatch.from_arrays(
                [pa.array([], type=field.type) for field in table.schema], schema=table.schema,
            )
            sink = pa.BufferOutputStream()
            with pa.ipc.new_stream(sink, table.schema) as writer:
                writer.write_batch(batch)
            response.arrow_batch.data = sink.getvalue().to_pybytes()
            if len(response.arrow_batch.data) > self.config.max_result_bytes:
                raise FabricResultError("The typed result exceeds the configured bounds.")
            response.arrow_batch.row_count = result.row_count
            response.arrow_batch.start_offset = 0
        else:
            raise UnsupportedOperationError(
                "Only supported SQL and batch DataFrame operations are available; "
                "this command is not implemented."
            )
        complete = self._response(request.operation_id)
        complete.result_complete.SetInParent()
        return response, complete

    def _stream(
        self, operation: _Operation, context: grpc.ServicerContext, last_response_id: str = ""
    ) -> Iterator[pb.ExecutePlanResponse]:
        while not operation.ready.wait(0.1):
            if not context.is_active():
                return
        with self.lock:
            if operation.released:
                context.abort(grpc.StatusCode.NOT_FOUND, "The retained result was released.")
            if operation.error is not None:
                context.abort(*operation.error)
            responses = operation.responses
        start = 0
        if last_response_id and last_response_id != operation.released_until:
            for index, response in enumerate(responses):
                if response.response_id == last_response_id:
                    start = index + 1
                    break
            else:
                context.abort(grpc.StatusCode.NOT_FOUND, "The response position is not retained.")
        yield from responses[start:]

    def ExecutePlan(
        self, request: pb.ExecutePlanRequest, context: grpc.ServicerContext
    ) -> Iterator[pb.ExecutePlanResponse]:
        self._check(context, request.session_id, request.client_observed_server_side_session_id)
        finalizer = False
        if not request.operation_id:
            if (
                request.plan.WhichOneof("op_type") == "command"
                and request.plan.command.WhichOneof("command_type")
                == "remove_cached_remote_relation_command"
            ):
                finalizer = True
                # The pinned client's destructor bypasses execute_command metadata.
                # A stable ID makes its retry an acknowledgement replay, not a second drop.
                request.operation_id = str(UUID(bytes=hashlib.sha256(
                    request.plan.SerializeToString(deterministic=True)
                ).digest()[:16]))
            else:
                context.abort(grpc.StatusCode.INVALID_ARGUMENT, "An operation ID is required.")
        digest = hashlib.sha256(request.plan.SerializeToString(deterministic=True)).digest()
        with self.lock:
            operation = self.operations.get(request.operation_id)
            owner = operation is None
            if operation is None:
                if len(self.operations) >= 4096:
                    context.abort(
                        grpc.StatusCode.RESOURCE_EXHAUSTED,
                        "MVP session operation limit reached; close it and create a new session.",
                    )
                retained = sum(
                    response.ByteSize()
                    for item in self.operations.values()
                    for response in item.responses
                )
                if retained >= 4 * (
                    max(self.config.max_display_bytes, self.config.max_result_bytes) + 256_000
                ):
                    context.abort(
                        grpc.StatusCode.RESOURCE_EXHAUSTED,
                        "Release retained results before starting another operation.",
                    )
                operation = _Operation(digest)
                self.operations[request.operation_id] = operation
            elif operation.digest != digest:
                context.abort(
                    grpc.StatusCode.INVALID_ARGUMENT, "Operation ID reused with new work."
                )
        assert operation is not None
        if owner:
            if not self.execution_lock.acquire(blocking=False):
                operation.error = (
                    grpc.StatusCode.RESOURCE_EXHAUSTED,
                    "Concurrent execution on one MVP session is not supported.",
                )
                operation.ready.set()
            else:
                try:
                    if self.released:
                        raise UnsupportedOperationError("The session is closed.")
                    with self.adapter_log.operation(request.session_id, request.operation_id):
                        self.adapter_log.logical_plan(request.plan)
                        responses = self._execute(request)
                    with self.lock:
                        if not operation.released:
                            operation.responses = responses
                except FabricSparkError as error:
                    operation.error = _failure(error)
                except Exception:
                    operation.error = (
                        grpc.StatusCode.INTERNAL,
                        "Local execution failed; the operation will not be repeated.",
                    )
                finally:
                    if not operation.responses and operation.error is None:
                        operation.error = (
                            grpc.StatusCode.INTERNAL,
                            "Local execution failed; the operation will not be repeated.",
                        )
                    operation.ready.set()
                    self.execution_lock.release()
        if finalizer:
            for response in self._stream(operation, context):
                yield response
                return
        else:
            yield from self._stream(operation, context)

    @contextmanager
    def _backend_operation(self, plan: pb.Plan | None = None) -> Iterator[None]:
        assert self.session_id is not None
        if not self.execution_lock.acquire(blocking=False):
            raise UnsupportedOperationError("Concurrent operations on one session are unsupported.")
        try:
            if self.released:
                raise UnsupportedOperationError("The session is closed.")
            with self.adapter_log.operation(self.session_id, str(uuid4())):
                if plan is not None:
                    self.adapter_log.logical_plan(plan)
                yield
        finally:
            self.execution_lock.release()

    def AnalyzePlan(
        self, request: pb.AnalyzePlanRequest, context: grpc.ServicerContext,
    ) -> pb.AnalyzePlanResponse:
        self._check(context, request.session_id, request.client_observed_server_side_session_id)
        try:
            return self._analyze(request)
        except FabricSparkError as error:
            context.abort(*_failure(error))
            raise
        except Exception:
            context.abort(grpc.StatusCode.INTERNAL, "Local analysis failed.")
            raise

    def _analyze(self, request: pb.AnalyzePlanRequest) -> pb.AnalyzePlanResponse:
        kind = request.WhichOneof("analyze")
        if kind in {"persist", "unpersist", "get_storage_level"}:
            validate_protocol(request)
            if self.config.high_concurrency:
                raise UnsupportedOperationError(
                    "Cache/persist/unpersist and storage-level analysis are classic-session-only; "
                    "HC uses shared Spark cache state."
                )
            options = getattr(request, kind)
            if not options.HasField("relation"):
                raise UnsupportedOperationError("Remote-state analysis requires a relation.")
            level = None
            if kind == "persist":
                level = (
                    storage_tuple(options.storage_level)
                    if options.HasField("storage_level") else (True, True, False, True, 1)
                )
            response = pb.AnalyzePlanResponse(
                session_id=request.session_id, server_side_session_id=self.server_session_id,
            )
            with self._backend_operation():
                compiled = self._compile(options.relation)
                obj = self.remote.find(options.relation)
                if kind == "persist":
                    if obj is None:
                        obj = self.remote.reserve(options.relation)
                    self.remote.pending.add(obj.handle)
                    self.backend.remote_state("persist", obj, compiled, level=level)
                    self.remote.confirm(obj)
                    response.persist.SetInParent()
                elif kind == "unpersist":
                    if obj is not None:
                        self.remote.pending.add(obj.handle)
                        if obj.checkpoint:
                            self.backend.remote_state("unpersist", obj, blocking=options.blocking)
                            self.remote.confirm(obj)
                        else:
                            self.backend.remote_state("remove", obj, blocking=options.blocking)
                            self.remote.objects.pop(obj.handle)
                            self.remote.pending.discard(obj.handle)
                    response.unpersist.SetInParent()
                else:
                    actual = (
                        self.backend.remote_state("storage", obj)
                        if obj is not None else (False, False, False, False, 1)
                    )
                    if actual is None:
                        raise FabricResultError("Missing remote storage level.")
                    response.get_storage_level.storage_level.CopyFrom(StorageLevel(
                        use_disk=actual[0], use_memory=actual[1], use_off_heap=actual[2],
                        deserialized=actual[3], replication=actual[4],
                    ))
            return response
        if kind == "ddl_parse":
            with self._backend_operation():
                data_type = self.backend.parse_ddl(request.ddl_parse.ddl_string)
            response = pb.AnalyzePlanResponse(
                session_id=request.session_id, server_side_session_id=self.server_session_id,
            )
            response.ddl_parse.parsed.CopyFrom(pyspark_types_to_proto_types(data_type))
            return response
        if kind not in {
            "schema", "explain", "tree_string", "is_local", "is_streaming",
            "input_files", "spark_version",
        }:
            raise UnsupportedOperationError(f"Analysis request {kind!r} is not implemented.")
        options = getattr(request, kind)
        if kind == "spark_version":
            plan = pb.Plan()
            plan.root.sql.query = "SELECT 1"
        else:
            plan = options.plan
            if plan.WhichOneof("op_type") != "root":
                raise UnsupportedOperationError("Analysis requires a read-only DataFrame plan.")
        mode = "simple"
        if kind == "explain":
            modes = {1: "simple", 2: "extended", 3: "codegen", 4: "cost", 5: "formatted"}
            if options.explain_mode not in modes:
                raise UnsupportedOperationError("An explicit supported explain mode is required.")
            mode = modes[options.explain_mode]
        level = None
        if kind == "tree_string" and options.HasField("level"):
            level = options.level
            if level < 0:
                raise UnsupportedOperationError("Schema tree depth must be non-negative.")
        with self._backend_operation(plan):
            compiled = self._compile(plan.root)
            text = self.backend.analyze_dataframe(compiled, kind, mode, level=level)
        if len(text.encode("utf-8")) > self.config.max_result_bytes:
            raise FabricResultError("Analysis output exceeds the configured byte limit.")
        response = pb.AnalyzePlanResponse(
            session_id=request.session_id, server_side_session_id=self.server_session_id,
        )
        if kind == "schema":
            response.schema.schema.CopyFrom(pyspark_types_to_proto_types(parse_schema(text)))
        elif kind == "explain":
            response.explain.explain_string = text
        elif kind == "tree_string":
            response.tree_string.tree_string = text
        elif kind == "spark_version":
            response.spark_version.version = text
        else:
            try:
                value = json.loads(text)
            except (ValueError, RecursionError):
                raise FabricResultError("Invalid analysis response encoding.") from None
            if kind in {"is_local", "is_streaming"}:
                if type(value) is not bool:
                    raise FabricResultError("Invalid boolean analysis response.")
                setattr(getattr(response, kind), kind, value)
            else:
                if not isinstance(value, list) or any(not isinstance(v, str) for v in value):
                    raise FabricResultError("Invalid input-files analysis response.")
                response.input_files.files.extend(value)
        return response

    def Config(
        self, request: pb.ConfigRequest, context: grpc.ServicerContext,
    ) -> pb.ConfigResponse:
        self._check(context, request.session_id, request.client_observed_server_side_session_id)
        try:
            known = pb.ConfigRequest()
            known.CopyFrom(request)
            known.DiscardUnknownFields()
            if known.SerializeToString(deterministic=True) != request.SerializeToString(
                deterministic=True,
            ):
                raise UnsupportedOperationError("Unknown fields in the configuration protocol.")
            kind = request.operation.WhichOneof("op_type")
            if kind in {"set", "unset", "is_modifiable"}:
                operation = getattr(request.operation, kind)
                if kind == "set":
                    if operation.HasField("silent") and operation.silent:
                        raise UnsupportedOperationError(
                            "Silent configuration updates are unsupported."
                        )
                    if any(not pair.HasField("value") for pair in operation.pairs):
                        raise UnsupportedOperationError("Configuration set requires values.")
                    updates = tuple((pair.key, pair.value) for pair in operation.pairs)
                else:
                    updates = tuple((key, None) for key in operation.keys)
                validate_config_updates(updates)
                response = pb.ConfigResponse(
                    session_id=request.session_id, server_side_session_id=self.server_session_id,
                )
                with self._backend_operation():
                    if kind == "is_modifiable":
                        modifiable = self.backend.modifiable_configs(
                            tuple(key for key, _ in updates),
                        )
                        if len(modifiable) != len(updates) or any(
                            value not in {"true", "false"} for value in modifiable
                        ):
                            raise FabricResultError("Invalid configuration modifiability response.")
                        for (key, _), modifiable_value in zip(updates, modifiable, strict=True):
                            response.pairs.add(key=key, value=modifiable_value)
                    else:
                        self.backend.update_configs(updates)
                return response
            if kind == "get":
                items = tuple((key, None) for key in getattr(request.operation, kind).keys)
            elif kind == "get_with_default":
                items = tuple(
                    (pair.key, pair.value if pair.HasField("value") else None)
                    for pair in request.operation.get_with_default.pairs
                )
            else:
                raise UnsupportedOperationError(
                    "Only allowlisted configuration get/set/unset/isModifiable requests "
                    "are supported."
                )
            python_key = "spark.sql.execution.pythonUDF.arrow.enabled"
            if not self.config.allow_python_udfs and any(key == python_key for key, _ in items):
                raise UnsupportedOperationError(
                    "Python UDFs are unsupported by the Fabric adapter. Active-session "
                    "discovery does not enable UDF execution."
                )
            if len(items) > 64 or any(
                key not in (
                    _RESULT_CONFIG_KEYS | MUTABLE_SQL_CONFIG_KEYS
                    | ({python_key} if self.config.allow_python_udfs else set())
                ) for key, _ in items
            ):
                raise UnsupportedOperationError(
                    "Only allowlisted SQL and result-conversion settings can be read."
                )
            cache_key = "spark.sql.session.localRelationCacheThreshold"
            debug_key = "spark.python.sql.dataFrameDebugging.enabled"
            local_values = {
                cache_key: str(2**63 - 1), debug_key: "false",
                "spark.connect.session.planCompression.threshold": "-1",
                "spark.connect.session.planCompression.defaultAlgorithm": "NONE",
            }
            remote_items = tuple(item for item in items if item[0] not in local_values)
            remote_values: tuple[str | None, ...] = ()
            if remote_items:
                with self._backend_operation():
                    remote_values = self.backend.get_configs(
                        remote_items, use_defaults=kind == "get_with_default",
                    )
            if len(remote_values) != len(remote_items):
                raise FabricResultError("The configuration response is incomplete.")
            remote = iter(remote_values)
            # Inline input is bounded independently; artifact uploads are not supported.
            values = tuple(
                local_values[key] if key in local_values else next(remote) for key, _ in items
            )
            if len(values) != len(items):
                raise FabricResultError("The configuration response is incomplete.")
            response = pb.ConfigResponse(
                session_id=request.session_id, server_side_session_id=self.server_session_id,
            )
            for (key, _), value in zip(items, values, strict=True):
                pair = response.pairs.add(key=key)
                if value is not None:
                    pair.value = value
            return response
        except FabricSparkError as error:
            context.abort(*_failure(error))
            raise
        except Exception:
            context.abort(grpc.StatusCode.INTERNAL, "Local configuration request failed.")
            raise

    def ReattachExecute(
        self, request: pb.ReattachExecuteRequest, context: grpc.ServicerContext
    ) -> Iterator[pb.ExecutePlanResponse]:
        self._check(context, request.session_id, request.client_observed_server_side_session_id)
        with self.lock:
            operation = self.operations.get(request.operation_id)
        if operation is None:
            context.abort(grpc.StatusCode.NOT_FOUND, "Operation is not retained; it was not rerun.")
            return
        yield from self._stream(operation, context, request.last_response_id)

    def ReleaseExecute(
        self, request: pb.ReleaseExecuteRequest, context: grpc.ServicerContext
    ) -> pb.ReleaseExecuteResponse:
        """Discard retained or pending results without permitting execution replay."""
        self._check(
            context,
            request.session_id,
            request.client_observed_server_side_session_id,
            allow_released=True,
        )
        with self.lock:
            operation = self.operations.get(request.operation_id)
            if operation is not None:
                if request.HasField("release_all"):
                    operation.responses = ()
                    operation.released = True
                elif operation.ready.is_set() and request.HasField("release_until"):
                    response_id = request.release_until.response_id
                    for index, response in enumerate(operation.responses):
                        if response.response_id == response_id:
                            operation.responses = operation.responses[index + 1 :]
                            operation.released_until = response_id
                            break
        return pb.ReleaseExecuteResponse(
            session_id=request.session_id,
            server_side_session_id=self.server_session_id,
            operation_id=request.operation_id,
        )

    def ReleaseSession(
        self, request: pb.ReleaseSessionRequest, context: grpc.ServicerContext
    ) -> pb.ReleaseSessionResponse:
        self._check(
            context,
            request.session_id,
            "",
            allow_released=True,
        )
        if request.allow_reconnect:
            context.abort(
                grpc.StatusCode.UNIMPLEMENTED,
                "Session reconnection after close is not supported by this MVP.",
            )
        try:
            with self.lock:
                self.released = True
            self.backend.close()
        except FabricSparkError as error:
            context.abort(*_failure(error))
        except Exception:
            context.abort(grpc.StatusCode.INTERNAL, "Local session cleanup failed.")
        with self.lock:
            self.released = True
            self.operations.clear()
        return pb.ReleaseSessionResponse(
            session_id=request.session_id, server_side_session_id=self.server_session_id
        )


class LocalBridge:
    """One authenticated loopback endpoint, owned by exactly one client session."""

    def __init__(
        self, backend: PreviewBackend, config: FabricConfig, *,
        adapter_log: AdapterLog | None = None,
    ) -> None:
        self._executor = ThreadPoolExecutor(max_workers=4, thread_name_prefix="fabric-connect")
        self._server = grpc.server(
            self._executor,
            options=[
                (
                    "grpc.max_receive_message_length",
                    config.max_local_bytes + config.max_python_udf_bytes + 1_048_576,
                ),
                (
                    "grpc.max_send_message_length",
                    max(config.max_display_bytes, config.max_result_bytes) + 1_048_576,
                ),
            ],
        )
        self._token = secrets.token_urlsafe(32)
        self._service = _Service(backend, config, self._token, adapter_log or AdapterLog())
        rpc.add_SparkConnectServiceServicer_to_server(self._service, self._server)
        self._port = self._server.add_secure_port("127.0.0.1:0", grpc.local_server_credentials())
        if self._port == 0:
            self._executor.shutdown(wait=False, cancel_futures=True)
            raise FabricSparkError("Could not bind the local Spark Connect bridge.")
        self._server.start()
        self._closed = False

    @property
    def connection(self) -> str:
        return f"sc://localhost:{self._port}/;token={self._token}"

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._server.stop(grace=0).wait(timeout=5)
        self._executor.shutdown(wait=False, cancel_futures=True)
