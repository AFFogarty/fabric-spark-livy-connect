import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from uuid import uuid4

import grpc
import pytest
from pyspark.sql.connect.client.core import DefaultChannelBuilder
from pyspark.sql.connect.proto import base_pb2 as pb
from pyspark.sql.connect.proto import base_pb2_grpc as rpc
from pyspark.sql.types import LongType, StructField, StructType
from test_bridge import LAKEHOUSE, WORKSPACE
from test_bridge_analytics import AnalyticsBackend

from fabric.spark.livy.connect import bridge as bridge_module
from fabric.spark.livy.connect.bridge import LocalBridge, _Operation
from fabric.spark.livy.connect.config import FabricConfig
from fabric.spark.livy.connect.dataframe import DataFramePreview
from fabric.spark.livy.connect.errors import (
    FabricAuthenticationError,
    FabricSparkError,
    FabricTimeoutError,
)
from fabric.spark.livy.connect.results import DataFrameResult
from fabric.spark.livy.connect.writes import CompiledWrite


@dataclass
class GapBackend(AnalyticsBackend):
    sql_writes: list[str] = field(default_factory=list)
    write_commands: list[CompiledWrite] = field(default_factory=list)
    parsed_ddls: list[str] = field(default_factory=list)
    sql_write_result: DataFrameResult | None = None
    config_values: tuple[str | None, ...] | None = None
    analysis_results: dict[str, str] = field(default_factory=dict)

    def execute_sql_write(self, query: str) -> DataFrameResult:
        self.sql_writes.append(query)
        if self.sql_write_result is not None:
            return self.sql_write_result
        return DataFrameResult(StructType([StructField("id", LongType())]), b"", 0)

    def execute_write(self, command: CompiledWrite) -> None:
        self.write_commands.append(command)

    def parse_ddl(self, ddl: str) -> LongType:
        self.parsed_ddls.append(ddl)
        return LongType()

    def analyze_dataframe(
        self, plan: DataFramePreview, kind: str, mode: str = "simple", *,
        level: int | None = None,
    ) -> str:
        if kind in self.analysis_results:
            self.analyses.append((kind, mode, level))
            return self.analysis_results[kind]
        return super().analyze_dataframe(plan, kind, mode, level=level)

    def get_configs(
        self, items: tuple[tuple[str, str | None], ...], *, use_defaults: bool = False,
    ) -> tuple[str | None, ...]:
        self.config_calls.append(items)
        self.config_defaults.append(use_defaults)
        if self.config_values is not None:
            return self.config_values
        return super().get_configs(items, use_defaults=use_defaults)

    @property
    def workload_count(self) -> int:
        return (
            len(self.calls)
            + len(self.dataframe_calls)
            + len(self.plans)
            + len(self.analyses)
            + len(self.config_calls)
            + len(self.sql_writes)
            + len(self.write_commands)
            + len(self.parsed_ddls)
        )


@contextmanager
def bridge_stub(
    *,
    backend: GapBackend | None = None,
    config: FabricConfig | None = None,
) -> Iterator[tuple[GapBackend, LocalBridge, rpc.SparkConnectServiceStub, str]]:
    backend = backend or GapBackend()
    bridge = LocalBridge(backend, config or FabricConfig(WORKSPACE, LAKEHOUSE))
    channel = DefaultChannelBuilder(bridge.connection).toChannel()
    try:
        yield backend, bridge, rpc.SparkConnectServiceStub(channel), str(uuid4())
    finally:
        channel.close()
        bridge.close()
        backend.close()


def show_request(session_id: str, *, operation_id: str | None = None) -> pb.ExecutePlanRequest:
    request = pb.ExecutePlanRequest(
        session_id=session_id, operation_id=operation_id or str(uuid4()),
    )
    request.plan.root.show_string.input.sql.query = "SELECT 1"
    request.plan.root.show_string.num_rows = 20
    return request


def command_request(session_id: str, query: str) -> pb.ExecutePlanRequest:
    request = pb.ExecutePlanRequest(session_id=session_id, operation_id=str(uuid4()))
    request.plan.command.sql_command.input.sql.query = query
    return request


def assert_rpc_error(
    call: Callable[[], object], code: grpc.StatusCode, details: str,
) -> grpc.RpcError:
    with pytest.raises(grpc.RpcError) as caught:
        call()
    assert caught.value.code() == code
    assert caught.value.details() == details
    return caught.value


def unknown_varint(field_number: int, value: int) -> bytes:
    output = bytearray()
    for number in ((field_number << 3), value):
        while number > 0x7F:
            output.append((number & 0x7F) | 0x80)
            number >>= 7
        output.append(number)
    return bytes(output)


@pytest.mark.parametrize(
    ("error", "code", "details"),
    [
        (
            FabricAuthenticationError("Fabric credentials were rejected."),
            grpc.StatusCode.UNAUTHENTICATED,
            "Fabric credentials were rejected.",
        ),
        (
            FabricTimeoutError("Fabric execution timed out."),
            grpc.StatusCode.DEADLINE_EXCEEDED,
            "Fabric execution timed out.",
        ),
    ],
)
def test_execute_plan_maps_safe_fabric_errors(
    error: FabricSparkError, code: grpc.StatusCode, details: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with bridge_stub() as (backend, _, stub, session_id):
        calls: list[tuple[object, ...]] = []

        def fail(*args: object) -> str:
            calls.append(args)
            raise error

        monkeypatch.setattr(backend, "show_sql", fail)
        assert_rpc_error(
            lambda: list(stub.ExecutePlan(show_request(session_id), timeout=10)),
            code,
            details,
        )
        assert len(calls) == 1


@pytest.mark.parametrize(
    ("mutate", "code", "details"),
    [
        (
            lambda request: setattr(request, "session_id", ""),
            grpc.StatusCode.INVALID_ARGUMENT,
            "A session ID is required.",
        ),
        (
            lambda request: setattr(
                request, "client_observed_server_side_session_id", "server-changed",
            ),
            grpc.StatusCode.FAILED_PRECONDITION,
            "Session identity has changed.",
        ),
    ],
)
def test_execute_plan_check_rejects_invalid_session_identity(
    mutate: Callable[[pb.ExecutePlanRequest], None],
    code: grpc.StatusCode,
    details: str,
) -> None:
    with bridge_stub() as (backend, _, stub, session_id):
        request = show_request(session_id)
        mutate(request)
        assert_rpc_error(lambda: list(stub.ExecutePlan(request, timeout=10)), code, details)
        assert backend.workload_count == 0


def test_execute_plan_rejects_different_application_session_id() -> None:
    with bridge_stub() as (backend, _, stub, session_id):
        assert list(stub.ExecutePlan(show_request(session_id), timeout=10))
        backend.calls.clear()
        assert_rpc_error(
            lambda: list(stub.ExecutePlan(show_request(str(uuid4())), timeout=10)),
            grpc.StatusCode.PERMISSION_DENIED,
            "This bridge belongs to a different application session.",
        )
        assert backend.workload_count == 0


def test_execute_plan_rejects_closed_session_before_backend() -> None:
    with bridge_stub() as (backend, _, stub, session_id):
        release = pb.ReleaseSessionRequest(session_id=session_id)
        assert stub.ReleaseSession(release, timeout=10).session_id == session_id
        assert backend.closed
        assert_rpc_error(
            lambda: list(stub.ExecutePlan(show_request(session_id), timeout=10)),
            grpc.StatusCode.FAILED_PRECONDITION,
            "The session is closed.",
        )
        assert backend.workload_count == 0


def test_unknown_command_protocol_fields_are_rejected_before_backend() -> None:
    with bridge_stub() as (backend, _, stub, session_id):
        plan = pb.Plan()
        plan.command.sql_command.input.sql.query = "SELECT 1"
        mutated = pb.Plan()
        mutated.ParseFromString(plan.SerializeToString() + unknown_varint(123, 1))
        request = pb.ExecutePlanRequest(session_id=session_id, operation_id=str(uuid4()))
        request.plan.CopyFrom(mutated)
        assert_rpc_error(
            lambda: list(stub.ExecutePlan(request, timeout=10)),
            grpc.StatusCode.UNIMPLEMENTED,
            "Unknown fields in the command protocol version.",
        )
        assert backend.workload_count == 0


@pytest.mark.parametrize(
    ("query", "mutate", "details"),
    [
        (
            "SELECT ?",
            lambda request: setattr(request.plan.command.sql_command.pos_args.add(), "integer", 1),
            "Only non-parameterized SQL is supported.",
        ),
        (
            "INSERT INTO t VALUES (?)",
            lambda request: setattr(
                request.plan.command.sql_command.input.sql.pos_args.add(), "integer", 1,
            ),
            "Only non-parameterized SQL is supported.",
        ),
    ],
)
def test_parameterized_sql_commands_are_rejected_before_backend(
    query: str, mutate: Callable[[pb.ExecutePlanRequest], None], details: str,
) -> None:
    with bridge_stub() as (backend, _, stub, session_id):
        request = command_request(session_id, query)
        mutate(request)
        assert_rpc_error(
            lambda: list(stub.ExecutePlan(request, timeout=10)),
            grpc.StatusCode.UNIMPLEMENTED,
            details,
        )
        assert backend.workload_count == 0


def test_sql_command_result_bounds_are_enforced_after_write() -> None:
    backend = GapBackend()
    backend.sql_write_result = DataFrameResult(
        StructType([StructField("id", LongType())]), b"", 10_001,
    )
    with bridge_stub(backend=backend) as (backend, _, stub, session_id):
        assert_rpc_error(
            lambda: list(
                stub.ExecutePlan(
                    command_request(session_id, "INSERT INTO t VALUES (1)"), timeout=10,
                )
            ),
            grpc.StatusCode.DATA_LOSS,
            "The SQL command result exceeds the configured bounds.",
        )
        assert backend.sql_writes == ["INSERT INTO t VALUES (1)"]


def test_sql_command_arrow_byte_bounds_are_enforced_after_write() -> None:
    backend = GapBackend()
    backend.sql_write_result = DataFrameResult(
        StructType([StructField("id", LongType())]), b"12345", 1,
    )
    config = FabricConfig(WORKSPACE, LAKEHOUSE, max_result_bytes=4)
    with bridge_stub(backend=backend, config=config) as (backend, _, stub, session_id):
        assert_rpc_error(
            lambda: list(
                stub.ExecutePlan(
                    command_request(session_id, "INSERT INTO t VALUES (1)"), timeout=10,
                )
            ),
            grpc.StatusCode.DATA_LOSS,
            "The SQL command result exceeds the configured bounds.",
        )
        assert backend.sql_writes == ["INSERT INTO t VALUES (1)"]


def test_show_truncation_bounds_are_rejected_before_backend() -> None:
    with bridge_stub() as (backend, _, stub, session_id):
        request = show_request(session_id)
        request.plan.root.show_string.truncate = 1_000_001
        assert_rpc_error(
            lambda: list(stub.ExecutePlan(request, timeout=10)),
            grpc.StatusCode.UNIMPLEMENTED,
            "show() truncation exceeds the configured bounds.",
        )
        assert backend.workload_count == 0


def test_negative_show_row_bound_is_rejected_before_backend() -> None:
    with bridge_stub() as (backend, _, stub, session_id):
        request = show_request(session_id)
        request.plan.root.show_string.num_rows = -1
        assert_rpc_error(
            lambda: list(stub.ExecutePlan(request, timeout=10)),
            grpc.StatusCode.UNIMPLEMENTED,
            "show() requires between 0 and 1000 rows.",
        )
        assert backend.workload_count == 0


def test_formatted_preview_byte_limit_is_enforced(monkeypatch: pytest.MonkeyPatch) -> None:
    config = FabricConfig(WORKSPACE, LAKEHOUSE, max_display_bytes=4)
    with bridge_stub(config=config) as (backend, _, stub, session_id):
        monkeypatch.setattr(backend, "show_sql", lambda *args: "12345")
        assert_rpc_error(
            lambda: list(stub.ExecutePlan(show_request(session_id), timeout=10)),
            grpc.StatusCode.DATA_LOSS,
            "The formatted preview exceeds the configured byte limit.",
        )
        assert backend.workload_count == 0


def test_missing_plan_operation_is_rejected_before_backend() -> None:
    with bridge_stub() as (backend, _, stub, session_id):
        request = pb.ExecutePlanRequest(session_id=session_id, operation_id=str(uuid4()))
        assert_rpc_error(
            lambda: list(stub.ExecutePlan(request, timeout=10)),
            grpc.StatusCode.UNIMPLEMENTED,
            "Only supported SQL and batch DataFrame operations are available; "
            "this command is not implemented.",
        )
        assert backend.workload_count == 0


def test_inactive_context_stops_waiting_for_unready_operation() -> None:
    class InactiveContext:
        def is_active(self) -> bool:
            return False

        def abort(self, code: grpc.StatusCode, details: str) -> None:
            raise AssertionError(f"unexpected abort: {code} {details}")

    with bridge_stub() as (_, bridge, _, _):
        operation = _Operation(b"digest")
        assert list(bridge._service._stream(operation, InactiveContext())) == []


def test_execute_plan_requires_operation_id_before_backend() -> None:
    with bridge_stub() as (backend, _, stub, session_id):
        request = show_request(session_id)
        request.operation_id = ""
        assert_rpc_error(
            lambda: list(stub.ExecutePlan(request, timeout=10)),
            grpc.StatusCode.INVALID_ARGUMENT,
            "An operation ID is required.",
        )
        assert backend.workload_count == 0


def test_execute_plan_rejects_session_operation_identity_limit() -> None:
    with bridge_stub() as (backend, bridge, stub, session_id):
        bridge._service.operations = {str(i): _Operation(b"digest") for i in range(4096)}
        assert_rpc_error(
            lambda: list(stub.ExecutePlan(show_request(session_id), timeout=10)),
            grpc.StatusCode.RESOURCE_EXHAUSTED,
            "MVP session operation limit reached; close it and create a new session.",
        )
        assert backend.workload_count == 0


def test_execute_plan_rejects_retained_results_cap_before_backend() -> None:
    config = FabricConfig(WORKSPACE, LAKEHOUSE, max_display_bytes=1, max_result_bytes=1)
    with bridge_stub(config=config) as (backend, bridge, stub, session_id):
        retained = pb.ExecutePlanResponse()
        retained.arrow_batch.data = b"x" * 1_024_005
        bridge._service.operations = {"retained": _Operation(b"digest", responses=(retained,))}
        assert_rpc_error(
            lambda: list(stub.ExecutePlan(show_request(session_id), timeout=10)),
            grpc.StatusCode.RESOURCE_EXHAUSTED,
            "Release retained results before starting another operation.",
        )
        assert backend.workload_count == 0


def test_backend_operation_rejects_concurrent_analysis_before_backend(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with bridge_stub() as (backend, _, stub, session_id):
        started = threading.Event()
        finish = threading.Event()

        def blocked(*args: object) -> str:
            started.set()
            assert finish.wait(10), "test did not release blocked backend"
            return "ok"

        monkeypatch.setattr(backend, "show_sql", blocked)
        execute = threading.Thread(
            target=lambda: list(stub.ExecutePlan(show_request(session_id), timeout=10)),
        )
        execute.start()
        try:
            assert started.wait(10)
            request = pb.AnalyzePlanRequest(session_id=session_id)
            request.schema.plan.root.sql.query = "SELECT 1"
            assert_rpc_error(
                lambda: stub.AnalyzePlan(request, timeout=10),
                grpc.StatusCode.UNIMPLEMENTED,
                "Concurrent operations on one session are unsupported.",
            )
            assert backend.analyses == []
        finally:
            finish.set()
            execute.join(timeout=10)
        assert not execute.is_alive()


@pytest.mark.parametrize(
    ("request_factory", "details"),
    [
        (
            lambda session_id: pb.AnalyzePlanRequest(session_id=session_id),
            "Analysis requires a read-only DataFrame plan.",
        ),
        (
            lambda session_id: pb.AnalyzePlanRequest(session_id=session_id),
            "An explicit supported explain mode is required.",
        ),
        (
            lambda session_id: pb.AnalyzePlanRequest(session_id=session_id),
            "Schema tree depth must be non-negative.",
        ),
    ],
)
def test_analysis_request_validation_rejects_before_backend(
    request_factory: Callable[[str], pb.AnalyzePlanRequest], details: str,
) -> None:
    with bridge_stub() as (backend, _, stub, session_id):
        request = request_factory(session_id)
        if details.startswith("Analysis requires"):
            request.schema.plan.command.sql_command.input.sql.query = "SELECT 1"
        elif details.startswith("An explicit"):
            request.explain.plan.root.sql.query = "SELECT 1"
        else:
            request.tree_string.plan.root.sql.query = "SELECT 1"
            request.tree_string.level = -1
        assert_rpc_error(
            lambda: stub.AnalyzePlan(request, timeout=10),
            grpc.StatusCode.UNIMPLEMENTED,
            details,
        )
        assert backend.workload_count == 0


def test_unknown_analysis_request_is_rejected_before_backend() -> None:
    with bridge_stub() as (backend, _, stub, session_id):
        request = pb.AnalyzePlanRequest(session_id=session_id)
        request.same_semantics.target_plan.root.sql.query = "SELECT 1"
        request.same_semantics.other_plan.root.sql.query = "SELECT 1"
        assert_rpc_error(
            lambda: stub.AnalyzePlan(request, timeout=10),
            grpc.StatusCode.UNIMPLEMENTED,
            "Analysis request 'same_semantics' is not implemented.",
        )
        assert backend.workload_count == 0


def test_analysis_output_byte_limit_is_enforced() -> None:
    config = FabricConfig(WORKSPACE, LAKEHOUSE, max_result_bytes=4)
    backend = GapBackend(analysis_results={"explain": "12345"})
    with bridge_stub(backend=backend, config=config) as (backend, _, stub, session_id):
        request = pb.AnalyzePlanRequest(session_id=session_id)
        request.explain.plan.root.sql.query = "SELECT 1"
        request.explain.explain_mode = pb.AnalyzePlanRequest.Explain.EXPLAIN_MODE_SIMPLE
        assert_rpc_error(
            lambda: stub.AnalyzePlan(request, timeout=10),
            grpc.StatusCode.DATA_LOSS,
            "Analysis output exceeds the configured byte limit.",
        )
        assert backend.analyses == [("explain", "simple", None)]


def test_tree_string_analysis_without_level_uses_default() -> None:
    backend = GapBackend(analysis_results={"tree_string": "root\n"})
    with bridge_stub(backend=backend) as (backend, _, stub, session_id):
        request = pb.AnalyzePlanRequest(session_id=session_id)
        request.tree_string.plan.root.sql.query = "SELECT 1"
        response = stub.AnalyzePlan(request, timeout=10)
        assert response.tree_string.tree_string == "root\n"
        assert backend.analyses == [("tree_string", "simple", None)]


@pytest.mark.parametrize(
    ("kind", "payload", "details"),
    [
        ("input_files", "{", "Invalid analysis response encoding."),
        ("is_local", "null", "Invalid boolean analysis response."),
        ("input_files", "[1]", "Invalid input-files analysis response."),
    ],
)
def test_invalid_analysis_backend_payloads_are_safe_errors(
    kind: str, payload: str, details: str,
) -> None:
    backend = GapBackend(analysis_results={kind: payload})
    with bridge_stub(backend=backend) as (backend, _, stub, session_id):
        request = pb.AnalyzePlanRequest(session_id=session_id)
        getattr(request, kind).plan.root.sql.query = "SELECT 1"
        assert_rpc_error(
            lambda: stub.AnalyzePlan(request, timeout=10),
            grpc.StatusCode.DATA_LOSS,
            details,
        )
        assert backend.analyses == [(kind, "simple", None)]


def test_config_incomplete_remote_response_is_safe_error() -> None:
    backend = GapBackend(config_values=())
    with bridge_stub(backend=backend) as (backend, _, stub, session_id):
        request = pb.ConfigRequest(session_id=session_id)
        request.operation.get.keys.append("spark.sql.session.timeZone")
        assert_rpc_error(
            lambda: stub.Config(request, timeout=10),
            grpc.StatusCode.DATA_LOSS,
            "The configuration response is incomplete.",
        )
        assert backend.config_calls == [((("spark.sql.session.timeZone", None),))]


def test_config_rejects_too_many_allowed_keys_before_backend() -> None:
    with bridge_stub() as (backend, _, stub, session_id):
        request = pb.ConfigRequest(session_id=session_id)
        request.operation.get.keys.extend(["spark.sql.session.timeZone"] * 65)
        assert_rpc_error(
            lambda: stub.Config(request, timeout=10),
            grpc.StatusCode.UNIMPLEMENTED,
            "Only allowlisted SQL and result-conversion settings can be read.",
        )
        assert backend.workload_count == 0


def test_local_relation_cache_threshold_config_is_answered_without_backend() -> None:
    with bridge_stub() as (backend, _, stub, session_id):
        request = pb.ConfigRequest(session_id=session_id)
        request.operation.get.keys.append("spark.sql.session.localRelationCacheThreshold")
        response = stub.Config(request, timeout=10)
        assert [(pair.key, pair.value) for pair in response.pairs] == [
            ("spark.sql.session.localRelationCacheThreshold", str(2**63 - 1)),
        ]
        assert backend.workload_count == 0


def test_reattach_execute_unknown_operation_does_not_rerun() -> None:
    with bridge_stub() as (backend, _, stub, session_id):
        request = pb.ReattachExecuteRequest(session_id=session_id, operation_id=str(uuid4()))
        assert_rpc_error(
            lambda: list(stub.ReattachExecute(request, timeout=10)),
            grpc.StatusCode.NOT_FOUND,
            "Operation is not retained; it was not rerun.",
        )
        assert backend.workload_count == 0


def test_release_execute_unknown_operation_is_noop() -> None:
    with bridge_stub() as (backend, _, stub, session_id):
        request = pb.ReleaseExecuteRequest(session_id=session_id, operation_id=str(uuid4()))
        request.release_all.SetInParent()
        response = stub.ReleaseExecute(request, timeout=10)
        assert response.session_id == session_id
        assert response.operation_id == request.operation_id
        assert backend.workload_count == 0


def test_release_until_unknown_response_keeps_retained_result() -> None:
    with bridge_stub() as (backend, _, stub, session_id):
        request = show_request(session_id)
        responses = list(stub.ExecutePlan(request, timeout=10))
        release = pb.ReleaseExecuteRequest(session_id=session_id, operation_id=request.operation_id)
        release.release_until.response_id = str(uuid4())
        stub.ReleaseExecute(release, timeout=10)
        reattach = pb.ReattachExecuteRequest(
            session_id=session_id, operation_id=request.operation_id,
        )
        assert list(stub.ReattachExecute(reattach, timeout=10)) == responses
        assert len(backend.calls) == 1


def test_release_until_pending_operation_is_noop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with bridge_stub() as (backend, _, stub, session_id):
        started = threading.Event()
        finish = threading.Event()
        responses: list[pb.ExecutePlanResponse] = []
        failure: list[BaseException] = []
        calls: list[tuple[object, ...]] = []

        def blocked(*args: object) -> str:
            calls.append(args)
            started.set()
            assert finish.wait(10), "test did not release blocked backend"
            return "ok"

        def execute() -> None:
            try:
                responses.extend(stub.ExecutePlan(request, timeout=10))
            except BaseException as error:
                failure.append(error)

        monkeypatch.setattr(backend, "show_sql", blocked)
        request = show_request(session_id)
        thread = threading.Thread(target=execute)
        thread.start()
        try:
            assert started.wait(10)
            release = pb.ReleaseExecuteRequest(
                session_id=session_id, operation_id=request.operation_id,
            )
            release.release_until.response_id = str(uuid4())
            stub.ReleaseExecute(release, timeout=10)
        finally:
            finish.set()
            thread.join(timeout=10)
        assert not thread.is_alive()
        if failure:
            raise failure[0]
        reattach = pb.ReattachExecuteRequest(
            session_id=session_id, operation_id=request.operation_id,
        )
        assert list(stub.ReattachExecute(reattach, timeout=10)) == responses
        assert len(calls) == 1


class _StreamContext:
    """A live server context for driving ``_stream`` and RPCs without a channel."""

    def __init__(self, token: str) -> None:
        self.token = token

    def invocation_metadata(self) -> list[tuple[str, str]]:
        return [("authorization", f"Bearer {self.token}")]

    def is_active(self) -> bool:
        return True

    def abort(self, code: grpc.StatusCode, details: str) -> None:
        raise AssertionError(f"{code}: {details}")

    def abort_with_status(self, status: object) -> None:
        raise AssertionError(str(status))


def test_late_release_until_never_skips_responses_of_a_live_stream() -> None:
    """A pipeline run publishes events before completion; a release_until that trims the
    retained responses after completion must not shift the stream's position."""
    with bridge_stub() as (_, bridge, _, session_id):
        service = bridge._service
        context = _StreamContext(service.token)
        operation_id = str(uuid4())
        operation = _Operation(b"start-run")
        service.operations[operation_id] = operation

        def response(name: str) -> pb.ExecutePlanResponse:
            return pb.ExecutePlanResponse(
                session_id=session_id, operation_id=operation_id, response_id=name,
            )

        events = [response(f"e{index}") for index in range(1, 6)]
        with service.lock:
            operation.responses = tuple(events)
        stream = service._stream(operation, context)
        received = [next(stream) for _ in events]
        tail = [response("e6"), response("result"), response("complete")]
        with service.lock:
            operation.responses = (*operation.responses, *tail)
        operation.ready.set()
        # The client acknowledges what it saw before the stream thread resumes.
        release = pb.ReleaseExecuteRequest(session_id=session_id, operation_id=operation_id)
        release.release_until.response_id = "e5"
        service.ReleaseExecute(release, context)  # type: ignore[arg-type]
        received.extend(stream)
        assert [item.response_id for item in received] == [
            "e1", "e2", "e3", "e4", "e5", "e6", "result", "complete",
        ]
        # Reattaching after the release still resumes after the acknowledged response.
        assert [
            item.response_id for item in service._stream(operation, context, "e5")  # type: ignore[arg-type]
        ] == ["e6", "result", "complete"]
        assert [
            item.response_id for item in service._stream(operation, context, "e6")  # type: ignore[arg-type]
        ] == ["result", "complete"]


def test_release_session_allow_reconnect_is_rejected_before_cleanup() -> None:
    with bridge_stub() as (backend, _, stub, session_id):
        request = pb.ReleaseSessionRequest(session_id=session_id, allow_reconnect=True)
        assert_rpc_error(
            lambda: stub.ReleaseSession(request, timeout=10),
            grpc.StatusCode.UNIMPLEMENTED,
            "Session reconnection after close is not supported by this MVP.",
        )
        assert not backend.closed
        assert backend.workload_count == 0


def test_local_bridge_bind_failure_shuts_down_executor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class FakeExecutor:
        def __init__(self) -> None:
            self.shutdown_calls: list[dict[str, bool]] = []

        def shutdown(self, *, wait: bool = True, cancel_futures: bool = False) -> None:
            self.shutdown_calls.append({"wait": wait, "cancel_futures": cancel_futures})

    class FakeServer:
        def add_generic_rpc_handlers(self, handlers: object) -> None:
            self.handlers = handlers

        def add_registered_method_handlers(self, service: str, handlers: object) -> None:
            self.registered_service = service
            self.registered_handlers = handlers

        def add_secure_port(self, address: str, credentials: object) -> int:
            return 0

    executor = FakeExecutor()
    monkeypatch.setattr(bridge_module, "ThreadPoolExecutor", lambda **kwargs: executor)
    monkeypatch.setattr(bridge_module.grpc, "server", lambda *args, **kwargs: FakeServer())

    with pytest.raises(FabricSparkError, match="Could not bind the local Spark Connect bridge."):
        LocalBridge(GapBackend(), FabricConfig(WORKSPACE, LAKEHOUSE))

    assert executor.shutdown_calls == [{"wait": False, "cancel_futures": True}]


def test_local_bridge_close_is_idempotent() -> None:
    backend = GapBackend()
    bridge = LocalBridge(backend, FabricConfig(WORKSPACE, LAKEHOUSE))
    try:
        bridge.close()
        bridge.close()
    finally:
        backend.close()
