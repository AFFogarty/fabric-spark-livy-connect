"""Fabric session initialization around the real Spark Connect client."""

import os
import weakref
from collections.abc import Callable, Iterable, Mapping, Sized
from contextlib import ExitStack
from functools import wraps
from itertools import islice
from pathlib import Path
from types import TracebackType
from typing import Any, NoReturn, Protocol, Self, cast

from pandas import DataFrame as PandasDataFrame
from pyspark.errors import PySparkException
from pyspark.sql.connect.dataframe import DataFrame
from pyspark.sql.connect.observation import Observation
from pyspark.sql.connect.plan import LocalRelation
from pyspark.sql.connect.proto import Command
from pyspark.sql.connect.session import SparkSession
from pyspark.sql.metrics import ExecutionInfo
from pyspark.sql.types import DataType, StructType

from fabric.spark.livy.connect.adapter_logging import AdapterLog
from fabric.spark.livy.connect.auth import create_credential
from fabric.spark.livy.connect.bridge import LocalBridge
from fabric.spark.livy.connect.config import FabricConfig
from fabric.spark.livy.connect.dataframe import compile_dataframe
from fabric.spark.livy.connect.errors import (
    FabricReattachError,
    FabricSparkError,
    UnsupportedOperationError,
)
from fabric.spark.livy.connect.keeper import keeper_credential
from fabric.spark.livy.connect.livy import LivyClient
from fabric.spark.livy.connect.local_data import validate_spark_schema
from fabric.spark.livy.connect.session_reattach import (
    ReattachInfo,
    SlotGuard,
    process_slot_key,
    validate_keep_alive_for,
)


class _ReattachControl(Protocol):
    def detach(self, keep_alive_for: float | None) -> None: ...

    def acknowledge(self) -> ReattachInfo: ...


class _LocalControl:
    def __init__(self, backend: LivyClient, bridge: LocalBridge) -> None:
        self._backend = backend
        self._bridge = bridge

    def detach(self, keep_alive_for: float | None) -> None:
        self._bridge.detach(keep_alive_for)

    def acknowledge(self) -> ReattachInfo:
        return self._backend.acknowledge_reattach()


class FabricSparkSession(SparkSession):
    """A Spark Connect session supporting bounded batch analytics and local data.

    Authentication and the Fabric Livy session are acquired lazily on the first
    supported action or analysis request. Close with stop() or use a with statement.
    Supply authentication settings explicitly; they are not read from the environment.
    Debugger-safe mode runs the bridge in a separate, non-debugged local process.
    Register as the default and thread-local active Connect session when unset.
    Spark SQL outside the validated subset is rejected locally unless
    sql_passthrough=True, which runs it verbatim in Fabric (eagerly, once);
    security-sensitive statement families stay rejected even then.
    allow_pipelines=True accepts Spark Declarative Pipelines (SQL and Python definitions)
    on a dedicated session; see the spark-pipelines command and
    fabric.spark.livy.connect.pipeline_cli.run_pipeline. pipeline_error_detail="full"
    relays Spark's full pipeline error messages, which can include data values and paths.
    allow_fabric_streaming_tables=True lets spark.sql() run Fabric's own streaming-table
    statements (CREATE/REFRESH STREAMING TABLE ... KAFKA_ENDPOINT); they start
    Fabric-managed ingestion jobs that outlive this session and close(), consume capacity
    until dropped, and are not covered by allow_streaming.
    """

    def __init__(
        self,
        *,
        workspace_id: str,
        lakehouse_id: str,
        authentication: str = "azure-cli",
        tenant_id: str | None = None,
        client_id: str | None = None,
        client_secret: str | None = None,
        certificate_path: str | None = None,
        certificate_password: str | None = None,
        send_certificate_chain: bool = False,
        access_token: str | None = None,
        default_schema: str | None = None,
        environment_id: str | None = None,
        livy_session_reuse: bool = False,
        high_concurrency: bool = False,
        session_tag: str | None = None,
        checkpoint_storage_root: str | None = None,
        max_remote_objects: int = 128,
        max_remote_plan_bytes: int = 1_048_576,
        allow_python_udfs: bool = False,
        max_python_udf_bytes: int = 262_144,
        allow_streaming: bool = False,
        allow_pipelines: bool = False,
        pipeline_error_detail: str = "sanitized",
        allow_fabric_streaming_tables: bool = False,
        adapter_log_directory: str | Path | None = None,
        session_timeout: float = 600.0,
        execution_timeout: float = 600.0,
        request_timeout: float = 30.0,
        poll_interval: float = 2.0,
        max_display_rows: int = 1000,
        max_display_bytes: int = 1_000_000,
        max_result_rows: int = 10_000,
        max_result_bytes: int = 1_000_000,
        max_local_rows: int = 10_000,
        max_local_bytes: int = 1_048_576,
        debugger_safe: bool | None = None,
        livy_client: str = "sdk",
        sql_passthrough: bool = False,
        reattach: str = "off",
        reattach_slot: str = "default",
        keepalive_interval: float | None = None,
        detach_on_interrupt: bool = False,
    ) -> None:
        if debugger_safe is None:
            debugger_safe = os.getenv("FABRIC_DEBUGGER_SAFE_MODE", "").strip().lower() == "true"
        if type(debugger_safe) is not bool:
            raise ValueError("debugger_safe must be boolean.")
        config = FabricConfig(
            livy_client=livy_client,
            sql_passthrough=sql_passthrough,
            reattach=reattach,
            reattach_slot=reattach_slot,
            keepalive_interval=keepalive_interval,
            detach_on_interrupt=detach_on_interrupt,
            workspace_id=workspace_id,
            lakehouse_id=lakehouse_id,
            default_schema=default_schema,
            environment_id=environment_id,
            livy_session_reuse=livy_session_reuse,
            high_concurrency=high_concurrency,
            session_tag=session_tag,
            checkpoint_storage_root=checkpoint_storage_root,
            max_remote_objects=max_remote_objects,
            max_remote_plan_bytes=max_remote_plan_bytes,
            allow_python_udfs=allow_python_udfs,
            max_python_udf_bytes=max_python_udf_bytes,
            allow_streaming=allow_streaming,
            allow_pipelines=allow_pipelines,
            pipeline_error_detail=pipeline_error_detail,
            allow_fabric_streaming_tables=allow_fabric_streaming_tables,
            session_timeout=session_timeout,
            execution_timeout=execution_timeout,
            request_timeout=request_timeout,
            poll_interval=poll_interval,
            max_display_rows=max_display_rows,
            max_display_bytes=max_display_bytes,
            max_result_rows=max_result_rows,
            max_result_bytes=max_result_bytes,
            max_local_rows=max_local_rows,
            max_local_bytes=max_local_bytes,
        )
        self._fabric_config = config
        self._fabric_resources: ExitStack | None = None
        self._fabric_check_alive: Callable[[], None] | None = None
        self._fabric_control: _ReattachControl | None = None
        self._fabric_reattach_info: ReattachInfo | None = None
        constructing = True
        with ExitStack() as resources:
            if config.reattach != "off":
                # Refuse a second same-slot client in this process before any helper or lease;
                # in debugger-safe mode the helper's own guard is in another process.
                guard = SlotGuard(process_slot_key(config))
                resources.callback(guard.release)
            if debugger_safe:
                from fabric.spark.livy.connect.process_bridge import (
                    CredentialOptions,
                    ProcessBridge,
                )

                process_bridge = ProcessBridge(
                    config,
                    CredentialOptions(
                        authentication=authentication, tenant_id=tenant_id, client_id=client_id,
                        client_secret=client_secret, certificate_path=certificate_path,
                        certificate_password=certificate_password,
                        send_certificate_chain=send_certificate_chain, access_token=access_token,
                    ),
                    adapter_log_directory=adapter_log_directory,
                )
                resources.callback(process_bridge.close)
                self._fabric_check_alive = process_bridge.check_alive
                connection = process_bridge.connection
                if config.reattach != "off":
                    self._fabric_control = process_bridge
                    self._fabric_reattach_info = process_bridge.reattach_info
                    if self._fabric_reattach_info is not None and (
                        self._fabric_reattach_info.attached
                    ):
                        # A local failure after attaching keeps the session it attached to.
                        resources.callback(
                            lambda: process_bridge.abandon() if constructing else None,
                        )
            else:
                adapter_log = AdapterLog.from_environment(adapter_log_directory)
                credential = create_credential(
                    authentication, tenant_id, client_id,
                    client_secret=client_secret,
                    certificate_path=certificate_path,
                    certificate_password=certificate_password,
                    send_certificate_chain=send_certificate_chain,
                    access_token=access_token,
                )
                resources.callback(credential.close)
                backend = LivyClient(
                    config, credential, scopes=credential.scopes, adapter_log=adapter_log,
                    **({} if config.reattach == "off" else {"keeper": keeper_credential(
                        authentication, tenant_id, client_id, client_secret=client_secret,
                        certificate_path=certificate_path,
                        certificate_password=certificate_password,
                        send_certificate_chain=send_certificate_chain, access_token=access_token,
                    )}),
                )
                resources.callback(backend.close)
                # Tracked sessions attach eagerly, before the bridge serves any RPC.
                snapshot = backend.attach() if config.reattach != "off" else None
                if snapshot is not None and snapshot.info.attached:
                    # A local failure after attaching keeps the session it attached to.
                    resources.callback(
                        lambda: backend.abandon() if constructing else None,
                    )
                bridge = LocalBridge(backend, config, adapter_log=adapter_log, snapshot=snapshot)
                resources.callback(bridge.close)
                connection = bridge.connection
                if snapshot is not None:
                    self._fabric_control = _LocalControl(backend, bridge)
                    self._fabric_reattach_info = snapshot.info
            super().__init__(connection=connection)
            self._bind_checkpoint_session()
            constructing = False
            self._fabric_resources = resources.pop_all()
        # Match the Connect builder: register on the base class, not subclass state.
        SparkSession._set_default_and_active_session(self)

    def _bind_checkpoint_session(self) -> None:
        execute_command = self._client.execute_command
        owner_ref = weakref.ref(self)

        @wraps(execute_command)
        def execute_owned_command(
            command: Command, observations: dict[str, Observation] | None = None,
        ) -> tuple[PandasDataFrame | None, dict[str, Any], ExecutionInfo]:
            if not command.HasField("checkpoint_command"):
                return execute_command(command, observations)
            owner = owner_ref()
            if owner is None:
                raise FabricSparkError("The checkpoint's owning Fabric session is unavailable.")
            # The pinned decoder binds checkpoint results/finalizers to SparkSession.active().
            # Scope this client's decoding to its owner without replacing the global default.
            active = SparkSession._active_session
            had_session = hasattr(active, "session")
            previous = getattr(active, "session", None)
            active.session = owner
            try:
                return execute_command(command, observations)
            finally:
                if had_session:
                    active.session = previous
                else:
                    del active.session

        self._client.execute_command = execute_owned_command  # type: ignore[method-assign]

    def createDataFrame(
        self, data: Any, schema: Any = None, samplingRatio: float | None = None,
        verifySchema: bool | None = None,
    ) -> DataFrame:
        """Use OSS conversion, rejecting excess inline data before any action."""
        config = self._fabric_config
        if isinstance(data, Sized):
            if len(data) > config.max_local_rows:
                raise UnsupportedOperationError(
                    f"Local data exceeds max_local_rows={config.max_local_rows}."
                )
        elif data is not None and not isinstance(data, DataFrame):
            # Bound generators before OSS materializes them for schema inference.
            data = list(islice(data, config.max_local_rows + 1))
            if len(data) > config.max_local_rows:
                raise UnsupportedOperationError(
                    f"Local data exceeds max_local_rows={config.max_local_rows}."
                )
        if isinstance(schema, DataType):
            validate_spark_schema(schema)
        result = cast(
            DataFrame, super().createDataFrame(data, schema, samplingRatio, verifySchema),
        )
        compile_dataframe(
            result._plan.to_proto(self.client).root,
            max_local_rows=config.max_local_rows, max_local_bytes=config.max_local_bytes,
            allow_python_udfs=config.allow_python_udfs,
            max_python_udf_bytes=config.max_python_udf_bytes,
        )
        return result

    def _inferSchemaFromList(
        self, data: Iterable[Any], names: list[str] | None,
        configs: Mapping[str, str | None],
    ) -> StructType:
        schema = super()._inferSchemaFromList(data, names, configs)
        validate_spark_schema(schema)
        return schema

    def _cache_local_relation(
        self, local_relation: LocalRelation, max_chunk_size_rows: int,
        max_chunk_size_bytes: int, max_batch_of_chunks_size_bytes: int,
    ) -> NoReturn:
        raise UnsupportedOperationError(
            "Local data must remain inline; artifact uploads are unsupported."
        )

    def __enter__(self) -> Self:
        return self

    @property
    def reattach_info(self) -> ReattachInfo | None:
        """How this tracked session was obtained; ``None`` with ``reattach='off'``."""
        return self._fabric_reattach_info

    def detach(self, keep_alive_for: float | None = None) -> None:
        """End this client but keep the Livy session and its state for a later reattach.

        Never stops streams, removes owned state or deletes the session. With
        ``keep_alive_for`` seconds (at most 24 hours), a separate keeper process sends
        no-op keepalives until then, consuming capacity while the session stays alive.
        """
        validate_keep_alive_for(keep_alive_for)
        control = self._fabric_control
        if control is None:
            raise FabricReattachError("not_tracked")
        resources = self._fabric_resources
        if resources is None:
            raise FabricReattachError("closed")
        keeper_error: FabricReattachError | None = None
        try:
            control.detach(keep_alive_for)
        except FabricReattachError as error:
            # Only a keeper failure happens after the session was detached.
            if error.reason != "keeper_failed":
                raise
            keeper_error = error
        self._fabric_resources = None
        self._fabric_check_alive = None
        try:
            # Never send the destructive ReleaseSession for a detached session.
            self.release_session_on_close = False
            super().stop()
        finally:
            resources.close()
        if keeper_error is not None:
            raise keeper_error

    def acknowledge_reattach(self) -> None:
        """Clear the fence after checking a destination whose prior outcome is uncertain."""
        control = self._fabric_control
        if control is None:
            raise FabricReattachError("not_tracked")
        if self._fabric_resources is None:
            raise FabricReattachError("closed")
        self._fabric_reattach_info = control.acknowledge()

    def __del__(self) -> None:
        # The inherited finalizer closes the client, which shuts down pyspark-client's
        # process-global release pool and joins its workers. Finalizers can run on any
        # thread, including an in-process bridge thread holding a lock that a release
        # RPC needs, which deadlocks. Cleanup belongs to stop() or the context manager.
        return

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        try:
            config = getattr(self, "_fabric_config", None)
            if (
                config is not None and config.detach_on_interrupt
                and self._fabric_resources is not None
                and isinstance(exc_value, (KeyboardInterrupt, SystemExit))
            ):
                self.detach()
                return
            self.stop()
        except (FabricSparkError, PySparkException) as cleanup_error:
            if exc_value is None:
                raise
            raise BaseExceptionGroup(
                "The operation and session cleanup both failed.",
                [exc_value, cleanup_error],
            ) from None

    def stop(self) -> None:
        resources = self._fabric_resources
        if resources is None:
            return
        self._fabric_resources = None
        check_alive, self._fabric_check_alive = self._fabric_check_alive, None
        try:
            if check_alive is not None:
                check_alive()
            self.client.release_session()
        finally:
            self.release_session_on_close = False
            try:
                super().stop()
            finally:
                resources.close()
