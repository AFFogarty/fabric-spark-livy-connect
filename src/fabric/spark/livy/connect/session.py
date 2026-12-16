"""Fabric session initialization around the real Spark Connect client."""

import os
import weakref
from collections.abc import Callable, Iterable, Mapping, Sized
from contextlib import ExitStack
from functools import wraps
from itertools import islice
from pathlib import Path
from types import TracebackType
from typing import Any, NoReturn, Self, cast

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
from fabric.spark.livy.connect.errors import FabricSparkError, UnsupportedOperationError
from fabric.spark.livy.connect.livy import LivyClient
from fabric.spark.livy.connect.local_data import validate_spark_schema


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
    ) -> None:
        if debugger_safe is None:
            debugger_safe = os.getenv("FABRIC_DEBUGGER_SAFE_MODE", "").strip().lower() == "true"
        if type(debugger_safe) is not bool:
            raise ValueError("debugger_safe must be boolean.")
        config = FabricConfig(
            livy_client=livy_client,
            sql_passthrough=sql_passthrough,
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
        with ExitStack() as resources:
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
                )
                resources.callback(backend.close)
                bridge = LocalBridge(backend, config, adapter_log=adapter_log)
                resources.callback(bridge.close)
                connection = bridge.connection
            super().__init__(connection=connection)
            self._bind_checkpoint_session()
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
