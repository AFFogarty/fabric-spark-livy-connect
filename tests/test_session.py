import json
from pathlib import Path
from unittest.mock import Mock

import pytest
from pyspark.errors import PySparkException
from pyspark.sql.connect.dataframe import DataFrame

from fabric.spark.livy.connect import FabricSparkSession
from fabric.spark.livy.connect.errors import FabricLivyError

WORKSPACE = "11111111-1111-4111-8111-111111111111"
LAKEHOUSE = "22222222-2222-4222-8222-222222222222"


@pytest.fixture
def dependencies(monkeypatch: pytest.MonkeyPatch) -> tuple[Mock, Mock]:
    credential = Mock()
    credential.scopes = ("scope",)
    backend = Mock()
    backend.show_sql.return_value = "expected formatted output"
    monkeypatch.setattr(
        "fabric.spark.livy.connect.session.create_credential", Mock(return_value=credential)
    )
    monkeypatch.setattr("fabric.spark.livy.connect.session.LivyClient", Mock(return_value=backend))
    return credential, backend


def test_public_session_executes_sql(
    dependencies: tuple[Mock, Mock], capsys: pytest.CaptureFixture[str]
) -> None:
    credential, backend = dependencies
    with FabricSparkSession(workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE) as spark:
        result = spark.sql("SELECT 1")
        assert isinstance(result, DataFrame)
        result.show(truncate=False)
    assert capsys.readouterr().out == "expected formatted output\n"
    backend.show_sql.assert_called_once_with("SELECT 1", 20, 0, False)
    credential.close.assert_called_once()
    assert backend.close.called
    spark.stop()
    credential.close.assert_called_once()


def test_public_session_forwards_typed_result_limits(
    dependencies: tuple[Mock, Mock], monkeypatch: pytest.MonkeyPatch,
) -> None:
    factory = Mock(return_value=dependencies[1])
    monkeypatch.setattr("fabric.spark.livy.connect.session.LivyClient", factory)
    with FabricSparkSession(
        workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE,
        max_result_rows=27, max_result_bytes=4096,
    ):
        pass
    config = factory.call_args.args[0]
    assert config.max_result_rows == 27
    assert config.max_result_bytes == 4096
    assert config.livy_client == "sdk"
    assert config.max_display_rows == 1000
    assert config.max_display_bytes == 1_000_000


@pytest.mark.parametrize("implementation", ["custom", "sdk"])
def test_public_session_forwards_livy_client(
    dependencies: tuple[Mock, Mock], monkeypatch: pytest.MonkeyPatch, implementation: str,
) -> None:
    factory = Mock(return_value=dependencies[1])
    monkeypatch.setattr("fabric.spark.livy.connect.session.LivyClient", factory)
    with FabricSparkSession(
        workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE, livy_client=implementation,
    ):
        pass
    assert factory.call_args.args[0].livy_client == implementation


@pytest.mark.parametrize("tag", [None, "  Keep Case \t", "\u00e9" * 128])
def test_public_session_forwards_high_concurrency(
    dependencies: tuple[Mock, Mock], monkeypatch: pytest.MonkeyPatch, tag: str | None,
) -> None:
    factory = Mock(return_value=dependencies[1])
    monkeypatch.setattr("fabric.spark.livy.connect.session.LivyClient", factory)
    with FabricSparkSession(
        workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE, high_concurrency=True, session_tag=tag,
    ):
        pass
    config = factory.call_args.args[0]
    assert config.high_concurrency is True
    assert config.session_tag == tag
    assert config.livy_session_reuse is False


@pytest.mark.parametrize(("flag", "override", "conflict"), [
    (None, True, True), ("true", None, False), (" TRUE ", None, False),
    ("true", False, False), ("false", None, False), (None, None, False),
])
def test_high_concurrency_checks_effective_session_reuse(
    dependencies: tuple[Mock, Mock], monkeypatch: pytest.MonkeyPatch,
    flag: str | None, override: bool | None, conflict: bool,
) -> None:
    credential_factory = Mock(return_value=dependencies[0])
    backend_factory = Mock(return_value=dependencies[1])
    monkeypatch.setattr("fabric.spark.livy.connect.session.create_credential", credential_factory)
    monkeypatch.setattr("fabric.spark.livy.connect.session.LivyClient", backend_factory)
    if flag is not None:
        monkeypatch.setenv("LIVY_SESSION_REUSE", flag)
    if conflict:
        with pytest.raises(ValueError, match="high_concurrency=True.*livy_session_reuse=True"):
            FabricSparkSession(
                workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE,
                high_concurrency=True,
                **({} if override is None else {"livy_session_reuse": override}),
            )
        credential_factory.assert_not_called()
        backend_factory.assert_not_called()
    else:
        with FabricSparkSession(
            workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE,
            high_concurrency=True,
            **({} if override is None else {"livy_session_reuse": override}),
        ):
            pass
        assert backend_factory.call_args.args[0].livy_session_reuse is False


@pytest.mark.parametrize(("method", "settings"), [
    ("azure-cli", {}),
    ("interactive", {"tenant_id": WORKSPACE, "client_id": LAKEHOUSE}),
    ("client-secret", {
        "tenant_id": WORKSPACE, "client_id": LAKEHOUSE, "client_secret": "private-secret",
    }),
    ("client-certificate", {
        "tenant_id": WORKSPACE, "client_id": LAKEHOUSE, "certificate_path": "application.pfx",
        "certificate_password": "private-password", "send_certificate_chain": True,
    }),
    ("access-token", {"access_token": "private-token"}),
])
def test_public_session_forwards_authentication_options(
    dependencies: tuple[Mock, Mock], monkeypatch: pytest.MonkeyPatch,
    method: str, settings: dict, legacy_auth_environment: dict[str, str],
) -> None:
    factory = Mock(return_value=dependencies[0])
    monkeypatch.setattr("fabric.spark.livy.connect.session.create_credential", factory)
    with FabricSparkSession(
        workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE, authentication=method, **settings,
    ):
        pass
    factory.assert_called_once_with(
        method, settings.get("tenant_id"), settings.get("client_id"),
        client_secret=settings.get("client_secret"),
        certificate_path=settings.get("certificate_path"),
        certificate_password=settings.get("certificate_password"),
        send_certificate_chain=settings.get("send_certificate_chain", False),
        access_token=settings.get("access_token"),
    )


def test_public_session_defaults_ignore_authentication_environment(
    dependencies: tuple[Mock, Mock], monkeypatch: pytest.MonkeyPatch,
    legacy_auth_environment: dict[str, str],
) -> None:
    factory = Mock(return_value=dependencies[0])
    monkeypatch.setattr("fabric.spark.livy.connect.session.create_credential", factory)
    with FabricSparkSession(workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE):
        pass
    assert factory.call_args.args == ("azure-cli", None, None)
    assert all(value is None or value is False for value in factory.call_args.kwargs.values())


def test_cleanup_failure_is_not_silenced(dependencies: tuple[Mock, Mock]) -> None:
    credential, backend = dependencies
    backend.close.side_effect = FabricLivyError("Remote cleanup failed.")
    spark = FabricSparkSession(workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE)
    with pytest.raises(FabricLivyError, match="cleanup"):
        spark.stop()
    credential.close.assert_called_once()


@pytest.mark.parametrize("cleanup", [
    FabricLivyError("Remote cleanup failed."),
    PySparkException(message="Release RPC failed."),
])
def test_context_exit_preserves_operation_and_cleanup_errors(
    dependencies: tuple[Mock, Mock], monkeypatch: pytest.MonkeyPatch, cleanup: Exception,
) -> None:
    spark = FabricSparkSession(workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE)
    original_stop = spark.stop
    operation = ValueError("Original operation failed.")

    def failing_stop() -> None:
        original_stop()
        raise cleanup

    monkeypatch.setattr(spark, "stop", failing_stop)
    with pytest.raises(ExceptionGroup) as caught:
        with spark:
            raise operation
    assert caught.value.exceptions == (operation, cleanup)
    dependencies[0].close.assert_called_once()


def test_context_exit_does_not_change_single_operation_failure(
    dependencies: tuple[Mock, Mock],
) -> None:
    operation = ValueError("Original operation failed.")
    with pytest.raises(ValueError) as caught:
        with FabricSparkSession(workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE):
            raise operation
    assert caught.value is operation
    dependencies[0].close.assert_called_once()


def test_context_exit_preserves_both_rpc_failures_and_closes_resources(
    dependencies: tuple[Mock, Mock],
) -> None:
    credential, backend = dependencies
    backend.show_sql.side_effect = FabricLivyError("Original operation failed.")
    backend.close.side_effect = [FabricLivyError("Remote cleanup failed."), None]
    spark = FabricSparkSession(workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE)
    with pytest.raises(ExceptionGroup) as caught:
        with spark:
            spark.sql("SELECT 1").show()
    operation, cleanup = caught.value.exceptions
    assert isinstance(operation, PySparkException)
    assert "Original operation failed." in str(operation)
    assert isinstance(cleanup, PySparkException)
    assert "Remote cleanup failed." in str(cleanup)
    credential.close.assert_called_once()
    assert backend.close.call_count == 2
    spark.stop()
    assert backend.close.call_count == 2


def test_invalid_config_does_not_open_bridge(dependencies: tuple[Mock, Mock]) -> None:
    credential, backend = dependencies
    with pytest.raises(ValueError):
        FabricSparkSession(workspace_id="bad", lakehouse_id=LAKEHOUSE)
    backend.show_sql.assert_not_called()
    credential.get_token.assert_not_called()


@pytest.mark.parametrize("stage", ["backend", "bridge", "client"])
def test_initialization_failure_unwinds_only_acquired_resources_in_reverse_order(
    dependencies: tuple[Mock, Mock], monkeypatch: pytest.MonkeyPatch, stage: str,
) -> None:
    credential, backend = dependencies
    closed: list[str] = []
    credential.close.side_effect = lambda: closed.append("credential")
    backend.close.side_effect = lambda: closed.append("backend")
    bridge = Mock(connection="sc://localhost:1")
    bridge.close.side_effect = lambda: closed.append("bridge")
    failure = RuntimeError("Initialization failed")
    bridge_factory = Mock(return_value=bridge)
    monkeypatch.setattr("fabric.spark.livy.connect.session.LocalBridge", bridge_factory)
    if stage == "backend":
        monkeypatch.setattr(
            "fabric.spark.livy.connect.session.LivyClient", Mock(side_effect=failure),
        )
    elif stage == "bridge":
        bridge_factory.side_effect = failure
    else:
        monkeypatch.setattr(
            "fabric.spark.livy.connect.session.SparkSession.__init__", Mock(side_effect=failure),
        )
    with pytest.raises(RuntimeError) as caught:
        FabricSparkSession(workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE)
    assert caught.value is failure
    assert closed == {
        "backend": ["credential"],
        "bridge": ["backend", "credential"],
        "client": ["bridge", "backend", "credential"],
    }[stage]
    backend.show_sql.assert_not_called()


def test_context_exit_preserves_keyboard_interrupt_when_cleanup_also_fails(
    dependencies: tuple[Mock, Mock],
) -> None:
    credential, backend = dependencies
    cleanup = FabricLivyError("Cleanup failed")
    backend.close.side_effect = cleanup
    interrupted = KeyboardInterrupt()
    with pytest.raises(BaseExceptionGroup) as caught:
        with FabricSparkSession(workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE):
            raise interrupted
    assert caught.value.exceptions == (interrupted, cleanup)
    credential.close.assert_called_once()


@pytest.mark.parametrize(("flag", "override", "expected"), [
    (None, None, False), ("false", None, False), ("False", None, False),
    ("true", None, False), ("True", None, False), ("TRUE", None, False),
    ("1", None, False), ("true", False, False), ("false", True, True),
])
def test_public_session_reuse_is_constructor_only(
    dependencies: tuple[Mock, Mock], monkeypatch: pytest.MonkeyPatch,
    flag: str | None, override: bool | None, expected: bool,
) -> None:
    _, backend = dependencies
    factory = Mock(return_value=backend)
    monkeypatch.setattr("fabric.spark.livy.connect.session.LivyClient", factory)
    if flag is not None:
        monkeypatch.setenv("LIVY_SESSION_REUSE", flag)
    with FabricSparkSession(
        workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE,
        **({} if override is None else {"livy_session_reuse": override}),
    ):
        pass
    assert factory.call_args.args[0].livy_session_reuse is expected
    assert factory.call_args.args[0].high_concurrency is False
    assert factory.call_args.args[0].session_tag is None


@pytest.mark.parametrize("value", [None, "true", 1, 0])
def test_public_session_rejects_nonboolean_reuse(
    dependencies: tuple[Mock, Mock], monkeypatch: pytest.MonkeyPatch, value: object,
) -> None:
    factory = Mock(return_value=dependencies[0])
    monkeypatch.setattr("fabric.spark.livy.connect.session.create_credential", factory)
    with pytest.raises(ValueError, match="livy_session_reuse must be boolean"):
        FabricSparkSession(
            workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE, livy_session_reuse=value,
        )
    factory.assert_not_called()


def test_public_session_reads_logging_flag(
    dependencies: tuple[Mock, Mock], tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("ADAPTER_LOGGING", "TRUE")
    with FabricSparkSession(workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE) as spark:
        spark.sql("SELECT 1").show(truncate=False)
    files = list((tmp_path / "logs").glob("adapter-*.jsonl"))
    assert len(files) == 1
    records = [json.loads(line) for line in files[0].read_text().splitlines()]
    assert len(records) == 2
    assert all(record["event"] == "logical_plan" for record in records)
    assert records[0]["session_id"] == records[1]["session_id"]


def test_public_session_automatically_logs_to_root_when_launched_from_examples(
    dependencies: tuple[Mock, Mock], connector_checkout: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    examples = connector_checkout / "examples"
    monkeypatch.chdir(examples)
    monkeypatch.setenv("ADAPTER_LOGGING", "true")
    with FabricSparkSession(
        workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE,
    ) as spark:
        spark.sql("SELECT 1").show(truncate=False)
    files = list((connector_checkout / "logs").glob("adapter-*.jsonl"))
    assert len(files) == 1
    assert len(files[0].read_text().splitlines()) == 2
    assert not (examples / "logs").exists()


def test_plan_logging_failure_is_reported_before_backend_execution(
    dependencies: tuple[Mock, Mock], tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, backend = dependencies
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("ADAPTER_LOGGING", "true")
    (tmp_path / "logs").write_text("Not a directory")
    with FabricSparkSession(workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE) as spark:
        with pytest.raises(PySparkException, match="Cannot write the adapter log"):
            spark.sql("SELECT 1")
    backend.show_sql.assert_not_called()
    backend.show_dataframe.assert_not_called()
    assert backend.close.called
