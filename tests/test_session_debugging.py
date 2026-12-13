import json
from pathlib import Path
from unittest.mock import Mock

import pytest
from test_bridge import LAKEHOUSE, WORKSPACE, FakeBackend

from fabric.spark.livy.connect import FabricSparkSession
from fabric.spark.livy.connect.bridge import LocalBridge
from fabric.spark.livy.connect.config import FabricConfig
from fabric.spark.livy.connect.errors import FabricSparkError


class FakeProcessBridge(LocalBridge):
    def check_alive(self) -> None:
        if self._closed:
            raise FabricSparkError("Worker exited.")


@pytest.fixture
def factories(monkeypatch: pytest.MonkeyPatch) -> tuple[Mock, Mock, Mock]:
    backend = FakeBackend()
    credential = Mock()
    credential.scopes = ("scope",)
    credential_factory = Mock(return_value=credential)
    backend_factory = Mock(return_value=backend)
    process_factory = Mock()

    def start_process(config: FabricConfig, options: object, **kwargs: object) -> FakeProcessBridge:
        bridge = FakeProcessBridge(backend, config)
        process_factory.return_value = bridge
        return bridge

    process_factory.side_effect = start_process
    monkeypatch.setattr("fabric.spark.livy.connect.session.create_credential", credential_factory)
    monkeypatch.setattr("fabric.spark.livy.connect.session.LivyClient", backend_factory)
    monkeypatch.setattr("fabric.spark.livy.connect.process_bridge.ProcessBridge", process_factory)
    return credential_factory, backend_factory, process_factory


@pytest.mark.parametrize(("value", "override", "expected"), [
    (None, None, False),
    ("false", None, False),
    ("true", None, True),
    (" TRUE ", None, True),
    ("1", None, False),
    ("true", False, False),
    ("false", True, True),
])
def test_debugger_mode_is_opt_in_and_explicit_override_wins(
    factories: tuple[Mock, Mock, Mock], monkeypatch: pytest.MonkeyPatch,
    value: str | None, override: bool | None, expected: bool,
) -> None:
    credential, backend, process = factories
    if value is not None:
        monkeypatch.setenv("FABRIC_DEBUGGER_SAFE_MODE", value)
    with FabricSparkSession(
        workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE, debugger_safe=override,
    ) as spark:
        spark.sql("SELECT 1").show()
    assert process.call_count == int(expected)
    assert credential.call_count == backend.call_count == int(not expected)
    if expected:
        assert process.return_value._closed is True
    else:
        credential.return_value.close.assert_called_once()


def test_process_mode_forwards_explicit_credentials_and_configuration(
    factories: tuple[Mock, Mock, Mock], tmp_path: Path,
) -> None:
    credential, backend, process = factories
    with FabricSparkSession(
        workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE, debugger_safe=True,
        authentication="client-secret", tenant_id=WORKSPACE, client_id=LAKEHOUSE,
        client_secret="private-test-secret", max_result_rows=27,
        adapter_log_directory=tmp_path, livy_session_reuse=True,
    ):
        pass
    config, options = process.call_args.args
    assert isinstance(config, FabricConfig)
    assert config.max_result_rows == 27
    assert config.livy_session_reuse is True
    assert config.livy_client == "sdk"
    assert options.authentication == "client-secret"
    assert options.tenant_id == WORKSPACE
    assert options.client_id == LAKEHOUSE
    assert options.client_secret == "private-test-secret"
    assert "private-test-secret" not in repr(options)
    assert process.call_args.kwargs == {"adapter_log_directory": tmp_path}
    credential.assert_not_called()
    backend.assert_not_called()


@pytest.mark.parametrize("tag", [None, "  Keep Case \t"])
def test_process_mode_forwards_high_concurrency(
    factories: tuple[Mock, Mock, Mock], tag: str | None,
) -> None:
    credential, backend, process = factories
    with FabricSparkSession(
        workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE, debugger_safe=True,
        high_concurrency=True, session_tag=tag,
    ):
        pass
    config = process.call_args.args[0]
    assert config.high_concurrency is True
    assert config.session_tag == tag
    assert config.livy_session_reuse is False
    credential.assert_not_called()
    backend.assert_not_called()


@pytest.mark.parametrize("debugger_safe", [False, True])
@pytest.mark.parametrize("settings", [
    {"high_concurrency": 1},
    {"high_concurrency": "true"},
    {"high_concurrency": None},
    {"session_tag": "tag"},
    {"high_concurrency": True, "session_tag": " \t"},
    {"high_concurrency": True, "session_tag": 1},
    {"high_concurrency": True, "session_tag": "\u00e9" * 129},
    {"high_concurrency": True, "livy_session_reuse": True},
])
def test_invalid_high_concurrency_fails_before_resources(
    factories: tuple[Mock, Mock, Mock], debugger_safe: bool, settings: dict[str, object],
) -> None:
    with pytest.raises(ValueError, match="high_concurrency|session_tag"):
        FabricSparkSession(
            workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE,
            debugger_safe=debugger_safe, **settings,
        )
    for factory in factories:
        factory.assert_not_called()


@pytest.mark.parametrize("high_concurrency", [False, True])
def test_process_mode_ignores_legacy_reuse_environment(
    factories: tuple[Mock, Mock, Mock], monkeypatch: pytest.MonkeyPatch,
    high_concurrency: bool,
) -> None:
    monkeypatch.setenv("LIVY_SESSION_REUSE", "true")
    credential, backend, process = factories
    with FabricSparkSession(
        workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE,
        debugger_safe=True, high_concurrency=high_concurrency,
    ):
        pass
    assert process.call_args.args[0].livy_session_reuse is False
    credential.assert_not_called()
    backend.assert_not_called()


@pytest.mark.parametrize("value", ["true", 1, 0, []])
def test_invalid_debugger_mode_fails_before_resources(
    factories: tuple[Mock, Mock, Mock], value: object,
) -> None:
    with pytest.raises(ValueError, match="debugger_safe"):
        FabricSparkSession(
            workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE, debugger_safe=value,
        )
    for factory in factories:
        factory.assert_not_called()


def test_process_startup_failure_does_not_fall_back(factories: tuple[Mock, Mock, Mock]) -> None:
    credential, backend, process = factories
    process.side_effect = FabricSparkError("Worker startup failed.")
    with pytest.raises(FabricSparkError, match="Worker startup failed"):
        FabricSparkSession(workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE, debugger_safe=True)
    credential.assert_not_called()
    backend.assert_not_called()


def test_client_initialization_failure_closes_worker(
    factories: tuple[Mock, Mock, Mock], monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        "fabric.spark.livy.connect.session.SparkSession.__init__",
        Mock(side_effect=RuntimeError("Client startup failed.")),
    )
    with pytest.raises(RuntimeError, match="Client startup failed"):
        FabricSparkSession(workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE, debugger_safe=True)
    assert factories[2].return_value._closed is True


def test_dead_worker_cleanup_skips_unavailable_release_rpc(
    factories: tuple[Mock, Mock, Mock], monkeypatch: pytest.MonkeyPatch,
) -> None:
    spark = FabricSparkSession(
        workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE, debugger_safe=True,
    )
    worker = factories[2].return_value
    monkeypatch.setattr(worker, "check_alive", Mock(side_effect=FabricSparkError("Worker exited.")))
    spark._fabric_check_alive = worker.check_alive
    release = Mock()
    monkeypatch.setattr(spark.client, "release_session", release)
    with pytest.raises(FabricSparkError, match="Worker exited"):
        spark.stop()
    release.assert_not_called()
    assert worker._closed is True
    spark.stop()


def test_launch_profile_disables_child_debugging() -> None:
    path = Path(__file__).resolve().parents[1] / ".vscode" / "launch.json"
    profile = json.loads(path.read_text())["configurations"][0]
    assert profile["type"] == "debugpy"
    assert profile["subProcess"] is False
    assert profile["env"]["FABRIC_DEBUGGER_SAFE_MODE"] == "true"
    assert profile["program"] == "${workspaceFolder}\\examples\\batch_analytics.py"
