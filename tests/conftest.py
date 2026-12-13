import gc
import weakref
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
from pyspark.sql.connect.session import SparkSession

from fabric.spark.livy.connect import FabricSparkSession, adapter_logging

_RAW_SESSIONS: "weakref.WeakSet[SparkSession]" = weakref.WeakSet()
# Reachable sessions that already survived a collection cannot be finalized yet.
_SURVIVORS: "weakref.WeakSet[SparkSession]" = weakref.WeakSet()


@pytest.fixture
def offline_plan_client(
    monkeypatch: pytest.MonkeyPatch,
) -> Callable[[SparkSession], None]:
    """Use the bridge's uncompressed protocol without contacting a server."""
    def configure(session: SparkSession) -> None:
        monkeypatch.setattr(session.client, "_plan_compression_threshold", -1)
        monkeypatch.setattr(session.client, "_plan_compression_algorithm", "NONE")

    return configure


@pytest.fixture(scope="session", autouse=True)
def track_raw_pinned_sessions() -> Iterator[None]:
    """Record raw pinned-client sessions without changing their behavior."""
    original = SparkSession.__init__

    def tracking_init(self: SparkSession, *args: Any, **kwargs: Any) -> None:
        original(self, *args, **kwargs)
        if not isinstance(self, FabricSparkSession):
            _RAW_SESSIONS.add(self)

    SparkSession.__init__ = tracking_init  # type: ignore[method-assign]
    try:
        yield
    finally:
        SparkSession.__init__ = original  # type: ignore[method-assign]


@pytest.fixture(autouse=True)
def finalize_raw_clients_after_teardown() -> Iterator[None]:
    """Run raw pinned-client finalizers after test fixtures close their bridges.

    Upstream SparkSession.__del__ blocks on a process-global pool. Collecting here keeps
    it off in-process bridge threads, where it can deadlock the suite. Collection runs
    only when a raw session created since the last collection survived reference
    counting (for example, in a cycle).
    """
    yield
    if any(session not in _SURVIVORS for session in _RAW_SESSIONS):
        gc.collect()
        _SURVIVORS.update(_RAW_SESSIONS)


@pytest.fixture(autouse=True)
def isolate_logging_checkout(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Never let logging tests resolve the real checkout or modify the user's logs."""
    monkeypatch.setattr(adapter_logging, "_MODULE_DIRECTORY", tmp_path / "installed-package")


@pytest.fixture
def connector_checkout(tmp_path: Path) -> Path:
    root = tmp_path / "fabric-spark-livy-connect"
    package = root / "src" / "fabric" / "spark" / "livy" / "connect"
    package.mkdir(parents=True)
    (package / "adapter_logging.py").touch()
    (root / "pyproject.toml").write_text('[project]\nname = "fabric-spark-livy-connect"\n')
    (root / "examples").mkdir()
    return root


@pytest.fixture(autouse=True)
def disable_opt_in_features_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("ADAPTER_LOGGING", raising=False)
    monkeypatch.delenv("FABRIC_DEBUGGER_SAFE_MODE", raising=False)
    for name in (
        "FABRIC_AUTHENTICATION", "AZURE_TENANT_ID", "AZURE_CLIENT_ID",
        "AZURE_CLIENT_SECRET", "AZURE_CLIENT_CERTIFICATE_PATH",
        "AZURE_CLIENT_CERTIFICATE_PASSWORD", "AZURE_CLIENT_SEND_CERTIFICATE_CHAIN",
        "FABRIC_ACCESS_TOKEN",
    ):
        monkeypatch.delenv(name, raising=False)


@pytest.fixture
def legacy_auth_environment(monkeypatch: pytest.MonkeyPatch) -> dict[str, str]:
    settings = {
        "FABRIC_AUTHENTICATION": "CLIENT_CERTIFICATE",
        "AZURE_TENANT_ID": "legacy-tenant",
        "AZURE_CLIENT_ID": "legacy-client",
        "AZURE_CLIENT_SECRET": "legacy-secret",
        "AZURE_CLIENT_CERTIFICATE_PATH": "legacy-certificate.pem",
        "AZURE_CLIENT_CERTIFICATE_PASSWORD": "legacy-password",
        "AZURE_CLIENT_SEND_CERTIFICATE_CHAIN": "TRUE",
        "FABRIC_ACCESS_TOKEN": "legacy-token",
    }
    for name, value in settings.items():
        monkeypatch.setenv(name, value)
    return settings


@pytest.fixture
def isolated_example_import(monkeypatch: pytest.MonkeyPatch) -> None:
    """Isolate eager example setup while plan tests use their own real Connect clients."""
    monkeypatch.setattr("dotenv.load_dotenv", MagicMock())
    monkeypatch.setattr("fabric.spark.livy.connect.FabricSparkSession", MagicMock())
    monkeypatch.setenv("FABRIC_WORKSPACE_ID", "11111111-1111-4111-8111-111111111111")
    monkeypatch.setenv("FABRIC_LAKEHOUSE_ID", "22222222-2222-4222-8222-222222222222")
    monkeypatch.setenv("AZURE_TENANT_ID", "33333333-3333-4333-8333-333333333333")
