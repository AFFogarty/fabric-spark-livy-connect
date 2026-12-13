import threading
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import Mock

import pytest
from pyspark.errors import PySparkRuntimeError
from pyspark.sql import SparkSession as PublicSparkSession
from pyspark.sql.connect.session import SparkSession
from test_session_debugging import LAKEHOUSE, WORKSPACE
from test_session_debugging import factories as factories

from fabric.spark.livy.connect import FabricSparkSession
from fabric.spark.livy.connect.errors import FabricSparkError


@pytest.fixture(autouse=True)
def isolated_session_registration(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(SparkSession, "_default_session", None)
    monkeypatch.setattr(SparkSession, "_active_session", threading.local())


def assert_registered(spark: FabricSparkSession) -> None:
    assert SparkSession._get_default_session() is spark
    assert SparkSession.getActiveSession() is spark
    assert SparkSession.active() is spark
    assert PublicSparkSession.getActiveSession() is spark
    assert PublicSparkSession.active() is spark
    assert "_default_session" not in FabricSparkSession.__dict__
    assert "_active_session" not in FabricSparkSession.__dict__


def assert_unregistered() -> None:
    assert SparkSession._default_session is None
    assert getattr(SparkSession._active_session, "session", None) is None
    assert SparkSession._get_default_session() is None
    assert SparkSession.getActiveSession() is None
    assert PublicSparkSession.getActiveSession() is None
    for session_class in (SparkSession, PublicSparkSession):
        with pytest.raises(PySparkRuntimeError, match="NO_ACTIVE_OR_DEFAULT_SESSION"):
            session_class.active()


@pytest.mark.parametrize("debugger_safe", [False, True])
def test_successful_session_registers_on_base_and_stop_clears_it(
    factories: tuple[Mock, Mock, Mock], debugger_safe: bool,
) -> None:
    with FabricSparkSession(
        workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE, debugger_safe=debugger_safe,
    ) as spark:
        assert_registered(spark)
    assert_unregistered()
    spark.stop()
    assert_unregistered()


@pytest.mark.parametrize("debugger_safe", [False, True])
def test_second_session_does_not_replace_or_clear_first(
    factories: tuple[Mock, Mock, Mock], debugger_safe: bool,
) -> None:
    with FabricSparkSession(
        workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE, debugger_safe=debugger_safe,
    ) as first:
        with FabricSparkSession(
            workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE, debugger_safe=debugger_safe,
        ) as second:
            assert second is not first
            assert_registered(first)
        assert_registered(first)
    assert_unregistered()


def test_stopping_registered_session_does_not_promote_other_session(
    factories: tuple[Mock, Mock, Mock],
) -> None:
    with FabricSparkSession(workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE) as first:
        with FabricSparkSession(workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE) as second:
            first.stop()
            assert not second.is_stopped
            assert_unregistered()
    assert_unregistered()


@pytest.mark.parametrize("debugger_safe", [False, True])
def test_worker_uses_default_but_has_its_own_active_session(
    factories: tuple[Mock, Mock, Mock], debugger_safe: bool,
) -> None:
    with FabricSparkSession(
        workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE, debugger_safe=debugger_safe,
    ) as first:
        def worker() -> None:
            assert SparkSession.getActiveSession() is None
            assert PublicSparkSession.getActiveSession() is None
            assert SparkSession.active() is first
            assert PublicSparkSession.active() is first
            with FabricSparkSession(
                workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE, debugger_safe=debugger_safe,
            ) as second:
                assert SparkSession._get_default_session() is first
                assert SparkSession.getActiveSession() is second
                assert PublicSparkSession.active() is second
            assert SparkSession.getActiveSession() is None
            assert PublicSparkSession.getActiveSession() is None
            assert SparkSession.active() is first
            assert PublicSparkSession.active() is first

        with ThreadPoolExecutor(max_workers=1) as executor:
            executor.submit(worker).result(timeout=10)
        assert_registered(first)
    assert_unregistered()


@pytest.mark.parametrize("debugger_safe", [False, True])
@pytest.mark.parametrize("existing", [False, True])
def test_failed_initialization_does_not_register(
    factories: tuple[Mock, Mock, Mock], monkeypatch: pytest.MonkeyPatch,
    debugger_safe: bool, existing: bool,
) -> None:
    first = (
        FabricSparkSession(workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE)
        if existing else None
    )
    try:
        register = Mock(wraps=SparkSession._set_default_and_active_session)
        monkeypatch.setattr(SparkSession, "_set_default_and_active_session", register)
        monkeypatch.setattr(
            SparkSession, "__init__", Mock(side_effect=RuntimeError("Client startup failed.")),
        )
        with pytest.raises(RuntimeError, match="Client startup failed"):
            FabricSparkSession(
                workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE, debugger_safe=debugger_safe,
            )
        register.assert_not_called()
        if first is None:
            assert_unregistered()
        else:
            assert_registered(first)
        if debugger_safe:
            assert factories[2].return_value._closed is True
        else:
            factories[0].return_value.close.assert_called_once()
    finally:
        if first is not None:
            first.stop()
    assert_unregistered()


@pytest.mark.parametrize("stage", ["release", "resources", "worker"])
def test_cleanup_failure_still_clears_registered_session(
    factories: tuple[Mock, Mock, Mock], monkeypatch: pytest.MonkeyPatch, stage: str,
) -> None:
    spark = FabricSparkSession(
        workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE, debugger_safe=stage == "worker",
    )
    failure = FabricSparkError("Cleanup failed.")
    if stage == "release":
        monkeypatch.setattr(spark.client, "release_session", Mock(side_effect=failure))
    elif stage == "resources":
        factories[0].return_value.close.side_effect = failure
    else:
        spark._fabric_check_alive = Mock(side_effect=failure)
    with pytest.raises(FabricSparkError, match="Cleanup failed"):
        spark.stop()
    assert_unregistered()
    spark.stop()
