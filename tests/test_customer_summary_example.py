import os
import runpy
from pathlib import Path
from unittest.mock import MagicMock, call

import pytest
from test_bridge import QUERY

EXAMPLES = Path(__file__).resolve().parents[1] / "examples"
WORKSPACE = "11111111-1111-4111-8111-111111111111"
LAKEHOUSE = "22222222-2222-4222-8222-222222222222"
TENANT = "33333333-3333-4333-8333-333333333333"
ENVIRONMENT = "44444444-4444-4444-8444-444444444444"


@pytest.fixture(params=[
    "customer_analysis.py", "customer_summary_pyspark.py",
])
def example(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, request: pytest.FixtureRequest,
) -> Path:
    monkeypatch.setattr(os, "environ", os.environ.copy())
    path = tmp_path.joinpath("examples", request.param)
    path.parent.mkdir()
    path.write_bytes((EXAMPLES / request.param).read_bytes())
    for name in (
        "FABRIC_WORKSPACE_ID", "FABRIC_LAKEHOUSE_ID", "AZURE_TENANT_ID",
        "FABRIC_ENVIRONMENT_ID",
    ):
        monkeypatch.delenv(name, raising=False)
    return path


@pytest.fixture
def factory(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    constructor = MagicMock()
    session = constructor.return_value
    session.__enter__.return_value = session
    frame = session.sql.return_value
    session.table.return_value = frame
    frame.filter.return_value = frame
    frame.groupBy.return_value = frame
    frame.agg.return_value = frame
    frame.orderBy.return_value = frame
    monkeypatch.setattr("fabric.spark.livy.connect.FabricSparkSession", constructor)
    return constructor


def test_importing_example_loads_configuration_and_creates_session_without_query(
    example: Path, monkeypatch: pytest.MonkeyPatch,
    factory: MagicMock,
) -> None:
    example.parents[1].joinpath(".env").write_text(
        f"FABRIC_WORKSPACE_ID={WORKSPACE}\n"
        f"FABRIC_LAKEHOUSE_ID={LAKEHOUSE}\n"
        f"FABRIC_ENVIRONMENT_ID={ENVIRONMENT}\n"
        f"AZURE_TENANT_ID={TENANT}\n",
        encoding="utf-8",
    )
    monkeypatch.chdir(example.parent)

    module = runpy.run_path(str(example), run_name="customer_summary")

    assert callable(module["run_customer_summary"])
    assert callable(module["main"])
    assert module["spark"] is factory.return_value
    factory.assert_called_once_with(
        workspace_id=WORKSPACE,
        lakehouse_id=LAKEHOUSE,
        authentication="azure-cli",
        environment_id=ENVIRONMENT,
        livy_session_reuse=True,
    )
    factory.return_value.sql.assert_not_called()
    factory.return_value.table.assert_not_called()
    factory.return_value.__enter__.assert_not_called()


def test_sql_table_query_example(
    monkeypatch: pytest.MonkeyPatch, factory: MagicMock,
) -> None:
    monkeypatch.setenv("FABRIC_WORKSPACE_ID", WORKSPACE)
    monkeypatch.setenv("FABRIC_LAKEHOUSE_ID", LAKEHOUSE)
    module = runpy.run_path(str(EXAMPLES / "customer_analysis.py"))
    session = factory.return_value
    result = module["run_table_query"](session)
    session.sql.assert_called_once_with("SELECT * FROM sf1.store_sales")
    assert result is session.sql.return_value
    result.show.assert_not_called()


def test_running_example_uses_environment_and_closes_session(
    example: Path, monkeypatch: pytest.MonkeyPatch,
    factory: MagicMock,
) -> None:
    monkeypatch.setenv("FABRIC_WORKSPACE_ID", WORKSPACE)
    monkeypatch.setenv("FABRIC_LAKEHOUSE_ID", LAKEHOUSE)
    monkeypatch.setenv("AZURE_TENANT_ID", TENANT)
    monkeypatch.setenv("FABRIC_ENVIRONMENT_ID", ENVIRONMENT)

    example.parents[1].joinpath(".env").write_text(
        "FABRIC_WORKSPACE_ID=aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa\n"
        "FABRIC_ENVIRONMENT_ID=bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb\n",
        encoding="utf-8",
    )
    runpy.run_path(str(example), run_name="__main__")

    factory.assert_called_once_with(
        workspace_id=WORKSPACE,
        lakehouse_id=LAKEHOUSE,
        authentication="azure-cli",
        environment_id=ENVIRONMENT,
        livy_session_reuse=True,
    )
    session = factory.return_value
    if example.name == "customer_analysis.py":
        assert session.sql.call_count == 2
        assert session.sql.call_args_list[0] == call("SELECT * FROM sf1.store_sales")
        query = session.sql.call_args.args[0]
        assert " ".join(query.split()) == " ".join(QUERY.split())
        assert session.mock_calls == [
            call.__enter__(),
            call.sql("SELECT * FROM sf1.store_sales"),
            call.sql().show(n=5, truncate=False),
            call.sql(query),
            call.sql().show(truncate=False),
            call.__exit__(None, None, None),
        ]
    else:
        session.sql.assert_not_called()
        session.table.assert_called_once_with("sf1.store_sales")
        session.sql.return_value.show.assert_called_once_with(truncate=False)
    factory.return_value.__exit__.assert_called_once_with(None, None, None)


def test_running_example_loads_env_file_from_repository_root(
    example: Path, monkeypatch: pytest.MonkeyPatch,
    factory: MagicMock,
) -> None:
    example.parents[1].joinpath(".env").write_text(
        f"FABRIC_WORKSPACE_ID={WORKSPACE}\n"
        f"FABRIC_LAKEHOUSE_ID={LAKEHOUSE}\n"
        f"AZURE_TENANT_ID={TENANT}\n",
        encoding="utf-8",
    )
    monkeypatch.chdir(example.parent)

    runpy.run_path(str(example), run_name="__main__")

    factory.assert_called_once_with(
        workspace_id=WORKSPACE,
        lakehouse_id=LAKEHOUSE,
        authentication="azure-cli",
        environment_id=None,
        livy_session_reuse=True,
    )
    expected = [call(truncate=False)]
    if example.name == "customer_analysis.py":
        expected.insert(0, call(n=5, truncate=False))
    assert factory.return_value.sql.return_value.show.call_args_list == expected


def test_missing_configuration_fails_before_creating_session(
    example: Path, factory: MagicMock,
) -> None:

    with pytest.raises(KeyError, match="FABRIC_WORKSPACE_ID"):
        runpy.run_path(str(example), run_name="__main__")

    factory.assert_not_called()


def test_examples_ignore_legacy_authentication_environment(
    example: Path, factory: MagicMock, legacy_auth_environment: dict[str, str],
) -> None:
    example.parents[1].joinpath(".env").write_text(
        f"FABRIC_WORKSPACE_ID={WORKSPACE}\nFABRIC_LAKEHOUSE_ID={LAKEHOUSE}\n"
        + "\n".join(f"{key}={value}" for key, value in legacy_auth_environment.items()),
        encoding="utf-8",
    )
    runpy.run_path(str(example), run_name="__main__")
    factory.assert_called_once_with(
        workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE, environment_id=None,
        authentication="azure-cli",
        livy_session_reuse=True,
    )


def test_query_failure_still_exits_session_context(
    example: Path, monkeypatch: pytest.MonkeyPatch, factory: MagicMock,
) -> None:
    monkeypatch.setenv("FABRIC_WORKSPACE_ID", WORKSPACE)
    monkeypatch.setenv("FABRIC_LAKEHOUSE_ID", LAKEHOUSE)
    monkeypatch.setenv("AZURE_TENANT_ID", TENANT)
    error = RuntimeError("Query failed")
    factory.return_value.sql.return_value.show.side_effect = error

    with pytest.raises(RuntimeError, match="Query failed"):
        runpy.run_path(str(example), run_name="__main__")

    factory.return_value.__exit__.assert_called_once()
    exc_type, exc_value, _ = factory.return_value.__exit__.call_args.args
    assert exc_type is RuntimeError
    assert exc_value is error


@pytest.mark.parametrize("value", [None, "", ENVIRONMENT, "invalid-uuid"])
def test_optional_environment_id_from_env_file(
    example: Path, factory: MagicMock, value: str | None,
) -> None:
    content = f"FABRIC_WORKSPACE_ID={WORKSPACE}\nFABRIC_LAKEHOUSE_ID={LAKEHOUSE}\n"
    if value is not None:
        content += f"FABRIC_ENVIRONMENT_ID={value}\n"
    example.parents[1].joinpath(".env").write_text(content, encoding="utf-8")

    runpy.run_path(str(example), run_name="__main__")

    factory.assert_called_once_with(
        workspace_id=WORKSPACE,
        lakehouse_id=LAKEHOUSE,
        environment_id=value or None,
        authentication="azure-cli",
        livy_session_reuse=True,
    )


def test_env_template_contains_only_non_authentication_settings() -> None:
    from dotenv import dotenv_values

    assert set(dotenv_values(EXAMPLES.parent / ".env.example")) == {
        "FABRIC_WORKSPACE_ID", "FABRIC_LAKEHOUSE_ID", "FABRIC_ENVIRONMENT_ID",
        "ADAPTER_LOGGING",
    }
