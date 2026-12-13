import runpy
from pathlib import Path
from unittest.mock import MagicMock

import pytest

WORKSPACE = "11111111-1111-4111-8111-111111111111"
LAKEHOUSE = "22222222-2222-4222-8222-222222222222"


@pytest.fixture
def example(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    source = Path(__file__).resolve().parents[1] / "examples" / "pyspark_multiple.py"
    path = tmp_path / "examples" / source.name
    path.parent.mkdir()
    path.write_bytes(source.read_bytes())
    (tmp_path / ".env").write_text(
        f"FABRIC_WORKSPACE_ID={WORKSPACE}\nFABRIC_LAKEHOUSE_ID={LAKEHOUSE}\n",
        encoding="utf-8",
    )
    for name in ("FABRIC_WORKSPACE_ID", "FABRIC_LAKEHOUSE_ID", "FABRIC_ENVIRONMENT_ID"):
        monkeypatch.delenv(name, raising=False)
    return path


@pytest.fixture
def factory(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    constructor = MagicMock()
    constructor.return_value.__enter__.return_value = constructor.return_value
    monkeypatch.setattr("fabric.spark.livy.connect.FabricSparkSession", constructor)
    return constructor


def test_import_does_not_create_session(example: Path, factory: MagicMock) -> None:
    runpy.run_path(str(example))
    factory.assert_not_called()


def test_both_examples_share_one_session_and_close_it(
    example: Path, factory: MagicMock,
) -> None:
    runpy.run_path(str(example), run_name="__main__")

    factory.assert_called_once_with(
        workspace_id=WORKSPACE, lakehouse_id=LAKEHOUSE,
        environment_id=None, authentication="azure-cli",
        livy_session_reuse=True,
    )
    session = factory.return_value
    session.__enter__.assert_called_once()
    session.range.assert_called_once_with(1, 11)
    session.range.return_value.withColumn.return_value.show.assert_called_once()
    session.createDataFrame.assert_called_once()
    summary = session.createDataFrame.return_value.groupBy.return_value.agg.return_value
    summary.show.assert_called_once()
    session.__exit__.assert_called_once_with(None, None, None)


@pytest.mark.parametrize("stage", ["range", "local-data"])
def test_query_failure_still_closes_session(
    example: Path, factory: MagicMock, stage: str,
) -> None:
    session = factory.return_value
    frame = (
        session.range.return_value.withColumn.return_value
        if stage == "range"
        else session.createDataFrame.return_value.groupBy.return_value.agg.return_value
    )
    error = RuntimeError("Query failed")
    frame.show.side_effect = error

    with pytest.raises(RuntimeError, match="Query failed"):
        runpy.run_path(str(example), run_name="__main__")

    session.__exit__.assert_called_once()
    exc_type, exc_value, _ = session.__exit__.call_args.args
    assert exc_type is RuntimeError
    assert exc_value is error
