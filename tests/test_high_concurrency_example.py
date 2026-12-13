"""Offline coverage of the runnable HC example, including failure cleanup."""

import runpy
from pathlib import Path
from threading import Lock
from types import SimpleNamespace
from typing import Any

import pytest

WORKSPACE = "11111111-1111-4111-8111-111111111111"
LAKEHOUSE = "22222222-2222-4222-8222-222222222222"


@pytest.fixture
def example(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    source = Path(__file__).resolve().parents[1] / "examples" / "high_concurrency.py"
    path = tmp_path / "examples" / source.name
    path.parent.mkdir()
    path.write_bytes(source.read_bytes())
    (tmp_path / ".env").write_text(
        f"FABRIC_WORKSPACE_ID={WORKSPACE}\nFABRIC_LAKEHOUSE_ID={LAKEHOUSE}\n",
        encoding="utf-8",
    )
    for name in (
        "FABRIC_WORKSPACE_ID", "FABRIC_LAKEHOUSE_ID",
        "FABRIC_ENVIRONMENT_ID",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.chdir(tmp_path)
    return path


@pytest.fixture
def backend(monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    state = SimpleNamespace(sessions=[], calls=[], failure=None, lock=Lock())

    class Frame:
        def __init__(self, session: "Session", start: int, end: int) -> None:
            self.session = session
            self.start = start
            self.end = end

        def orderBy(self, column: str) -> "Frame":
            assert column == "id"
            return self

        def count(self) -> int:
            if state.failure == "warm-up":
                return -1
            return self.end - self.start

        def collect(self) -> list[SimpleNamespace]:
            if self.start == 0 and state.failure == "query":
                raise RuntimeError("Generated query failure")
            if self.start == 0 and state.failure == "result":
                return [SimpleNamespace(id=-1)]
            return [SimpleNamespace(id=i) for i in range(self.start, self.end)]

    class Session:
        def __init__(self, **kwargs: Any) -> None:
            self.options = kwargs
            self.closed = False
            self.index = len(state.sessions)
            state.sessions.append(self)
            state.calls.append(("create", self.index))
            if self.index == 1 and state.failure == "create":
                raise RuntimeError("Generated acquisition failure")

        def __enter__(self) -> "Session":
            return self

        def __exit__(self, *args: Any) -> None:
            self.stop()

        def range(self, start: int, end: int | None = None) -> Frame:
            assert not self.closed
            if end is None:
                start, end = 0, start
            with state.lock:
                state.calls.append(("range", self.index, start, end))
            if end == 10 and self.index == 1:
                assert state.sessions[0].closed
                if state.failure == "after-close":
                    raise RuntimeError("Generated post-close failure")
            return Frame(self, start, end)

        def stop(self) -> None:
            if not self.closed:
                self.closed = True
                state.calls.append(("close", self.index))
                if self.index == 0 and state.failure == "cleanup":
                    raise RuntimeError("Generated cleanup failure")

    monkeypatch.setattr("fabric.spark.livy.connect.FabricSparkSession", Session)
    return state


def test_import_has_no_configuration_or_session_side_effects(
    example: Path, backend: SimpleNamespace, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("dotenv.load_dotenv", lambda *args: pytest.fail("Loaded env on import"))
    runpy.run_path(str(example))
    assert not backend.sessions


@pytest.mark.parametrize("environment", [None, "33333333-3333-4333-8333-333333333333"])
def test_same_tag_distinct_sessions_correct_results_and_close_independence(
    example: Path, backend: SimpleNamespace, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str], environment: str | None,
) -> None:
    if environment is not None:
        monkeypatch.setenv("FABRIC_ENVIRONMENT_ID", environment)
    runpy.run_path(str(example), run_name="__main__")
    first, second = backend.sessions
    assert first.options == second.options
    assert first.options == {
        "workspace_id": WORKSPACE, "lakehouse_id": LAKEHOUSE,
        "environment_id": environment, "authentication": "azure-cli",
        "high_concurrency": True, "livy_session_reuse": False,
        "session_tag": first.options["session_tag"],
    }
    assert first.options["session_tag"].startswith("fabric-connect-hc-example-")
    assert backend.calls.index(("range", 0, 0, 1)) < backend.calls.index(("create", 1))
    assert ("range", 0, 0, 10) in backend.calls
    assert ("range", 1, 100, 110) in backend.calls
    assert backend.calls.index(("close", 0)) < backend.calls.index(("range", 1, 0, 10))
    assert all(session.closed for session in backend.sessions)
    assert "HC checks passed" in capsys.readouterr().out


@pytest.mark.parametrize("failure", [
    "warm-up", "create", "query", "result", "after-close", "cleanup",
])
def test_failures_are_explicit_and_all_entered_sessions_close(
    example: Path, backend: SimpleNamespace, capsys: pytest.CaptureFixture[str], failure: str,
) -> None:
    backend.failure = failure
    with pytest.raises(RuntimeError):
        runpy.run_path(str(example), run_name="__main__")
    entered = backend.sessions[:1] if failure == "create" else backend.sessions
    assert all(session.closed for session in entered)
    assert "HC checks passed" not in capsys.readouterr().out
