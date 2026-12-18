"""Safety rails around live execution opt-in and local private files."""

import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
LIVE_FLAGS = (
    "FABRIC_CONNECT_LIVE_TESTS", "FABRIC_CONNECT_LIVE_HC_TESTS",
    "FABRIC_CONNECT_LIVE_WRITE_TESTS",
    "FABRIC_CONNECT_LIVE_ADVANCED_TESTS", "FABRIC_CONNECT_LIVE_MLV_TESTS",
    "FABRIC_CONNECT_LIVE_STREAMING_TESTS", "FABRIC_CONNECT_LIVE_REATTACH_TESTS",
    "FABRIC_CONNECT_LIVE_PIPELINE_TESTS",
)
LIVE_MODULES = (
    "test_live_batch_analytics.py", "test_live_hc.py", "test_live_writes.py",
    "test_live_advanced.py", "test_live_materialized_views.py", "test_live_streaming.py",
    "test_live_reattach.py",
    "test_live_pipelines.py",
)


@pytest.mark.parametrize("value", [None, "0", "true", " 1"])
def test_live_modules_skip_without_exact_opt_in(value: str | None) -> None:
    environment = {key: item for key, item in os.environ.items() if key not in LIVE_FLAGS}
    if value is not None:
        environment.update(dict.fromkeys(LIVE_FLAGS, value))
    completed = subprocess.run(
        [
            sys.executable, "-m", "pytest", *(str(ROOT / "tests" / name) for name in LIVE_MODULES),
            "-q", "-rs", "-p", "no:cacheprovider",
        ],
        cwd=ROOT, env=environment, capture_output=True, text=True, timeout=120, check=False,
    )
    output = completed.stdout + completed.stderr
    assert completed.returncode == 0, output
    summary = re.search(r"(\d+) skipped", output)
    assert summary and int(summary.group(1)) > 0, output
    assert not re.search(r"\d+ (passed|failed|error)", output), output
    for flag in LIVE_FLAGS:
        assert f"Set {flag}=1" in output


@pytest.mark.skipif(shutil.which("git") is None, reason="git is not available.")
@pytest.mark.parametrize("path,ignored", [
    (".env", True), (".env.local", True), (".env.production", True),
    ("logs/adapter-2026-09-22.jsonl", True), (".env.example", False),
    ("src/fabric/spark/livy/connect/livy.py", False), ("examples/high_concurrency.py", False),
])
def test_private_configuration_and_workload_logs_are_git_ignored(
    path: str, ignored: bool,
) -> None:
    completed = subprocess.run(
        ["git", "check-ignore", "--quiet", "--no-index", path],
        cwd=ROOT, capture_output=True, text=True, timeout=30, check=False,
    )
    if completed.returncode == 128:
        pytest.skip("Not running inside a git checkout.")
    assert completed.returncode == (0 if ignored else 1), completed.stderr


def test_dashboard_launcher_prefers_repository_venv_and_forwards_arguments() -> None:
    script = (ROOT / "tools" / "open_log_dashboard.cmd").read_text(encoding="utf-8")
    venv = '"%~dp0..\\.venv\\Scripts\\python.exe" "%~dp0..\\tools\\log_dashboard.py" %*'
    assert 'if exist "%~dp0..\\.venv\\Scripts\\python.exe" (' in script
    assert venv in script
    assert 'python "%~dp0..\\tools\\log_dashboard.py" %*' in script
    assert script.index(venv) < script.index('python "%~dp0')
