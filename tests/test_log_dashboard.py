import http.client
import json
import threading
from collections.abc import Iterator
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from tools import log_dashboard
from tools.log_dashboard import MAX_FILE_BYTES, DashboardServer


@pytest.fixture
def dashboard(tmp_path: Path) -> Iterator[DashboardServer]:
    directory = tmp_path / "logs"
    directory.mkdir()
    (directory / "adapter-2026-09-20.jsonl").write_text(
        '{"event":"logical_plan","process_id":42}\n', encoding="utf-8",
    )
    (directory / "older.ndjson").write_text('{"event":"old"}\n', encoding="utf-8")
    (directory / "legacy.log").write_text('{"event":"legacy"}\n', encoding="utf-8")
    (directory / "private.env").write_text("private-config", encoding="utf-8")
    (directory / "dashboard.html").write_text("not a log", encoding="utf-8")
    (directory / "subfolder").mkdir()
    (directory / "subfolder" / "nested.jsonl").write_text("not listed", encoding="utf-8")
    with DashboardServer(directory) as server:
        worker = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        worker.start()
        try:
            yield server
        finally:
            server.shutdown()
            worker.join(timeout=5)
            assert not worker.is_alive()


def request(
    server: DashboardServer, path: str, *,
    authenticated: bool = True, headers: dict[str, str] | None = None, method: str = "GET",
) -> tuple[int, dict[str, str], bytes]:
    connection = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=5)
    supplied = {"X-Log-Dashboard-Token": server.api_token} if authenticated else {}
    supplied.update(headers or {})
    try:
        connection.request(method, path, headers=supplied)
        response = connection.getresponse()
        return response.status, dict(response.getheaders()), response.read()
    finally:
        connection.close()


def file_id(server: DashboardServer, name: str = "adapter-2026-09-20.jsonl") -> str:
    status, _, body = request(server, "/api/files")
    assert status == 200
    return next(item["id"] for item in json.loads(body)["files"] if item["name"] == name)


def test_local_dashboard_bootstraps_without_exposing_log_contents(
    dashboard: DashboardServer,
) -> None:
    status, headers, body = request(dashboard, "/", authenticated=False)
    assert status == 200
    assert b"<title>Fabric Spark Livy Connect - Log Explorer</title>" in body
    assert b"<h1>Fabric Spark Livy Connect - Log Explorer</h1>" in body
    assert b'dashboard-api-token' in body
    assert dashboard.api_token.encode() in body
    assert b'"process_id":42' not in body
    assert b'size="7"' in body
    assert headers["Cache-Control"] == "no-store"
    assert headers["X-Frame-Options"] == "DENY"
    assert "frame-ancestors 'none'" in headers["Content-Security-Policy"]
    assert dashboard.server_address[0] == "127.0.0.1"


def test_listing_is_current_folder_only_and_refresh_discovers_changes(
    dashboard: DashboardServer,
) -> None:
    status, headers, body = request(dashboard, "/api/files")
    assert status == 200
    listing = json.loads(body)
    assert {item["name"] for item in listing["files"]} == {
        "adapter-2026-09-20.jsonl", "older.ndjson", "legacy.log",
    }
    assert listing["directory"] == str(dashboard.directory)
    assert listing["warnings"] == []
    assert headers["Cache-Control"] == "no-store"
    assert all(item["lastModified"] > 0 and item["size"] > 0 for item in listing["files"])
    (dashboard.directory / "new.jsonl").write_text("{}\n", encoding="utf-8")
    assert file_id(dashboard, "new.jsonl")


def test_read_returns_exact_bytes_and_reads_appended_records(dashboard: DashboardServer) -> None:
    identifier = file_id(dashboard)
    path = dashboard.directory / "adapter-2026-09-20.jsonl"
    status, headers, body = request(dashboard, f"/api/files/{identifier}")
    assert status == 200
    assert body == path.read_bytes()
    assert headers["Content-Type"] == "application/x-ndjson; charset=utf-8"
    assert headers["X-Content-Type-Options"] == "nosniff"
    with path.open("a", encoding="utf-8") as stream:
        stream.write('{"event":"livy_statement_prepared"}\n')
    assert request(dashboard, f"/api/files/{identifier}")[2] == path.read_bytes()


@pytest.mark.parametrize("path", ["/api/files", "/api/files/unknown"])
@pytest.mark.parametrize("token", [None, "wrong"])
def test_data_endpoints_require_page_token(
    dashboard: DashboardServer, path: str, token: str | None,
) -> None:
    headers = {"X-Log-Dashboard-Token": token} if token is not None else {}
    status, response_headers, _ = request(
        dashboard, path, authenticated=False, headers=headers,
    )
    assert status == 403
    assert "Access-Control-Allow-Origin" not in response_headers


@pytest.mark.parametrize("headers", [
    {"Host": "attacker.example"},
    {"Origin": "https://attacker.example"},
    {"Sec-Fetch-Site": "cross-site"},
])
@pytest.mark.parametrize("path", ["/", "/api/files"])
def test_cross_origin_and_invalid_host_requests_are_denied(
    dashboard: DashboardServer, path: str, headers: dict[str, str],
) -> None:
    assert request(dashboard, path, headers=headers)[0] == 403


@pytest.mark.parametrize("path", [
    "/api/files/../private.env", "/api/files/%2e%2e%2fprivate.env",
    "/private.env", "/dashboard.html?file=private.env", "/api/files?directory=..",
])
def test_arbitrary_paths_are_not_served(dashboard: DashboardServer, path: str) -> None:
    status, _, body = request(dashboard, path)
    assert status == 404
    assert b"private-config" not in body


def test_malformed_url_is_reported(dashboard: DashboardServer) -> None:
    status, _, body = request(
        dashboard, "http://[", headers={"Host": f"127.0.0.1:{dashboard.server_port}"},
    )
    assert status == 400
    assert json.loads(body)["error"] == "Malformed dashboard request."


@pytest.mark.parametrize("method", ["POST", "PUT", "DELETE", "OPTIONS"])
def test_server_does_not_accept_mutations(dashboard: DashboardServer, method: str) -> None:
    assert request(dashboard, "/api/files", method=method)[0] == 501
    assert (dashboard.directory / "adapter-2026-09-20.jsonl").is_file()


def test_deleted_or_replaced_files_are_not_read(dashboard: DashboardServer) -> None:
    identifier = file_id(dashboard)
    path = dashboard.directory / "adapter-2026-09-20.jsonl"
    path.rename(dashboard.directory / "preserved-original")
    assert request(dashboard, f"/api/files/{identifier}")[0] == 404
    path.write_text("replacement-private-data", encoding="utf-8")
    status, _, body = request(dashboard, f"/api/files/{identifier}")
    assert status == 409
    assert b"replacement-private-data" not in body


def test_large_files_fail_explicitly(dashboard: DashboardServer) -> None:
    path = dashboard.directory / "large.jsonl"
    with path.open("wb") as stream:
        stream.truncate(MAX_FILE_BYTES + 1)
    identifier = file_id(dashboard, path.name)
    assert request(dashboard, f"/api/files/{identifier}")[0] == 413


def test_read_size_boundary(dashboard: DashboardServer) -> None:
    path = dashboard.directory / "boundary.jsonl"
    with path.open("wb") as stream:
        stream.truncate(MAX_FILE_BYTES)
    identifier = file_id(dashboard, path.name)
    status, _, body = request(dashboard, f"/api/files/{identifier}")
    assert status == 200
    assert len(body) == MAX_FILE_BYTES


def test_listing_failure_is_explicit(
    dashboard: DashboardServer, monkeypatch: pytest.MonkeyPatch,
) -> None:
    def denied(_: Path) -> Iterator[Path]:
        raise PermissionError("private-path")

    monkeypatch.setattr(Path, "iterdir", denied)
    status, _, body = request(dashboard, "/api/files")
    assert status == 500
    assert b"private-path" not in body


def test_symlink_logs_are_not_listed(dashboard: DashboardServer, tmp_path: Path) -> None:
    outside = tmp_path / "outside.jsonl"
    outside.write_text("private", encoding="utf-8")
    try:
        (dashboard.directory / "linked.jsonl").symlink_to(outside)
    except OSError as error:
        pytest.skip(f"Creating symlinks is unavailable on this host: {error}")
    _, _, body = request(dashboard, "/api/files")
    assert "linked.jsonl" not in {item["name"] for item in json.loads(body)["files"]}


def test_file_growth_after_size_check_is_still_bounded(
    dashboard: DashboardServer, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(log_dashboard, "MAX_FILE_BYTES", 128)
    path = dashboard.directory / "growing.jsonl"
    path.write_bytes(b"x" * 129)
    identifier = file_id(dashboard, path.name)
    actual_stat = log_dashboard.os.fstat

    def stale_size(fd: int) -> SimpleNamespace:
        value = actual_stat(fd)
        return SimpleNamespace(
            st_mode=value.st_mode, st_dev=value.st_dev, st_ino=value.st_ino, st_size=128,
        )

    monkeypatch.setattr(log_dashboard.os, "fstat", stale_size)
    status, _, body = request(dashboard, f"/api/files/{identifier}")
    assert status == 413
    assert b"x" * 129 not in body


def test_partial_listing_failure_warns_and_keeps_readable_files(
    dashboard: DashboardServer, monkeypatch: pytest.MonkeyPatch,
) -> None:
    original = Path.stat

    def denied(path: Path, *, follow_symlinks: bool = True) -> object:
        if path.name == "older.ndjson":
            raise PermissionError("private-token")
        return original(path, follow_symlinks=follow_symlinks)

    monkeypatch.setattr(Path, "stat", denied)
    status, _, body = request(dashboard, "/api/files")
    assert status == 200
    value = json.loads(body)
    assert {entry["name"] for entry in value["files"]} == {
        "adapter-2026-09-20.jsonl", "legacy.log",
    }
    assert value["warnings"] == ["older.ndjson: cannot inspect this file; refresh to retry."]
    assert b"private-token" not in body


def test_unreadable_file_is_explicit_and_does_not_leak_os_error(
    dashboard: DashboardServer, monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    identifier = file_id(dashboard)
    monkeypatch.setattr(Path, "open", Mock(side_effect=PermissionError("private-token")))
    status, _, body = request(dashboard, f"/api/files/{identifier}")
    assert status == 500
    assert json.loads(body)["error"] == "Cannot read the log file. Check file permissions."
    assert "Cannot read a selected dashboard log file." in caplog.text
    assert "private-token" not in caplog.text
    assert b"private-token" not in body


def test_refresh_drops_stale_ids_and_accepts_uppercase_empty_logs(
    dashboard: DashboardServer,
) -> None:
    identifier = file_id(dashboard, "older.ndjson")
    (dashboard.directory / "older.ndjson").unlink()
    (dashboard.directory / "EMPTY.JSONL").touch()
    (dashboard.directory / "folder.jsonl").mkdir()
    status, _, body = request(dashboard, "/api/files")
    assert status == 200
    listing = json.loads(body)["files"]
    assert "folder.jsonl" not in {entry["name"] for entry in listing}
    empty = next(entry for entry in listing if entry["name"] == "EMPTY.JSONL")
    assert empty["size"] == 0
    assert request(dashboard, f"/api/files/{empty['id']}")[2] == b""
    assert request(dashboard, f"/api/files/{identifier}")[0] == 404


@pytest.mark.parametrize("markers", [0, 2])
def test_invalid_template_fails_before_opening_listener(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, markers: int,
) -> None:
    listener = Mock()
    monkeypatch.setattr(log_dashboard.ThreadingHTTPServer, "__init__", listener)
    monkeypatch.setattr(
        Path, "read_text", Mock(return_value=log_dashboard.BOOTSTRAP_MARKER * markers),
    )
    with pytest.raises(ValueError, match="invalid bootstrap marker"):
        DashboardServer(tmp_path)
    listener.assert_not_called()


@pytest.mark.parametrize("port", ["-1", "65536", "not-a-port"])
def test_cli_invalid_ports_never_start_a_server(
    monkeypatch: pytest.MonkeyPatch, port: str,
) -> None:
    constructor = Mock()
    monkeypatch.setattr(log_dashboard, "DashboardServer", constructor)
    monkeypatch.setattr("sys.argv", ["log_dashboard.py", "--port", port])
    with pytest.raises(SystemExit) as caught:
        log_dashboard.main()
    assert caught.value.code == 2
    constructor.assert_not_called()


@pytest.mark.parametrize("browser", [False, True])
def test_cli_interrupt_closes_listener_and_browser_failure_is_explicit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
    capsys: pytest.CaptureFixture[str], browser: bool,
) -> None:
    from unittest.mock import MagicMock

    server = MagicMock(origin="http://127.0.0.1:12345", directory=tmp_path)
    server.__enter__.return_value = server
    server.serve_forever.side_effect = KeyboardInterrupt
    constructor = Mock(return_value=server)
    opening = Mock(return_value=False)
    monkeypatch.setattr(log_dashboard, "DashboardServer", constructor)
    monkeypatch.setattr(log_dashboard.webbrowser, "open", opening)
    monkeypatch.setattr(
        "sys.argv", ["log_dashboard.py", "--directory", str(tmp_path)]
        + ([] if browser else ["--no-browser"]),
    )
    log_dashboard.main()
    constructor.assert_called_once_with(tmp_path, 0)
    server.__exit__.assert_called_once_with(None, None, None)
    assert "Dashboard stopped." in capsys.readouterr().out
    if browser:
        opening.assert_called_once_with("http://127.0.0.1:12345/")
        assert "Could not open a browser automatically" in caplog.text
    else:
        opening.assert_not_called()

def test_log_path_that_is_a_file_is_rejected_before_listening(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    listener = Mock()
    monkeypatch.setattr(log_dashboard.ThreadingHTTPServer, "__init__", listener)
    path = tmp_path / "adapter.jsonl"
    path.write_text("{}\n", encoding="utf-8")
    with pytest.raises(ValueError, match="must be a folder"):
        DashboardServer(path)
    with pytest.raises(FileNotFoundError):
        DashboardServer(tmp_path / "missing")
    listener.assert_not_called()


@pytest.mark.parametrize("failure", [BrokenPipeError, ConnectionResetError])
def test_client_disconnect_during_response_is_logged_not_raised(
    failure: type[OSError], caplog: pytest.LogCaptureFixture,
) -> None:
    handler = object.__new__(log_dashboard.DashboardHandler)
    handler.send_response = Mock()  # type: ignore[method-assign]
    handler.send_header = Mock()  # type: ignore[method-assign]
    handler.end_headers = Mock()  # type: ignore[method-assign]
    handler.wfile = Mock(write=Mock(side_effect=failure("private-peer-detail")))
    handler._send(200, b"payload", "text/plain")
    handler.send_response.assert_called_once_with(200)
    assert "Dashboard client disconnected" in caplog.text
    assert "private-peer-detail" not in caplog.text


def test_file_replaced_by_symlink_after_listing_is_not_read(
    dashboard: DashboardServer, monkeypatch: pytest.MonkeyPatch,
) -> None:
    identifier = file_id(dashboard)
    original = Path.is_symlink
    monkeypatch.setattr(
        Path, "is_symlink",
        lambda path: path.name == "adapter-2026-09-20.jsonl" or original(path),
    )
    status, _, body = request(dashboard, f"/api/files/{identifier}")
    assert status == 409
    assert json.loads(body)["error"] == "Log file changed. Refresh the file list."
    assert b"logical_plan" not in body


@pytest.mark.parametrize("failure", [OSError("port in use"), ValueError("not a folder")])
def test_cli_start_failure_is_a_usage_error_without_serving(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], failure: Exception,
) -> None:
    monkeypatch.setattr(log_dashboard, "DashboardServer", Mock(side_effect=failure))
    opening = Mock()
    monkeypatch.setattr(log_dashboard.webbrowser, "open", opening)
    monkeypatch.setattr("sys.argv", ["log_dashboard.py", "--port", "8123"])
    with pytest.raises(SystemExit) as caught:
        log_dashboard.main()
    assert caught.value.code == 2
    assert f"Cannot start the dashboard: {failure}" in capsys.readouterr().err
    opening.assert_not_called()

def test_cli_successful_browser_launch_does_not_warn(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
) -> None:
    from unittest.mock import MagicMock

    server = MagicMock(origin="http://127.0.0.1:12345", directory=tmp_path)
    server.__enter__.return_value = server
    monkeypatch.setattr(log_dashboard, "DashboardServer", Mock(return_value=server))
    opening = Mock(return_value=True)
    monkeypatch.setattr(log_dashboard.webbrowser, "open", opening)
    monkeypatch.setattr("sys.argv", ["log_dashboard.py", "--directory", str(tmp_path)])
    log_dashboard.main()
    opening.assert_called_once_with("http://127.0.0.1:12345/")
    server.serve_forever.assert_called_once_with()
    assert "Could not open a browser" not in caplog.text


def test_script_entrypoint_reports_usage_without_starting_a_server() -> None:
    import subprocess
    import sys

    script = Path(log_dashboard.__file__)
    completed = subprocess.run(
        [sys.executable, str(script), "--help"], capture_output=True, text=True,
        timeout=30, check=False,
    )
    assert completed.returncode == 0, completed.stderr
    assert "--no-browser" in completed.stdout and "--directory" in completed.stdout
