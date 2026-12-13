"""Read-only loopback server for the local adapter log dashboard."""

from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import logging
import os
import secrets
import stat
import threading
import webbrowser
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

LOGGER = logging.getLogger(__name__)
MAX_FILE_BYTES = 20 * 1024 * 1024
LOG_SUFFIXES = {".jsonl", ".ndjson", ".log"}
BOOTSTRAP_MARKER = "<!-- DASHBOARD_BOOTSTRAP -->"


@dataclass(frozen=True)
class LogFile:
    path: Path
    device: int
    inode: int


class DashboardServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, directory: Path, port: int = 0) -> None:
        self.directory = directory.resolve(strict=True)
        if not self.directory.is_dir():
            raise ValueError("The log directory must be a folder.")
        template = Path(__file__).with_suffix(".html").read_text(encoding="utf-8")
        if template.count(BOOTSTRAP_MARKER) != 1:
            raise ValueError("The dashboard template has an invalid bootstrap marker.")
        self.api_token = secrets.token_urlsafe(32)
        self.dashboard = template.replace(
            BOOTSTRAP_MARKER,
            f'<meta name="dashboard-api-token" content="{self.api_token}">',
        ).encode("utf-8")
        self.files: dict[str, LogFile] = {}
        self.files_lock = threading.Lock()
        super().__init__(("127.0.0.1", port), DashboardHandler)
        self.origin = f"http://127.0.0.1:{self.server_port}"


class DashboardHandler(BaseHTTPRequestHandler):
    server: DashboardServer

    def log_message(self, format: str, *args: object) -> None:
        LOGGER.info(format, *args)

    def _send(self, status: int, body: bytes, content_type: str) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header(
            "Content-Security-Policy",
            "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; "
            "connect-src 'self'; img-src data:; object-src 'none'; base-uri 'none'; "
            "form-action 'none'; frame-ancestors 'none'",
        )
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            LOGGER.warning("Dashboard client disconnected before the response completed.")

    def _json(self, status: int, value: object) -> None:
        self._send(status, json.dumps(value).encode("utf-8"), "application/json; charset=utf-8")

    def do_GET(self) -> None:
        expected_host = f"127.0.0.1:{self.server.server_port}"
        if (
            self.headers.get("Host") != expected_host
            or self.headers.get("Origin") not in (None, self.server.origin)
            or self.headers.get("Sec-Fetch-Site") == "cross-site"
        ):
            self._json(403, {"error": "Only local same-origin dashboard requests are allowed."})
            return
        try:
            route = urlsplit(self.path)
        except ValueError:
            self._json(400, {"error": "Malformed dashboard request."})
            return
        if route.scheme or route.netloc or route.query or route.fragment:
            self._json(404, {"error": "Unknown dashboard endpoint."})
            return
        if route.path in ("/", "/dashboard.html"):
            self._send(200, self.server.dashboard, "text/html; charset=utf-8")
            return
        supplied = self.headers.get("X-Log-Dashboard-Token", "")
        if not hmac.compare_digest(supplied.encode("utf-8"), self.server.api_token.encode("utf-8")):
            self._json(403, {"error": "Dashboard access expired. Reload the page."})
            return
        if route.path == "/api/files":
            self._list_files()
        elif route.path.startswith("/api/files/"):
            self._read_file(route.path.removeprefix("/api/files/"))
        else:
            self._json(404, {"error": "Unknown dashboard endpoint."})

    def _list_files(self) -> None:
        try:
            candidates = sorted(self.server.directory.iterdir())
        except OSError:
            LOGGER.error("Cannot list the dashboard log directory.")
            self._json(500, {"error": "Cannot list the log directory. Check folder permissions."})
            return
        registered: dict[str, LogFile] = {}
        entries: list[dict[str, str | int]] = []
        warnings: list[str] = []
        for path in candidates:
            if path.suffix.lower() not in LOG_SUFFIXES:
                continue
            try:
                metadata = path.stat(follow_symlinks=False)
            except OSError:
                warnings.append(f"{path.name}: cannot inspect this file; refresh to retry.")
                continue
            if not stat.S_ISREG(metadata.st_mode):
                continue
            identifier = hashlib.sha256(path.name.encode("utf-8")).hexdigest()
            registered[identifier] = LogFile(path, metadata.st_dev, metadata.st_ino)
            entries.append({
                "id": identifier, "name": path.name, "size": metadata.st_size,
                "lastModified": metadata.st_mtime_ns // 1_000_000,
            })
        with self.server.files_lock:
            self.server.files = registered
        self._json(200, {
            "directory": str(self.server.directory), "files": entries, "warnings": warnings,
        })

    def _read_file(self, identifier: str) -> None:
        with self.server.files_lock:
            entry = self.server.files.get(identifier)
        if entry is None:
            self._json(404, {"error": "Log file not found. Refresh the file list."})
            return
        try:
            if entry.path.is_symlink():
                self._json(409, {"error": "Log file changed. Refresh the file list."})
                return
            with entry.path.open("rb") as stream:
                metadata = os.fstat(stream.fileno())
                # Match the opened file to the listing before reading any contents.
                if (
                    not stat.S_ISREG(metadata.st_mode)
                    or (metadata.st_dev, metadata.st_ino) != (entry.device, entry.inode)
                ):
                    self._json(409, {"error": "Log file changed. Refresh the file list."})
                    return
                if metadata.st_size > MAX_FILE_BYTES:
                    self._json(413, {"error": "Log file exceeds the 20 MiB limit."})
                    return
                contents = stream.read(MAX_FILE_BYTES + 1)
        except FileNotFoundError:
            self._json(404, {"error": "Log file no longer exists. Refresh the file list."})
            return
        except OSError:
            LOGGER.error("Cannot read a selected dashboard log file.")
            self._json(500, {"error": "Cannot read the log file. Check file permissions."})
            return
        if len(contents) > MAX_FILE_BYTES:
            self._json(413, {"error": "Log file exceeds the 20 MiB limit."})
            return
        self._send(200, contents, "application/x-ndjson; charset=utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--directory", type=Path, default=Path(__file__).resolve().parents[1] / "logs",
        help="Folder listed automatically (default: repository-root logs).",
    )
    parser.add_argument("--port", type=int, default=0, help="Loopback port; 0 selects a free port.")
    parser.add_argument(
        "--no-browser", action="store_true", help="Print the URL without opening it.",
    )
    args = parser.parse_args()
    if not 0 <= args.port <= 65535:
        parser.error("--port must be between 0 and 65535.")
    try:
        server = DashboardServer(args.directory, args.port)
    except (OSError, ValueError) as error:
        parser.error(f"Cannot start the dashboard: {error}")
    with server:
        url = f"{server.origin}/"
        print(f"Dashboard: {url}", flush=True)
        print(f"Log folder: {server.directory}", flush=True)
        print("Read-only local server. Press Ctrl+C to stop.", flush=True)
        if not args.no_browser and not webbrowser.open(url):
            LOGGER.warning("Could not open a browser automatically. Open the printed URL manually.")
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            print("\nDashboard stopped.", flush=True)


if __name__ == "__main__":
    main()
