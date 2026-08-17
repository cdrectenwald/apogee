from __future__ import annotations

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse

from .pipeline import DB_PATH, ROOT, build, investigation, mitigate, summary

WEB_DIR = ROOT / "web"


class Handler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        path = urlparse(self.path).path
        if path == "/api/health":
            self._json({"status": "ok", "database": str(DB_PATH)})
        elif path in ("/api/metrics", "/api/fleet-health"):
            self._json(summary())
        elif path == "/api/investigation":
            self._json(investigation())
        elif path in ("/", "/index.html"):
            self._file(WEB_DIR / "index.html", "text/html; charset=utf-8")
        else:
            self.send_error(404)

    def do_POST(self) -> None:
        path = urlparse(self.path).path
        if path == "/api/demo/ingest":
            try:
                result = build(seed=42, requests=18_000)
                self._json(
                    {
                        "status": "completed",
                        "evidence": {
                            "raw": result.raw,
                            "silver": result.silver,
                            "duplicates_removed": result.duplicates_removed,
                            "quarantined": result.quarantined,
                            "late_events": result.late_events,
                            "anomalous_windows": result.anomalous_windows,
                            "elapsed_seconds": result.elapsed_seconds,
                        },
                    }
                )
            except Exception as exc:  # noqa: BLE001 - API boundary returns a safe error
                self._json({"status": "failed", "error": str(exc)}, status=500)
        elif path == "/api/demo/mitigate":
            try:
                self._json({"status": "completed", "evidence": mitigate()})
            except Exception as exc:  # noqa: BLE001 - API boundary returns a safe error
                self._json({"status": "failed", "error": str(exc)}, status=500)
        else:
            self.send_error(404)

    def _json(self, payload: dict, status: int = 200) -> None:
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _file(self, path: Path, content_type: str) -> None:
        body = path.read_bytes()
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, fmt: str, *args) -> None:
        print(f"[api] {fmt % args}")


def serve(host: str, port: int) -> None:
    server = ThreadingHTTPServer((host, port), Handler)
    print(f"Apogee console: http://{host}:{port}")
    print("Press Ctrl+C to stop.")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nStopped.")
