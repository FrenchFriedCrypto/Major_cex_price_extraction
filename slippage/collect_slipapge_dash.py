#!/usr/bin/env python3
"""Serve the live slippage HTML dashboard locally, reading the collector output."""

from __future__ import annotations

import argparse
import json
import sys
import webbrowser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

if __package__ in {None, ""}:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from slippage.dashboard import (
    DEFAULT_BATCHES_DB,
    DEFAULT_DB,
    DashboardData,
    DashboardError,
    parse_filters,
)

ASSETS = Path(__file__).resolve().parent / "dashboard_assets"


def make_handler(data):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def send_body(self, status, body, content_type):
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Referrer-Policy", "no-referrer")
            self.send_header(
                "Content-Security-Policy",
                "default-src 'self'; script-src 'self'; "
                "style-src 'self'; img-src 'self' data:; object-src 'none'; "
                "base-uri 'none'; frame-ancestors 'none'",
            )
            self.end_headers()
            try:
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
                pass

        def send_json(self, status, payload):
            self.send_body(
                status,
                json.dumps(payload, allow_nan=False).encode(),
                "application/json; charset=utf-8",
            )

        def do_GET(self):
            expected = {
                f"127.0.0.1:{self.server.server_port}",
                f"localhost:{self.server.server_port}",
            }
            if self.headers.get("Host") not in expected:
                self.send_json(
                    403, {"error": "Only local dashboard requests are accepted."}
                )
                return
            origin = self.headers.get("Origin")
            if origin and origin not in {f"http://{host}" for host in expected}:
                self.send_json(
                    403, {"error": "Cross-origin requests are not accepted."}
                )
                return
            url = urlsplit(self.path)
            if url.path == "/api/dashboard":
                try:
                    self.send_json(200, data.payload(parse_filters(url.query)))
                except ValueError as exc:
                    self.send_json(400, {"error": str(exc)})
                except DashboardError as exc:
                    self.send_json(503, {"error": str(exc)})
                return
            assets = {
                "/": ("index.html", "text/html"),
                "/dashboard.css": ("dashboard.css", "text/css"),
                "/dashboard.js": ("dashboard.js", "text/javascript"),
            }
            if url.path not in assets:
                self.send_json(404, {"error": "Not found."})
                return
            name, mime = assets[url.path]
            self.send_body(200, (ASSETS / name).read_bytes(), mime + "; charset=utf-8")

    return Handler


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, default=DEFAULT_DB)
    parser.add_argument(
        "--batches-db",
        type=Path,
        default=DEFAULT_BATCHES_DB,
        help="symbol membership database (default: repository batches.db)",
    )
    parser.add_argument("--port", type=int, default=8766)
    parser.add_argument(
        "--max-rows",
        type=int,
        default=100_000,
        help="recent observation limit, applied before filters (default: 100000)",
    )
    parser.add_argument(
        "--open", action="store_true", help="open the dashboard in your browser"
    )
    args = parser.parse_args(argv)
    if not 1 <= args.port <= 65535:
        parser.error("--port must be between 1 and 65535")
    if not 1 <= args.max_rows <= 1_000_000:
        parser.error("--max-rows must be between 1 and 1000000")
    return args


def main(argv=None):
    args = parse_args(argv)
    data = DashboardData(args.db, batches_db=args.batches_db, max_rows=args.max_rows)
    try:
        with ThreadingHTTPServer(
            ("127.0.0.1", args.port), make_handler(data)
        ) as server:
            url = f"http://127.0.0.1:{server.server_port}"
            print(
                f"Slippage dashboard: {url}\nDatabase (read-only): {data.path}\n"
                f"Window: latest {args.max_rows:,} observations. Ctrl+C to stop.",
                flush=True,
            )
            if args.open:
                webbrowser.open(url)
            try:
                server.serve_forever()
            except KeyboardInterrupt:
                pass
    except OSError as exc:
        print(f"Cannot start dashboard: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
