"""The external HTTP destination of the stopped-retry chaos scenario.

Runs inside the pinned Python tool image and uses only the standard library. Handles POST /events
according to the mode file in --state-dir ("503" or "204"):
- In "503" mode, replies 503 Service Unavailable and appends a refusal entry to events.ndjson.
- In "204" mode, replies 204 No Content, appends each delivered JSON record as a single compact line
  to delivered.ndjson, and appends a delivery entry to events.ndjson.

Every event is also written as one JSON line to stdout and flushed immediately.
"""

from __future__ import annotations

import argparse
import http.server
import json
import pathlib
import sys
import threading
import time
from urllib.parse import urlsplit


class State:
    def __init__(self, state_dir: pathlib.Path) -> None:
        self.state_dir = state_dir
        self.mode_file = state_dir / "mode"
        self.events_file = state_dir / "events.ndjson"
        self.delivered_file = state_dir / "delivered.ndjson"
        self.lock = threading.Lock()
        self.refused_count = 0
        self.delivered_count = 0

    def current_mode(self) -> str:
        try:
            return self.mode_file.read_text(encoding="utf-8").strip() or "503"
        except FileNotFoundError:
            return "503"

    def write_event(self, entry: dict) -> None:
        entry["at_ms"] = time.time_ns() // 1_000_000
        line = json.dumps(entry, separators=(",", ":")) + "\n"
        with self.events_file.open("a", encoding="utf-8") as handle:
            handle.write(line)
            handle.flush()
        sys.stdout.write(line)
        sys.stdout.flush()

    def record_refusal(self, body_bytes: int) -> None:
        with self.lock:
            self.refused_count += 1
            self.write_event(
                {
                    "kind": "refused",
                    "seq": self.refused_count,
                    "bytes": body_bytes,
                }
            )

    def record_delivery(self, payload: bytes) -> None:
        decoded = json.loads(payload.decode("utf-8"))
        records = decoded if isinstance(decoded, list) else [decoded]
        lines = [json.dumps(rec, separators=(",", ":")) + "\n" for rec in records]
        with self.lock:
            with self.delivered_file.open("a", encoding="utf-8") as handle:
                handle.writelines(lines)
                handle.flush()
            self.delivered_count += len(records)
            self.write_event(
                {
                    "kind": "delivered",
                    "count": len(records),
                    "total_delivered": self.delivered_count,
                    "event_ids": [rec.get("event_id") for rec in records if isinstance(rec, dict)],
                }
            )


class DestinationServer(http.server.ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, address: tuple[str, int], state: State) -> None:
        super().__init__(address, DestinationHandler)
        self.state = state


class DestinationHandler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002
        return

    def do_GET(self) -> None:
        if urlsplit(self.path).path == "/health":
            body = b"ok\n"
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        self.send_response(404)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_POST(self) -> None:
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length) if length > 0 else b""
        if urlsplit(self.path).path != "/events":
            self.send_response(404)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        state: State = self.server.state  # type: ignore[attr-defined]
        mode = state.current_mode()
        if mode == "204":
            try:
                state.record_delivery(body)
            except Exception as err:  # noqa: BLE001
                state.write_event({"kind": "bad_payload", "error": str(err)})
                self.send_response(400)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            self.send_response(204)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        state.record_refusal(len(body))
        self.send_response(503)
        self.send_header("Content-Length", "0")
        self.end_headers()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--state-dir", type=pathlib.Path, required=True)
    args = parser.parse_args()
    args.state_dir.mkdir(parents=True, exist_ok=True)
    state = State(args.state_dir)
    server = DestinationServer(("0.0.0.0", args.port), state)
    with state.lock:
        state.write_event({"kind": "listening", "port": server.server_address[1]})
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
