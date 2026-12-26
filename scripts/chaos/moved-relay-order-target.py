"""The external HTTP target and wave sender of the moved-relay-order scenario.

Runs inside the pinned Python tool image and uses only the standard library.

Server mode (default):
- Starts holding POST /events requests open until POST /control/release arrives. Because the
  emitter's HTTP client declares MAX REQUESTS 1, the first request blocks the emitter on node-3
  while the relay moves across servers and later batches pile up behind its full queue.
- GET /control/status reports {holding, in_flight, delivered}.
- POST /control/release unblocks the held request and lets every subsequent POST /events succeed
  immediately, recording each JSON event in exact arrival order.
- GET /events returns every delivered event as NDJSON in arrival order.
- POST /control/send posts a JSON list of records one by one to a Nervix HTTP endpoint ingestor
  and reports how many were accepted (HTTP 200/202).
"""

from __future__ import annotations

import argparse
import http.client
import http.server
import json
import sys
import threading
import time
from urllib.parse import urlsplit


class TargetState:
    def __init__(self, hold_initially: bool = True) -> None:
        self.cond = threading.Condition()
        self.holding = hold_initially
        self.delay_ms = 0
        self.in_flight = 0
        self.events: list[dict] = []
        self.log_lock = threading.Lock()

    def log(self, entry: dict) -> None:
        entry["at_ms"] = time.time_ns() // 1_000_000
        line = json.dumps(entry, separators=(",", ":"), sort_keys=True) + "\n"
        with self.log_lock:
            sys.stdout.write(line)
            sys.stdout.flush()

    def status(self) -> dict:
        with self.cond:
            return {
                "holding": self.holding,
                "in_flight": self.in_flight,
                "delivered": len(self.events),
            }

    def release(self, delay_ms: int = 0) -> dict:
        with self.cond:
            self.holding = False
            self.delay_ms = max(0, int(delay_ms))
            self.cond.notify_all()
            st = {
                "holding": self.holding,
                "delay_ms": self.delay_ms,
                "in_flight": self.in_flight,
                "delivered": len(self.events),
            }
        self.log({"kind": "released", **st})
        return st

    def receive_event(self, payload: dict) -> int:
        with self.cond:
            self.in_flight += 1
            self.cond.notify_all()
            if self.holding:
                self.log({"kind": "held", "event_id": payload.get("event_id")})
            while self.holding:
                self.cond.wait()
            arrival_index = len(self.events)
            record = dict(payload)
            record["arrival_index"] = arrival_index
            self.events.append(record)
            delay_ms = self.delay_ms
        if delay_ms > 0:
            time.sleep(delay_ms / 1000.0)
        with self.cond:
            self.in_flight -= 1
            self.cond.notify_all()
        self.log({"kind": "delivered", "arrival_index": arrival_index, "event_id": payload.get("event_id")})
        return arrival_index

    def events_ndjson(self) -> bytes:
        with self.cond:
            lines = [json.dumps(ev, separators=(",", ":"), sort_keys=True) for ev in self.events]
        return ("\n".join(lines) + ("\n" if lines else "")).encode("utf-8")


def send_records(url: str, host_header: str, records: list[dict], retry_first_seconds: float) -> dict:
    parsed = urlsplit(url)
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or 8080
    path = parsed.path or "/"
    accepted = 0
    deadline = time.monotonic() + retry_first_seconds
    for index, record in enumerate(records):
        body = json.dumps(record, separators=(",", ":")).encode("utf-8")
        while True:
            conn = http.client.HTTPConnection(host, port, timeout=30)
            try:
                conn.request(
                    "POST",
                    path,
                    body=body,
                    headers={
                        "Host": host_header,
                        "Content-Type": "application/json",
                        "Content-Length": str(len(body)),
                    },
                )
                resp = conn.getresponse()
                resp_body = resp.read().decode("utf-8", errors="replace")
                status = resp.status
            except OSError as exc:
                status = 0
                resp_body = str(exc)
            finally:
                conn.close()
            if status in (200, 202):
                accepted += 1
                break
            if index == 0 and time.monotonic() < deadline and status in (0, 404, 502, 503):
                time.sleep(0.25)
                continue
            return {
                "ok": False,
                "accepted": accepted,
                "failed_index": index,
                "status": status,
                "body": resp_body[:400],
            }
    return {"ok": True, "accepted": accepted}


class TargetServer(http.server.ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, address: tuple[str, int], state: TargetState) -> None:
        super().__init__(address, TargetHandler)
        self.state = state


class TargetHandler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002
        return

    def _read_body(self) -> bytes:
        length = int(self.headers.get("Content-Length", "0"))
        return self.rfile.read(length) if length > 0 else b""

    def _send_bytes(self, status: int, content_type: str, body: bytes) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_json(self, status: int, obj: dict) -> None:
        self._send_bytes(status, "application/json", json.dumps(obj, separators=(",", ":")).encode("utf-8"))

    def do_GET(self) -> None:  # noqa: N802
        path = urlsplit(self.path).path
        if path == "/control/status":
            self._send_json(200, self.server.state.status())  # type: ignore[attr-defined]
            return
        if path == "/events":
            self._send_bytes(200, "application/x-ndjson", self.server.state.events_ndjson())  # type: ignore[attr-defined]
            return
        self._send_json(404, {"error": "not found"})

    def do_POST(self) -> None:  # noqa: N802
        path = urlsplit(self.path).path
        raw = self._read_body()
        if path == "/events":
            try:
                payload = json.loads(raw.decode("utf-8"))
            except Exception as exc:  # noqa: BLE001
                self._send_json(400, {"error": str(exc)})
                return
            idx = self.server.state.receive_event(payload)  # type: ignore[attr-defined]
            self._send_json(200, {"ok": True, "arrival_index": idx})
            return
        if path == "/control/release":
            delay_ms = 0
            if raw:
                try:
                    delay_ms = int(json.loads(raw.decode("utf-8")).get("delay_ms", 0))
                except Exception:  # noqa: BLE001
                    delay_ms = 0
            self._send_json(200, self.server.state.release(delay_ms))  # type: ignore[attr-defined]
            return
        if path == "/control/send":
            try:
                req = json.loads(raw.decode("utf-8"))
                result = send_records(
                    req["url"],
                    req["host"],
                    req["records"],
                    float(req.get("retry_first_seconds", 30.0)),
                )
            except Exception as exc:  # noqa: BLE001
                self._send_json(400, {"ok": False, "error": str(exc)})
                return
            self._send_json(200 if result.get("ok") else 502, result)
            return
        self._send_json(404, {"error": "not found"})


def call_server(port: int, method: str, path: str) -> int:
    body = sys.stdin.buffer.read() if method == "POST" else b""
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=60)
    try:
        headers = {"Content-Length": str(len(body))}
        if method == "POST" and body:
            headers["Content-Type"] = "application/json"
        conn.request(method, path, body=body if method == "POST" else None, headers=headers)
        resp = conn.getresponse()
        data = resp.read()
        sys.stdout.buffer.write(data)
        sys.stdout.buffer.flush()
        return 0 if 200 <= resp.status < 300 else 1
    finally:
        conn.close()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--call", nargs=2, metavar=("METHOD", "PATH"))
    args = parser.parse_args()
    if args.call:
        return call_server(args.port, args.call[0].upper(), args.call[1])
    state = TargetState(hold_initially=True)
    server = TargetServer(("0.0.0.0", args.port), state)
    state.log({"kind": "listening", "port": args.port})
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
