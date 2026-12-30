"""The external endpoint client of the endpoints, paused-endpoint, stopped-requests,
hostname-handover and kept-connections scenarios.

Runs inside the pinned Python tool image and uses only the standard library. Five modes share one
ledger format, one NDJSON object per line on standard output, flushed as it is written, so the
runner reads the ledger from the container's log and the client writes nothing into the run's
directories:

http         Posts every record of the input file to an HTTP endpoint route, one record due per
             interval on the monotonic clock, through the nodes in turn. An attempt that ends
             without HTTP 200 is attempted again through the next node: the sender owns retry. Every
             attempt is one ledger line, so the verifier knows which records the endpoint accepted
             and which it may have delivered without saying so.
websocket    Opens one WebSocket connection, sends its records as text frames, waits for the runner
             to replace the source, sends one more frame on the retained connection and records how
             the endpoint closes it, then opens a new connection and sends the remaining records.
posts        Posts every record of the input file once to an HTTP endpoint route, from several
             workers, each due one record per interval on the monotonic clock, through the nodes in
             turn. Nothing is attempted again: the one answer a post gets is the endpoint's verdict
             on its record. Every post is one ledger line, with its status, retry delay and the
             length of its body, or the error that ended it.
routes       Posts every record of the input file once, like posts, to the node, hostname and path the
             record itself names in its target, host and path. The records of the input take turns
             over the workers, so an input whose records take turns over as many routes gives every
             route a worker of its own. The ledger line names the route too, and when the answer was
             complete.
connections  Sends every record of the input file once, from five workers per node, each due one
             record per interval on the monotonic clock. Four send WebSocket text frames. One keeps
             a connection to the endpoint that answers every frame and waits for each answer. One
             keeps a connection to the endpoint that answers none and only sends. One opens a
             connection for every record. One sends two frames every second interval, the second
             before the answer to the first, to an endpoint whose ingestors do not all answer. The
             fifth posts its records to an HTTP endpoint. A worker opens a connection again only
             when the endpoint ended the one it had, and none sends a record twice. Every opening,
             frame and end of a connection and every post is one ledger line.

Hold and stop files follow the continuous load's contract: while the hold file exists and names a
count of records the client has already sent, it waits, and the runner releases it by removing the
file. An empty hold file holds the client where it stands. The posts, routes and connections modes
read only the stop file.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import http.client
import json
import os
import pathlib
import select
import socket
import struct
import sys
import threading
import time
from collections.abc import Callable, Iterator
from typing import NamedTuple

WEBSOCKET_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
# The HTTP status of an acknowledged endpoint request whose graph acknowledgement completed.
ACCEPTED = 200


def monotonic_ms() -> int:
    return time.monotonic_ns() // 1_000_000


def wall_ms() -> int:
    return time.time_ns() // 1_000_000


class Ledger:
    """Writes one JSON object per line to standard output and flushes it, so a killed client loses
    no written line. Workers share one ledger, and its lock keeps every line whole."""

    def __init__(self) -> None:
        self.lock = threading.Lock()

    def write(self, entry: dict) -> None:
        entry["at_ms"] = wall_ms()
        line = json.dumps(entry, separators=(",", ":"), sort_keys=True) + "\n"
        with self.lock:
            sys.stdout.write(line)
            sys.stdout.flush()


class Control:
    """The runner's hold and stop files."""

    def __init__(self, directory: pathlib.Path, hold: str, stop: str) -> None:
        self.hold = directory / hold
        self.stop = directory / stop

    def stopped(self) -> bool:
        return self.stop.exists()

    def held(self, produced: int) -> bool:
        if not self.hold.exists():
            return False
        try:
            boundary = self.hold.read_text(encoding="utf-8").strip()
        except FileNotFoundError:
            return False
        if not boundary:
            return True
        return produced >= int(boundary)

    def wait_while_held(self, produced: int) -> None:
        while self.held(produced) and not self.stopped():
            time.sleep(0.2)


def read_records(path: pathlib.Path) -> list[str]:
    lines = path.read_text(encoding="utf-8").splitlines()
    return [line for line in lines if line]


def parse_target(target: str) -> tuple[str, int]:
    host, separator, port = target.rpartition(":")
    if not separator or not host:
        raise SystemExit(f"endpoint client: target {target!r} is not HOST:PORT")
    return host, int(port)


def post_once(target: str, host_header: str, path: str, body: bytes, timeout: float) -> dict:
    """One HTTP attempt. Returns the attempt's status, retry delay, body length and outcome object,
    or its error. The outcome is None both without a body and with one that holds no object, so the
    length tells the two apart."""
    address, port = parse_target(target)
    connection = http.client.HTTPConnection(address, port, timeout=timeout)
    try:
        connection.request("POST", path, body=body, headers={
            "Host": host_header,
            "Content-Type": "application/json",
            "Connection": "close",
        })
        response = connection.getresponse()
        payload = response.read(4096)
        retry_after = response.getheader("Retry-After")
        outcome = None
        try:
            decoded = json.loads(payload.decode("utf-8")) if payload else None
        except (UnicodeDecodeError, ValueError):
            decoded = None
        if isinstance(decoded, dict):
            outcome = decoded
        return {"status": response.status, "retry_after": retry_after, "body_bytes": len(payload),
                "outcome": outcome}
    except OSError as error:
        return {"status": None, "error": f"{type(error).__name__}: {error}"}
    except http.client.HTTPException as error:
        return {"status": None, "error": f"{type(error).__name__}: {error}"}
    finally:
        connection.close()


def retry_delay_seconds(attempt: dict) -> float:
    retry_after = attempt.get("retry_after")
    if retry_after is not None:
        try:
            return max(0.2, float(retry_after))
        except ValueError:
            return 1.0
    if attempt.get("status") is None:
        return 0.5
    return 1.0


def run_http(arguments: argparse.Namespace) -> int:
    targets = arguments.targets.split(",")
    records = read_records(pathlib.Path(arguments.input))
    ledger = Ledger()
    control = Control(pathlib.Path(arguments.control), arguments.hold_file, arguments.stop_file)
    interval_ms = arguments.interval_ms
    catch_up_ms = interval_ms // 2
    produced = 0
    due_ms = monotonic_ms()
    for record in records:
        now = monotonic_ms()
        if now < due_ms:
            time.sleep((due_ms - now) / 1000)
        control.wait_while_held(produced)
        if control.stopped():
            break
        sequence = json.loads(record)["sequence"]
        body = record.encode("utf-8")
        deadline_ms = monotonic_ms() + arguments.record_deadline_seconds * 1000
        attempt_number = 0
        accepted = False
        while not accepted:
            target = targets[(sequence + attempt_number) % len(targets)]
            started_ms = wall_ms()
            attempt = post_once(target, arguments.host, arguments.path, body, arguments.attempt_timeout_seconds)
            ledger.write({"kind": "http_attempt", "sequence": sequence, "attempt": attempt_number,
                          "target": target, "started_ms": started_ms, **attempt})
            attempt_number += 1
            if attempt.get("status") == ACCEPTED:
                accepted = True
                break
            if monotonic_ms() >= deadline_ms:
                ledger.write({"kind": "http_abandoned", "sequence": sequence, "attempts": attempt_number})
                break
            if control.stopped():
                ledger.write({"kind": "http_interrupted", "sequence": sequence, "attempts": attempt_number})
                return 0
            time.sleep(retry_delay_seconds(attempt))
        produced += 1
        now = monotonic_ms()
        if now - due_ms <= catch_up_ms:
            due_ms += interval_ms
        else:
            due_ms = now + interval_ms
    ledger.write({"kind": "http_finished", "produced": produced})
    return 0


def paced(items: list, interval_ms: int, control: Control) -> Iterator:
    """Yields the items, one due per interval on the monotonic clock, until the stop file appears. An
    item up to half an interval late is caught up, and a later one moves every item after it."""
    due_ms = monotonic_ms()
    for item in items:
        now = monotonic_ms()
        if now < due_ms:
            time.sleep((due_ms - now) / 1000)
        if control.stopped():
            return
        yield item
        now = monotonic_ms()
        if now - due_ms <= interval_ms // 2:
            due_ms += interval_ms
        else:
            due_ms = now + interval_ms


class Route(NamedTuple):
    """Where one record is posted: a node's HOST:PORT listener, the Host header and the path."""

    target: str
    host: str
    path: str


def post_each_once(arguments: argparse.Namespace, post: Callable[[int, str], dict]) -> int:
    """Posts each record once through POST, which returns the record's ledger line. Worker w takes
    every workers-th record from record w on, so every record has exactly one post, and a record the
    endpoint did not take is never sent again: the runner judges every answer."""
    records = read_records(pathlib.Path(arguments.input))
    ledger = Ledger()
    control = Control(pathlib.Path(arguments.control), arguments.hold_file, arguments.stop_file)

    def work(worker: int) -> None:
        posted = 0
        for record in paced(records[worker::arguments.workers], arguments.interval_ms, control):
            ledger.write(post(worker, record))
            posted += 1
        ledger.write({"kind": "posts_finished", "worker": worker, "posted": posted})

    workers = [threading.Thread(target=work, args=(worker,)) for worker in range(arguments.workers)]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join()
    return 0


def run_posts(arguments: argparse.Namespace) -> int:
    """Posts each record once to the one route of the arguments, through the nodes in turn."""
    targets = arguments.targets.split(",")

    def post(worker: int, record: str) -> dict:
        sequence = json.loads(record)["sequence"]
        target = targets[sequence % len(targets)]
        started_ms = wall_ms()
        attempt = post_once(target, arguments.host, arguments.path, record.encode("utf-8"),
                            arguments.attempt_timeout_seconds)
        return {"kind": "post", "sequence": sequence, "worker": worker, "target": target,
                "started_ms": started_ms, "ended_ms": wall_ms(), **attempt}

    return post_each_once(arguments, post)


def run_routes(arguments: argparse.Namespace) -> int:
    """Posts each record once to the route it names."""

    def post(worker: int, record: str) -> dict:
        fields = json.loads(record)
        route = Route(fields["target"], fields["host"], fields["path"])
        started_ms = wall_ms()
        attempt = post_once(route.target, route.host, route.path, record.encode("utf-8"),
                            arguments.attempt_timeout_seconds)
        return {"kind": "post", "sequence": fields["sequence"], "worker": worker, **route._asdict(),
                "started_ms": started_ms, "ended_ms": wall_ms(), **attempt}

    return post_each_once(arguments, post)


class WebSocket:
    """A minimal RFC 6455 client: one connection, masked text frames out, frames read until close."""

    def __init__(self, target: str, host_header: str, path: str, timeout: float) -> None:
        address, port = parse_target(target)
        self.socket = socket.create_connection((address, port), timeout=timeout)
        # Every frame leaves at once. Otherwise the second of two frames in a row would wait on this side
        # until the endpoint's host confirms the first one, which is often no sooner than its answer.
        self.socket.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.buffer = b""
        # True once the endpoint ended the connection in order, after everything it sent.
        self.ended = False
        key = base64.b64encode(os.urandom(16)).decode("ascii")
        request = (f"GET {path} HTTP/1.1\r\nHost: {host_header}\r\nUpgrade: websocket\r\n"
                   f"Connection: Upgrade\r\nSec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n")
        self.socket.sendall(request.encode("ascii"))
        head = self.read_until(b"\r\n\r\n")
        lines = head.decode("latin-1").split("\r\n")
        self.status = int(lines[0].split(" ")[1])
        headers = {}
        for line in lines[1:]:
            name, _, value = line.partition(":")
            headers[name.strip().lower()] = value.strip()
        expected = base64.b64encode(hashlib.sha1((key + WEBSOCKET_GUID).encode("ascii")).digest()).decode("ascii")
        self.accepted = self.status == 101 and headers.get("sec-websocket-accept") == expected

    def read_until(self, marker: bytes) -> bytes:
        while marker not in self.buffer:
            chunk = self.socket.recv(4096)
            if not chunk:
                raise ConnectionError("the connection ended during the opening handshake")
            self.buffer += chunk
        head, _, self.buffer = self.buffer.partition(marker)
        return head

    def read_exact(self, count: int) -> bytes:
        while len(self.buffer) < count:
            chunk = self.socket.recv(4096)
            if not chunk:
                self.ended = True
                raise ConnectionError("the connection ended inside a frame")
            self.buffer += chunk
        data, self.buffer = self.buffer[:count], self.buffer[count:]
        return data

    def send_text(self, text: str) -> None:
        payload = text.encode("utf-8")
        mask = os.urandom(4)
        length = len(payload)
        if length < 126:
            header = struct.pack("!BB", 0x81, 0x80 | length)
        elif length < 65536:
            header = struct.pack("!BBH", 0x81, 0x80 | 126, length)
        else:
            header = struct.pack("!BBQ", 0x81, 0x80 | 127, length)
        masked = bytes(byte ^ mask[index % 4] for index, byte in enumerate(payload))
        self.socket.sendall(header + mask + masked)

    def send_control(self, opcode: int, payload: bytes) -> None:
        mask = os.urandom(4)
        masked = bytes(byte ^ mask[index % 4] for index, byte in enumerate(payload))
        self.socket.sendall(struct.pack("!BB", 0x80 | opcode, 0x80 | len(payload)) + mask + masked)

    def read_frame(self) -> dict | None:
        """Reads one frame. Returns a text frame's text, or `closed` for a close frame or the end of
        the connection, and nothing for any other frame, of which it answers a ping."""
        try:
            first, second = self.read_exact(2)
            opcode = first & 0x0F
            length = second & 0x7F
            if length == 126:
                (length,) = struct.unpack("!H", self.read_exact(2))
            elif length == 127:
                (length,) = struct.unpack("!Q", self.read_exact(8))
            payload = self.read_exact(length)
            if opcode == 0x9:
                self.send_control(0xA, payload)
        except (ConnectionError, OSError) as error:
            return {"closed": "connection", "code": None, "reason": f"{type(error).__name__}: {error}"}
        if opcode == 0x1:
            return {"text": payload.decode("utf-8", "replace")}
        if opcode == 0x8:
            code = struct.unpack("!H", payload[:2])[0] if len(payload) >= 2 else None
            return {"closed": "frame", "code": code, "reason": payload[2:].decode("utf-8", "replace")}
        return None

    def read_message(self, timeout: float) -> dict:
        """Reads frames until a text frame or the connection's end; answers pings."""
        self.socket.settimeout(timeout)
        while True:
            message = self.read_frame()
            if message is not None:
                return message

    def read_arrived(self, timeout: float) -> dict | None:
        """Reads the frames that have arrived, up to a text frame or the connection's end. TIMEOUT
        bounds the rest of a frame that arrived in part."""
        self.socket.settimeout(timeout)
        while self.buffer or select.select([self.socket], [], [], 0)[0]:
            message = self.read_frame()
            if message is not None:
                return message
        return None

    def read_close(self, timeout: float) -> dict:
        """Reads messages until the connection closes; answers pings."""
        while True:
            message = self.read_message(timeout)
            if "closed" in message:
                return message

    def close(self) -> None:
        try:
            self.send_control(0x8, struct.pack("!H", 1000))
        except OSError:
            pass
        self.socket.close()


def wait_for_file(path: pathlib.Path, control: Control, timeout_seconds: int) -> bool:
    deadline = time.monotonic() + timeout_seconds
    while not path.exists():
        if control.stopped() or time.monotonic() >= deadline:
            return False
        time.sleep(0.2)
    return True


def send_frames(connection: WebSocket, label: str, records: list[str], ledger: Ledger, interval_ms: int) -> None:
    for record in records:
        sequence = json.loads(record)["sequence"]
        connection.send_text(record)
        ledger.write({"kind": "ws_sent", "connection": label, "sequence": sequence})
        time.sleep(interval_ms / 1000)


def run_websocket(arguments: argparse.Namespace) -> int:
    records = read_records(pathlib.Path(arguments.input))
    retained, probe, replacement = (records[:arguments.retained_records],
                                    records[arguments.retained_records],
                                    records[arguments.retained_records + 1:])
    ledger = Ledger()
    control = Control(pathlib.Path(arguments.control), arguments.hold_file, arguments.stop_file)
    first = WebSocket(arguments.target, arguments.host, arguments.path, arguments.attempt_timeout_seconds)
    ledger.write({"kind": "ws_open", "connection": "retained", "target": arguments.target,
                  "status": first.status, "accepted": first.accepted})
    if not first.accepted:
        return 1
    send_frames(first, "retained", retained, ledger, arguments.interval_ms)
    ledger.write({"kind": "ws_retained_sent", "count": len(retained)})
    replaced = pathlib.Path(arguments.control) / arguments.replaced_file
    if not wait_for_file(replaced, control, arguments.replacement_timeout_seconds):
        ledger.write({"kind": "ws_replacement_missing"})
        first.close()
        return 1
    probe_sequence = json.loads(probe)["sequence"]
    first.send_text(probe)
    ledger.write({"kind": "ws_probe_sent", "connection": "retained", "sequence": probe_sequence})
    ledger.write({"kind": "ws_retained_closed", "connection": "retained",
                  **first.read_close(arguments.close_timeout_seconds)})
    first.socket.close()
    second = WebSocket(arguments.target, arguments.host, arguments.path, arguments.attempt_timeout_seconds)
    ledger.write({"kind": "ws_open", "connection": "replacement", "target": arguments.target,
                  "status": second.status, "accepted": second.accepted})
    if not second.accepted:
        return 1
    send_frames(second, "replacement", replacement, ledger, arguments.interval_ms)
    ledger.write({"kind": "ws_finished", "count": len(replacement)})
    second.close()
    return 0


class Keeper:
    """One worker of the connections mode that sends WebSocket frames. It keeps at most one connection
    open, sends each of its records once, and writes what became of every opening, frame and
    connection. An `answered` worker waits for the answer to each frame, a `streamed` worker gets
    none, a `reopened` worker opens a connection for every record and waits for its answer, and an
    `ahead` worker sends two frames one right after the other before it waits for their answers."""

    # How long the endpoint has to answer a client that closes its connection, and how long a worker
    # waits before it opens a connection again after a refusal.
    CLOSING_SECONDS = 30.0
    REOPENING_SECONDS = 0.2

    def __init__(self, worker: int, mode: str, target: str, path: str, arguments: argparse.Namespace,
                 ledger: Ledger, control: Control) -> None:
        self.worker = worker
        self.mode = mode
        self.target = target
        self.path = path
        self.arguments = arguments
        self.ledger = ledger
        self.control = control
        self.answered = mode != "streamed"
        self.connection: WebSocket | None = None
        self.opened = 0
        self.sent = 0

    def write(self, kind: str, **fields: object) -> None:
        self.ledger.write({"kind": kind, "worker": self.worker, "mode": self.mode, "target": self.target,
                           "connection": self.opened, **fields})

    def open(self) -> bool:
        """Opens a connection, until the endpoint accepts one or the run stops. Every attempt is one
        ledger line, with the status that answered it or the error that ended it."""
        while not self.control.stopped():
            self.opened += 1
            started_ms = wall_ms()
            try:
                connection = WebSocket(self.target, self.arguments.host, self.path,
                                       self.arguments.attempt_timeout_seconds)
            except (ConnectionError, OSError) as error:
                self.write("opened", started_ms=started_ms, status=None,
                           error=f"{type(error).__name__}: {error}")
                time.sleep(self.REOPENING_SECONDS)
                continue
            self.write("opened", started_ms=started_ms, status=connection.status)
            if not connection.accepted:
                connection.socket.close()
                time.sleep(self.REOPENING_SECONDS)
                continue
            self.connection = connection
            if not self.answered or self.greet():
                return True
        return False

    def greet(self) -> bool:
        """Finishes the endpoint's signaling: it says that it is ready, and so does this client."""
        greeting = self.connection.read_message(self.arguments.answer_timeout_seconds)
        if "closed" in greeting:
            self.ended_by_endpoint(greeting)
            return False
        try:
            self.connection.send_text(self.arguments.ready)
        except OSError:
            self.ended_by_endpoint(self.connection.read_close(self.CLOSING_SECONDS))
            return False
        return True

    def ended_by_endpoint(self, end: dict) -> None:
        self.write("closed", by="endpoint", **end)
        self.connection.socket.close()
        self.connection = None

    def send(self, records: list[str]) -> None:
        """Sends each record as one frame, one right after another, and then waits for their answers
        where the endpoint gives any. The answers come in the order of the frames."""
        started_ms = wall_ms()
        broken = False
        try:
            for record in records:
                self.connection.send_text(record)
        except OSError:
            # The endpoint ended the connection. What it sent before that is still to be read.
            broken = True
        end = None
        for record in records:
            answer = {"outcome": None, "cause": None}
            if self.answered and end is None:
                message = self.connection.read_message(
                    self.CLOSING_SECONDS if broken else self.arguments.answer_timeout_seconds)
                if "closed" in message:
                    end = message
                else:
                    answer = json.loads(message["text"])
            self.write("frame", sequence=json.loads(record)["sequence"], started_ms=started_ms,
                       outcome=answer.get("outcome"), cause=answer.get("cause"))
            self.sent += 1
        if not self.answered and broken:
            end = self.connection.read_close(self.CLOSING_SECONDS)
        elif not self.answered:
            # This endpoint answers no frame, so a message can only be the end of the connection.
            end = self.connection.read_arrived(self.CLOSING_SECONDS)
        if end is not None:
            self.ended_by_endpoint(end)

    def close(self) -> None:
        """Closes the connection and waits for the endpoint to end it too. A client's close frame
        follows its data frames, so an endpoint that answers it with 1000, or that ends the
        connection in order once it has read it, has read them all."""
        try:
            self.connection.send_control(0x8, struct.pack("!H", 1000))
        except OSError:
            pass
        end = self.connection.read_close(self.CLOSING_SECONDS)
        if end["code"] == 1000 or (end["closed"] == "connection" and self.connection.ended):
            self.write("closed", by="client", **end)
            self.connection.socket.close()
            self.connection = None
        else:
            self.ended_by_endpoint(end)

    def run(self, records: list[str]) -> None:
        together = 2 if self.mode == "ahead" else 1
        batches = [records[index:index + together] for index in range(0, len(records), together)]
        for batch in paced(batches, together * self.arguments.interval_ms, self.control):
            if self.connection is None and not self.open():
                break
            self.send(batch)
            if self.mode == "reopened" and self.connection is not None:
                self.close()
        if self.connection is not None:
            self.close()
        self.write("connections_finished", sent=self.sent)


class Poster:
    """The worker of the connections mode that posts each of its records once to an HTTP endpoint and
    writes how the endpoint answered it."""

    def __init__(self, worker: int, mode: str, target: str, path: str, arguments: argparse.Namespace,
                 ledger: Ledger, control: Control) -> None:
        self.worker = worker
        self.mode = mode
        self.target = target
        self.path = path
        self.arguments = arguments
        self.ledger = ledger
        self.control = control

    def run(self, records: list[str]) -> None:
        posted = 0
        for record in paced(records, self.arguments.interval_ms, self.control):
            started_ms = wall_ms()
            attempt = post_once(self.target, self.arguments.host, self.path, record.encode("utf-8"),
                                self.arguments.attempt_timeout_seconds)
            self.ledger.write({"kind": "post", "sequence": json.loads(record)["sequence"], "worker": self.worker,
                               "mode": self.mode, "target": self.target, "started_ms": started_ms, **attempt})
            posted += 1
        self.ledger.write({"kind": "connections_finished", "worker": self.worker, "mode": self.mode,
                           "target": self.target, "sent": posted})


def run_connections(arguments: argparse.Namespace) -> int:
    """Runs five workers for every node. Worker w takes every workers-th record from record w on, so
    every record is sent at most once, and one whose connection ended or whose post was refused is
    never sent again: the runner judges what became of every one."""
    records = read_records(pathlib.Path(arguments.input))
    ledger = Ledger()
    control = Control(pathlib.Path(arguments.control), arguments.hold_file, arguments.stop_file)
    kinds = {"answered": (Keeper, arguments.answered_path), "streamed": (Keeper, arguments.streamed_path),
             "reopened": (Keeper, arguments.answered_path), "ahead": (Keeper, arguments.ahead_path),
             "posted": (Poster, arguments.posted_path)}
    workers = []
    for target in arguments.targets.split(","):
        for mode, (kind, path) in kinds.items():
            workers.append(kind(len(workers), mode, target, path, arguments, ledger, control))
    threads = [threading.Thread(target=worker.run, args=(records[worker.worker::len(workers)],))
               for worker in workers]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    modes = parser.add_subparsers(dest="mode", required=True)
    for mode in ("http", "websocket", "posts", "routes", "connections"):
        subparser = modes.add_parser(mode)
        if mode != "routes":
            subparser.add_argument("--host", required=True, help="the Host header naming the endpoint's VHOST")
        if mode not in ("routes", "connections"):
            subparser.add_argument("--path", required=True)
        subparser.add_argument("--input", required=True, help="NDJSON records, one JSON object with a sequence each")
        subparser.add_argument("--control", required=True, help="the directory holding the runner's control files")
        subparser.add_argument("--hold-file", default="hold-endpoint")
        subparser.add_argument("--stop-file", default="stop-endpoint")
        subparser.add_argument("--interval-ms", type=int, required=True)
        subparser.add_argument("--attempt-timeout-seconds", type=float, default=15.0)
    http_mode = modes.choices["http"]
    http_mode.add_argument("--targets", required=True, help="comma-separated HOST:PORT node listeners")
    http_mode.add_argument("--record-deadline-seconds", type=int, default=240)
    posts_mode = modes.choices["posts"]
    posts_mode.add_argument("--targets", required=True, help="comma-separated HOST:PORT node listeners")
    for mode in ("posts", "routes"):
        modes.choices[mode].add_argument("--workers", type=int, default=2, help="the workers posting at once")
    connections_mode = modes.choices["connections"]
    connections_mode.add_argument("--targets", required=True, help="comma-separated HOST:PORT node listeners")
    connections_mode.add_argument("--answered-path", required=True, help="the endpoint that answers every frame")
    connections_mode.add_argument("--streamed-path", required=True, help="the endpoint that answers no frame")
    connections_mode.add_argument("--ahead-path", required=True,
                                  help="the endpoint of the worker that sends its next frame before the last answer")
    connections_mode.add_argument("--posted-path", required=True, help="the HTTP endpoint")
    connections_mode.add_argument("--ready", default='{"ready":true}',
                                  help="the frame that finishes the answering endpoint's signaling")
    connections_mode.add_argument("--answer-timeout-seconds", type=float, default=150.0)
    websocket_mode = modes.choices["websocket"]
    websocket_mode.add_argument("--target", required=True, help="the HOST:PORT node listener to connect to")
    websocket_mode.add_argument("--retained-records", type=int, required=True)
    websocket_mode.add_argument("--replaced-file", default="websocket-source-replaced")
    websocket_mode.add_argument("--replacement-timeout-seconds", type=int, default=600)
    websocket_mode.add_argument("--close-timeout-seconds", type=float, default=30.0)
    arguments = parser.parse_args()
    if arguments.mode == "http":
        return run_http(arguments)
    if arguments.mode in ("posts", "routes"):
        if arguments.workers < 1:
            raise SystemExit("endpoint client: --workers must be at least 1")
        return run_posts(arguments) if arguments.mode == "posts" else run_routes(arguments)
    if arguments.mode == "connections":
        return run_connections(arguments)
    return run_websocket(arguments)


if __name__ == "__main__":
    sys.exit(main())
