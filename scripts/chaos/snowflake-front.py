"""The front a chaos run puts before its local Snowflake service.

The service, the pinned Fakesnow, runs every statement for real, but it speaks plain HTTP, accepts any
access token, never loses an answer and does not know the parameter AUTOCOMMIT. This front adds what a
run needs beside that: the verified HTTPS address the nodes connect to, the access tokens the run
accepts, the parameter with the value every account starts with, and answers that go wrong on the way
back. It runs inside the pinned Python image with the standard library only, passes every other request
and answer on unchanged, and carries out no statement itself.

The runner steers it with three files of the control directory, read again for every request:

accepted-tokens  The names of the access tokens the front accepts now, one per line. The tokens
                 themselves are files of the token directory. A request signed in with any other
                 token gets 401.
break-answers    While it exists, the front breaks the answers to most inserts, in the order of
                 BREAKS, counted for each table on its own.
slow-inserts     While it exists, every insert that is not broken takes long, as in a busy warehouse:
                 the front says for SLOW_INSERT_SECONDS that it still runs.

Both files touch only the first submission of an insert, never one that says it repeats an earlier one.
An emitter submits its inserts asynchronously, so each one gets two answers. The answer to the
submission names the statement, and the answer to a later status read states the rows. A break is one
of these:

lost         The service applied the insert. The connection ends without an answer to its submission.
cut          The service applied the insert. Half of the answer that states its rows arrives, then the
             connection ends.
throttled    The service never sees the insert. The answer is 429 and asks for a second of patience.
unavailable  The service never sees the insert. The answer is a proxy's 503 with a page of HTML.
pending      The service applied the insert, but the next status reads say that it still runs.
overdue      The service applied the insert, but every status read says that it still runs until a
             cancellation arrives. The service then answers that it canceled the statement, although
             the insert had ended before, and the status read after it tells the truth.

The front waits until the service has applied an insert before it does any of this to it, so no broken
or slow answer decides whether the rows are stored.

Every request leaves one line of NDJSON on standard output once it has ended, so the runner reads the
ledger from the container's log. A line names the token by its file and never holds a token, a
statement or a value.
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import http.client
import http.server
import itertools
import json
import pathlib
import socket
import ssl
import sys
import threading
import time
import urllib.parse
from collections.abc import Iterator
from typing import NamedTuple

STATEMENTS_PATH = "/api/v2/statements"
# How an emitter asks whether its statements commit themselves.
AUTOCOMMIT_QUESTION = "SHOW PARAMETERS LIKE 'AUTOCOMMIT' IN SESSION"
# What Snowflake answers for a user whose parameter nobody has set, by the names of the columns.
AUTOCOMMIT = {"key": "AUTOCOMMIT", "value": "true", "default": "true", "level": "",
              "description": "Whether each statement of a session is committed by itself.",
              "type": "BOOLEAN"}
# The breaks in the order they happen, None for an insert that is answered as the service answers it.
# An insert that is not broken stands between the others, so a confirmed write is also a neighbor of
# an unconfirmed one.
BREAKS = ("lost", "cut", None, "throttled", "unavailable", None, "pending", "overdue")
# How many status reads of a pending insert are told that it still runs.
PENDING_READS = 3
# How long the status reads of a slow insert are told so.
SLOW_INSERT_SECONDS = 2
# How long the front waits for an answer of the service, and for the service to apply an insert.
SERVICE_TIMEOUT_SECONDS = 60
# How long it waits before it asks the service again whether the insert is applied.
SERVICE_PAUSE_SECONDS = 0.01
# How long a connection may stay idle between two requests.
IDLE_SECONDS = 120
# The headers of a request the service is told, and the only ones.
PASSED_HEADERS = ("Authorization", "X-Snowflake-Authorization-Token-Type", "Accept", "Accept-Encoding",
                  "Content-Type", "User-Agent")
UNAVAILABLE_PAGE = b"<html><body><h1>503 Service Unavailable</h1></body></html>\n"


def wall_ms() -> int:
    return time.time_ns() // 1_000_000


class Answer(NamedTuple):
    """An answer as it goes back to the client: the service's own, or one the front makes."""

    status: int
    content_type: str
    content_encoding: str | None
    retry_after: str | None
    body: bytes

    @staticmethod
    def of_json(status: int, value: dict, retry_after: str | None = None) -> Answer:
        return Answer(status, "application/json", None, retry_after, json.dumps(value).encode("utf-8"))

    def value(self) -> dict:
        """The JSON object the body holds, or an empty one."""
        body = gzip.decompress(self.body) if self.content_encoding == "gzip" else self.body
        try:
            value = json.loads(body)
        except ValueError:
            return {}
        return value if isinstance(value, dict) else {}

    def handle(self) -> str | None:
        """The statement the answer names, if it names one."""
        return self.value().get("statementHandle")

    def appended_rows(self) -> int | None:
        """How many rows the insert appended, when this is the answer of a finished insert."""
        value = self.value()
        rows = value.get("data")
        if self.status != 200 or "resultSetMetaData" not in value or not rows:
            return None
        return int(rows[0][0])

    def with_autocommit(self) -> Answer:
        """This result, with the row for AUTOCOMMIT that the service leaves out."""
        value = self.value()
        description = value["resultSetMetaData"]
        value["data"] = [[AUTOCOMMIT[column["name"]] for column in description["rowType"]]]
        description["numRows"] = 1
        description["partitionInfo"] = [{"rowCount": 1}]
        return Answer.of_json(self.status, value)


class Operation(NamedTuple):
    """What a request asks for: to submit a statement, to read or cancel one, or something else."""

    kind: str
    keyword: str | None = None
    table: str | None = None
    asks_autocommit: bool = False
    request_id: str | None = None
    retry: bool = False
    handle: str | None = None

    @staticmethod
    def of(method: str, target: urllib.parse.SplitResult, body: bytes, inserts: dict[str, str]) -> Operation:
        if target.path == STATEMENTS_PATH and method == "POST":
            return Operation.submission(urllib.parse.parse_qs(target.query), body, inserts)
        if not target.path.startswith(STATEMENTS_PATH + "/"):
            return Operation("other")
        handle, _, action = target.path[len(STATEMENTS_PATH) + 1:].partition("/")
        if method == "GET" and not action:
            return Operation("read", handle=handle)
        if method == "POST" and action == "cancel":
            return Operation("cancel", handle=handle)
        return Operation("other")

    @staticmethod
    def submission(query: dict[str, list[str]], body: bytes, inserts: dict[str, str]) -> Operation:
        """INSERTS holds how the insert into each table of the run begins."""
        try:
            statement = json.loads(body)["statement"]
        except (ValueError, TypeError, KeyError):
            return Operation("other")
        table = None
        for name, beginning in inserts.items():
            if statement.startswith(beginning):
                table = name
        words = statement.split(None, 1)
        return Operation("submit", keyword=words[0].upper() if words else None, table=table,
                         asks_autocommit=statement == AUTOCOMMIT_QUESTION,
                         request_id=query.get("requestId", [None])[0],
                         retry=query.get("retry", ["false"])[0] == "true")

    def is_new_insert(self) -> bool:
        """Whether this is the first submission of an insert into a table of the run."""
        return self.table is not None and not self.retry


def status_reads(broken: str | None, slow: bool) -> Iterator[str]:
    """What happens to the status reads of an insert, one after another: "running" for a read that is
    told that the insert still runs, "cut" for one whose answer ends halfway. Every read after them
    gets the service's own answer."""
    if broken == "cut":
        return iter(["cut"])
    if broken == "pending":
        return itertools.repeat("running", PENDING_READS)
    if broken == "overdue":
        return itertools.repeat("running")
    if slow:
        ends_at = time.monotonic() + SLOW_INSERT_SECONDS
        return itertools.takewhile(lambda _: time.monotonic() < ends_at, itertools.repeat("running"))
    return iter(())


class Statement:
    """A statement the service has taken, and what is still to happen to its status reads."""

    def __init__(self, operation: Operation, submitted: Answer, reads: Iterator[str]) -> None:
        self.table = operation.table
        self.asks_autocommit = operation.asks_autocommit
        # The answer to the submission. It says that the statement still runs.
        self.submitted = submitted
        self.reads = reads


class Front:
    """What the requests of all connections share."""

    def __init__(self, arguments: argparse.Namespace) -> None:
        self.service: tuple[str, int] = (arguments.service_host, arguments.service_port)
        self.control = pathlib.Path(arguments.control)
        self.tokens = pathlib.Path(arguments.tokens)
        self.inserts = {table: f'INSERT INTO "{arguments.database}"."{arguments.schema}"."{table}" '
                        for table in arguments.table}
        self.lock = threading.Lock()
        self.broken = dict.fromkeys(arguments.table, 0)
        # Every statement the service has taken, by its handle.
        self.statements: dict[str, Statement] = {}

    def write(self, line: dict) -> None:
        text = json.dumps(line, separators=(",", ":"), sort_keys=True) + "\n"
        with self.lock:
            sys.stdout.write(text)
            sys.stdout.flush()

    def token_name(self, authorization: str | None) -> str | None:
        """The name of the run's token AUTHORIZATION presents, or None for any other."""
        if authorization is None or not authorization.startswith("Bearer "):
            return None
        presented = authorization.removeprefix("Bearer ")
        for file in sorted(self.tokens.iterdir()):
            if file.read_text(encoding="ascii").strip() == presented:
                return file.name
        return None

    def accepts(self, token: str | None) -> bool:
        accepted = (self.control / "accepted-tokens").read_text(encoding="ascii").split()
        return token in accepted

    def next_break(self, operation: Operation) -> str | None:
        """The break of this insert, and moves its table on to the next one."""
        if not operation.is_new_insert() or not (self.control / "break-answers").exists():
            return None
        with self.lock:
            position = self.broken[operation.table]
            self.broken[operation.table] = position + 1
        return BREAKS[position % len(BREAKS)]

    def slows_down(self, operation: Operation) -> bool:
        """Whether this insert takes long, unless it is broken."""
        return operation.is_new_insert() and (self.control / "slow-inserts").exists()

    def pass_on(self, method: str, path: str, headers: dict[str, str], body: bytes) -> Answer:
        """The service's answer to a request."""
        host, port = self.service
        connection = http.client.HTTPConnection(host, port, timeout=SERVICE_TIMEOUT_SECONDS)
        try:
            connection.request(method, path, body=body or None, headers=headers)
            response = connection.getresponse()
            return Answer(response.status, response.getheader("Content-Type", "application/json"),
                          response.getheader("Content-Encoding"), response.getheader("Retry-After"),
                          response.read())
        finally:
            connection.close()

    def keep(self, handle: str, statement: Statement) -> None:
        """Keeps a statement the service has taken. A repeat names the one it repeats, which stays."""
        with self.lock:
            self.statements.setdefault(handle, statement)

    def statement(self, handle: str | None) -> Statement | None:
        with self.lock:
            return self.statements.get(handle)

    def next_read(self, statement: Statement) -> str | None:
        """What happens to this status read of STATEMENT, or None for the service's own answer."""
        with self.lock:
            return next(statement.reads, None)

    def tell_the_truth(self, statement: Statement) -> None:
        """Every status read of STATEMENT gets the service's own answer from now on."""
        with self.lock:
            statement.reads = iter(())


class Request(http.server.BaseHTTPRequestHandler):
    """One connection of a node, and the requests it carries one after another."""

    protocol_version = "HTTP/1.1"
    timeout = IDLE_SECONDS

    def setup(self) -> None:
        self.front: Front = self.server.front
        # The handshake belongs to the connection's own thread, so a slow client holds up no other.
        self.request.settimeout(IDLE_SECONDS)
        self.request.do_handshake()
        super().setup()

    def log_message(self, format: str, *args: object) -> None:
        """The ledger holds every request, so the server writes no lines of its own."""

    def do_GET(self) -> None:
        self.serve()

    def do_POST(self) -> None:
        self.serve()

    def serve(self) -> None:
        received_ms = wall_ms()
        body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        target = urllib.parse.urlsplit(self.path)
        operation = Operation.of(self.command, target, body, self.front.inserts)
        token = self.front.token_name(self.headers.get("Authorization"))
        statement = self.front.statement(operation.handle)
        broken = None
        slow = False
        interrupted = None
        failure = None
        try:
            if not self.front.accepts(token):
                answer = Answer.of_json(401, {"code": "390303", "message": "Invalid OAuth access token."})
            elif operation.kind == "submit":
                broken = self.front.next_break(operation)
                slow = broken is None and self.front.slows_down(operation)
                answer = self.submit(operation, broken, slow, body)
                interrupted = "lost" if broken == "lost" else None
            elif operation.kind == "read" and statement is not None:
                happens = self.front.next_read(statement)
                answer = statement.submitted if happens == "running" else self.read(statement, body)
                interrupted = "cut" if happens == "cut" else None
            else:
                if operation.kind == "cancel" and statement is not None:
                    self.front.tell_the_truth(statement)
                answer = self.pass_on(self.command, self.path, body)
        except (OSError, http.client.HTTPException) as error:
            # The run's own service failed, which is never part of the experiment.
            failure = f"{type(error).__name__}: {error}"
            answer = Answer.of_json(502, {"message": "the local service gave no answer"})
        line = {
            "kind": "request", "source": self.client_address[0], "received_ms": received_ms,
            "operation": operation.kind, "keyword": operation.keyword, "retry": operation.retry,
            "request_id": operation.request_id, "handle": operation.handle or answer.handle(),
            "table": operation.table if statement is None else statement.table,
            "body_bytes": len(body), "body_sha256": hashlib.sha256(body).hexdigest(), "token": token,
            "broken": broken, "slow": slow, "status": answer.status, "service_failure": failure,
        }
        line["appended_rows"] = None if line["table"] is None else answer.appended_rows()
        line["ending"] = self.end(answer, interrupted)
        line["ended_ms"] = wall_ms()
        self.front.write(line)

    def submit(self, operation: Operation, broken: str | None, slow: bool, body: bytes) -> Answer:
        if broken == "throttled":
            return Answer.of_json(429, {"code": "390505", "message": "Too many requests."}, retry_after="1")
        if broken == "unavailable":
            return Answer(503, "text/html", None, None, UNAVAILABLE_PAGE)
        answer = self.pass_on(self.command, self.path, body)
        handle = answer.handle()
        if handle is not None:
            if broken is not None or slow:
                self.await_end(handle, answer)
            self.front.keep(handle, Statement(operation, answer, status_reads(broken, slow)))
        return answer

    def await_end(self, handle: str, answer: Answer) -> None:
        """Waits until the service no longer runs the statement of HANDLE, whose last ANSWER is given."""
        ends_at = time.monotonic() + SERVICE_TIMEOUT_SECONDS
        while answer.status == 202:
            if time.monotonic() >= ends_at:
                raise TimeoutError("the local service still runs an insert")
            time.sleep(SERVICE_PAUSE_SECONDS)
            answer = self.pass_on("GET", f"{STATEMENTS_PATH}/{handle}", b"")

    def read(self, statement: Statement, body: bytes) -> Answer:
        """The service's answer to a status read of STATEMENT."""
        answer = self.pass_on(self.command, self.path, body)
        if statement.asks_autocommit and answer.status == 200:
            return answer.with_autocommit()
        return answer

    def pass_on(self, method: str, path: str, body: bytes) -> Answer:
        headers = {name: self.headers[name] for name in PASSED_HEADERS if name in self.headers}
        return self.front.pass_on(method, path, headers, body)

    def end(self, answer: Answer, interrupted: str | None) -> str:
        """Sends ANSWER, or as much of it as an interruption leaves, and says how it ended."""
        try:
            if interrupted == "lost":
                self.disconnect()
                return "lost"
            self.send_response(answer.status)
            self.send_header("Content-Type", answer.content_type)
            self.send_header("Content-Length", str(len(answer.body)))
            if answer.content_encoding is not None:
                self.send_header("Content-Encoding", answer.content_encoding)
            if answer.retry_after is not None:
                self.send_header("Retry-After", answer.retry_after)
            self.end_headers()
            if interrupted == "cut":
                self.wfile.write(answer.body[:len(answer.body) // 2])
                self.wfile.flush()
                self.disconnect()
                return "cut"
            self.wfile.write(answer.body)
            self.wfile.flush()
            return "sent"
        except OSError:
            # The node ended the connection first, as it does at the end of its own patience.
            self.close_connection = True
            return "abandoned"

    def disconnect(self) -> None:
        self.close_connection = True
        self.request.shutdown(socket.SHUT_RDWR)


class Listener(http.server.ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 64

    def __init__(self, address: tuple[str, int], tls: ssl.SSLContext, front: Front) -> None:
        super().__init__(address, Request)
        self.tls = tls
        self.front = front

    def get_request(self) -> tuple[ssl.SSLSocket, tuple[str, int]]:
        connection, address = self.socket.accept()
        return self.tls.wrap_socket(connection, server_side=True, do_handshake_on_connect=False), address

    def handle_error(self, request: object, client_address: object) -> None:
        """A connection that ends in its handshake or while it is idle asks for nothing."""
        print(f"snowflake front: connection from {client_address}: {sys.exception()}", file=sys.stderr)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--listen-port", type=int, required=True)
    parser.add_argument("--certificate", required=True, help="the front's certificate chain in PEM")
    parser.add_argument("--key", required=True, help="the private key of the certificate in PEM")
    parser.add_argument("--service-host", required=True)
    parser.add_argument("--service-port", type=int, required=True)
    parser.add_argument("--database", required=True)
    parser.add_argument("--schema", required=True)
    parser.add_argument("--table", action="append", required=True,
                        help="a table whose inserts the front may break; repeat it for each table")
    parser.add_argument("--tokens", required=True, help="a directory with one access token per file")
    parser.add_argument("--control", required=True, help="the runner's control directory")
    arguments = parser.parse_args()

    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain(arguments.certificate, arguments.key)
    tls.set_alpn_protocols(["http/1.1"])
    with Listener(("", arguments.listen_port), tls, Front(arguments)) as listener:
        print(json.dumps({"kind": "listening", "port": listener.server_address[1], "at_ms": wall_ms()}),
              flush=True)
        listener.serve_forever()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
