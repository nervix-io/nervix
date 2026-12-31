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
import base64
import gzip
import hashlib
import hmac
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
# RFC 8017 / DER constants for independent stdlib RS256 verification.
RSA_ENCRYPTION_OID = bytes.fromhex("2a864886f70d010101")
SHA256_DIGEST_INFO_PREFIX = bytes.fromhex("3031300d060960864801650304020105000420")
JWT_MAX_LIFETIME_SECONDS = 3600
JWT_CLOCK_SKEW_SECONDS = 60
MIN_RSA_BITS = 2048


def _b64url_decode(segment: str) -> bytes | None:
    if not segment:
        return None
    padding = "=" * ((4 - len(segment) % 4) % 4)
    try:
        return base64.urlsafe_b64decode(segment + padding)
    except ValueError:
        return None


def _read_der(data: bytes, offset: int) -> tuple[int, bytes, int]:
    if offset + 2 > len(data):
        raise ValueError("truncated DER")
    tag = data[offset]
    first_len = data[offset + 1]
    pos = offset + 2
    if first_len < 0x80:
        length = first_len
    else:
        num_bytes = first_len & 0x7F
        if num_bytes == 0 or num_bytes > 4 or pos + num_bytes > len(data):
            raise ValueError("invalid DER length")
        length = int.from_bytes(data[pos:pos + num_bytes], "big")
        pos += num_bytes
    end = pos + length
    if end > len(data):
        raise ValueError("DER element past end")
    return tag, data[pos:end], end


def _parse_rsa_spki(spki_der: bytes) -> tuple[int, int]:
    """Extracts (modulus, exponent) from an RSA DER SubjectPublicKeyInfo."""
    tag, spki_body, end = _read_der(spki_der, 0)
    if tag != 0x30 or end != len(spki_der):
        raise ValueError("outer SPKI is not a SEQUENCE")
    tag, alg_body, pos = _read_der(spki_body, 0)
    if tag != 0x30:
        raise ValueError("AlgorithmIdentifier is not a SEQUENCE")
    oid_tag, oid_val, _ = _read_der(alg_body, 0)
    if oid_tag != 0x06 or oid_val != RSA_ENCRYPTION_OID:
        raise ValueError("SPKI algorithm is not rsaEncryption")
    tag, bit_string, end = _read_der(spki_body, pos)
    if tag != 0x03 or end != len(spki_body) or not bit_string or bit_string[0] != 0:
        raise ValueError("SPKI subjectPublicKey is not a valid BIT STRING")
    key_der = bit_string[1:]
    tag, key_body, end = _read_der(key_der, 0)
    if tag != 0x30 or end != len(key_der):
        raise ValueError("RSAPublicKey is not a SEQUENCE")
    tag, n_bytes, pos = _read_der(key_body, 0)
    if tag != 0x02:
        raise ValueError("RSA modulus is not an INTEGER")
    tag, e_bytes, end = _read_der(key_body, pos)
    if tag != 0x02 or end != len(key_body):
        raise ValueError("RSA exponent is not an INTEGER")
    n = int.from_bytes(n_bytes, "big")
    e = int.from_bytes(e_bytes, "big")
    if n.bit_length() < MIN_RSA_BITS or (n & 1) == 0 or e < 3 or (e & 1) == 0:
        raise ValueError("RSA key parameters outside allowed profile")
    return n, e


def _verify_rs256(spki_der: bytes, signing_input: bytes, signature: bytes) -> bool:
    """Verifies an RSASSA-PKCS1-v1_5 SHA-256 signature using pure Python stdlib."""
    try:
        n, e = _parse_rsa_spki(spki_der)
    except ValueError:
        return False
    k = (n.bit_length() + 7) // 8
    if len(signature) != k:
        return False
    sig_int = int.from_bytes(signature, "big")
    if sig_int >= n:
        return False
    em = pow(sig_int, e, n).to_bytes(k, "big")
    digest_info = SHA256_DIGEST_INFO_PREFIX + hashlib.sha256(signing_input).digest()
    ps_len = k - len(digest_info) - 3
    if ps_len < 8:
        return False
    expected = b"\x00\x01" + (b"\xff" * ps_len) + b"\x00" + digest_info
    return hmac.compare_digest(em, expected)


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
        self.public_keys = pathlib.Path(arguments.public_keys) if arguments.public_keys else None
        self.subject = arguments.subject.upper() if arguments.subject else None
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

    def key_pair_name(self, authorization: str | None) -> str | None:
        """Independently verifies a Snowflake RS256 KEYPAIR_JWT against registered SPKI DER keys
        and returns the logical key name, or None if verification fails."""
        if self.public_keys is None or authorization is None or not authorization.startswith("Bearer "):
            return None
        compact = authorization.removeprefix("Bearer ")
        parts = compact.split(".")
        if len(parts) != 3:
            return None
        header_b64, payload_b64, sig_b64 = parts
        header_raw = _b64url_decode(header_b64)
        payload_raw = _b64url_decode(payload_b64)
        sig_bytes = _b64url_decode(sig_b64)
        if header_raw is None or payload_raw is None or sig_bytes is None:
            return None
        try:
            header = json.loads(header_raw)
            claims = json.loads(payload_raw)
        except ValueError:
            return None
        if not isinstance(header, dict) or not isinstance(claims, dict):
            return None
        if header.get("alg") != "RS256":
            return None
        typ = header.get("typ")
        if typ is not None and typ != "JWT":
            return None
        iss = claims.get("iss")
        sub = claims.get("sub")
        iat = claims.get("iat")
        exp = claims.get("exp")
        if not (isinstance(iss, str) and isinstance(sub, str)
                and isinstance(iat, int) and not isinstance(iat, bool)
                and isinstance(exp, int) and not isinstance(exp, bool)):
            return None
        if self.subject is not None and sub != self.subject:
            return None
        if exp <= iat or (exp - iat) > JWT_MAX_LIFETIME_SECONDS:
            return None
        now = int(time.time())
        if iat > now + JWT_CLOCK_SKEW_SECONDS or exp <= now:
            return None
        prefix = f"{sub}.SHA256:"
        if not iss.startswith(prefix):
            return None
        claimed_fp = iss[len(prefix):]
        signing_input = f"{header_b64}.{payload_b64}".encode("ascii")
        for file in sorted(self.public_keys.glob("*.spki.der")):
            spki_der = file.read_bytes()
            fp = base64.b64encode(hashlib.sha256(spki_der).digest()).decode("ascii")
            if hmac.compare_digest(fp, claimed_fp) and _verify_rs256(spki_der, signing_input, sig_bytes):
                return file.name.removesuffix(".spki.der")
        return None

    def authenticate(self, authorization: str | None, token_type: str | None) -> tuple[str | None, bool, dict]:
        """Authenticates a request by either KEYPAIR_JWT or PROGRAMMATIC_ACCESS_TOKEN."""
        if token_type == "KEYPAIR_JWT":
            key = self.key_pair_name(authorization)
            return key, self.accepts(key), {"code": "390144", "message": "JWT token is invalid."}
        token = self.token_name(authorization)
        return token, self.accepts(token), {"code": "390303", "message": "Invalid OAuth access token."}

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
        token, accepted, refusal_body = self.front.authenticate(
            self.headers.get("Authorization"),
            self.headers.get("X-Snowflake-Authorization-Token-Type"),
        )
        statement = self.front.statement(operation.handle)
        broken = None
        slow = False
        interrupted = None
        failure = None
        try:
            if not accepted:
                answer = Answer.of_json(401, refusal_body)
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
    parser.add_argument("--public-keys", help="an optional directory with <name>.spki.der public keys for KEYPAIR_JWT")
    parser.add_argument("--subject", help="optional expected Snowflake JWT sub (<ACCOUNT>.<USER>)")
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
