"""Google's identity services for a packaged run: where a node on Google Cloud signs in to BigQuery.

A bigquery-renewal run leads Google's own host names to this container and to the front before its
local BigQuery service. A node signs in here in two steps, as on Google Cloud. The metadata server of
its machine gives it a token of the machine's own service account. With that token the IAM service
gives it another one, of the service account the BigQuery client names. Only the second token may reach
BigQuery, and the front asks this container about every token it is shown.

It runs inside the pinned Python image with the standard library only, and serves three addresses:

metadata  The metadata server, over plain HTTP. Every node is a machine of its own, told by its
          address. As on Google Cloud, the server gives its token out again while more than five
          minutes of it are left.
iam       The IAM Service Account Credentials API, over HTTPS.
check     What the front asks: whether a request to BigQuery may pass with the token it carries.

The runner steers the IAM service with two files of the control directory, read again for every
request. While `unavailable` exists, the service answers 503. While `denied` exists, no machine may act
as the service account.

Every answer leaves one line of NDJSON on standard output, so the runner reads the ledger from the
container's log. A line numbers a token and never holds it. A request Google does not document, and a
token at a service or from a machine it is not for, leave a line of the kind `violation`. Every token
holds the secret mark of the run, so the runner can look for the mark wherever no token may be.
"""

from __future__ import annotations

import argparse
import datetime
import http.server
import json
import pathlib
import ssl
import sys
import threading
import time
import urllib.parse
from typing import NamedTuple

MACHINE_TOKEN_PATH = "/computeMetadata/v1/instance/service-accounts/default/token"
# What a machine's own token is asked for, and what the account's token covers: appending rows, and
# reading the details of a table.
MACHINE_SCOPE = "https://www.googleapis.com/auth/cloud-platform"
ACCOUNT_SCOPES = {
    "https://www.googleapis.com/auth/bigquery.insertdata",
    "https://www.googleapis.com/auth/bigquery.readonly",
}
# The metadata server gives a token out again while more than this is left of it.
MACHINE_TOKEN_REUSE_SECONDS = 300
# How long a connection may stay idle between two requests.
IDLE_SECONDS = 120
# The longest request the IAM service reads.
MAX_REQUEST_BYTES = 65536


class Token(NamedTuple):
    number: int
    value: str
    machine: str
    # On the monotonic clock.
    expires: float

    def left(self) -> float:
        return self.expires - time.monotonic()


class Identity:
    """Every token of the run, the runner's control files, and the ledger of all answers."""

    def __init__(self, arguments: argparse.Namespace) -> None:
        self.account = arguments.account
        self.mark = arguments.mark.read_text(encoding="ascii").strip()
        if not self.mark:
            raise SystemExit("the run has no secret mark for its tokens")
        self.control = arguments.control
        self.machine_token_seconds = arguments.machine_token_seconds
        self.account_token_seconds = arguments.account_token_seconds
        self.lock = threading.Lock()
        self.issued = 0
        # The token each metadata server gives out now.
        self.current: dict[str, Token] = {}
        self.machine_tokens: dict[str, Token] = {}
        self.account_tokens: dict[str, Token] = {}

    def asked_to_be(self, state: str) -> bool:
        return (self.control / state).exists()

    def record(self, kind: str, **fields: object) -> None:
        line = json.dumps({"kind": kind, "at_ms": time.time_ns() // 1_000_000, **fields})
        with self.lock:
            print(line, flush=True)

    def issue(self, machine: str, seconds: int) -> Token:
        """A new token. The caller holds the lock."""
        self.issued += 1
        value = f"ya29.{self.mark}.{self.issued}"
        return Token(self.issued, value, machine, time.monotonic() + seconds)

    def machine_token(self, machine: str) -> Token:
        with self.lock:
            token = self.current.get(machine)
            if token is None or token.left() <= MACHINE_TOKEN_REUSE_SECONDS:
                token = self.issue(machine, self.machine_token_seconds)
                self.current[machine] = token
                self.machine_tokens[token.value] = token
            return token

    def account_token(self, machine: str) -> Token:
        with self.lock:
            token = self.issue(machine, self.account_token_seconds)
            self.account_tokens[token.value] = token
            return token


class Handler(http.server.BaseHTTPRequestHandler):
    """One connection of one of the three addresses. A subclass answers its requests."""

    protocol_version = "HTTP/1.1"
    timeout = IDLE_SECONDS
    identity: Identity

    def log_message(self, *arguments: object) -> None:
        """The ledger replaces the server's own log."""

    def machine(self) -> str:
        return self.client_address[0]

    def bearer(self) -> str | None:
        scheme, _, value = self.headers.get("Authorization", "").partition(" ")
        return value if scheme == "Bearer" and value else None

    def violation(self, what: str) -> None:
        self.identity.record("violation", machine=self.machine(), what=what)

    def answer(self, status: int, document: dict | None = None, **headers: str) -> None:
        body = b"" if document is None else json.dumps(document).encode("utf-8")
        self.send_response(status)
        for name, value in headers.items():
            self.send_header(name.replace("_", "-"), value)
        # A 204 states no length (RFC 9110, section 8.6).
        if status != http.HTTPStatus.NO_CONTENT:
            self.send_header("Content-Type", "application/json; charset=UTF-8")
            self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def refuse(self, code: int, status: str, message: str, reason: str | None = None) -> None:
        """A refusal as Google's services word it."""
        error: dict[str, object] = {"code": code, "message": message, "status": status}
        if reason is not None:
            error["details"] = [{"@type": "type.googleapis.com/google.rpc.ErrorInfo",
                                 "reason": reason, "domain": "googleapis.com"}]
        self.answer(code, {"error": error})

    def respond(self) -> None:
        raise NotImplementedError

    def do_GET(self) -> None:
        self.respond()

    def do_POST(self) -> None:
        self.respond()


class Metadata(Handler):
    def respond(self) -> None:
        url = urllib.parse.urlsplit(self.path)
        query = urllib.parse.parse_qsl(url.query, keep_blank_values=True)
        if self.headers.get("Metadata-Flavor") != "Google":
            self.violation("a request to the metadata server was not marked as one")
            self.answer(403)
            return
        if "Authorization" in self.headers or "X-Forwarded-For" in self.headers:
            self.violation("the metadata server was sent a header it must not get")
            self.answer(403)
            return
        asked = (self.command, url.path, query)
        if asked != ("GET", MACHINE_TOKEN_PATH, [("scopes", MACHINE_SCOPE)]):
            self.violation(f"the metadata server was asked for {self.command} {url.path}")
            self.answer(404)
            return
        token = self.identity.machine_token(self.machine())
        left = int(token.left())
        self.identity.record("machine_token", machine=self.machine(), token=token.number, left=left)
        self.answer(200, {"access_token": token.value, "expires_in": left, "token_type": "Bearer"},
                    Metadata_Flavor="Google")


class Iam(Handler):
    def respond(self) -> None:
        body = self.read_request()
        if body is None:
            return
        account = self.identity.account
        path = f"/v1/projects/-/serviceAccounts/{account}:generateAccessToken"
        if self.command != "POST" or urllib.parse.unquote(self.path) != path:
            self.violation("the IAM service was asked for something else than access to the account")
            self.answer(404)
            return
        machine_token = self.identity.machine_tokens.get(self.bearer() or "")
        if machine_token is None or machine_token.machine != self.machine() or machine_token.left() <= 0:
            self.violation("the IAM service was shown a token it cannot take from this machine")
            self.refuse(401, "UNAUTHENTICATED", "Request had invalid authentication credentials.")
            return
        try:
            asked = json.loads(body)
            scopes = set(asked["scope"])
            delegates = asked.get("delegates") or []
        except (ValueError, KeyError, TypeError, AttributeError):
            self.violation("the IAM service could not read a request")
            self.refuse(400, "INVALID_ARGUMENT", "Invalid JSON payload received.")
            return
        if scopes != ACCOUNT_SCOPES or delegates:
            self.violation("the IAM service was asked for other access than appending rows needs")
            self.refuse(400, "INVALID_ARGUMENT", "Invalid value.")
            return
        if self.identity.asked_to_be("unavailable"):
            self.identity.record("refused", machine=self.machine(), reason="unavailable")
            self.refuse(503, "UNAVAILABLE", "The service is currently unavailable.")
            return
        if self.identity.asked_to_be("denied"):
            self.identity.record("refused", machine=self.machine(), reason="denied")
            self.refuse(403, "PERMISSION_DENIED",
                        "Permission 'iam.serviceAccounts.getAccessToken' denied on resource (or it "
                        "may not exist).", "IAM_PERMISSION_DENIED")
            return
        token = self.identity.account_token(self.machine())
        seconds = self.identity.account_token_seconds
        expires = datetime.datetime.now(datetime.UTC) + datetime.timedelta(seconds=seconds)
        self.identity.record("account_token", machine=self.machine(), token=token.number,
                             machine_token=machine_token.number, left=seconds)
        self.answer(200, {"accessToken": token.value,
                          "expireTime": expires.strftime("%Y-%m-%dT%H:%M:%SZ")})

    def read_request(self) -> bytes | None:
        """The request's body, or None after an answer to one that states no usable length."""
        length = self.headers.get("Content-Length", "0")
        if not length.isdecimal() or int(length) > MAX_REQUEST_BYTES:
            self.violation("the IAM service was sent a request without a usable length")
            self.close_connection = True
            self.answer(413)
            return None
        return self.rfile.read(int(length))


class Check(Handler):
    """The front names the service and the machine of the request it asks about."""

    def machine(self) -> str:
        return self.headers.get("X-Machine", "")

    def respond(self) -> None:
        service = self.headers.get("X-Service", "")
        token = self.identity.account_tokens.get(self.bearer() or "")
        if token is None or token.machine != self.machine():
            self.violation(f"{service} was shown a token it cannot take from this machine")
            self.answer(401)
            return
        left = token.left()
        if left <= 0:
            self.identity.record("expired", machine=self.machine(), service=service,
                                 token=token.number)
            self.answer(401, X_Token=str(token.number), X_Token_Left="0")
            return
        self.answer(204, X_Token=str(token.number), X_Token_Left=f"{left:.3f}")


class Server(http.server.ThreadingHTTPServer):
    daemon_threads = True
    # Every node connects at once when the graph starts.
    request_queue_size = 64


def serve(port: int, handler: type[Handler], identity: Identity,
          tls: ssl.SSLContext | None = None) -> int:
    """Serves HANDLER at PORT from a thread of its own and returns the port it listens on."""
    server = Server(("0.0.0.0", port), type(handler.__name__, (handler,), {"identity": identity}))
    if tls is not None:
        # The thread of a connection shakes hands with its client, never the one that accepts.
        server.socket = tls.wrap_socket(server.socket, server_side=True, do_handshake_on_connect=False)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server.server_address[1]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--metadata-port", type=int, default=80)
    parser.add_argument("--iam-port", type=int, default=443)
    parser.add_argument("--check-port", type=int, default=8080)
    parser.add_argument("--certificate", type=pathlib.Path, required=True)
    parser.add_argument("--key", type=pathlib.Path, required=True)
    parser.add_argument("--account", required=True, help="the one service account of the run")
    parser.add_argument("--mark", type=pathlib.Path, required=True,
                        help="the file with the secret mark every token holds")
    parser.add_argument("--control", type=pathlib.Path, required=True)
    parser.add_argument("--machine-token-seconds", type=int, required=True)
    parser.add_argument("--account-token-seconds", type=int, required=True)
    arguments = parser.parse_args()

    identity = Identity(arguments)
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain(arguments.certificate, arguments.key)
    identity.record("listening",
                    metadata=serve(arguments.metadata_port, Metadata, identity),
                    iam=serve(arguments.iam_port, Iam, identity, tls),
                    check=serve(arguments.check_port, Check, identity))
    threading.Event().wait()
    return 0


if __name__ == "__main__":
    sys.exit(main())
