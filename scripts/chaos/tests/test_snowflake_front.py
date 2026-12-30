"""Controls for the snowflake-appends destination: its HTTPS front, and the client of its tables.

A stub in this process stands in for the SQL API service behind the front. The certificates, access
tokens and control files are the ones the scenario makes: snowflake-appends-self-test.sh runs the
scenario's own function and names their directory in CHAOS_SNOWFLAKE_DIR.
"""

import gzip
import http.client
import http.server
import json
import os
from pathlib import Path
import shutil
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from urllib.parse import parse_qs, urlsplit
import uuid

CHAOS = Path(__file__).resolve().parents[1]
IDENTITY = Path(os.environ["CHAOS_SNOWFLAKE_DIR"])
STATEMENTS = "/api/v2/statements"
# How long a check waits for something that happens at once on an idle host.
PATIENCE_SECONDS = 30


def token(name):
    return (IDENTITY / "tokens" / name).read_text(encoding="ascii").strip()


class Statements(http.server.BaseHTTPRequestHandler):
    """One connection to the stub. Every statement succeeds, and one request ID appends once."""

    protocol_version = "HTTP/1.1"

    def log_message(self, format, *args):
        pass

    def do_GET(self):
        self.serve()

    def do_POST(self):
        self.serve()

    def serve(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        target = urlsplit(self.path)
        query = {name: values[0] for name, values in parse_qs(target.query).items()}
        with self.server.lock:
            self.server.requests.append((self.command, self.path, dict(self.headers.items()), body))
            if target.path == STATEMENTS:
                handle = self.server.handles.setdefault(query["requestId"], str(uuid.uuid4()))
                self.server.statements.setdefault(handle, json.loads(body)["statement"])
            else:
                handle = target.path.removeprefix(STATEMENTS + "/").removesuffix("/cancel")
            statement = self.server.statements.get(handle)
        if statement is None:
            self.answer(404, {"code": "090105", "message": "The statement does not exist."})
        elif "Absent" in statement:
            self.answer(422, {"code": "002003", "message": "Table Absent does not exist."})
        elif query.get("async") == "true":
            self.answer(202, {"code": "333334", "message": "Asynchronous execution in progress.",
                              "statementHandle": handle})
        elif target.path.endswith("/cancel"):
            self.answer(200, {"code": "000000", "message": "Statement canceled.", "statementHandle": handle})
        else:
            parts = self.server.result(statement)
            self.answer(200, {"code": "090001", "statementHandle": handle,
                              "resultSetMetaData": {"partitionInfo": [{} for _ in parts]},
                              "data": parts[int(query.get("partition", "0"))]})

    def answer(self, status, value):
        body = json.dumps(value).encode("utf-8")
        compressed = "gzip" in self.headers.get("Accept-Encoding", "")
        if compressed:
            body = gzip.compress(body)
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        if compressed:
            self.send_header("Content-Encoding", "gzip")
        self.end_headers()
        self.wfile.write(body)


class Service(http.server.ThreadingHTTPServer):
    """The stub: what it was asked, and the statements it carried out."""

    daemon_threads = True

    def __init__(self):
        super().__init__(("127.0.0.1", 0), Statements)
        self.lock = threading.Lock()
        self.requests = []
        self.handles = {}
        self.statements = {}
        threading.Thread(target=self.serve_forever, daemon=True).start()

    @staticmethod
    def result(statement):
        """The parts of the result of STATEMENT."""
        if statement == "SELECT 1":
            return [[["1"]]]
        if statement.startswith("SELECT * FROM"):
            return [[["e1", "alpha", "1", "1.2500", "NULL"]], [["e2", "beta", "2", "2.5000", "two\nlines"]]]
        return [[["2"]]]

    def inserts(self):
        """The inserts the service carried out, in order, by their request IDs."""
        with self.lock:
            return [request for request, handle in self.handles.items()
                    if self.statements[handle].startswith("INSERT")]


class Front:
    """The front as the run starts it, on a port of its own, with control files of its own."""

    def __init__(self, service_port, control):
        self.process = subprocess.Popen(
            [sys.executable, "-I", "-B", str(CHAOS / "snowflake-front.py"), "--listen-port", "0",
             "--certificate", str(IDENTITY / "front.pem"), "--key", str(IDENTITY / "front-key.pem"),
             "--service-host", "127.0.0.1", "--service-port", str(service_port),
             "--database", "CHAOS", "--schema", "APPENDS", "--table", "Readings", "--table", "Archive",
             "--tokens", str(IDENTITY / "tokens"), "--control", str(control)],
            stdout=subprocess.PIPE, text=True)
        self.port = json.loads(self.process.stdout.readline())["port"]
        self.lines = []
        self.changed = threading.Condition()
        self.reader = threading.Thread(target=self.read, daemon=True)
        self.reader.start()

    def read(self):
        for line in self.process.stdout:
            with self.changed:
                self.lines.append(line)
                self.changed.notify_all()

    def ledger(self, count):
        """The first COUNT lines of the ledger after its head, once the front has written them."""
        with self.changed:
            if not self.changed.wait_for(lambda: len(self.lines) >= count, PATIENCE_SECONDS):
                raise AssertionError(f"the ledger has {len(self.lines)} lines, not {count}: {self.lines}")
            return [json.loads(line) for line in self.lines[:count]]

    def stop(self):
        self.process.terminate()
        self.process.wait(PATIENCE_SECONDS)
        self.reader.join(PATIENCE_SECONDS)
        self.process.stdout.close()


class Connection:
    """A node's way to the front: it trusts the run's CA alone and asks for the front by its name."""

    def __init__(self, front, presented):
        self.presented = presented
        context = ssl.create_default_context(cafile=str(IDENTITY / "ca.pem"))
        # Newer releases of Python check this strictly by default, the run's own image among them.
        context.verify_flags |= ssl.VERIFY_X509_STRICT
        self.connection = http.client.HTTPConnection("127.0.0.1", front.port)
        plain = socket.create_connection(("127.0.0.1", front.port), timeout=PATIENCE_SECONDS)
        self.connection.sock = context.wrap_socket(plain, server_hostname="snowflake")

    def ask(self, method, path, body=None):
        """The status, the headers and the body of the answer to one request."""
        self.connection.request(
            method, path, body=None if body is None else json.dumps(body),
            headers={"Authorization": f"Bearer {self.presented}", "Accept": "application/json",
                     "Accept-Encoding": "gzip", "Content-Type": "application/json",
                     "X-Snowflake-Authorization-Token-Type": "PROGRAMMATIC_ACCESS_TOKEN",
                     "User-Agent": "nervix/self-test", "X-Not-For-The-Service": "1"})
        response = self.connection.getresponse()
        return response.status, response.headers, response.read()

    def close(self):
        self.connection.close()


def insert(table="Readings"):
    return {"statement": f'INSERT INTO "CHAOS"."APPENDS"."{table}" ("EventId") SELECT * FROM (VALUES (?), (?))',
            "bindings": {"1": {"type": "TEXT", "value": "a value"}, "2": {"type": "TEXT", "value": "another"}}}


def rows_of(answer):
    status, headers, body = answer
    if headers.get("Content-Encoding") == "gzip":
        body = gzip.decompress(body)
    value = json.loads(body)
    return status, value.get("data")


class FrontTest(unittest.TestCase):
    def setUp(self):
        self.control = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.control)
        (self.control / "accepted-tokens").write_text("first\nsecond\n", encoding="ascii")
        self.service = Service()
        self.addCleanup(self.service.server_close)
        self.addCleanup(self.service.shutdown)
        self.front = Front(self.service.server_port, self.control)
        self.addCleanup(self.front.stop)

    def connect(self, presented=None):
        connection = Connection(self.front, presented or token("first"))
        self.addCleanup(connection.close)
        return connection

    def submit(self, table="Readings", request=None, retry=False, connection=None):
        """Sends an insert as a node does, and returns its request ID and the answer."""
        request = request or str(uuid.uuid4())
        path = f"{STATEMENTS}?requestId={request}" + ("&retry=true" if retry else "")
        return request, (connection or self.connect()).ask("POST", path, insert(table))

    def test_whole_answers_pass_through_and_leave_a_line_without_secrets(self):
        connection = self.connect()
        request, answer = self.submit(connection=connection)
        self.assertEqual(rows_of(answer), (200, [["2"]]))
        self.assertEqual(connection.ask("POST", f"{STATEMENTS}?requestId=facts", {"statement": "SELECT 1"})[0], 200)
        self.assertEqual(connection.ask("GET", "/elsewhere")[0], 404)
        written, facts, elsewhere = self.front.ledger(3)
        self.assertLessEqual(written["received_ms"], written["ended_ms"])
        for name, value in {"kind": "request", "source": "127.0.0.1", "operation": "submit", "keyword": "INSERT",
                            "table": "Readings", "request_id": request, "retry": False, "token": "first",
                            "broken": None, "status": 200, "service_failure": None, "appended_rows": 2,
                            "ending": "sent"}.items():
            self.assertEqual(written[name], value, name)
        self.assertEqual((facts["keyword"], facts["table"], facts["appended_rows"]), ("SELECT", None, None))
        self.assertEqual((elsewhere["operation"], elsewhere["status"]), ("other", 404))
        method, path, headers, body = self.service.requests[0]
        self.assertEqual((method, path, json.loads(body)), ("POST", f"{STATEMENTS}?requestId={request}", insert()))
        self.assertEqual(headers["Authorization"], f"Bearer {token('first')}")
        self.assertEqual(headers["X-Snowflake-Authorization-Token-Type"], "PROGRAMMATIC_ACCESS_TOKEN")
        self.assertNotIn("X-Not-For-The-Service", headers)
        for secret in (token("first"), token("second"), "a value", "INSERT INTO"):
            self.assertNotIn(secret, "".join(self.front.lines))

    def test_breaks_come_in_order_for_each_table_and_keep_what_the_service_applied(self):
        (self.control / "break-answers").touch()
        lost = str(uuid.uuid4())
        with self.assertRaises((http.client.RemoteDisconnected, ConnectionError, ssl.SSLError)):
            self.submit(request=lost)
        self.assertEqual(rows_of(self.submit(request=lost, retry=True)[1]), (200, [["2"]]))
        cut = str(uuid.uuid4())
        with self.assertRaises((http.client.IncompleteRead, ConnectionError, ssl.SSLError)):
            self.submit(request=cut)
        whole, answer = self.submit()
        self.assertEqual(answer[0], 200)
        throttled, answer = self.submit()
        self.assertEqual((answer[0], answer[1]["Retry-After"]), (429, "1"))
        self.assertEqual(json.loads(answer[2])["code"], "390505")
        unavailable, answer = self.submit()
        self.assertEqual((answer[0], answer[1]["Content-Type"]), (503, "text/html"))
        # What is not the first submission of an insert into a table of the run is never broken.
        self.assertEqual(self.connect().ask("POST", f"{STATEMENTS}?requestId=facts", {"statement": "SELECT 1"})[0], 200)
        self.assertEqual(self.submit(table="Elsewhere")[1][0], 200)
        another, answer = self.submit()
        self.assertEqual(answer[0], 200)

        pending, answer = self.submit()
        status = f"{STATEMENTS}/{json.loads(gzip.decompress(answer[2]))['statementHandle']}"
        reads = [rows_of(self.connect().ask("GET", status)) for _ in range(4)]
        self.assertEqual((answer[0], reads), (202, [(202, None)] * 3 + [(200, [["2"]])]))

        overdue, answer = self.submit()
        status = f"{STATEMENTS}/{json.loads(gzip.decompress(answer[2]))['statementHandle']}"
        reads = [rows_of(self.connect().ask("GET", status)) for _ in range(6)]
        self.assertEqual((answer[0], reads), (202, [(202, None)] * 6))
        self.assertEqual(self.connect().ask("POST", f"{status}/cancel")[0], 200)
        self.assertEqual(rows_of(self.connect().ask("GET", status)), (200, [["2"]]))

        # The other table goes through the breaks on its own.
        with self.assertRaises((http.client.RemoteDisconnected, ConnectionError, ssl.SSLError)):
            self.submit(table="Archive")
        applied = self.service.inserts()
        self.assertEqual([lost, cut, whole], applied[:3])
        for refused in (throttled, unavailable):
            self.assertNotIn(refused, applied)
        for carried_out in (another, pending, overdue):
            self.assertIn(carried_out, applied)

        lines = self.front.ledger(24)
        self.assertEqual([(line["broken"], line["ending"]) for line in lines if line["broken"]],
                         [("lost", "lost"), ("cut", "cut"), ("throttled", "sent"), ("unavailable", "sent"),
                          ("pending", "sent"), ("overdue", "sent"), ("lost", "lost")])
        # A repeat, and every read of a statement, names the table of its insert.
        self.assertEqual([(line["retry"], line["table"], line["request_id"]) for line in lines[:2]],
                         [(False, "Readings", lost), (True, "Readings", lost)])
        self.assertEqual({line["table"] for line in lines if line["operation"] in ("read", "cancel")}, {"Readings"})
        self.assertEqual([line["appended_rows"] for line in lines if line["operation"] == "cancel"], [None])

    def test_a_revoked_token_and_an_unknown_one_reach_no_service(self):
        accepted = self.control / "accepted-tokens.next"
        accepted.write_text("second\n", encoding="ascii")
        accepted.replace(self.control / "accepted-tokens")
        for presented, name in ((token("first"), "first"), ("no-token-of-the-run", None)):
            status, _, body = self.submit(connection=self.connect(presented))[1]
            self.assertEqual((status, json.loads(body)["code"]), (401, "390303"))
            line = self.front.ledger(1 if name else 2)[-1]
            self.assertEqual((line["token"], line["status"], line["appended_rows"]), (name, 401, None))
        self.assertEqual(self.service.requests, [])
        self.assertEqual(self.submit(connection=self.connect(token("second")))[1][0], 200)

    def test_a_slow_answer_is_held_after_the_service_applied_the_insert(self):
        (self.control / "slow-answers").touch()
        began = time.monotonic()
        self.assertEqual(self.connect().ask("POST", f"{STATEMENTS}?requestId=facts", {"statement": "SELECT 1"})[0], 200)
        self.assertLess(time.monotonic() - began, 2)
        waiting = threading.Thread(target=self.submit)
        waiting.start()
        held = self.front.ledger(2)[1]
        self.assertEqual((held["kind"], held["table"], len(self.service.inserts())), ("held", "Readings", 1))
        waiting.join(PATIENCE_SECONDS)
        written = self.front.ledger(3)[2]
        self.assertEqual((written["status"], written["broken"], written["appended_rows"]), (200, None, 2))
        self.assertLessEqual(written["received_ms"], held["at_ms"])
        self.assertGreaterEqual(written["ended_ms"] - held["at_ms"], 1900)
        # A broken answer is not held as well.
        (self.control / "break-answers").touch()
        with self.assertRaises((http.client.RemoteDisconnected, ConnectionError, ssl.SSLError)):
            self.submit(table="Archive")
        self.assertEqual(self.front.ledger(4)[3]["broken"], "lost")

    def test_a_service_that_gives_no_answer_is_named_in_the_ledger(self):
        self.service.shutdown()
        self.service.server_close()
        self.assertEqual(self.submit()[1][0], 502)
        self.assertIn("Refused", self.front.ledger(1)[0]["service_failure"])

    def test_the_front_proves_its_name_with_the_run_s_own_authority(self):
        context = ssl.create_default_context(cafile=str(IDENTITY / "ca.pem"))
        with socket.create_connection(("127.0.0.1", self.front.port), timeout=PATIENCE_SECONDS) as plain:
            with self.assertRaises(ssl.SSLCertVerificationError):
                context.wrap_socket(plain, server_hostname="elsewhere")
        with socket.create_connection(("127.0.0.1", self.front.port), timeout=PATIENCE_SECONDS) as plain:
            with self.assertRaises(ssl.SSLCertVerificationError):
                ssl.create_default_context().wrap_socket(plain, server_hostname="snowflake")
        self.assertEqual(self.submit()[1][0], 200)


class TablesTest(unittest.TestCase):
    def setUp(self):
        self.service = Service()
        self.addCleanup(self.service.server_close)
        self.addCleanup(self.service.shutdown)

    def run_client(self, command, *options):
        return subprocess.run(
            [sys.executable, "-I", "-B", str(CHAOS / "snowflake-tables.py"), command,
             "--service", f"http://127.0.0.1:{self.service.server_port}", *options],
            capture_output=True, text=True, timeout=PATIENCE_SECONDS, check=False)

    def test_ready_signs_in_with_the_token_of_the_file(self):
        answer = self.run_client("ready", "--token-file", str(IDENTITY / "tokens" / "second"))
        self.assertEqual((answer.returncode, json.loads(answer.stdout)), (0, {"ready": True}))
        self.assertEqual(self.service.requests[0][2]["Authorization"], f"Bearer {token('second')}")

    def test_provision_creates_the_database_the_schema_and_each_table(self):
        answer = self.run_client("provision", "--database", "CHAOS", "--schema", "APPENDS",
                                 "--table", "Readings", "--table", "Archive")
        self.assertEqual(answer.returncode, 0, answer.stderr)
        columns = ('("EventId" VARCHAR NOT NULL, "Branch" VARCHAR NOT NULL, "Sequence" NUMBER(19, 0) NOT NULL, '
                   '"Reading" NUMBER(12, 4) NOT NULL, "Note" VARCHAR NOT NULL)')
        self.assertEqual([json.loads(body)["statement"] for _, _, _, body in self.service.requests],
                         ['CREATE DATABASE "CHAOS"', 'CREATE SCHEMA "CHAOS"."APPENDS"',
                          f'CREATE TABLE "CHAOS"."APPENDS"."Readings" {columns}',
                          f'CREATE TABLE "CHAOS"."APPENDS"."Archive" {columns}'])

    def test_rows_prints_every_part_of_the_result(self):
        answer = self.run_client("rows", "--database", "CHAOS", "--schema", "APPENDS", "--table", "Readings")
        self.assertEqual(answer.returncode, 0, answer.stderr)
        self.assertEqual([json.loads(line) for line in answer.stdout.splitlines()],
                         [{"event_id": "e1", "branch_name": "alpha", "sequence": 1, "reading": "1.2500", "note": "NULL"},
                          {"event_id": "e2", "branch_name": "beta", "sequence": 2, "reading": "2.5000",
                           "note": "two\nlines"}])

    def test_a_refused_statement_is_a_failure_with_the_service_s_answer(self):
        answer = self.run_client("rows", "--database", "CHAOS", "--schema", "APPENDS", "--table", "Absent")
        self.assertEqual((answer.returncode, answer.stdout), (1, ""))
        self.assertIn("422", answer.stderr)
        self.assertIn("Table Absent does not exist.", answer.stderr)


if __name__ == "__main__":
    unittest.main()
