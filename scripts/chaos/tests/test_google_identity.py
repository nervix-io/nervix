"""Tests of the identity services and the tables client of the bigquery-renewal scenario."""

from __future__ import annotations

import http.client
import http.server
import json
import pathlib
import ssl
import subprocess
import sys
import tempfile
import threading
import time
import unittest

CHAOS_DIRECTORY = pathlib.Path(__file__).resolve().parents[1]
ACCOUNT = "writer@nervix-test.iam.gserviceaccount.com"
TOKEN_PATH = ("/computeMetadata/v1/instance/service-accounts/default/token"
              "?scopes=https%3A%2F%2Fwww.googleapis.com%2Fauth%2Fcloud-platform")
ACCESS_PATH = f"/v1/projects/-/serviceAccounts/{ACCOUNT}:generateAccessToken"
SCOPES = ["https://www.googleapis.com/auth/bigquery.insertdata",
          "https://www.googleapis.com/auth/bigquery.readonly"]
MARK = "secret-mark-of-the-run"
MACHINE = "127.0.0.1"


class Identity:
    """google-identity.py on ports of its own, with the ledger it has written."""

    def __init__(self, directory: pathlib.Path, machine_seconds: int, account_seconds: int) -> None:
        subprocess.run(
            ["openssl", "req", "-new", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
             "-subj", "/CN=iamcredentials.googleapis.com",
             "-addext", "subjectAltName=DNS:iamcredentials.googleapis.com",
             "-keyout", directory / "key.pem", "-out", directory / "certificate.pem"],
            check=True, capture_output=True)
        (directory / "mark").write_text(f"{MARK}\n", encoding="ascii")
        self.control = directory / "control"
        self.control.mkdir()
        self.certificate = directory / "certificate.pem"
        self.process = subprocess.Popen(
            [sys.executable, "-I", CHAOS_DIRECTORY / "google-identity.py", "--metadata-port", "0",
             "--iam-port", "0", "--check-port", "0", "--certificate", self.certificate,
             "--key", directory / "key.pem", "--account", ACCOUNT, "--mark", directory / "mark",
             "--control", self.control, "--machine-token-seconds", str(machine_seconds),
             "--account-token-seconds", str(account_seconds)],
            stdout=subprocess.PIPE, text=True)
        self.ports = self.next_line("listening")

    def next_line(self, kind: str) -> dict:
        assert self.process.stdout is not None
        line = json.loads(self.process.stdout.readline())
        if line["kind"] != kind:
            raise AssertionError(f"the ledger's next line is {line}, not one of the kind {kind}")
        return line

    def close(self) -> None:
        self.process.kill()
        self.process.wait()
        assert self.process.stdout is not None
        self.process.stdout.close()

    def ask(self, address: str, method: str, path: str, headers: dict[str, str],
            body: dict | None = None) -> tuple[int, dict[str, str], dict]:
        port = self.ports[address]
        if address == "iam":
            trust = ssl.create_default_context(cafile=self.certificate)
            # The certificate names the service, and the test reaches it by its address.
            trust.check_hostname = False
            connection: http.client.HTTPConnection = http.client.HTTPSConnection(
                "127.0.0.1", port, timeout=10, context=trust)
        else:
            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
        try:
            connection.request(method, path, None if body is None else json.dumps(body), headers)
            response = connection.getresponse()
            text = response.read()
            return response.status, dict(response.getheaders()), json.loads(text) if text else {}
        finally:
            connection.close()

    def machine_token(self) -> dict:
        status, headers, answer = self.ask("metadata", "GET", TOKEN_PATH, {"Metadata-Flavor": "Google"})
        assert (status, headers["Metadata-Flavor"], answer["token_type"]) == (200, "Google", "Bearer")
        return answer

    def account_token(self, bearer: str, scopes: list[str] | None = None) -> tuple[int, dict]:
        status, _, answer = self.ask("iam", "POST", ACCESS_PATH, {"Authorization": f"Bearer {bearer}"},
                                     {"scope": scopes or SCOPES, "lifetime": "3600s"})
        return status, answer

    def check(self, bearer: str, machine: str = MACHINE) -> tuple[int, dict[str, str]]:
        status, headers, _ = self.ask("check", "GET", "/check",
                                      {"Authorization": f"Bearer {bearer}", "X-Machine": machine,
                                       "X-Service": "bigquerystorage.googleapis.com"})
        return status, headers


class GoogleIdentityTest(unittest.TestCase):
    def identity(self, machine_seconds: int = 330, account_seconds: int = 240) -> Identity:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        identity = Identity(pathlib.Path(directory.name), machine_seconds, account_seconds)
        self.addCleanup(identity.close)
        return identity

    def test_a_machine_gets_access_to_the_account_and_only_that_passes_the_front(self) -> None:
        identity = self.identity()
        machine = identity.machine_token()
        issued = identity.next_line("machine_token")
        self.assertEqual((issued["machine"], issued["token"]), (MACHINE, 1))
        self.assertGreater(machine["expires_in"], 300)
        status, answer = identity.account_token(machine["access_token"])
        self.assertEqual(status, 200)
        signed_in = identity.next_line("account_token")
        self.assertEqual((signed_in["machine_token"], signed_in["token"], signed_in["left"]), (1, 2, 240))
        status, headers = identity.check(answer["accessToken"])
        self.assertEqual((status, headers["X-Token"]), (204, "2"))
        self.assertGreater(float(headers["X-Token-Left"]), 225)
        # The machine's own token, and the account's token from another machine.
        for bearer, sender in ((machine["access_token"], MACHINE), (answer["accessToken"], "10.0.0.9")):
            self.assertEqual(identity.check(bearer, sender)[0], 401)
            self.assertEqual(identity.next_line("violation")["machine"], sender)

    def test_the_metadata_server_gives_its_token_out_again_while_enough_of_it_is_left(self) -> None:
        lasting = self.identity()
        self.assertEqual(lasting.machine_token(), lasting.machine_token())
        renewed = self.identity(machine_seconds=300)
        first, second = renewed.machine_token(), renewed.machine_token()
        self.assertNotEqual(first["access_token"], second["access_token"])

    def test_the_runner_makes_the_iam_service_unavailable_and_withdraws_the_permission(self) -> None:
        identity = self.identity()
        bearer = identity.machine_token()["access_token"]
        identity.next_line("machine_token")
        for state, status, code in (("unavailable", 503, "UNAVAILABLE"), ("denied", 403, "PERMISSION_DENIED")):
            (identity.control / state).touch()
            answered, answer = identity.account_token(bearer)
            self.assertEqual((answered, answer["error"]["status"]), (status, code))
            self.assertEqual(identity.next_line("refused")["reason"], state)
            (identity.control / state).unlink()
        self.assertEqual(identity.account_token(bearer)[0], 200)

    def test_a_request_google_does_not_document_is_a_violation(self) -> None:
        identity = self.identity()
        marked = {"Metadata-Flavor": "Google"}
        undocumented = [
            ("GET", TOKEN_PATH, {}),
            ("GET", TOKEN_PATH, marked | {"Authorization": "Bearer something"}),
            ("GET", TOKEN_PATH, marked | {"X-Forwarded-For": "10.0.0.9"}),
            ("GET", TOKEN_PATH.partition("?")[0], marked),
            ("POST", TOKEN_PATH, marked),
        ]
        for method, path, headers in undocumented:
            self.assertGreaterEqual(identity.ask("metadata", method, path, headers)[0], 400)
            identity.next_line("violation")
        bearer = identity.machine_token()["access_token"]
        identity.next_line("machine_token")
        self.assertEqual(identity.account_token("made-up")[0], 401)
        self.assertEqual(identity.next_line("violation")["machine"], MACHINE)
        self.assertEqual(identity.account_token(bearer, [*SCOPES, "https://www.googleapis.com/auth/drive"])[0], 400)
        identity.next_line("violation")

    def test_a_token_that_is_over_passes_nothing(self) -> None:
        identity = self.identity(account_seconds=1)
        bearer = identity.account_token(identity.machine_token()["access_token"])[1]["accessToken"]
        identity.next_line("machine_token")
        identity.next_line("account_token")
        deadline = time.monotonic() + 30
        while identity.check(bearer)[0] == 204:
            self.assertLess(time.monotonic(), deadline, "the token never ended")
            time.sleep(0.05)
        self.assertEqual(identity.next_line("expired")["token"], 2)

    def test_the_ledger_numbers_a_token_and_never_holds_it(self) -> None:
        identity = self.identity()
        bearer = identity.machine_token()["access_token"]
        access = identity.account_token(bearer)[1]["accessToken"]
        identity.check("made-up")
        self.assertTrue(MARK in bearer and MARK in access)
        lines = [identity.next_line(kind) for kind in ("machine_token", "account_token", "violation")]
        self.assertNotIn(MARK, json.dumps(lines))


class StubService(http.server.BaseHTTPRequestHandler):
    """A BigQuery service that answers a query with two pages and keeps what it was asked."""

    asked: list[tuple[str, str, dict | None]]

    def log_message(self, *arguments: object) -> None:
        """The test reads what was asked."""

    def answer(self) -> None:
        length = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(length)) if length else None
        self.asked.append((self.command, self.path, body))
        pages = {"POST": {"rows": [{"f": [{"v": "1"}, {"v": "2"}]}], "pageToken": "next"},
                 "GET": {"rows": [{"f": [{"v": "2"}, {"v": "4"}]}]}}
        page = {"jobComplete": True, "jobReference": {"jobId": "job"}} | pages[self.command]
        text = json.dumps(page).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Length", str(len(text)))
        self.end_headers()
        self.wfile.write(text)

    do_GET = answer
    do_POST = answer


class BigQueryTablesTest(unittest.TestCase):
    def setUp(self) -> None:
        self.asked: list[tuple[str, str, dict | None]] = []
        handler = type("Stub", (StubService,), {"asked": self.asked})
        self.service = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
        threading.Thread(target=self.service.serve_forever, daemon=True).start()
        self.addCleanup(self.service.server_close)
        self.addCleanup(self.service.shutdown)

    def tables(self, *arguments: str) -> str:
        address = f"http://127.0.0.1:{self.service.server_address[1]}"
        return subprocess.run(
            [sys.executable, "-I", CHAOS_DIRECTORY / "bigquery-tables.py", "--service", address, *arguments],
            check=True, capture_output=True, text=True).stdout

    def test_rows_prints_every_page_of_a_table(self) -> None:
        rows = [json.loads(line) for line in self.tables("rows", "Readings").splitlines()]
        self.assertEqual(rows, [{"sequence": 1, "reading": 2}, {"sequence": 2, "reading": 4}])
        (_, _, query), (_, following, _) = self.asked
        self.assertIn("`chaos.Readings`", query["query"])
        self.assertIn("pageToken=next", following)

    def test_provision_creates_the_dataset_and_then_each_table(self) -> None:
        self.tables("provision", "Readings", "Archive")
        self.assertEqual([path for _, path, _ in self.asked],
                         ["/datasets", "/datasets/chaos/tables", "/datasets/chaos/tables"])
        self.assertEqual([body["tableReference"]["tableId"] for _, _, body in self.asked[1:]],
                         ["Readings", "Archive"])


if __name__ == "__main__":
    unittest.main()
