"""The chaos runner's client of the run's local Snowflake service, with the standard library only.

It runs inside the pinned Python image on the run's network and speaks the SQL API. `ready` answers
whether an address carries out a statement, so the runner knows that the service runs, and that the
nodes' way to it through the front works with a given access token. `provision` creates the database,
the schema and the tables the scenario's emitters write to, since Nervix never creates an external
entity. `rows` prints every row of one table, one JSON object per line, as the service's own answer
holds it. A command exits 0, or names its failure on standard error and exits 1.
"""

import argparse
import json
import pathlib
import ssl
import sys
import urllib.error
import urllib.request
import uuid

TIMEOUT_SECONDS = 60
# The columns of each of the scenario's tables, and the name a printed row gives each of them.
COLUMNS = {
    "event_id": '"EventId" VARCHAR NOT NULL',
    "branch_name": '"Branch" VARCHAR NOT NULL',
    "sequence": '"Sequence" NUMBER(19, 0) NOT NULL',
    "reading": '"Reading" NUMBER(12, 4) NOT NULL',
    "note": '"Note" VARCHAR NOT NULL',
}


class Service:
    """An address that speaks the SQL API: the service itself, or the front before it."""

    def __init__(self, arguments: argparse.Namespace) -> None:
        self.address = arguments.service
        self.tls = None
        if arguments.ca is not None:
            self.tls = ssl.create_default_context(cafile=arguments.ca)
        # The service itself takes any token.
        self.token = "chaos-runner"
        if arguments.token_file is not None:
            self.token = pathlib.Path(arguments.token_file).read_text(encoding="ascii").strip()

    def request(self, method: str, path: str, body: dict | None = None) -> dict:
        call = urllib.request.Request(
            f"{self.address}{path}", method=method,
            data=None if body is None else json.dumps(body).encode("utf-8"),
            headers={"Accept": "application/json", "Content-Type": "application/json",
                     "Authorization": f"Bearer {self.token}",
                     "X-Snowflake-Authorization-Token-Type": "PROGRAMMATIC_ACCESS_TOKEN"})
        with urllib.request.urlopen(call, timeout=TIMEOUT_SECONDS, context=self.tls) as response:
            return json.loads(response.read())

    def run(self, statement: str) -> list[list[str | None]]:
        """Carries STATEMENT out and returns all rows of its result, however many parts it has."""
        result = self.request("POST", f"/api/v2/statements?requestId={uuid.uuid4()}",
                              {"statement": statement})
        rows = result["data"]
        for part in range(1, len(result["resultSetMetaData"]["partitionInfo"])):
            rows += self.request("GET", f"/api/v2/statements/{result['statementHandle']}?partition={part}")["data"]
        return rows


def run_ready(service: Service, arguments: argparse.Namespace) -> None:
    rows = service.run("SELECT 1")
    if rows != [["1"]]:
        raise ValueError(f"SELECT 1 answered {rows}")
    print(json.dumps({"ready": True}))


def run_provision(service: Service, arguments: argparse.Namespace) -> None:
    service.run(f'CREATE DATABASE "{arguments.database}"')
    service.run(f'CREATE SCHEMA "{arguments.database}"."{arguments.schema}"')
    for table in arguments.table:
        service.run(f'CREATE TABLE "{arguments.database}"."{arguments.schema}"."{table}" '
                    f'({", ".join(COLUMNS.values())})')
    print(json.dumps({"database": arguments.database, "schema": arguments.schema, "tables": arguments.table}))


def run_rows(service: Service, arguments: argparse.Namespace) -> None:
    for table in arguments.table:
        for values in service.run(f'SELECT * FROM "{arguments.database}"."{arguments.schema}"."{table}"'):
            row = dict(zip(COLUMNS, values, strict=True))
            row["sequence"] = int(row["sequence"])
            print(json.dumps(row, ensure_ascii=False, separators=(",", ":")))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for command in ("ready", "provision", "rows"):
        subparser = commands.add_parser(command)
        subparser.add_argument("--service", required=True, help="the address, as a URL without a path")
        subparser.add_argument("--ca", help="the certificate of the authority that signed the address")
        subparser.add_argument("--token-file", help="the file of the access token to sign in with")
        if command != "ready":
            subparser.add_argument("--database", required=True)
            subparser.add_argument("--schema", required=True)
            subparser.add_argument("--table", action="append", required=True)
    arguments = parser.parse_args()
    handlers = {"ready": run_ready, "provision": run_provision, "rows": run_rows}
    try:
        handlers[arguments.command](Service(arguments), arguments)
    except urllib.error.HTTPError as error:
        print(f"snowflake tables: {error}: {error.read().decode('utf-8', 'replace')[:2000]}", file=sys.stderr)
        return 1
    except (OSError, ValueError, KeyError) as error:
        print(f"snowflake tables: {type(error).__name__}: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
