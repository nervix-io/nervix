"""The chaos runner's client of the run's local BigQuery service, with the standard library only.

It runs inside the pinned Python image on the service's private network and speaks the REST API.
`ready` answers whether the service carries out a query. `provision` creates the dataset and the
tables the scenario's emitters write to, since Nervix never creates an external entity. `rows` prints
every row of one table, one JSON object per line. A command exits 0, or names its failure on standard
error and exits 1.
"""

from __future__ import annotations

import argparse
import json
import sys
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Iterator

PROJECT = "nervix-test"
SERVICE = f"http://bigquery-emulator:9050/bigquery/v2/projects/{PROJECT}"
DATASET = "chaos"
LOCATION = "US"
TIMEOUT_SECONDS = 60
PAGE_ROWS = 1000
# The columns of each of the scenario's tables.
COLUMNS = ("sequence", "reading")


class Service:
    """The REST API of the local BigQuery service, for the one project it has."""

    def __init__(self, address: str) -> None:
        self.address = address

    def request(self, method: str, path: str, body: dict | None = None, **query: str) -> dict:
        parameters = f"?{urllib.parse.urlencode(query)}" if query else ""
        call = urllib.request.Request(
            f"{self.address}/{path}{parameters}", method=method,
            data=None if body is None else json.dumps(body).encode("utf-8"),
            headers={"Accept": "application/json", "Content-Type": "application/json"})
        with urllib.request.urlopen(call, timeout=TIMEOUT_SECONDS) as response:
            return json.loads(response.read())

    def run(self, statement: str) -> Iterator[list[str | None]]:
        """Carries STATEMENT out and gives every row of its result, however many pages it has."""
        page = self.request("POST", "queries", {"query": statement, "useLegacySql": False,
                                                "location": LOCATION, "maxResults": PAGE_ROWS})
        while True:
            if page.get("errors") or not page.get("jobComplete"):
                raise ValueError(f"the service did not complete the query: {page.get('errors')}")
            for row in page.get("rows", []):
                yield [cell["v"] for cell in row["f"]]
            token = page.get("pageToken")
            if not token:
                return
            page = self.request("GET", f"queries/{page['jobReference']['jobId']}", location=LOCATION,
                                maxResults=str(PAGE_ROWS), pageToken=token)

    def provision(self, tables: list[str]) -> None:
        dataset = {"projectId": PROJECT, "datasetId": DATASET}
        self.request("POST", "datasets", {"datasetReference": dataset, "location": LOCATION})
        fields = [{"name": column, "type": "INT64", "mode": "REQUIRED"} for column in COLUMNS]
        for table in tables:
            self.request("POST", f"datasets/{DATASET}/tables",
                         {"tableReference": dataset | {"tableId": table}, "schema": {"fields": fields}})


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--service", default=SERVICE)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("ready")
    commands.add_parser("provision").add_argument("tables", nargs="+")
    commands.add_parser("rows").add_argument("table")
    arguments = parser.parse_args()
    service = Service(arguments.service)
    try:
        if arguments.command == "ready":
            if list(service.run("SELECT 1 AS ready")) != [["1"]]:
                raise ValueError("the service did not answer a query with its one row")
        elif arguments.command == "provision":
            service.provision(arguments.tables)
        else:
            columns = ", ".join(COLUMNS)
            for row in service.run(f"SELECT {columns} FROM `{DATASET}.{arguments.table}` ORDER BY sequence"):
                print(json.dumps({column: int(value) for column, value in zip(COLUMNS, row, strict=True)}))
    except (urllib.error.URLError, OSError, ValueError, KeyError, TypeError) as error:
        print(f"bigquery-tables {arguments.command} failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
