"""The chaos runner's client of the run's Iceberg REST catalog, with the standard library only.

It runs inside the pinned Python image on the run's network. `ready` answers whether the catalog
serves its configuration. `provision` creates the namespace and the table a scenario's emitter
writes to, since Nervix never creates an external entity, and accepts both when they already exist.
`snapshot` prints what the table's current snapshot holds, as the catalog's own table metadata
reports it: its total records and data files, and how many snapshots the table has. Every command
prints one JSON object and exits 0, or names its failure on standard error and exits 1.
"""

import argparse
import json
import sys
import urllib.error
import urllib.parse
import urllib.request

TIMEOUT_SECONDS = 20


def request(method: str, url: str, body: dict | None = None) -> tuple[int, dict | None]:
    data = None if body is None else json.dumps(body).encode("utf-8")
    headers = {"Accept": "application/json"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    call = urllib.request.Request(url, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(call, timeout=TIMEOUT_SECONDS) as response:
            payload = response.read()
            status = response.status
    except urllib.error.HTTPError as error:
        payload = error.read()
        status = error.code
    decoded = None
    if payload:
        try:
            decoded = json.loads(payload.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            decoded = {"unparsed": payload.decode("utf-8", "replace")[:2000]}
    return status, decoded


def base_path(catalog: str, warehouse: str) -> str:
    """The catalog's path prefix for the warehouse, as its configuration announces one."""
    query = urllib.parse.urlencode({"warehouse": warehouse})
    status, config = request("GET", f"{catalog}/v1/config?{query}")
    if status != 200 or not isinstance(config, dict):
        raise SystemExit(f"iceberg catalog: configuration answered {status}: {config}")
    prefix = None
    for section in ("overrides", "defaults"):
        values = config.get(section) or {}
        if isinstance(values, dict) and values.get("prefix"):
            prefix = values["prefix"]
            break
    if prefix:
        return f"{catalog}/v1/{urllib.parse.quote(prefix, safe='')}"
    return f"{catalog}/v1"


def table_schema(columns: list[str]) -> dict:
    fields = []
    for index, column in enumerate(columns, start=1):
        name, _, kind = column.partition(":")
        if not name or kind not in ("string", "long"):
            raise SystemExit(f"iceberg catalog: column {column!r} is not NAME:string or NAME:long")
        fields.append({"id": index, "name": name, "required": False, "type": kind})
    return {"type": "struct", "schema-id": 0, "fields": fields}


def run_ready(arguments: argparse.Namespace) -> int:
    base_path(arguments.catalog, arguments.warehouse)
    print(json.dumps({"ready": True}))
    return 0


def run_provision(arguments: argparse.Namespace) -> int:
    base = base_path(arguments.catalog, arguments.warehouse)
    namespace = arguments.namespace
    status, answer = request("POST", f"{base}/namespaces", {"namespace": [namespace], "properties": {}})
    if status not in (200, 409):
        print(f"iceberg catalog: namespace {namespace} answered {status}: {answer}", file=sys.stderr)
        return 1
    namespace_status = status
    body = {
        "name": arguments.table,
        "location": arguments.location,
        "schema": table_schema(arguments.column),
        "stage-create": False,
        "properties": {},
    }
    status, answer = request("POST", f"{base}/namespaces/{urllib.parse.quote(namespace, safe='')}/tables", body)
    if status not in (200, 409):
        print(f"iceberg catalog: table {namespace}.{arguments.table} answered {status}: {answer}", file=sys.stderr)
        return 1
    print(json.dumps({"namespace": namespace, "namespace_status": namespace_status,
                      "table": arguments.table, "table_status": status, "location": arguments.location}))
    return 0


def run_snapshot(arguments: argparse.Namespace) -> int:
    base = base_path(arguments.catalog, arguments.warehouse)
    namespace = urllib.parse.quote(arguments.namespace, safe="")
    table = urllib.parse.quote(arguments.table, safe="")
    status, answer = request("GET", f"{base}/namespaces/{namespace}/tables/{table}")
    if status != 200 or not isinstance(answer, dict):
        print(f"iceberg catalog: table {arguments.namespace}.{arguments.table} answered {status}: {answer}",
              file=sys.stderr)
        return 1
    metadata = answer.get("metadata") or {}
    snapshots = metadata.get("snapshots") or []
    current = metadata.get("current-snapshot-id")
    summary = {}
    for snapshot in snapshots:
        if snapshot.get("snapshot-id") == current:
            summary = snapshot.get("summary") or {}
    print(json.dumps({
        "snapshots": len(snapshots),
        "current_snapshot_id": current,
        "total_records": int(summary.get("total-records", "0")),
        "total_data_files": int(summary.get("total-data-files", "0")),
    }))
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for command in ("ready", "provision", "snapshot"):
        subparser = commands.add_parser(command)
        subparser.add_argument("--catalog", required=True, help="the catalog's base URI")
        subparser.add_argument("--warehouse", required=True)
        if command != "ready":
            subparser.add_argument("--namespace", required=True)
            subparser.add_argument("--table", required=True)
        if command == "provision":
            subparser.add_argument("--location", required=True)
            subparser.add_argument("--column", action="append", required=True,
                                   help="NAME:string or NAME:long, in table order")
    arguments = parser.parse_args()
    handlers = {"ready": run_ready, "provision": run_provision, "snapshot": run_snapshot}
    try:
        return handlers[arguments.command](arguments)
    except (OSError, urllib.error.URLError) as error:
        print(f"iceberg catalog: {type(error).__name__}: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
