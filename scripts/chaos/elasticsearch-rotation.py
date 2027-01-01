"""Provision and observe the Elasticsearch service of the packaged rotation scenario."""

import base64
import http.client
import json
import os
from pathlib import Path
import secrets
import shutil
import ssl
import sys


INDEX = "chaos-rotation-readings"
WRITER = "chaos_rotation_writer"
MAX_ROWS = 4096


def evidence_secrets(directory):
    secrets_to_redact = {os.environ.get("CHAOS_PASSWORD", "").encode("ascii")}
    if directory is not None:
        for name in ("bootstrap-password", "reader", "version-1/credential", "version-2/credential"):
            path = directory / name
            if not path.is_file():
                continue
            value = path.read_bytes().strip()
            if value:
                secrets_to_redact.add(value)
                if name == "bootstrap-password":
                    secrets_to_redact.add(base64.b64encode(b"elastic:" + value))
        private_key = directory / "node-key.pem"
        if private_key.is_file():
            secrets_to_redact.update(
                line for line in private_key.read_bytes().splitlines() if not line.startswith(b"-----")
            )
    return sorted(secrets_to_redact - {b""}, key=len, reverse=True)


def redact_evidence(directory):
    """Filter run credentials from rendered configuration and textual diagnostics."""
    values = evidence_secrets(directory)
    for line in sys.stdin.buffer:
        for value in values:
            line = line.replace(value, b"[redacted]")
        sys.stdout.buffer.write(line)


def verify_evidence(directory, artifacts):
    """Check retained files before the fixture's private material is removed."""
    values = evidence_secrets(directory)
    overlap = max(map(len, values), default=1) - 1
    leaked = False
    for path in artifacts.rglob("*"):
        if path.is_relative_to(artifacts / "tls") or path.is_symlink() or not path.is_file():
            continue
        with path.open("rb") as stream:
            previous = b""
            while chunk := stream.read(1024 * 1024):
                data = previous + chunk
                if any(value in data for value in values):
                    print(f"generated credential found in {path.relative_to(artifacts)}", file=sys.stderr)
                    leaked = True
                    break
                previous = data[-overlap:] if overlap else b""
    if leaked:
        raise SystemExit(1)
    print("No generated credentials found in retained evidence.")


class Service:
    def __init__(self, directory, port):
        self.directory = directory
        self.port = port
        self.tls = ssl.create_default_context(cafile=directory / "ca.pem")

    def request(self, method, path, authorization, document=None, expected=200):
        connection = http.client.HTTPSConnection(
            "127.0.0.1", self.port, context=self.tls, timeout=5
        )
        try:
            connection.request(
                method,
                path,
                json.dumps(document) if document is not None else None,
                {"Authorization": authorization, "Content-Type": "application/json"},
            )
            response = connection.getresponse()
            if response.status != expected:
                raise RuntimeError(f"{method} {path} returned HTTP {response.status}")
            return json.load(response)
        finally:
            connection.close()

    def admin(self, method, path, document=None):
        password = (self.directory / "bootstrap-password").read_text(encoding="ascii").rstrip("\n")
        credential = base64.b64encode(f"elastic:{password}".encode()).decode("ascii")
        return self.request(method, path, f"Basic {credential}", document)

    def prepare(self):
        self.admin(
            "PUT", f"/{INDEX}",
            {
                "settings": {"number_of_shards": 1, "number_of_replicas": 0},
                "mappings": {
                    "dynamic": "strict",
                    "properties": {"sequence": {"type": "long"}, "reading": {"type": "long"}},
                },
            },
        )
        self.admin(
            "PUT", f"/_security/role/{WRITER}",
            {"indices": [{"names": [INDEX], "privileges": ["create_doc", "view_index_metadata"]}]},
        )
        password = secrets.token_urlsafe(32)
        self.admin("PUT", f"/_security/user/{WRITER}", {"password": password, "roles": [WRITER]})
        for version in (1, 2):
            token = self.admin(
                "POST", "/_security/oauth2/token",
                {"grant_type": "password", "username": WRITER, "password": password},
            )["access_token"]
            mount = self.directory / f"version-{version}"
            mount.mkdir(mode=0o755)
            (mount / "credential").write_text(token + "\n", encoding="ascii")
            shutil.copyfile(self.directory / "ca.pem", mount / "ca.pem")
            for file in mount.iterdir():
                file.chmod(0o644)
            mount.chmod(0o755)
        reader = self.admin(
            "POST", "/_security/api_key",
            {
                "name": "chaos_rotation_observer",
                "role_descriptors": {
                    "observer": {"indices": [{"names": [INDEX], "privileges": ["read"]}]},
                },
            },
        )["encoded"]
        (self.directory / "reader").write_text(reader, encoding="ascii")

    def revoke(self):
        token = (self.directory / "version-1" / "credential").read_text(encoding="ascii").rstrip("\n")
        result = self.admin("DELETE", "/_security/oauth2/token", {"token": token})
        if result["invalidated_tokens"] != 1 or result["error_count"] != 0:
            raise RuntimeError("Elasticsearch did not confirm revoking the first token")
        self.request("GET", f"/{INDEX}", f"Bearer {token}", expected=401)

    def read(self):
        reader = (self.directory / "reader").read_text(encoding="ascii")
        hits = self.request(
            "POST", f"/{INDEX}/_search", f"ApiKey {reader}",
            {"size": MAX_ROWS, "track_total_hits": True, "sort": [{"sequence": "asc"}]},
        )["hits"]
        if hits["total"]["value"] != len(hits["hits"]):
            raise RuntimeError("Elasticsearch readback exceeded the scenario limit")
        print(json.dumps([hit["_source"] for hit in hits["hits"]]))


def main():
    command, directory, *arguments = sys.argv[1:]
    os.umask(0o077)
    if command == "redact":
        redact_evidence(Path(directory) if directory else None)
        return
    if command == "verify-evidence":
        (artifacts,) = arguments
        verify_evidence(Path(directory), Path(artifacts))
        return
    (port,) = arguments
    service = Service(Path(directory), int(port))
    match command:
        case "ready":
            service.admin("GET", "/")
        case "prepare":
            service.prepare()
        case "revoke":
            service.revoke()
        case "read":
            service.read()
        case _:
            raise SystemExit("unknown Elasticsearch fixture operation")


if __name__ == "__main__":
    main()
