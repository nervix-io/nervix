"""The certificate probe of the credential-renewal scenario.

Runs inside the pinned Python tool image and uses only the standard library. For every target it
opens one TCP connection and one TLS 1.3 handshake with the client's default offer, verifies the
certificate the target presents against the run's authority and the target's host name, and prints
one JSON document on standard output that names, for each target, the SHA-256 digest of the DER
encoding of the certificate it presented and the wall-clock time at which it presented it.

A node's interconnect listener asks every client for a certificate, which the probe never presents.
A TLS 1.3 server asks for it only after it sent its own certificate, and the client's side of the
handshake completes before the server judges the empty answer, so the probe still reads what the
listener presents; it then closes the connection without sending application data.

Each target's outcome is one of:

presented  The handshake completed over TLS 1.3 with a certificate that verified; sha256 names it.
failed     Anything else: no connection, a timeout, a certificate that did not verify, an alert
           during the handshake, or a version other than TLS 1.3. A failed target names no
           certificate and is never evidence of what the target presents.

Exit status 0 means every target presented a certificate, 1 that at least one failed, and 2 a usage
error.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import socket
import ssl
import sys
import time

REQUIRED_VERSION = "TLSv1.3"


def client_context(ca_path: str) -> ssl.SSLContext:
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.load_verify_locations(cafile=ca_path)
    context.minimum_version = ssl.TLSVersion.TLSv1_3
    return context


def probe(context: ssl.SSLContext, host: str, port: int, timeout_seconds: float) -> dict:
    result: dict = {"host": host, "port": port}
    started = time.monotonic()
    try:
        with socket.create_connection((host, port), timeout=timeout_seconds) as connection:
            with context.wrap_socket(connection, server_hostname=host) as tls:
                presented_at_ms = round(time.time() * 1000)
                certificate = tls.getpeercert(binary_form=True)
                details = tls.getpeercert()
                version = tls.version()
                cipher, _protocol, _bits = tls.cipher()
        result["version"] = version
        result["cipher"] = cipher
        if version != REQUIRED_VERSION or not certificate:
            result["outcome"] = "failed"
            result["error"] = f"the handshake negotiated {version}, not {REQUIRED_VERSION}"
        else:
            result["outcome"] = "presented"
            result["sha256"] = hashlib.sha256(certificate).hexdigest()
            result["serial"] = details.get("serialNumber")
            result["not_before"] = details.get("notBefore")
            result["not_after"] = details.get("notAfter")
            result["presented_at_ms"] = presented_at_ms
    except ssl.SSLCertVerificationError as error:
        result["outcome"] = "failed"
        result["error"] = f"certificate verification: {error.verify_message}"
    except ssl.SSLError as error:
        result["outcome"] = "failed"
        result["reason"] = error.reason
        result["error"] = str(error)
    except OSError as error:
        result["outcome"] = "failed"
        result["error"] = f"{type(error).__name__}: {error}"
    result["elapsed_ms"] = round((time.monotonic() - started) * 1000)
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--ca", required=True, help="PEM certificate authority that signed every target")
    parser.add_argument("--port", required=True, type=int, help="TLS port every target listens on")
    parser.add_argument("--timeout", default=5.0, type=float, help="connection and handshake bound in seconds")
    parser.add_argument("hosts", nargs="+", help="host names, each also the expected certificate name")
    arguments = parser.parse_args()
    if not 0 < arguments.port < 65536 or arguments.timeout <= 0:
        parser.error("the port must be a TCP port and the timeout positive")
    try:
        context = client_context(arguments.ca)
    except (OSError, ssl.SSLError) as error:
        print(f"certificate-probe: the authority {arguments.ca} cannot be loaded: {error}", file=sys.stderr)
        return 2
    targets = [probe(context, host, arguments.port, arguments.timeout) for host in arguments.hosts]
    document = {
        "client": {"openssl": ssl.OPENSSL_VERSION, "version": REQUIRED_VERSION, "offer": "default"},
        "targets": targets,
    }
    sys.stdout.write(json.dumps(document, separators=(",", ":"), sort_keys=True) + "\n")
    if all(target["outcome"] == "presented" for target in targets):
        return 0
    return 1


if __name__ == "__main__":
    sys.exit(main())
