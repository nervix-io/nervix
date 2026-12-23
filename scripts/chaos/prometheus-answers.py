"""The external Prometheus server of the stopped-poll scenario.

Runs inside the pinned Python tool image and uses only the standard library. It answers the instant
query API, GET /api/v1/query, whatever the query says. The runner puts one answer file after another
into the answers directory. A query takes the first file, by name, that no query took before, and
gets its samples. Every other query gets a vector without samples.

An answer file, NAME.json, holds one object:

samples       The label set of every sample, in order: objects of strings. Every value is 1.
crowd_labels  How many labels the first sample carries besides its own. Absent means none.
crowd_passes  How many times over that sample's label set writes them. Absent means once.

The passes make an answer expensive to decode without making it hold much. A JSON object may write a
name again, and a decoder that builds a map looks every one of them up and replaces its value. The
labels of a pass follow each other in a shuffled order, so each is found in another part of the map.

The last bytes of a file's answer follow the others after a pause. Its reader has read everything
else by then, so it reads the end of the answer and decodes it in one step.

The ledger is one JSON object per line on standard output, flushed as it is written, so the runner
reads it from the container's log:

listening  The server takes queries, on `port`.
answered   One query got the whole answer of the file `name`, with its `samples` and `bytes`.
cut        The connection ended before the answer of the file `name` was complete, with the `error`.
"""

from __future__ import annotations

import argparse
import http.server
import json
import pathlib
import sys
import threading
import time
from urllib.parse import urlsplit

QUERY_PATH = "/api/v1/query"
# Stepping through the crowd by a prime that does not divide its size visits each label once, far
# from the one before.
CROWD_STRIDE = 7919
TAIL_BYTES = 2
TAIL_PAUSE_SECONDS = 0.2


def compact(value: object) -> bytes:
    return json.dumps(value, separators=(",", ":")).encode()


class Ledger:
    """Writes one JSON object per line to standard output and flushes it. The threads that answer
    share one ledger, and its lock keeps every line whole."""

    def __init__(self) -> None:
        self.lock = threading.Lock()

    def write(self, entry: dict) -> None:
        entry["at_ms"] = time.time_ns() // 1_000_000
        line = json.dumps(entry, separators=(",", ":"), sort_keys=True) + "\n"
        with self.lock:
            sys.stdout.write(line)
            sys.stdout.flush()


class Answer:
    """One vector of samples as the API writes it."""

    def __init__(self, document: dict) -> None:
        self.samples: list[dict[str, str]] = document["samples"]
        self.crowd_labels: int = document.get("crowd_labels", 0)
        self.crowd_passes: int = document.get("crowd_passes", 1)

    def crowd(self) -> bytes:
        """One pass over the crowd's labels, as members of an object that others follow."""
        labels = {f"l{step * CROWD_STRIDE % self.crowd_labels:x}": "x" for step in range(self.crowd_labels)}
        return compact(labels)[1:-1] + b","

    def body(self) -> list[bytes]:
        """The answer in pieces. Every pass of the crowd is the same piece, so the server holds the
        crowd once."""
        opening, closing = compact(
            {"status": "success", "data": {"resultType": "vector", "result": []}}).split(b"[]")
        pieces = [opening + b"["]
        instant = int(time.time())
        for index, labels in enumerate(self.samples):
            if index > 0:
                pieces.append(b",")
            sample = compact({"metric": labels, "value": [instant, "1"]})
            if index == 0 and self.crowd_labels > 0:
                # json writes an object from a dict, which holds a name once, so the passes are put
                # into the label set here.
                label_set = b'"metric":{'
                before, own = sample.split(label_set, 1)
                pieces.append(before + label_set)
                pieces.extend([self.crowd()] * self.crowd_passes)
                sample = own
            pieces.append(sample)
        pieces.append(b"]" + closing)
        return pieces


class AnswerServer(http.server.ThreadingHTTPServer):
    """Serves the answers directory, each of its files to one query."""

    def __init__(self, address: tuple[str, int], answers: pathlib.Path, ledger: Ledger) -> None:
        super().__init__(address, QueryHandler)
        self.answers = answers
        self.ledger = ledger
        self.lock = threading.Lock()
        self.taken: set[str] = set()

    def next_file(self) -> pathlib.Path | None:
        with self.lock:
            for path in sorted(self.answers.glob("*.json")):
                if path.name not in self.taken:
                    self.taken.add(path.name)
                    return path
        return None


class QueryHandler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server: AnswerServer

    def log_message(self, *arguments: object) -> None:
        """The ledger is the server's only log."""

    def do_GET(self) -> None:
        if urlsplit(self.path).path != QUERY_PATH:
            self.send_error(404)
            return
        path = self.server.next_file()
        if path is None:
            self.send_whole(Answer({"samples": []}))
            return
        self.send_file(path)

    def send_head(self, body: list[bytes]) -> int:
        length = sum(len(piece) for piece in body)
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(length))
        self.end_headers()
        return length

    def send_whole(self, answer: Answer) -> None:
        body = answer.body()
        self.send_head(body)
        self.wfile.write(b"".join(body))

    def send_file(self, path: pathlib.Path) -> None:
        answer = Answer(json.loads(path.read_text(encoding="utf-8")))
        entry = {"name": path.stem, "samples": len(answer.samples)}
        body = answer.body()
        try:
            entry["bytes"] = self.send_head(body)
            last = body.pop()
            for piece in body:
                self.wfile.write(piece)
            self.wfile.write(last[:-TAIL_BYTES])
            time.sleep(TAIL_PAUSE_SECONDS)
            self.wfile.write(last[-TAIL_BYTES:])
        except OSError as error:
            self.close_connection = True
            self.server.ledger.write({"kind": "cut", "error": f"{type(error).__name__}: {error}", **entry})
            return
        self.server.ledger.write({"kind": "answered", **entry})


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--port", required=True, type=int, help="TCP port to listen on, or 0 for any free one")
    parser.add_argument("--answers", required=True, type=pathlib.Path, help="the directory of answer files")
    arguments = parser.parse_args()
    ledger = Ledger()
    server = AnswerServer(("", arguments.port), arguments.answers, ledger)
    ledger.write({"kind": "listening", "port": server.server_address[1]})
    server.serve_forever()
    return 0


if __name__ == "__main__":
    sys.exit(main())
