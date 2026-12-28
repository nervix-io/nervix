"""Confirm deliveries and submit batches while the server that takes them has no memory to spare.

The program runs outside the nodes, against the crowded-links graph. Everything it observes runs on
one crowded server, and its session is with another one, so each confirmation and each batch crosses
between the two servers on a link that stays open.

1. Every path delivers one batch, a record a delivery, and the program holds the deliveries.
2. A crowd of large batches from a third server takes the memory the crowded server keeps for what
   other servers send. The crowd's consumer holds its first delivery, so that memory stays taken.
3. While it is full, the program confirms what it holds and submits further records, a few a second.
4. It releases the crowd, waits until everything it sent has its answer or its bound has passed, and
   goes on reading until nothing has arrived for a while, so a repeated delivery is seen.

It judges nothing. Its ledger, one JSON object a line on standard output, holds every record it
submitted and received, every answer it got, and what it saw of the crowded server's memory. The
content of a record stands there as its length and SHA-256 digest.
"""

import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
import hashlib
from itertools import accumulate
import json
import os
import re
import struct
import sys
import threading
import time
import urllib.request

FIELDS = ("event_id", "branch_name", "sequence", "content")


def enum_name(value):
    return repr(value).rsplit(".", 1)[1].lower()


def ledger_record(row):
    content = row["content"].encode()
    return {**row, "content": f"{len(content)} bytes sha256:{hashlib.sha256(content).hexdigest()}"}


def data_memory(metrics):
    """What METRICS, a node's /metrics text, says about its Data memory and arriving waits."""
    patterns = (
        ("data_limit", r"^nervix_data_limit_bytes (\S+)$"),
        ("held", r"^nervix_held_memory_bytes (\S+)$"),
        ("waiting", r'^nervix_data_requests_waiting\{kind="arriving"\} (\S+)$'),
        ("waits", r'^nervix_data_waits_total\{kind="arriving"\} (\S+)$'),
    )
    sizes = {}
    for name, pattern in patterns:
        found = re.search(pattern, metrics, re.M)
        if found is None:
            raise RuntimeError(f"the crowded server reports no {name} of its Data memory")
        sizes[name] = int(float(found[1]))
    refused = re.search(
        r'^nervix_interconnect_relay_grant_refusals_total\{[^}]*direction="inbound"[^}]*reason="memory"[^}]*\} (\S+)$',
        metrics, re.M)
    if refused is None:
        refused = re.search(
            r'^nervix_interconnect_relay_grant_refusals_total\{[^}]*reason="memory"[^}]*direction="inbound"[^}]*\} (\S+)$',
            metrics, re.M)
    sizes["refused"] = int(float(refused[1])) if refused is not None else 0
    return sizes


class Ledger:
    def __init__(self):
        self.lock = threading.Lock()
        self.began = time.monotonic()

    def now_ms(self):
        return round((time.monotonic() - self.began) * 1000)

    def emit(self, kind, **fields):
        line = json.dumps({"kind": kind, **fields}, separators=(",", ":"))
        with self.lock:
            print(line, flush=True)


class Path:
    """One producer and one consumer of the crowded server, with the deliveries still held."""

    def __init__(self, number, producer, consumer):
        self.number, self.producer, self.consumer = number, producer, consumer
        self.held = []
        self.holding = True


class CrowdedLinks:
    def __init__(self, nx, args, ledger):
        self.nx, self.args, self.ledger = nx, args, ledger
        self.ends_at = time.monotonic() + args.timeout
        self.lock = threading.Lock()
        self.cancels = []
        self.answers = []
        self.last_arrival = time.monotonic()
        self.released = threading.Event()
        self.finished = threading.Event()
        self.work = ThreadPoolExecutor(max_workers=1024)

    # ---- Bounds --------------------------------------------------------------------------------

    def cancel(self, bound=None):
        """A token that ends one call when the program ends, and after BOUND seconds, by default the
        longest the program waits for an answer."""
        token = self.nx.Cancel(deadline=bound or self.args.answer_seconds)
        with self.lock:
            self.cancels.append(token)
        return token

    def wait_until(self, reached, bound, what):
        """Waits for REACHED at most BOUND seconds, and fails at once when a reader has failed."""
        ends_at = min(time.monotonic() + bound, self.ends_at)
        while not reached():
            for reader in self.readers:
                if reader.done():
                    reader.result()
                    raise RuntimeError("a reader ended before the program did")
            if time.monotonic() >= ends_at:
                raise TimeoutError(f"{what} did not happen within {bound} seconds")
            time.sleep(0.05)

    # ---- Records -------------------------------------------------------------------------------

    def row(self, source, number, sequence, content):
        branch = f"{source}-{number}"
        return {"event_id": f"{self.args.run_id}-{branch}-{sequence}", "branch_name": branch,
                "sequence": sequence, "content": content}

    def build(self, schema, rows):
        builder = self.nx.BatchBuilder(schema, len(rows))
        for column, name in enumerate(FIELDS):
            if name == "sequence":
                builder.fixed(column, 0, struct.pack(f"<{len(rows)}q", *(row[name] for row in rows)))
                continue
            values = [row[name].encode() for row in rows]
            builder.varlen(column, 0, [0, *accumulate(map(len, values))], b"".join(values))
        return builder.finish()

    def answered(self, call):
        """What CALL was answered: the name of what it returned, or of the failure that ended it with
        its text, or None when no answer came."""
        try:
            return {"answer": enum_name(call())}
        except (self.nx.DeadlineError, self.nx.CancelledError):
            return {"answer": None}
        except self.nx.ClientError as error:
            return {"answer": enum_name(error.kind), "failure": str(error)}

    def submit(self, source, producer, rows):
        """Submits ROWS as one batch and records the answer."""
        for row in rows:
            self.ledger.emit("submitted", source=source, record=ledger_record(row))
        batch = self.build(producer.schema, rows)
        cancel = self.cancel()
        sent_ms = self.ledger.now_ms()
        answer = self.answered(
            lambda: producer.rejoin(producer.submit(batch, cancel=cancel), cancel=cancel).result)
        self.ledger.emit("submission", source=source, event_ids=[row["event_id"] for row in rows],
                         sent_ms=sent_ms, answered_ms=self.ledger.now_ms(), **answer)

    def confirm(self, source, delivery, event_ids):
        """Confirms DELIVERY and records the answer."""
        cancel = self.cancel()
        sent_ms = self.ledger.now_ms()
        answer = self.answered(lambda: delivery.ack(cancel=cancel))
        self.ledger.emit("confirmation", source=source, event_ids=event_ids,
                         sent_ms=sent_ms, answered_ms=self.ledger.now_ms(), **answer)

    def start(self, step, *arguments):
        """Runs STEP, which ends with an answer or its bound, beside everything else."""
        future = self.work.submit(step, *arguments)
        with self.lock:
            self.answers.append(future)

    # ---- Readers -------------------------------------------------------------------------------

    def deliveries(self, source, emitter, consumer):
        """Every delivery CONSUMER gets from EMITTER until the program ends, with its event IDs."""
        while not self.finished.is_set():
            try:
                delivery = consumer.next(cancel=self.nx.Cancel(deadline=1))
            except self.nx.DeadlineError:
                continue
            except self.nx.ConsumerInterruptedError as error:
                self.ledger.emit("interrupted", source=source, emitter=emitter,
                                 at_ms=self.ledger.now_ms(), failure=str(error))
                continue
            columns = [delivery.batch.column(column) for column in range(len(FIELDS))]
            rows = [dict(zip(FIELDS, values, strict=True)) for values in zip(*columns, strict=True)]
            at_ms = self.ledger.now_ms()
            for row in rows:
                self.ledger.emit("delivered", source=source, at_ms=at_ms,
                                 identity=delivery.identity.hex(), record=ledger_record(row))
            self.last_arrival = time.monotonic()
            yield delivery, [row["event_id"] for row in rows]

    def read_path(self, path):
        for delivery, event_ids in self.deliveries("observed", f"links_out_{path.number}", path.consumer):
            with self.lock:
                if path.holding:
                    path.held.append((delivery, event_ids))
                    continue
            self.start(self.confirm, "observed", delivery, event_ids)

    def read_crowd(self, consumer):
        for delivery, event_ids in self.deliveries("crowd", "links_crowd_out", consumer):
            self.released.wait()
            self.confirm("crowd", delivery, event_ids)

    # ---- The run -------------------------------------------------------------------------------

    def session(self, server):
        return self.nx.Session(server, domain=self.args.domain, username=self.args.username,
                               password=self.args.password, connect_timeout=30,
                               request_timeout=self.args.answer_seconds, cancel=self.cancel(60))

    def open(self, observed, source, crowded):
        """Opens every producer and consumer through the session of the server it belongs to."""
        fields = self.nx.Fields()
        for name in FIELDS:
            fields.add(name, self.nx.FieldType.I64 if name == "sequence" else self.nx.FieldType.STRING)
        domain = self.args.domain
        self.paths = [
            Path(number,
                 observed.open_ingestor(domain, f"links_in_{number}", fields,
                                        batches=64, bytes=1 << 20, cancel=self.cancel(60)),
                 observed.subscribe_emitter(domain, f"links_out_{number}", fields,
                                            batches=64, bytes=1 << 20, cancel=self.cancel(60)))
            for number in range(1, self.args.paths + 1)]
        # Each producer of the crowd may have its whole share on the way at once.
        share = self.args.crowd_batches
        self.crowd = [
            source.open_ingestor(domain, f"links_crowd_in_{number}", fields,
                                 batches=share, bytes=share * (self.args.crowd_bytes + 4096),
                                 cancel=self.cancel(60))
            for number in range(1, self.args.crowd + 1)]
        crowd_consumer = crowded.subscribe_emitter(domain, "links_crowd_out", fields,
                                                   batches=2, bytes=1 << 22, cancel=self.cancel(60))
        self.readers = [self.work.submit(self.read_path, path) for path in self.paths]
        self.readers.append(self.work.submit(self.read_crowd, crowd_consumer))

    def hold_deliveries(self):
        """Has every path deliver its first records, which the program does not confirm yet."""
        for path in self.paths:
            rows = [self.row("observed", path.number, sequence, f"held {sequence}")
                    for sequence in range(self.args.held)]
            self.start(self.submit, "observed", path.producer, rows)
        self.wait_until(lambda: all(len(path.held) == self.args.held for path in self.paths), 60,
                        "the delivery of every held record")

    def memory(self, phase):
        with urllib.request.urlopen(self.args.metrics, timeout=5) as response:
            sizes = data_memory(response.read().decode())
        self.ledger.emit("memory", phase=phase, at_ms=self.ledger.now_ms(), **sizes)
        return sizes["waiting"] > 0 or sizes["held"] >= sizes["data_limit"]

    def fill_memory(self):
        """Sends the crowd and waits until it has taken the crowded server's memory."""
        for number, producer in enumerate(self.crowd, 1):
            for sequence in range(self.args.crowd_batches):
                # Text that does not compress, so a batch takes its whole size on the way too.
                content = base64.b64encode(os.urandom(self.args.crowd_bytes // 4 * 3)).decode()
                self.start(self.submit, "crowd", producer, [self.row("crowd", number, sequence, content)])
        full = []

        def stays_full():
            full.append(self.memory("filling"))
            return full[-3:] == [True] * 3
        self.wait_until(stays_full, 30, "a full memory of the crowded server")

    def press(self):
        """Confirms the held deliveries and submits further records while the memory is full."""
        with self.lock:
            for path in self.paths:
                path.holding = False
        started_ms = self.ledger.now_ms()
        began = time.monotonic()
        for step in range(self.args.held):
            for path in self.paths:
                self.start(self.confirm, "observed", *path.held[step])
                sequence = self.args.held + step
                self.start(self.submit, "observed", path.producer,
                           [self.row("observed", path.number, sequence, f"pressed {sequence}")])
            self.memory("pressing")
            # Every step has its own moment, so a slow look at the memory does not lengthen the press.
            time.sleep(max(0, began + (step + 1) * self.args.interval_ms / 1000 - time.monotonic()))
        self.released.set()
        self.ledger.emit("pressed", started_ms=started_ms, released_ms=self.ledger.now_ms())

    def settled(self):
        with self.lock:
            answers = list(self.answers)
        return all(answer.done() for answer in answers) \
            and time.monotonic() - self.last_arrival >= self.args.quiet_seconds

    def run(self):
        with self.session(self.args.observed) as observed, self.session(self.args.source) as source, \
                self.session(self.args.crowded) as crowded:
            try:
                self.open(observed, source, crowded)
                self.hold_deliveries()
                self.fill_memory()
                self.press()
                self.wait_until(self.settled, self.args.timeout, "an end of every answer")
            finally:
                self.end()
        for step in self.answers + self.readers:
            step.result()
        self.ledger.emit("finished", at_ms=self.ledger.now_ms())

    def end(self):
        """Ends every reader and every call that still waits."""
        self.finished.set()
        self.released.set()
        with self.lock:
            for token in self.cancels:
                token.trigger()
        self.work.shutdown(wait=True)


def arguments(values=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--password", required=True)
    parser.add_argument("--paths", type=int, required=True)
    parser.add_argument("--crowd", type=int, required=True)
    parser.add_argument("--domain", default="chaos_links")
    parser.add_argument("--username", default="default")
    parser.add_argument("--observed", default="http://nervix-1:47391")
    parser.add_argument("--source", default="http://nervix-2:47391")
    parser.add_argument("--crowded", default="http://nervix-3:47391")
    parser.add_argument("--metrics", default="http://nervix-3:9090/metrics")
    # A session may have 64 requests in flight, and a confirmation is one of them until its answer
    # comes. The confirmations of all paths stay below that even while none of them is answered.
    parser.add_argument("--held", type=int, default=14)
    parser.add_argument("--interval-ms", type=int, default=350)
    # More than a relay of the crowd takes in: its buffer, its owner and the emitter's input hold one
    # batch each, and the emitter one more. A batch beyond them waits on the crowded server and keeps
    # the memory it was granted. The producers of a session may have 32 MiB on the way together.
    parser.add_argument("--crowd-batches", type=int, default=5)
    parser.add_argument("--crowd-bytes", type=int, default=1 << 20)
    # Well above the ACK TIMEOUT of the paths' emitters, so an answer that comes late is told apart
    # from one that never comes.
    parser.add_argument("--answer-seconds", type=float, default=120)
    # How long nothing may arrive before the program takes the output for complete.
    parser.add_argument("--quiet-seconds", type=float, default=5)
    parser.add_argument("--timeout", type=int, default=300)
    return parser.parse_args(values)


def main():
    import nervix_client as nx

    CrowdedLinks(nx, arguments(), Ledger()).run()


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print(f"crowded links client failed: {error!r}", file=sys.stderr, flush=True)
        raise SystemExit(1) from error
