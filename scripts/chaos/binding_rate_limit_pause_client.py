"""Drive a rate-limited CLIENT PRODUCER INGESTOR with PAUSE through the Python binding.

Submits multi-row batches larger than the ingestor's burst so every batch exercises per-row PAUSE
continuation. Resends a batch only when its outcome is outcome_unknown (or every incomplete row is
interrupted), so planned operations never duplicate rows and a crash may repeat only the resent
unknown batch.
"""

import argparse
import json
from pathlib import Path
import struct
import sys
import threading
import time


def enum_name(value):
    return repr(value).rsplit(".", 1)[1].lower()


def chunk_records(records, batch_size):
    return [records[index:index + batch_size] for index in range(0, len(records), batch_size)]


def build_batch(nx, schema, rows):
    builder = nx.BatchBuilder(schema, len(rows))
    for column, name in ((0, "event_id"), (2, "content")):
        offsets = [0]
        encoded = bytearray()
        for row in rows:
            value = row[name].encode("utf-8")
            encoded.extend(value)
            offsets.append(len(encoded))
        builder.varlen(column, 0, offsets, bytes(encoded))
    sequences = bytearray()
    for row in rows:
        sequences.extend(struct.pack("<Q", row["sequence"]))
    builder.fixed(1, 0, bytes(sequences))
    return builder.finish()


def is_unknown_outcome(result, incomplete):
    if result == "outcome_unknown":
        return True
    return result == "row_outcomes" and bool(incomplete) and all(
        entry["result"] == "interrupted" for entry in incomplete
    )


def publish_batches(producer, batches, *, build, cancel, emit, before_batch, max_attempts=4,
                    retry_delay=0.2):
    for batch_index, rows in enumerate(batches, start=1):
        phase = before_batch(batch_index)
        sequences = [row["sequence"] for row in rows]
        for attempt in range(1, max_attempts + 1):
            submission = producer.submit(build(rows), cancel=cancel())
            emit({
                "kind": "batch_submitted",
                "batch": batch_index,
                "attempt": attempt,
                "phase": phase,
                "sequences": sequences,
                "submission": submission,
            })
            outcome = producer.rejoin(submission, cancel=cancel())
            result = enum_name(outcome.result)
            event = {
                "kind": "batch_outcome",
                "batch": batch_index,
                "attempt": attempt,
                "phase": phase,
                "sequences": sequences,
                "submission": submission,
                "result": result,
            }
            incomplete = []
            if result == "row_outcomes":
                incomplete = [
                    {
                        "row": entry.row,
                        "result": enum_name(entry.result),
                        "message": entry.message,
                        "retry_after_nanos": entry.retry_after_nanos,
                    }
                    for entry in outcome.incomplete
                ]
                event.update(row_count=outcome.row_count, incomplete=incomplete)
            elif result == "not_admitted":
                event.update(refusal=enum_name(outcome.refusal), message=outcome.message)
            elif result == "outcome_unknown":
                event.update(uncertainty=enum_name(outcome.uncertainty), message=outcome.message)
            emit(event)
            if result == "completed":
                break
            if is_unknown_outcome(result, incomplete) and attempt < max_attempts:
                emit({
                    "kind": "batch_resend",
                    "batch": batch_index,
                    "attempt": attempt + 1,
                    "phase": phase,
                    "sequences": sequences,
                })
                if retry_delay:
                    time.sleep(retry_delay)
                continue
            break


class Ledger:
    def __init__(self):
        self.lock = threading.Lock()

    def emit(self, event):
        with self.lock:
            print(json.dumps(event, separators=(",", ":")), flush=True)


class PausedBindingClient:
    def __init__(self, nx, args, records):
        self.nx, self.args, self.records = nx, args, records
        self.batches = chunk_records(records, args.batch_size)
        self.ledger = Ledger()
        self.ends_at = time.monotonic() + args.timeout
        self.publisher_cancel = nx.Cancel(deadline=args.timeout)
        self.published = threading.Event()
        self.failed = threading.Event()
        self.failures = []
        self.seen_effects = set()
        self.content_by_id = {}

    def cancel(self, bound=240):
        remaining = self.ends_at - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("the paused binding client's whole-run bound expired")
        return self.nx.Cancel(deadline=min(bound, remaining))

    def before_batch(self, batch_index):
        control = Path(self.args.control) / "phase-limit"
        while True:
            try:
                raw = control.read_text().strip()
            except FileNotFoundError:
                return "post-recovery"
            parts = raw.split(None, 1)
            limit = int(parts[0])
            phase = parts[1] if len(parts) > 1 else "held"
            if batch_index <= limit:
                return phase
            self.cancel()
            if self.failed.wait(0.05):
                raise RuntimeError("the consumer failed while the publisher held")

    def watch_admission(self, producer):
        last = None
        while not self.published.is_set() and not self.failed.is_set():
            current = enum_name(producer.admission)
            if current != last:
                self.ledger.emit({"kind": "admission", "state": current})
                last = current
            time.sleep(0.05)

    def publish(self, producer):
        try:
            publish_batches(
                producer,
                self.batches,
                build=lambda rows: build_batch(self.nx, producer.schema, rows),
                cancel=lambda: self.publisher_cancel,
                emit=self.ledger.emit,
                before_batch=self.before_batch,
            )
            self.ledger.emit({"kind": "publisher_finished", "records": len(self.records)})
        except Exception as error:
            self.failures.append(error)
            self.failed.set()
            self.ledger.emit({"kind": "error", "message": f"publisher: {error!r}"})
        finally:
            self.published.set()

    def consume(self, consumer):
        drain_until = None
        while True:
            if self.failed.is_set():
                raise RuntimeError("the publisher failed")
            if self.published.is_set():
                if drain_until is None:
                    drain_until = time.monotonic() + 1.0
                elif time.monotonic() >= drain_until:
                    return
            try:
                delivery = consumer.next(cancel=self.cancel(0.5))
            except self.nx.DeadlineError:
                continue
            except self.nx.ConsumerInterruptedError:
                self.ledger.emit({"kind": "interrupted"})
                continue
            identity, reference = delivery.identity.hex(), delivery.reference.hex()
            batch = delivery.batch
            if batch.row_count != delivery.members:
                raise RuntimeError("a delivery's row count differs from its member count")
            columns = [batch.column(column) for column in range(3)]
            rows = [
                dict(zip(("event_id", "sequence", "content"), values, strict=True))
                for values in zip(*columns, strict=True)
            ]
            self.ledger.emit({
                "kind": "delivery",
                "identity": identity,
                "reference": reference,
                "records": rows,
            })
            for row in rows:
                prior = self.content_by_id.get(row["event_id"])
                if prior is None:
                    self.content_by_id[row["event_id"]] = row
                elif prior != row:
                    raise RuntimeError("a repeated event changed its content")
                key = (identity, row["event_id"])
                if key not in self.seen_effects:
                    self.seen_effects.add(key)
                    self.ledger.emit({"kind": "effect", "identity": identity, "record": row})
            try:
                result = enum_name(delivery.ack(cancel=self.cancel()))
                event = {
                    "kind": "settlement",
                    "identity": identity,
                    "reference": reference,
                    "result": result,
                }
            except self.nx.ClientError as error:
                event = {
                    "kind": "settlement",
                    "identity": identity,
                    "reference": reference,
                    "result": "unknown",
                    "failure_kind": enum_name(error.kind),
                }
            self.ledger.emit(event)

    def run(self):
        nx = self.nx
        fields = nx.Fields()
        fields.add("event_id", nx.FieldType.STRING)
        fields.add("sequence", nx.FieldType.U64)
        fields.add("content", nx.FieldType.STRING)
        with nx.Session(
            self.args.uri,
            domain=self.args.domain,
            username=self.args.username,
            password=self.args.password,
            seeds=self.args.seeds.split(","),
            connect_timeout=30,
            request_timeout=240,
            cancel=self.cancel(),
        ) as session:
            with session.subscribe_emitter(
                self.args.domain,
                "chaos_rate_pause_out",
                fields,
                batches=4,
                bytes=1048576,
                cancel=self.cancel(),
            ) as consumer:
                with session.open_ingestor(
                    self.args.domain,
                    "chaos_rate_pause_in",
                    fields,
                    batches=1,
                    bytes=1048576,
                    cancel=self.cancel(),
                ) as producer:
                    self.ledger.emit({
                        "kind": "started",
                        "records": len(self.records),
                        "batches": len(self.batches),
                    })
                    watcher = threading.Thread(target=self.watch_admission, args=(producer,), daemon=True)
                    watcher.start()
                    publisher = threading.Thread(target=self.publish, args=(producer,))
                    publisher.start()
                    try:
                        self.consume(consumer)
                    except Exception:
                        self.failed.set()
                        self.publisher_cancel.trigger()
                        raise
                    finally:
                        publisher.join(max(0, self.ends_at - time.monotonic()))
                        watcher.join(1.0)
                    if publisher.is_alive():
                        raise TimeoutError("publisher did not finish within its controller bound")
                    if self.failures:
                        raise RuntimeError("publisher failed") from self.failures[0]
        self.ledger.emit({"kind": "finished", "records": len(self.records)})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--uri", required=True)
    parser.add_argument("--seeds", required=True)
    parser.add_argument("--domain", default="chaos_binding_rate_pause")
    parser.add_argument("--username", default="default")
    parser.add_argument("--password", required=True)
    parser.add_argument("--input", required=True)
    parser.add_argument("--control", required=True)
    parser.add_argument("--batch-size", type=int, default=8)
    parser.add_argument("--timeout", type=int, default=900)
    args = parser.parse_args()
    import nervix_client as nx

    records = [json.loads(line) for line in Path(args.input).read_text().splitlines()]
    PausedBindingClient(nx, args, records).run()


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print(f"paused binding client failed: {error!r}", file=sys.stderr, flush=True)
        raise SystemExit(1) from error
