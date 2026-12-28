"""Controls for the crowded-links client: its steps, its bounds and what its ledger keeps."""

import hashlib
import io
from pathlib import Path
import queue
import re
import struct
import threading
import time
import unittest
from unittest.mock import patch

from scripts.chaos import crowded_links_client


class Name:
    """A value of one of the package's enumerations, which show themselves as Type.NAME."""

    def __init__(self, name):
        self.name = name

    def __repr__(self):
        return f"Enumeration.{self.name}"


class Schema:
    pass


class Batch:
    """A batch the way the builder of the package takes one: offsets and bytes for each column."""

    def __init__(self, schema, rows):
        assert isinstance(schema, Schema)
        self.row_count, self.columns = rows, {}

    def varlen(self, column, level, offsets, data):
        assert level == 0 and len(offsets) == self.row_count + 1
        self.columns[column] = [data[begin:end].decode() for begin, end in zip(offsets, offsets[1:])]

    def fixed(self, column, level, data):
        assert level == 0
        self.columns[column] = list(struct.unpack(f"<{self.row_count}q", data))

    def finish(self):
        return self

    def column(self, column):
        return self.columns[column]

    def row(self, index):
        row = Batch(Schema(), 1)
        row.columns = {column: [values[index]] for column, values in self.columns.items()}
        return row


class Cluster:
    """The crowded-links graph in memory: every record of a producer is one delivery of its consumer.

    FORGOTTEN names the records whose first confirmation nobody reads. Such a delivery ends its
    consumer after ACK_TIMEOUT and is handed out again, and its producer is answered after that. A
    producer in SILENT is never answered, and the link of one in BROKEN ends before the answer.
    """

    ACK_TIMEOUT = 0.3

    def __init__(self, forgotten=(), silent=(), broken=()):
        self.forgotten, self.silent, self.broken = set(forgotten), set(silent), set(broken)
        self.queues, self.full = {}, True
        self.windows = {}
        cluster = self

        class ClientError(Exception):
            kind = Name("TRANSPORT")

        class DeadlineError(ClientError):
            pass

        class CancelledError(ClientError):
            pass

        class ConsumerInterruptedError(ClientError):
            pass

        class Cancel:
            def __init__(self, *, deadline):
                self.ends_at, self.ended = time.monotonic() + deadline, threading.Event()

            def trigger(self):
                self.ended.set()

            def wait(self, event):
                while not event.wait(0.005):
                    if self.ended.is_set():
                        raise CancelledError
                    if time.monotonic() >= self.ends_at:
                        raise DeadlineError

        class Fields:
            def __init__(self):
                self.names = []

            def add(self, name, kind):
                self.names.append((name, kind))

        class FieldType:
            STRING, I64 = Name("STRING"), Name("I64")

        class Delivery:
            def __init__(self, waiting, batch, confirmed):
                self.waiting, self.batch, self.confirmed = waiting, batch, confirmed
                self.identity = batch.column(0)[0].encode()

            def ack(self, *, cancel):
                if self.identity.decode() in cluster.forgotten:
                    cluster.forgotten.remove(self.identity.decode())
                    time.sleep(cluster.ACK_TIMEOUT)
                    self.waiting.put(ConsumerInterruptedError("a delivery was not settled in time"))
                    self.waiting.put(self)
                    return Name("CONSUMER_ENDED")
                self.confirmed.set()
                return Name("CONFIRMED")

        class Producer:
            schema = Schema()

            def __init__(self, name, waiting):
                self.name, self.waiting, self.submissions = name, waiting, []

            def submit(self, batch, *, cancel):
                events = [threading.Event() for _ in range(batch.row_count)]
                self.submissions.append(events)
                number = len(self.submissions) - 1
                for index, event in enumerate(events):
                    self.waiting.put(Delivery(self.waiting, batch.row(index), event))
                return number

            def rejoin(self, submission, *, cancel):
                if self.name in cluster.silent:
                    cancel.wait(threading.Event())
                for event in self.submissions[submission]:
                    cancel.wait(event)
                if self.name in cluster.broken:
                    raise ClientError("the link ended")
                return type("Outcome", (), {"result": Name("COMPLETED")})

        class Consumer:
            def __init__(self, waiting):
                self.waiting = waiting

            def next(self, *, cancel):
                try:
                    delivery = self.waiting.get(timeout=0.01)
                except queue.Empty:
                    raise DeadlineError from None
                if isinstance(delivery, Exception):
                    raise delivery
                return delivery

        class Session:
            def __init__(self, server, **options):
                self.server = server

            def __enter__(self):
                return self

            def __exit__(self, *failure):
                return False

            def waiting(self, name):
                path = "crowd" if "crowd" in name else name.rsplit("_", 1)[1]
                return cluster.queues.setdefault(path, queue.Queue())

            def open_ingestor(self, domain, name, fields, *, batches, bytes, cancel):
                assert [name for name, _ in fields.names] == list(crowded_links_client.FIELDS)
                cluster.windows[name] = bytes
                return Producer(name, self.waiting(name))

            def subscribe_emitter(self, domain, name, fields, *, batches, bytes, cancel):
                return Consumer(self.waiting(name))

        self.nx = type("nx", (), {
            "ClientError": ClientError, "DeadlineError": DeadlineError, "CancelledError": CancelledError,
            "ConsumerInterruptedError": ConsumerInterruptedError, "Cancel": Cancel, "Fields": Fields,
            "FieldType": FieldType, "BatchBuilder": Batch, "Session": Session})

    def metrics(self, url, timeout):
        held = 7340032 if self.full else 4096
        waiting = 2 if self.full else 0
        waits = 4 if self.full else 0
        refused = 1 if self.full else 0
        return io.BytesIO(
            'nervix_data_limit_bytes 8388608\n'
            f'nervix_held_memory_bytes {held}\n'
            f'nervix_data_requests_waiting{{kind="arriving"}} {waiting}\n'
            f'nervix_data_waits_total{{kind="arriving"}} {waits}\n'
            f'nervix_interconnect_relay_grant_refusals_total{{direction="inbound",reason="memory"}} {refused}\n'.encode())


class CrowdedLinksClientTests(unittest.TestCase):
    def run_client(self, cluster, *more):
        """Runs the program against CLUSTER, with MORE arguments, and keeps its ledger."""
        args = crowded_links_client.arguments([
            "--run-id=run", "--password=secret", "--paths=2", "--crowd=2", "--held=4", "--interval-ms=5",
            "--crowd-bytes=4096", "--answer-seconds=5", "--quiet-seconds=0.2", "--timeout=20", *more])
        ledger = crowded_links_client.Ledger()
        self.events = []
        ledger.emit = lambda kind, **fields: self.events.append({"kind": kind, **fields})
        with patch("urllib.request.urlopen", cluster.metrics):
            crowded_links_client.CrowdedLinks(cluster.nx, args, ledger).run()

    def of(self, kind, **fields):
        return [event for event in self.events
                if event["kind"] == kind and all(event[name] == value for name, value in fields.items())]

    def test_every_record_and_answer_of_a_run_that_loses_nothing_is_in_the_ledger(self):
        self.run_client(Cluster())
        submitted = {event["record"]["event_id"]: event["record"] for event in self.of("submitted")}
        delivered = {event["record"]["event_id"]: event["record"] for event in self.of("delivered")}
        # Two paths with four held and four further records each, and five batches of two crowd relays.
        self.assertEqual(len(submitted), 26)
        self.assertEqual(delivered, submitted)
        self.assertEqual(len(self.of("delivered")), 26)
        self.assertEqual([event["answer"] for event in self.of("confirmation")], ["confirmed"] * 26)
        self.assertEqual({event["answer"] for event in self.of("submission")}, {"completed"})
        self.assertEqual(len(self.of("submission", source="observed")), 2 + 8)
        self.assertEqual(self.events[-1]["kind"], "finished")

    def test_what_the_scenario_has_on_the_way_fits_into_one_session(self):
        scenario = Path(crowded_links_client.__file__).with_name("crowded-links-scenario.sh").read_text()
        paths, crowd = (re.search(rf"^crowded_links_{name}=(\d+)$", scenario, re.M)[1]
                        for name in ("paths", "crowd"))
        args = crowded_links_client.arguments(
            ["--run-id=run", "--password=secret", "--paths", paths, "--crowd", crowd])
        # A session may have 64 requests in flight: every confirmation is one, and so is what each
        # consumer asks for beside them.
        self.assertLessEqual(args.paths * (args.held + 1), 64)

        cluster = Cluster()
        client = crowded_links_client.CrowdedLinks(cluster.nx, args, crowded_links_client.Ledger())
        with patch.object(client.work, "submit"):
            client.open(*(cluster.nx.Session(server) for server in ("observed", "source", "crowded")))
        crowded = [size for name, size in cluster.windows.items() if name.startswith("links_crowd_in_")]
        self.assertEqual(len(crowded), args.crowd)
        # The producers of a session may have 32 MiB on the way together.
        self.assertLessEqual(sum(crowded), 32 << 20)

    def test_the_held_deliveries_are_confirmed_only_while_the_memory_is_full(self):
        self.run_client(Cluster())
        [pressed] = self.of("pressed")
        held = [event for event in self.of("confirmation", source="observed")
                if int(event["event_ids"][0].rsplit("-", 1)[1]) < 4]
        self.assertEqual(len(held), 8)
        for event in held:
            self.assertGreaterEqual(event["sent_ms"], pressed["started_ms"])
        for event in self.of("confirmation", source="crowd"):
            self.assertGreaterEqual(event["answered_ms"], pressed["released_ms"])
        self.assertEqual(len(self.of("memory", phase="pressing")), 4)

    def test_a_confirmation_nobody_read_is_kept_with_its_answer_and_the_repeated_delivery(self):
        self.run_client(Cluster(forgotten=["run-observed-1-2"]))
        [lost] = [event for event in self.of("confirmation") if event["answer"] != "confirmed"]
        self.assertEqual((lost["event_ids"], lost["answer"]), (["run-observed-1-2"], "consumer_ended"))
        repeated = [event for event in self.of("delivered")
                    if event["record"]["event_id"] == "run-observed-1-2"]
        self.assertEqual(len(repeated), 2)
        self.assertEqual(repeated[0]["identity"], repeated[1]["identity"])
        [interrupted] = self.of("interrupted")
        self.assertEqual((interrupted["emitter"], interrupted["failure"]),
                         ("links_out_1", "a delivery was not settled in time"))

    def test_an_answer_that_never_comes_ends_at_its_bound(self):
        self.run_client(Cluster(silent=["links_in_2"]), "--answer-seconds=0.5")
        silent = [event for event in self.of("submission") if "run-observed-2" in event["event_ids"][0]]
        self.assertEqual([event["answer"] for event in silent], [None] * 5)
        for event in silent:
            self.assertGreaterEqual(event["answered_ms"] - event["sent_ms"], 500)
        self.assertEqual({event["answer"] for event in self.of("submission")
                          if event not in silent}, {"completed"})

    def test_a_submission_that_fails_is_kept_with_the_text_of_its_failure(self):
        self.run_client(Cluster(broken=["links_in_2"]))
        failed = [event for event in self.of("submission") if "run-observed-2" in event["event_ids"][0]]
        self.assertEqual([(event["answer"], event["failure"]) for event in failed],
                         [("transport", "the link ended")] * 5)
        self.assertEqual([event for event in self.of("submission")
                          if event not in failed and "failure" in event], [])

    def test_a_memory_that_never_fills_ends_the_run_without_a_result(self):
        cluster = Cluster()
        cluster.full = False
        with patch.object(crowded_links_client.CrowdedLinks, "wait_until", bounded_wait(0.3)), \
                self.assertRaisesRegex(TimeoutError, "a full memory of the crowded server"):
            self.run_client(cluster)
        self.assertEqual(self.of("pressed") + self.of("finished"), [])

    def test_a_reader_that_fails_ends_the_run(self):
        cluster = Cluster()
        with patch.object(crowded_links_client.CrowdedLinks, "read_path", side_effect=ValueError("broken")), \
                self.assertRaisesRegex(ValueError, "broken"):
            self.run_client(cluster)
        self.assertEqual(self.of("finished"), [])


def bounded_wait(most):
    """The client's own wait with a bound of at most MOST seconds."""
    wait_until = crowded_links_client.CrowdedLinks.wait_until
    return lambda client, reached, bound, what: wait_until(client, reached, min(bound, most), what)


class CrowdedLinksLedgerTests(unittest.TestCase):
    def test_the_content_of_a_record_is_kept_as_its_length_and_digest(self):
        row = {"event_id": "a", "branch_name": "b", "sequence": 1, "content": "é"}
        self.assertEqual(crowded_links_client.ledger_record(row), {
            **row, "content": f"2 bytes sha256:{hashlib.sha256('é'.encode()).hexdigest()}"})
        self.assertEqual(row["content"], "é")

    def test_a_metrics_page_without_the_data_memory_is_refused(self):
        # Excerpt captured verbatim from nervix-3 after a crowded-links run.
        captured = (
            "# HELP nervix_data_limit_bytes Data: the limit on the node's total for every request without an extra.\n"
            "# TYPE nervix_data_limit_bytes gauge\n"
            "nervix_data_limit_bytes 8388608\n"
            "# HELP nervix_data_requests_waiting Requests of one kind waiting for room in the node's total now, holding nothing.\n"
            "# TYPE nervix_data_requests_waiting gauge\n"
            'nervix_data_requests_waiting{kind="arriving"} 0\n'
            'nervix_data_requests_waiting{kind="source"} 0\n'
            "# HELP nervix_data_waits_total Requests of one kind granted room in the node's total after waiting for it.\n"
            "# TYPE nervix_data_waits_total counter\n"
            'nervix_data_waits_total{kind="arriving"} 60\n'
            'nervix_data_waits_total{kind="source"} 56\n'
            "# HELP nervix_held_memory_bytes Bytes this node's graphs hold, in motion and at rest, with every buffer that batches share counted once.\n"
            "# TYPE nervix_held_memory_bytes gauge\n"
            "nervix_held_memory_bytes 1584\n"
            "# HELP nervix_interconnect_relay_grant_refusals_total Relay grants refused, by direction and reason: inbound grants this node refused its peers, and outbound refusals its peers answered this node's deliveries with.\n"
            "# TYPE nervix_interconnect_relay_grant_refusals_total counter\n"
            'nervix_interconnect_relay_grant_refusals_total{direction="inbound",reason="memory"} 12\n'
            'nervix_interconnect_relay_grant_refusals_total{direction="outbound",reason="memory"} 0\n'
        )
        self.assertEqual(
            crowded_links_client.data_memory(captured),
            {"data_limit": 8388608, "held": 1584, "waiting": 0, "waits": 60, "refused": 12},
        )
        page = 'nervix_data_limit_bytes 8.388608e+06\n'
        with self.assertRaisesRegex(RuntimeError, "no held"):
            crowded_links_client.data_memory(page)
        page += 'nervix_held_memory_bytes 0\n'
        with self.assertRaisesRegex(RuntimeError, "no waiting"):
            crowded_links_client.data_memory(page)
        page += 'nervix_data_requests_waiting{kind="arriving"} 0\n'
        with self.assertRaisesRegex(RuntimeError, "no waits"):
            crowded_links_client.data_memory(page)

    def test_an_event_is_one_line_of_json(self):
        with patch("sys.stdout", new_callable=io.StringIO) as output:
            crowded_links_client.Ledger().emit("submitted", source="observed", record={"event_id": "a"})
        self.assertEqual(output.getvalue(),
                         '{"kind":"submitted","source":"observed","record":{"event_id":"a"}}\n')


if __name__ == "__main__":
    unittest.main()
