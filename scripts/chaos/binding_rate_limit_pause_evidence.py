"""Judge the binding-rate-limit-pause client's ledger.

Verdict:
- Every row the application sent is delivered with exact content.
- Planned phases (pre-fault, owner-stop, planned-move, post-recovery) deliver every row exactly
  once, with no outcome_unknown and no resends.
- A row may be delivered more than once only when its batch experienced outcome_unknown during
  owner-crash and the application resent that batch.
- Admission was observed suspended during rate-limit pauses, or server metrics recorded returned
  rows (checked alongside this ledger by the scenario script).
"""

import argparse
from collections import Counter
import json
from pathlib import Path
import sys

PLANNED_PHASES = ("pre-fault", "owner-stop", "planned-move", "post-recovery")
ALLOWED_UNKNOWN_PHASES = ("owner-crash",)


def read_ledger(path):
    raw = Path(path).read_bytes()
    if len(raw) > 16 * 1024 * 1024:
        raise ValueError(f"ledger exceeds 16 MiB: {path}")
    if raw and not raw.endswith(b"\n"):
        raise ValueError(f"ledger ends inside a line: {path}")
    lines = raw.splitlines()
    if len(lines) > 40000:
        raise ValueError(f"ledger exceeds 40000 events: {path}")
    return [json.loads(line) for line in lines]


class Evidence:
    def __init__(self, records):
        self.expected = {}
        self.failures = []
        for row in records:
            sequence = row["sequence"]
            if sequence in self.expected:
                self.failures.append(f"duplicate input sequence {sequence}")
            self.expected[sequence] = row
        if not self.expected:
            self.failures.append("no input records")
        self.batch_attempts = Counter()
        self.batch_phases = {}
        self.batch_sequences = {}
        self.batch_completed = set()
        self.unknown_batches = set()
        self.resent_batches = set()
        self.submitted_sequences = set()
        self.deliveries = {}
        self.references = {}
        self.effects = Counter()
        self.settlements = Counter()
        self.confirmed = set()
        self.admission_states = []
        self.finished = []

    def check_record(self, row, description):
        sequence = row["sequence"]
        if self.expected.get(sequence) != row:
            self.failures.append(f"{description} differs from input record {sequence}")
        return sequence

    def batch_submitted(self, event):
        batch = event["batch"]
        attempt = event["attempt"]
        phase = event["phase"]
        sequences = event["sequences"]
        self.batch_attempts[batch] += 1
        if attempt != self.batch_attempts[batch]:
            self.failures.append(f"batch {batch} attempt {attempt} out of sequence")
        if batch in self.batch_sequences and self.batch_sequences[batch] != sequences:
            self.failures.append(f"batch {batch} changed its rows on attempt {attempt}")
        self.batch_sequences[batch] = sequences
        self.batch_phases.setdefault(batch, phase)
        for sequence in sequences:
            if sequence not in self.expected:
                self.failures.append(f"unknown submitted sequence {sequence}")
            self.submitted_sequences.add(sequence)

    def batch_outcome(self, event):
        batch = event["batch"]
        phase = event["phase"]
        result = event["result"]
        if result == "completed":
            self.batch_completed.add(batch)
            return
        incomplete = event.get("incomplete") or []
        unknown = result == "outcome_unknown" or (
            result == "row_outcomes"
            and bool(incomplete)
            and all(entry.get("result") == "interrupted" for entry in incomplete)
        )
        if unknown:
            self.unknown_batches.add(batch)
            if phase not in ALLOWED_UNKNOWN_PHASES:
                self.failures.append(
                    f"batch {batch} in planned phase {phase!r} returned {result}"
                )
            return
        self.failures.append(f"batch {batch} in phase {phase!r} ended with {result}: {event}")

    def batch_resend(self, event):
        batch = event["batch"]
        phase = event["phase"]
        self.resent_batches.add(batch)
        if batch not in self.unknown_batches:
            self.failures.append(f"batch {batch} was resent without an unknown outcome")
        if phase not in ALLOWED_UNKNOWN_PHASES:
            self.failures.append(f"batch {batch} was resent during planned phase {phase!r}")

    def delivery(self, event):
        identity, reference = event["identity"], event["reference"]
        rows = event["records"]
        if not rows:
            self.failures.append(f"delivery {identity} is empty")
        if identity in self.deliveries and self.deliveries[identity] != rows:
            self.failures.append(f"delivery {identity} changed its delivered content")
        if reference in self.references:
            self.failures.append(f"delivery reference {reference} was read more than once")
        self.deliveries[identity] = rows
        self.references[reference] = identity
        for row in rows:
            self.check_record(row, "delivered content")

    def effect(self, event):
        identity, row = event["identity"], event["record"]
        sequence = self.check_record(row, "effect")
        if row not in self.deliveries.get(identity, []):
            self.failures.append(f"effect for record {sequence} has no matching delivery")
        self.effects[sequence] += 1

    def settlement(self, event):
        identity, reference = event["identity"], event["reference"]
        if self.references.get(reference) != identity:
            self.failures.append(f"settlement {reference} has no matching delivery")
        self.settlements[reference] += 1
        if self.settlements[reference] > 1:
            self.failures.append(f"reference {reference} settled more than once")
        if event["result"] == "confirmed":
            self.confirmed.add(reference)
        elif event["result"] not in ("stale_reference", "consumer_ended", "unknown"):
            self.failures.append(f"settlement {reference} ended with {event['result']}")

    def read_event(self, event):
        kind = event["kind"]
        if kind == "batch_submitted":
            self.batch_submitted(event)
        elif kind == "batch_outcome":
            self.batch_outcome(event)
        elif kind == "batch_resend":
            self.batch_resend(event)
        elif kind == "delivery":
            self.delivery(event)
        elif kind == "effect":
            self.effect(event)
        elif kind == "settlement":
            self.settlement(event)
        elif kind == "admission":
            self.admission_states.append(event["state"])
        elif kind == "finished":
            self.finished.append(event["records"])
        elif kind == "error":
            self.failures.append(f"client error: {event['message']}")
        elif kind not in ("started", "publisher_finished", "interrupted"):
            self.failures.append(f"unknown event {kind}")

    def finish(self):
        sequence_to_batch = {}
        for batch, sequences in self.batch_sequences.items():
            if batch not in self.batch_completed:
                self.failures.append(f"batch {batch} never completed")
            for sequence in sequences:
                sequence_to_batch[sequence] = batch

        repeated_sequences = []
        for sequence in sorted(self.expected):
            if sequence not in self.submitted_sequences:
                self.failures.append(f"record {sequence} was never submitted")
                continue
            count = self.effects[sequence]
            batch = sequence_to_batch.get(sequence)
            if count == 0:
                self.failures.append(f"record {sequence} (batch {batch}) was never delivered")
            elif count > 1:
                repeated_sequences.append(sequence)
                if batch not in self.resent_batches:
                    self.failures.append(
                        f"record {sequence} (batch {batch}, phase {self.batch_phases.get(batch)!r}) "
                        f"was delivered {count} times without a crash resend"
                    )
                elif count > self.batch_attempts[batch]:
                    self.failures.append(
                        f"record {sequence} (batch {batch}) was delivered {count} times across "
                        f"{self.batch_attempts[batch]} attempts"
                    )

        for reference in self.references:
            if self.settlements[reference] == 0:
                self.failures.append(f"delivery reference {reference} has no settlement")
        if self.finished != [len(self.expected)]:
            self.failures.append("client has no single finished event for the complete input")
        if "suspended" not in self.admission_states:
            self.failures.append("producer admission was never observed suspended by PAUSE")

        return {
            "verdict": "fail" if self.failures else "pass",
            "failures": self.failures,
            "records": len(self.expected),
            "batches": len(self.batch_sequences),
            "completed_batches": len(self.batch_completed),
            "unknown_batches": sorted(self.unknown_batches),
            "resent_batches": sorted(self.resent_batches),
            "repeated_sequences": repeated_sequences,
            "effects": self.effects.total(),
            "deliveries": len(self.references),
            "confirmed_settlements": len(self.confirmed),
            "observed_suspended": "suspended" in self.admission_states,
        }


def verify(records, events):
    evidence = Evidence(records)
    for event in events:
        evidence.read_event(event)
    return evidence.finish()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True)
    parser.add_argument("--ledger", required=True)
    parser.add_argument("--result", required=True)
    args = parser.parse_args()
    try:
        verdict = verify(read_ledger(args.input), read_ledger(args.ledger))
    except (OSError, ValueError, KeyError, TypeError) as error:
        print(f"paused binding evidence is incomplete or invalid: {error}", file=sys.stderr)
        return 2
    Path(args.result).write_text(json.dumps(verdict, indent=2) + "\n")
    return int(verdict["verdict"] != "pass")


if __name__ == "__main__":
    raise SystemExit(main())
