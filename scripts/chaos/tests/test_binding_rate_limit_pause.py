"""Unit controls for binding_rate_limit_pause_evidence verdict rules."""

import unittest

from scripts.chaos import binding_rate_limit_pause_evidence as evidence


def record(seq):
    return {"event_id": f"run-{seq}", "sequence": seq, "content": f"row-{seq}"}


def clean_run():
    records = [record(seq) for seq in range(1, 17)]
    events = [{"kind": "admission", "state": "open"}, {"kind": "admission", "state": "suspended"}]
    phases = [(1, "pre-fault"), (2, "owner-stop"), (3, "planned-move"), (4, "owner-crash")]
    for batch, phase in phases:
        seqs = list(range((batch - 1) * 4 + 1, batch * 4 + 1))
        events.append({
            "kind": "batch_submitted", "batch": batch, "attempt": 1, "phase": phase,
            "sequences": seqs, "submission": batch,
        })
        batch_rows = [record(s) for s in seqs]
        identity = f"id-{batch}"
        reference = f"ref-{batch}"
        events.append({"kind": "delivery", "identity": identity, "reference": reference, "records": batch_rows})
        for row in batch_rows:
            events.append({"kind": "effect", "identity": identity, "record": row})
        events.append({"kind": "settlement", "identity": identity, "reference": reference, "result": "confirmed"})
        events.append({
            "kind": "batch_outcome", "batch": batch, "attempt": 1, "phase": phase,
            "sequences": seqs, "submission": batch, "result": "completed",
        })
    events.append({"kind": "finished", "records": 16})
    return records, events


class BindingRateLimitPauseEvidenceTests(unittest.TestCase):
    def test_clean_run_passes(self):
        records, events = clean_run()
        verdict = evidence.verify(records, events)
        self.assertEqual(verdict["verdict"], "pass", verdict)
        self.assertEqual(verdict["effects"], 16)
        self.assertTrue(verdict["observed_suspended"])

    def test_crash_unknown_resend_allows_duplicate_only_for_resent_batch(self):
        records, events = clean_run()
        # Batch 4 is in owner-crash: first attempt returns outcome_unknown, second completes and repeats.
        seqs = [13, 14, 15, 16]
        events = [e for e in events if not (e.get("kind") == "batch_outcome" and e.get("batch") == 4)]
        events.insert(-1, {
            "kind": "batch_outcome", "batch": 4, "attempt": 1, "phase": "owner-crash",
            "sequences": seqs, "submission": 4, "result": "outcome_unknown",
        })
        events.insert(-1, {
            "kind": "batch_resend", "batch": 4, "attempt": 2, "phase": "owner-crash",
            "sequences": seqs,
        })
        events.insert(-1, {
            "kind": "batch_submitted", "batch": 4, "attempt": 2, "phase": "owner-crash",
            "sequences": seqs, "submission": 5,
        })
        batch_rows = [record(s) for s in seqs]
        events.insert(-1, {"kind": "delivery", "identity": "id-4-retry", "reference": "ref-4-retry", "records": batch_rows})
        for row in batch_rows:
            events.insert(-1, {"kind": "effect", "identity": "id-4-retry", "record": row})
        events.insert(-1, {"kind": "settlement", "identity": "id-4-retry", "reference": "ref-4-retry", "result": "confirmed"})
        events.insert(-1, {
            "kind": "batch_outcome", "batch": 4, "attempt": 2, "phase": "owner-crash",
            "sequences": seqs, "submission": 5, "result": "completed",
        })
        verdict = evidence.verify(records, events)
        self.assertEqual(verdict["verdict"], "pass", verdict)
        self.assertEqual(verdict["resent_batches"], [4])
        self.assertEqual(verdict["repeated_sequences"], seqs)

    def test_duplicate_in_planned_phase_fails(self):
        records, events = clean_run()
        # Inject an extra effect for row 5 (owner-stop planned phase).
        events.insert(-1, {"kind": "delivery", "identity": "id-dup", "reference": "ref-dup", "records": [record(5)]})
        events.insert(-1, {"kind": "effect", "identity": "id-dup", "record": record(5)})
        events.insert(-1, {"kind": "settlement", "identity": "id-dup", "reference": "ref-dup", "result": "confirmed"})
        verdict = evidence.verify(records, events)
        self.assertEqual(verdict["verdict"], "fail", verdict)
        self.assertTrue(any("without a crash resend" in f for f in verdict["failures"]), verdict)

    def test_unknown_in_planned_phase_fails(self):
        records, events = clean_run()
        for e in events:
            if e.get("kind") == "batch_outcome" and e.get("batch") == 2:
                e["result"] = "outcome_unknown"
        verdict = evidence.verify(records, events)
        self.assertEqual(verdict["verdict"], "fail", verdict)
        self.assertTrue(any("planned phase 'owner-stop'" in f for f in verdict["failures"]), verdict)

    def test_missing_suspended_admission_fails(self):
        records, events = clean_run()
        events = [e for e in events if not (e.get("kind") == "admission" and e.get("state") == "suspended")]
        verdict = evidence.verify(records, events)
        self.assertEqual(verdict["verdict"], "fail", verdict)
        self.assertTrue(any("never observed suspended" in f for f in verdict["failures"]), verdict)


if __name__ == "__main__":
    unittest.main()
