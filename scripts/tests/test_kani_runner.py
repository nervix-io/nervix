import copy
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from scripts import kani_runner


class KaniEvidenceTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.data, proofs = kani_runner.inventory()
        cls.proof = proofs[0]
        cls.record = {
            "schema_version": "0.1.0",
            "kani_commit": cls.data["kani_commit"],
            "tools": {"cbmc": cls.data["cbmc_version"], "rustc": cls.data["rustc_commit"][:8]},
            "target": cls.data["target"],
            "run_state": "COMPLETE",
            "outcome": {"kind": "COMPLETED"},
            "harness_selection": {"matched_count": 1, "unmatched_filters": []},
            "harnesses": [{
                "name": cls.proof["harness"],
                "file": cls.proof["source"],
                "outcome": {"kind": "COMPLETED", "verdict": "SUCCESS"},
                "resolved_solver": cls.proof["solver"],
                "n_failed": 0,
                "unsupported_constructs": [],
                "checks": {"total": 1, "success": 1},
                "covers": {"total": 3, "satisfied": ["one", "two", "three"], "unsatisfiable": [], "unreachable": [], "undetermined": [], "error": [], "unknown": [], "other": []},
            }],
        }

    def test_completed_reachable_proof(self):
        kani_runner.check_record(self.record, self.proof, self.data)

    def test_unreachable_witness_is_not_a_pass(self):
        record = copy.deepcopy(self.record)
        record["harnesses"][0]["covers"]["satisfied"].pop()
        record["harnesses"][0]["covers"]["unreachable"].append("impossible")
        with self.assertRaises(AssertionError):
            kani_runner.check_record(record, self.proof, self.data)

    def test_incomplete_result_is_not_a_pass(self):
        record = copy.deepcopy(self.record)
        record["run_state"] = "INCOMPLETE"
        with self.assertRaises(AssertionError):
            kani_runner.check_record(record, self.proof, self.data)

    def test_unsupported_operation_is_not_a_pass(self):
        record = copy.deepcopy(self.record)
        record["harnesses"][0]["unsupported_constructs"].append("caller_location")
        with self.assertRaises(AssertionError):
            kani_runner.check_record(record, self.proof, self.data)

    def test_missing_registration_is_not_a_pass(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            crate = self.proof["package"].replace("-", "_")
            metadata = root / "target/kani" / self.data["target"] / "debug/build" / self.proof["package"] / "fingerprint" / "out" / f"{crate}-fingerprint.kani-metadata.json"
            metadata.parent.mkdir(parents=True)
            metadata.write_text(json.dumps({"proof_harnesses": [{"pretty_name": self.proof["harness"], "original_file": self.proof["source"]}]}))
            with patch.object(kani_runner, "ROOT", root), self.assertRaises(AssertionError):
                kani_runner.check_compiled_discovery(self.proof, [], self.data["target"])


if __name__ == "__main__":
    unittest.main()
