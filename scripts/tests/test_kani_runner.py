import copy
import json
from pathlib import Path
import tempfile
import unittest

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


class KaniDiscoveryTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.build = Path(temporary.name)
        self.target = "x86_64-unknown-linux-gnu"
        self.package = "sample-package"
        self.first = dict(
            id="first-proof", package=self.package, harness="first::proof", source="first.rs"
        )
        self.second = dict(
            id="second-proof", package=self.package, harness="second::proof", source="second.rs"
        )

    def write_metadata(self, fingerprint, proofs):
        package_build = self.build / "kani" / self.target / "debug/build" / self.package
        metadata = package_build / fingerprint / "out" / "sample_package.kani-metadata.json"
        metadata.parent.mkdir(parents=True)
        metadata.write_text(json.dumps({
            "proof_harnesses": [
                {"pretty_name": proof["harness"], "original_file": proof["source"]}
                for proof in proofs
            ],
        }))

    def test_discovery_accepts_two_registered_proofs_in_one_package(self):
        self.write_metadata("unfiltered", [self.first, self.second])
        kani_runner.check_compiled_discovery(
            self.build, self.target, self.package, [self.first, self.second]
        )

    def test_discovery_rejects_an_unregistered_compiled_harness(self):
        self.write_metadata("unfiltered", [self.first, self.second])
        with self.assertRaisesRegex(AssertionError, "differs from compiled discovery"):
            kani_runner.check_compiled_discovery(
                self.build, self.target, self.package, [self.first]
            )

    def test_discovery_rejects_a_registered_harness_the_package_does_not_compile(self):
        self.write_metadata("unfiltered", [self.first])
        with self.assertRaisesRegex(AssertionError, "differs from compiled discovery"):
            kani_runner.check_compiled_discovery(
                self.build, self.target, self.package, [self.first, self.second]
            )

    def test_selection_checks_the_current_build(self):
        self.write_metadata("earlier-proof", [self.first])
        previous = kani_runner.metadata_files(self.build, self.target, self.package)
        self.write_metadata("current-proof", [self.second])
        kani_runner.check_compiled_selection(self.build, self.target, self.second, previous)

    def test_selection_rejects_a_wrong_harness_even_with_matching_earlier_metadata(self):
        self.write_metadata("stale-proof", [self.second])
        previous = kani_runner.metadata_files(self.build, self.target, self.package)
        self.write_metadata("current-proof", [self.first])
        with self.assertRaisesRegex(AssertionError, "Compiled selection differs"):
            kani_runner.check_compiled_selection(self.build, self.target, self.second, previous)

    def test_selection_requires_metadata_from_the_current_build(self):
        self.write_metadata("stale-proof", [self.first])
        previous = kani_runner.metadata_files(self.build, self.target, self.package)
        with self.assertRaisesRegex(AssertionError, "No compiled Kani metadata"):
            kani_runner.check_compiled_selection(self.build, self.target, self.first, previous)


if __name__ == "__main__":
    unittest.main()
