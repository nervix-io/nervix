import json
from pathlib import Path
import tempfile
import unittest

from scripts import kani_runner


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
