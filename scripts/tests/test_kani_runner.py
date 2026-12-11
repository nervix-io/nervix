import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from scripts import kani_runner


class KaniEvidenceTest(unittest.TestCase):
    def test_missing_registration_is_not_a_pass(self):
        data, proofs = kani_runner.inventory()
        proof = proofs[0]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            crate = proof["package"].replace("-", "_")
            metadata = root / "target/kani" / data["target"] / "debug/build" / proof["package"] / "fingerprint" / "out" / f"{crate}-fingerprint.kani-metadata.json"
            metadata.parent.mkdir(parents=True)
            metadata.write_text(json.dumps({"proof_harnesses": [{"pretty_name": proof["harness"], "original_file": proof["source"]}]}))
            with patch.object(kani_runner, "ROOT", root), self.assertRaises(AssertionError):
                kani_runner.check_compiled_discovery(proof, [], data["target"])


if __name__ == "__main__":
    unittest.main()
