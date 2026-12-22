import contextlib
import io
import json
import os
from pathlib import Path
import re
import tempfile
import unittest
from unittest import mock

from scripts import kani_runner
from scripts.tests.test_native_coverage import job_section, recipe_body, step_section

REPOSITORY = Path(__file__).resolve().parents[2]
REVISION = "a" * 40
DATA = {
    "kani_commit": "c" * 40,
    "kani_version": "0.68.0",
    "rust_toolchain": "nightly-2026-11-21",
    "rustc_commit": "r" * 40,
    "cbmc_version": "6.11.0",
    "target": "x86_64-unknown-linux-gnu",
}
PROOFS = [
    dict(id="first-proof", package="first-package", harness="first::proof", witnesses=2),
    dict(id="second-proof", package="second-package", harness="second::proof", witnesses=1),
    dict(id="third-proof", package="second-package", harness="third::proof", witnesses=3),
]
VERIFIER_LOG = """Checking harness first::proof...
VERIFICATION:- SUCCESSFUL
Verification Time: 20.667252s

Complete - 1 successfully verified harnesses, 0 failures, 1 total.
"""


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
        discovered = kani_runner.check_compiled_discovery(
            self.build, self.target, self.package, [self.first, self.second]
        )
        self.assertEqual(discovered, 2)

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


class RunRecordTest(unittest.TestCase):
    """A run record is judged as the `kani` CI job judges it, in a checkout of its own."""

    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        inventory = self.root / "tests/kani-inventory.toml"
        patch = self.root / "tools/kani/retain-wrapper.patch"
        for path, text in ((inventory, "version = 1\n"), (patch, "wrapper\n")):
            path.parent.mkdir(parents=True)
            path.write_text(text)
        patcher = mock.patch.multiple(
            kani_runner, ROOT=self.root, RESULTS=self.root / "target/kani/results",
            INVENTORY=inventory, WRAPPER_PATCH=patch,
        )
        patcher.start()
        self.addCleanup(patcher.stop)
        self.attempts = 0

    def record(self, selected=PROOFS, outcomes=None, working_tree="clean", revision=REVISION):
        """A record as a run that verified `selected` leaves it, with its evidence on disk."""
        outcomes = outcomes or {}
        self.attempts += 1
        record = kani_runner.new_record(
            revision, working_tree, f"20261212T{self.attempts:06d}000000Z", DATA, selected, PROOFS,
            None if selected == PROOFS else "selection",
        )
        directory = self.root / record["directory"]
        directory.mkdir(parents=True)
        for package in dict.fromkeys(proof["package"] for proof in selected):
            compiled = sum(proof["package"] == package for proof in PROOFS)
            record["packages"].append(
                {"package": package, "outcome": "discovered", "compiled": compiled, "seconds": 4.0,
                 "log": f"{record['directory']}/{package}.discovery.log"}
            )
        for entry in record["proofs"]:
            outcome = outcomes.get(entry["id"], "verified")
            entry.update(outcome=outcome, seconds=10.0, solver_seconds=6.0,
                         log=f"{record['directory']}/{entry['id']}.log")
            if outcome == "verified":
                for kind, name in (("evidence", f"{entry['id']}-typed.json"), ("report", f"{entry['id']}.json")):
                    (directory / name).write_text("{}\n")
                    entry[kind] = f"{record['directory']}/{name}"
            else:
                entry["reason"] = f"{entry['id']} {outcome}"
        if all(entry["outcome"] == "verified" for entry in record["proofs"]):
            record["verdict"] = "verified"
        else:
            record["failure"] = "a proof did not verify"
        return kani_runner.finish(record, 75.5, 2 * 1024 * 1024)

    def judge(self, record):
        return kani_runner.judge(record, REVISION, DATA, PROOFS)

    def test_a_complete_record_of_the_tested_revision_is_verified(self):
        record = self.record()
        self.assertEqual(self.judge(record), [])
        self.assertEqual(record["counts"], {"discovered": 3, "selected": 3, "executed": 3, "completed": 3})
        self.assertEqual(
            record["families"],
            [
                {"package": "first-package", "proofs": 1, "verified": 1, "discovery_seconds": 4.0,
                 "proof_seconds": 10.0, "solver_seconds": 6.0},
                {"package": "second-package", "proofs": 2, "verified": 2, "discovery_seconds": 4.0,
                 "proof_seconds": 20.0, "solver_seconds": 12.0},
            ],
        )
        summary = kani_runner.render(record, [])
        self.assertIn(f"## Kani proofs of revision `{REVISION}`: verified", summary)
        self.assertIn("3 of 3 selected proofs verified after compiled discovery of 3 harnesses", summary)
        self.assertIn("peaked at 2048 MiB", summary)
        self.assertIn("| `second-package` | 2 | 2 | 4.0 s | 20.0 s | 12.0 s |", summary)
        self.assertIn("| `third-proof` | verified | 10.0 s | 6.0 s |", summary)

    def test_a_missing_record_means_the_run_never_finished(self):
        self.assertEqual(self.judge(None), ["there is no run record: the proofs never finished a run"])
        output = io.StringIO()
        with contextlib.redirect_stdout(output), mock.patch.dict(os.environ, {"GITHUB_STEP_SUMMARY": ""}):
            status = kani_runner.verify(self.root / "absent.json", REVISION, DATA, PROOFS)
        self.assertEqual(status, 1)
        self.assertIn("never finished a run", output.getvalue())

    def test_a_record_of_another_revision_or_a_changed_checkout_is_stale(self):
        cases = {
            "the tested revision": dict(revision="b" * 40),
            "held changes beyond its revision": dict(working_tree="dirty"),
        }
        for message, arguments in cases.items():
            with self.subTest(message=message):
                problems = self.judge(self.record(**arguments))
                self.assertTrue(any(message in problem for problem in problems), problems)

    def test_a_record_of_another_inventory_or_verifier_is_stale(self):
        record = self.record()
        (self.root / "tests/kani-inventory.toml").write_text("version = 1\n# another proof\n")
        self.assertIn("the record is of another proof inventory than this revision's", self.judge(record))
        (self.root / "tools/kani/retain-wrapper.patch").write_text("another wrapper\n")
        self.assertIn("the record names another verifier than the inventory pins", self.judge(record))

    def test_a_selection_short_of_the_inventory_never_qualifies(self):
        problems = self.judge(self.record(selected=PROOFS[:2]))
        self.assertIn("the run selected 2 of the 3 registered proofs; it lacks ['third-proof']", problems)
        self.assertIn("the run selected 2 of the 3 registered proofs", problems)
        self.assertIn("the run completed 2 of the 3 registered proofs", problems)

    def test_every_proof_that_did_not_verify_refuses_the_record(self):
        for outcome in ("failed", "timeout", "not-run"):
            with self.subTest(outcome=outcome):
                record = self.record(outcomes={"second-proof": outcome})
                problems = self.judge(record)
                self.assertIn(f"second-proof: {outcome}: second-proof {outcome}", problems)
                self.assertIn("the run failed: a proof did not verify", problems)
                self.assertIn("the run completed 2 of the 3 registered proofs", problems)

    def test_evidence_that_is_missing_or_belongs_to_another_attempt_refuses_the_record(self):
        record = self.record()
        (self.root / record["proofs"][0]["evidence"]).unlink()
        record["proofs"][1]["report"] = "target/kani/results/elsewhere/second-proof.json"
        problems = self.judge(record)
        self.assertIn(f"first-proof: its evidence {record['directory']}/first-proof-typed.json is missing", problems)
        self.assertIn(f"second-proof: its report {record['directory']}/second-proof.json is missing", problems)

    def test_a_package_whose_harnesses_were_not_all_discovered_refuses_the_record(self):
        record = self.record()
        record["packages"][1].update(outcome="failed", compiled=1)
        del record["packages"][0]
        problems = self.judge(record)
        self.assertIn("first-package: its harnesses were never discovered", problems)
        self.assertIn("second-package: discovery failed with 1 of 2 registered harnesses", problems)

    def test_a_truncated_or_malformed_record_is_refused(self):
        record = self.record()
        del record["counts"]
        self.assertEqual(self.judge(record), ["the run record is malformed: KeyError('counts')"])
        self.assertEqual(len(self.judge(["not", "a", "record"])), 1)
        record_file = self.root / "record.json"
        record_file.write_text("{")
        output = io.StringIO()
        with contextlib.redirect_stdout(output), mock.patch.dict(os.environ, {"GITHUB_STEP_SUMMARY": ""}):
            self.assertEqual(kani_runner.verify(record_file, REVISION, DATA, PROOFS), 1)
        self.assertIn("is unreadable", output.getvalue())
        record_file.write_text(json.dumps({**self.record(revision="b" * 40), "schema": 2}))
        self.assertEqual(
            self.judge(json.loads(record_file.read_text())), ["the run record has schema 2, not 1"]
        )

    def test_verify_writes_the_summary_where_ci_collects_it(self):
        record_file = self.root / "target/kani/run.json"
        kani_runner.write_record(self.record(), [record_file])
        summary = self.root / "summary.md"
        with contextlib.redirect_stdout(io.StringIO()), \
                mock.patch.dict(os.environ, {"GITHUB_STEP_SUMMARY": str(summary)}):
            self.assertEqual(kani_runner.verify(record_file, REVISION, DATA, PROOFS), 0)
            self.assertEqual(kani_runner.verify(record_file, "b" * 40, DATA, PROOFS), 1)
        text = summary.read_text()
        self.assertIn(f"## Kani proofs of revision `{REVISION}`: verified", text)
        self.assertIn(f"## Kani proofs of revision `{REVISION}`: refused", text)
        self.assertIn(f"- the record is of revision {REVISION}, not of the tested revision {'b' * 40}", text)

    def test_a_run_that_fails_before_recording_leaves_no_earlier_record(self):
        stale = self.root / "target/kani/run.json"
        kani_runner.write_record(self.record(), [stale])
        self.assertEqual(self.judge(json.loads(stale.read_text())), [])
        # This checkout has no pinned verifier, so the run fails before it records anything.
        with self.assertRaisesRegex(RuntimeError, "Run just install-kani"):
            kani_runner.run(PROOFS, PROOFS, DATA, record_path=stale)
        self.assertFalse(stale.exists())
        self.assertEqual(
            kani_runner.judge(None, REVISION, DATA, PROOFS),
            ["there is no run record: the proofs never finished a run"],
        )

    def test_the_owner_tests_and_a_failed_run_appear_in_the_summary(self):
        record = self.record(outcomes={"third-proof": "not-run"})
        record["owner_tests"] = {"packages": ["first-package"], "outcome": "passed", "seconds": 3.25, "log": "x"}
        summary = kani_runner.render(record, self.judge(record))
        self.assertIn("unit tests passed in 3.2 s, built and run on this runner before the proofs", summary)
        self.assertIn("| `third-proof` | not-run |", summary)
        self.assertIn("- third-proof: not-run: third-proof not-run", summary)


class VerifierTest(unittest.TestCase):
    def test_the_solver_time_is_read_from_the_verifier_log(self):
        with tempfile.TemporaryDirectory() as directory:
            log = Path(directory) / "proof.log"
            log.write_text(VERIFIER_LOG)
            self.assertEqual(kani_runner.solver_seconds(log), 20.667)
            log.write_text("Kani failed before it verified anything\n")
            self.assertIsNone(kani_runner.solver_seconds(log))
            self.assertIsNone(kani_runner.solver_seconds(Path(directory) / "absent.log"))

    def test_the_proofs_run_the_pinned_build_and_never_the_cargo_kani_cargo_finds(self):
        # Check run 49010099497: on a CI runner `cargo kani` started the released cargo-kani from
        # Cargo's bin directory, which refused the pinned build's `-Z export-json`.
        source = Path("/checkout/target/kani-src")
        self.assertEqual(kani_runner.launcher(source), ["/checkout/target/kani-src/scripts/cargo-kani", "kani"])

    def test_the_identity_names_driver_wrapper_compiler_backend_and_target(self):
        data, _ = kani_runner.inventory()
        identity = kani_runner.identity(data)
        patch = kani_runner.digest(kani_runner.WRAPPER_PATCH)
        self.assertEqual(
            identity,
            f"kani-{data['kani_commit'][:12]}-{patch[:12]}-{data['rust_toolchain']}"
            f"-cbmc-{data['cbmc_version']}-{data['target']}",
        )
        self.assertRegex(identity, r"^[A-Za-z0-9._-]+$")


class OwnerTestsTest(unittest.TestCase):
    """The proof packages' unit tests take their threads from the sizing owner, as `just test`'s do.

    Before Build Parallelism 11 they ran with libtest's own default, one thread per CPU however busy
    the runner was, and no decision of the owner was recorded for them."""

    PACKAGES = ["first-package", "second-package"]

    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)
        # A Cargo that reports the threads and CPUs it was started with instead of testing anything.
        cargo = self.directory / "bin/cargo"
        cargo.parent.mkdir()
        cargo.write_text('#!/bin/sh\necho "cargo $*"\n'
                         'echo "threads=${RUST_TEST_THREADS:-unset} cpus=${NERVIX_PARALLELISM_CPUS:-unset}"\n')
        cargo.chmod(0o755)
        environment = {key: value for key, value in os.environ.items() if not key.startswith("NERVIX_PARALLELISM")
                       and key != "RUST_TEST_THREADS"}
        environment.update(PATH=f"{cargo.parent}:{os.environ['PATH']}", NERVIX_PARALLELISM="cautious")
        for patcher in (mock.patch.dict(os.environ, environment, clear=True),
                        mock.patch.object(kani_runner, "ROOT", self.directory)):
            patcher.start()
            self.addCleanup(patcher.stop)

    def run_owner_tests(self) -> tuple[dict, str]:
        record = {}
        kani_runner.run_owner_tests(record, self.PACKAGES, self.directory)
        return record, (self.directory / "owner-unit-tests.log").read_text()

    def test_the_owner_starts_them_as_a_test_runner(self):
        os.environ["NERVIX_PARALLELISM_PYTHON"] = "/run/python3"
        self.assertEqual(kani_runner.owner_tests_command(self.PACKAGES), [
            "/run/python3", str(REPOSITORY / "scripts/build_parallelism.py"), "runner", "unit tests (Kani proof packages)",
            "--", "cargo", "test", "--lib", "-p", "first-package", "-p", "second-package",
        ])
        del os.environ["NERVIX_PARALLELISM_PYTHON"]
        self.assertEqual(kani_runner.owner_tests_command(self.PACKAGES)[0], kani_runner.sys.executable)

    def test_libtest_takes_one_thread_for_each_cpu_the_owner_grants(self):
        record, log = self.run_owner_tests()
        self.assertEqual(record["owner_tests"]["outcome"], "passed")
        self.assertIn("cargo test --lib -p first-package -p second-package\n", log)
        decision = re.search(r"^build parallelism .*step='unit tests \(Kani proof packages\)'.* "
                             r"runner_cpus=([0-9]+) decision=start reason='cautious mode'$", log, re.MULTILINE)
        self.assertIsNotNone(decision, log)
        granted = decision.group(1)
        self.assertIn(f"threads={granted} cpus={granted}\n", log)

    def test_a_thread_count_the_caller_set_stays_an_explicit_override(self):
        os.environ["RUST_TEST_THREADS"] = "3"
        _, log = self.run_owner_tests()
        self.assertRegex(log, r"threads=3 cpus=[0-9]+\n")


class KaniJobTest(unittest.TestCase):
    """The `kani` CI job runs the complete inventory and judges it as `verify` does."""

    @classmethod
    def setUpClass(cls):
        cls.job = job_section((REPOSITORY / ".github/workflows/check.yaml").read_text(), "kani")
        cls.justfile = (REPOSITORY / "justfile").read_text()

    def test_it_runs_only_for_a_pull_request_labeled_kani_and_stands_alone(self):
        self.assertIn("    name: kani\n", self.job)
        self.assertIn("    if: contains(github.event.pull_request.labels.*.name, 'kani')\n", self.job)
        # A rerun of the job alone needs nothing another job produced.
        self.assertNotIn("needs:", self.job)
        self.assertRegex(self.job, r"\n    timeout-minutes: [0-9]+\n")
        # An unlabelled run skips the job, and no other job waits for it.
        workflow = (REPOSITORY / ".github/workflows/check.yaml").read_text()
        self.assertIsNone(re.search(r"needs:[^\n]*\bkani\b|needs\.kani\b", workflow))

    def test_it_judges_the_complete_inventory_on_the_tested_revision(self):
        proofs = step_section(self.job, "Kani proofs")
        self.assertIn("run: just test-kani-inventory target/kani/run.json\n", proofs)
        judgment = step_section(self.job, "Judge the proofs' record")
        self.assertIn("if: success() || failure()\n", judgment)
        self.assertIn('run: just verify-kani-record target/kani/run.json "${GITHUB_SHA}"\n', judgment)
        # The recipe runs the proofs in a run of the sizing owner, which sizes their builds.
        self.assertIn(
            'test-kani-inventory record: (run-with-jobs "test-kani-inventory-targets" "" record)\n', self.justfile,
        )
        self.assertEqual(
            recipe_body(self.justfile, "test-kani-inventory-targets").strip(),
            "python3 scripts/kani_runner.py test --owner-tests --record {{ quote(record) }}",
        )
        self.assertEqual(
            recipe_body(self.justfile, "verify-kani-record").strip(),
            "python3 scripts/kani_runner.py verify {{ quote(record) }} --revision {{ quote(revision) }}",
        )

    def test_it_keeps_its_results_whatever_the_verdict(self):
        upload = step_section(self.job, "Upload Kani results")
        self.assertIn("if: always()\n", upload)
        self.assertIn("target/kani/run.json\n", upload)
        self.assertIn("target/kani/results\n", upload)

    def test_its_compiler_cache_belongs_to_the_pinned_verifier_and_the_platform(self):
        naming = step_section(self.job, "Name the pinned verifier")
        self.assertIn('run: echo "identity=$(python3 scripts/kani_runner.py identity)" >> "$GITHUB_OUTPUT"\n', naming)
        start = step_section(self.job, "Start kache remote")
        self.assertIn(
            "KACHE_MANIFEST_KEY: ${{ github.job }}-${{ steps.verifier.outputs.identity }}"
            "-${{ runner.os }}-${{ runner.arch }}\n",
            start,
        )
        # Named before kache starts, so no step separates the remote from its setup.
        self.assertLess(self.job.index("- name: Name the pinned verifier"), self.job.index("- name: Setup kache"))

    def test_it_installs_the_pinned_verifier_before_the_proofs(self):
        install = step_section(self.job, "Install the pinned Kani verifier")
        self.assertIn("just toolchains-install\n", install)
        self.assertIn("just install-kani\n", install)
        self.assertLess(self.job.index("- name: Install the pinned Kani verifier"), self.job.index("- name: Kani proofs"))
        # No parallelism count: the job's builds size themselves.
        self.assertIsNone(re.search(r"CARGO_BUILD_JOBS|--jobs|-j ?[0-9]", self.job))


if __name__ == "__main__":
    unittest.main()
