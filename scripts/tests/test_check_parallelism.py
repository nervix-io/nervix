"""Exercise the parallelism gate using source as an author would write it."""

from pathlib import Path
import contextlib
import io
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest import mock

from scripts import check_parallelism


class SourceTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)

    def scan(self, path, source):
        file = self.root / path
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(source, encoding="utf-8")
        return list(check_parallelism.scan_file(self.root, path))

    def test_workflow_job_step_expression_and_alias(self):
        findings = self.scan(".github/workflows/check.yaml", """\
name: Check
env: {PARALLEL: '3'}
jobs:
  verify:
    env: {JUST_JOBS: 2}
    steps:
      - env:
          CARGO_BUILD_JOBS: ${{ env.PARALLEL }}
          NERVIX_TYPED_RATCHET_JOBS: ${{ inputs.quick && '1' || '8' }}
        run: |
          ./target/scenarios --concurrency 4
      - env:
          RUST_TEST_THREADS: ${{ steps.sizing.outputs.threads }}
        run: cargo test --jobs "$RUST_TEST_THREADS"
""")
        self.assertCountEqual([(f.line, f.name, f.value) for f in findings], [
            (5, "JUST_JOBS", "2"),
            (8, "CARGO_BUILD_JOBS", "3"),
            (9, "NERVIX_TYPED_RATCHET_JOBS", "1"),
            (9, "NERVIX_TYPED_RATCHET_JOBS", "8"),
            (11, "--concurrency", "4"),
        ])

    def test_action_and_retired_knobs(self):
        findings = self.scan(".github/actions/build/action.yml", """\
runs:
  using: composite
  steps:
    - run: ./test --concurrency-factor "$FACTOR"
      shell: bash
      env:
        NERVIX_TEST_CONCURRENCY_FACTOR: ${{ inputs.factor }}
        KACHE_SCHEDULER_MAX_CPU: auto
""")
        self.assertEqual({f.name for f in findings}, {
            "--concurrency-factor", "NERVIX_TEST_CONCURRENCY_FACTOR", "KACHE_SCHEDULER_MAX_CPU",
        })

    def test_workflow_matrix_and_environment_file_supply_counts(self):
        findings = self.scan(".github/workflows/build.yaml", """\
jobs:
  build:
    strategy:
      matrix:
        include:
          - workers: 6
    steps:
      - env:
          WORKERS: ${{ matrix.workers }}
        run: |
          echo "CARGO_BUILD_JOBS=$WORKERS" >> "${GITHUB_ENV}"
          bash -lc "make --jobs=4"
""")
        self.assertEqual([(f.name, f.value) for f in findings], [
            ("CARGO_BUILD_JOBS", "6"), ("--jobs", "4"),
        ])

    def test_shell_job_count_spellings_and_comments(self):
        findings = self.scan("scripts/build.sh", """\
#!/bin/bash
workers=7
export RUST_TEST_THREADS="$workers"
cargo build --jobs="2"
command just -j3 validate
make -j 4
ninja --jobs 5
some_runner --test-threads=6
# cargo -j8
echo "cargo -j9"
rg --jobs 9
tinygo build -scheduler=none
""")
        self.assertEqual([f.value for f in findings], ["7", "2", "3", "4", "5", "6"])
        self.assertEqual([f.line for f in findings], [3, 4, 5, 6, 7, 8])

    def test_checkout_count_in_a_recipe_and_dependency(self):
        findings = self.scan("justfile", """\
run-with-jobs recipe jobs:
    echo {{ recipe }} {{ jobs }}

check: (run-with-jobs "build" "5")
    cargo test \\
        -- --test-threads 1

build:
    cargo -j{{ "3" }} check
""")
        self.assertEqual([(f.item, f.name, f.value) for f in findings], [
            ("check", "run-with-jobs", "5"),
            ("check", "--test-threads", "1"),
            ("build", "-j", "3"),
        ])
        self.assertEqual([f.line for f in findings], [4, 6, 9])

    def test_docker_env_shell_exec_and_heredoc(self):
        findings = self.scan("Dockerfile", """\
FROM scratch
ARG WORKERS=6
ENV CARGO_BUILD_JOBS=$WORKERS JUST_JOBS=5
RUN --mount=type=cache,target=/cache make -j4
RUN ["ninja", "--jobs", "3"]
RUN <<EOF
  cargo test -j2
EOF
""")
        self.assertEqual([f.value for f in findings], ["6", "5", "4", "3", "2"])
        self.assertEqual([f.line for f in findings], [3, 3, 4, 5, 7])

    def test_python_archive_and_literal_argument_lists(self):
        findings = self.scan("scripts/scenario_shards.py", """\
from concurrent.futures import ThreadPoolExecutor
WORKERS = 8
COMPRESS = ("zstd", "-T0")

def pack():
    jobs = WORKERS
    with ThreadPoolExecutor(max_workers=jobs):
        pass
    subprocess.run(["cargo", "--jobs", "4"])
    subprocess.run(["nervix-scenarios", "--concurrency", "1"])
    subprocess.run(["zstd", f"-T{sizing.cpus}"])
    subprocess.run([*COMPRESS, "-T8"])
""")
        self.assertEqual([(f.item, f.name, f.value) for f in findings], [
            ("module", "-T", "0"),
            ("pack", "archive workers", "8"),
            ("pack", "--jobs", "4"),
            ("pack", "--concurrency", "1"),
            ("pack", "-T", "8"),
        ])

    def test_kache_configuration_and_deloxide_inventory(self):
        kache = self.scan("scripts/kache.toml", 'scheduler = "memory"\nscheduler_memory_pressure = 25\n')
        self.assertEqual([(f.name, f.value) for f in kache], [
            ("scheduler", "memory"), ("scheduler_memory_pressure", "25"),
        ])
        inventory = self.scan("tests/deloxide-inventory.toml", """\
[[invocation]]
id = "pool-wait"
concurrency = 1
""")
        self.assertEqual([(f.item, f.name, f.value, f.line) for f in inventory], [
            ("pool-wait", "concurrency", "1", 3),
        ])

    def test_sizing_owner_can_declare_a_policy(self):
        self.assertEqual(self.scan("scripts/build_parallelism.py", 'CARGO_BUILD_JOBS = "2"\n'), [])

    def test_command_checks_new_files_and_reports_the_setting(self):
        subprocess.run(["git", "init", "--quiet"], cwd=self.root, check=True)
        register = self.root / check_parallelism.REGISTER
        register.parent.mkdir()
        register.write_text("contract = []\n", encoding="utf-8")
        source = self.root / "scripts" / "build.sh"
        source.parent.mkdir()
        source.write_text("make -j2\n", encoding="utf-8")
        stderr = io.StringIO()
        with mock.patch.object(check_parallelism, "ROOT", self.root), contextlib.redirect_stderr(stderr):
            self.assertEqual(check_parallelism.main(), 1)
        self.assertIn("scripts/build.sh:1: script: fixed parallelism setting -j='2'", stderr.getvalue())

    def tools_checkout(self, installer):
        """A checkout with the Kani verifier's installer under tools/ and a count in a test fixture."""
        subprocess.run(["git", "init", "--quiet"], cwd=self.root, check=True)
        register = self.root / check_parallelism.REGISTER
        register.parent.mkdir()
        register.write_text("contract = []\n", encoding="utf-8")
        for path, source in (("tools/kani/install.sh", installer),
                             ("tools/nervix-lint/ratchet/tests/fixtures/cargo-crap.sh", "make -j2\n")):
            (self.root / path).parent.mkdir(parents=True)
            (self.root / path).write_text(source, encoding="utf-8")

    def test_command_reads_the_scripts_under_tools_and_accepts_a_build_the_owner_sizes(self):
        self.tools_checkout("set -euo pipefail\n(cd \"$source_dir\" && cargo build-dev -- --release)\n")
        stdout = io.StringIO()
        with mock.patch.object(check_parallelism, "ROOT", self.root), contextlib.redirect_stdout(stdout):
            self.assertEqual(check_parallelism.main(), 0)
        # The installer is the one file read: a test's fixture stays outside the check.
        self.assertEqual(stdout.getvalue(), "parallelism settings verified in 1 files\n")

    def test_command_refuses_a_count_added_to_a_script_under_tools(self):
        self.tools_checkout("set -euo pipefail\ncargo install --locked --jobs 4 kani-verifier --version 0.68.0\n")
        stderr = io.StringIO()
        with mock.patch.object(check_parallelism, "ROOT", self.root), contextlib.redirect_stderr(stderr):
            self.assertEqual(check_parallelism.main(), 1)
        self.assertEqual(stderr.getvalue().splitlines(), [
            "tools/kani/install.sh:2: script: fixed parallelism setting --jobs='4'. "
            f"See {check_parallelism.RULE}.",
        ])


class ContractTests(unittest.TestCase):
    CONTRACT = """\
[[contract]]
file = "justfile"
item = "model"
control = "--test-threads"
value = "1"
reason = "The model checker schedules one test at a time."
"""

    def finding(self, *, item="model", value="1", line=8):
        return check_parallelism.Finding("justfile", item, line, "--test-threads", value)

    def test_exact_contract(self):
        self.assertEqual(check_parallelism.check_contracts([self.finding()], self.CONTRACT), [])

    def test_contract_does_not_cover_another_recipe_or_a_new_value(self):
        issues = check_parallelism.check_contracts([
            self.finding(), self.finding(item="other", line=12), self.finding(value="2", line=14),
        ], self.CONTRACT)
        self.assertEqual(len(issues), 2)
        self.assertIn("justfile:12:", issues[0])
        self.assertIn("justfile:14:", issues[1])
        self.assertIn("AGENTS.md", issues[0])

    def test_stale_wildcards_missing_reason_and_duplicate_are_refused(self):
        for register in (
            self.CONTRACT.replace("justfile", "scripts/"),
            self.CONTRACT.replace("justfile", "scripts/*"),
            self.CONTRACT.replace('item = "model"', 'item = "*"'),
            self.CONTRACT.replace('reason = "The model checker schedules one test at a time."', 'reason = ""'),
            self.CONTRACT + self.CONTRACT,
        ):
            with self.subTest(register=register):
                self.assertTrue(check_parallelism.check_contracts([self.finding()], register))
        self.assertIn("unused or stale", check_parallelism.check_contracts([], self.CONTRACT)[0])

    def test_a_second_occurrence_cannot_reuse_one_contract(self):
        issues = check_parallelism.check_contracts([self.finding(), self.finding(line=11)], self.CONTRACT)
        self.assertEqual(len(issues), 1)
        self.assertIn("justfile:11:", issues[0])
