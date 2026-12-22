"""Every CI build and image build sizes itself through the sizing owner, right before it starts.

The owner, `scripts/build_parallelism.py`, measures the machine and decides how many steps start and
how many compilers each Cargo invocation runs. These tests hold the CI jobs, recipes and Dockerfile
that build Nervix to that owner: each build reaches it, and each job publishes its decisions.
"""

from __future__ import annotations

import os
from pathlib import Path
import re
import shlex
import subprocess
import tomllib
import unittest

from scripts.tests.test_native_coverage import job_section, step_section

REPOSITORY = Path(__file__).resolve().parents[2]
WORKFLOWS = REPOSITORY / ".github/workflows"
OWNER = "build_parallelism.py"
RECORD = "NERVIX_PARALLELISM_RECORD"

# The jobs whose builds take their parallelism from the owner, by workflow. The `checks` job's
# validation and the test runners' concurrency have their own tasks.
JOBS = {
    "check.yaml": (
        "diagnostic-evidence", "deloxide", "scenarios-build", "client-conformance", "extra-tests",
        "shuttle", "loom", "loom-qualification", "turmoil", "kani",
    ),
    "bolero.yaml": ("bolero-random", "bolero-fuzz"),
    "docker-build.yaml": ("build-arch", "build-diagnostic", "benchmark"),
    "licensing-smoke.yaml": ("licensing-smoke",),
}


def workflow(name: str) -> str:
    return (WORKFLOWS / name).read_text(encoding="utf-8")


def job_comment(text: str, name: str) -> str:
    """The comment lines written directly above a job's name."""

    lines = text.split(f"\n  {name}:\n", 1)[0].splitlines()
    comment = []
    for line in reversed(lines):
        if not line.startswith("  #"):
            break
        comment.append(line.removeprefix("  # ").removeprefix("  #"))
    return " ".join(reversed(comment))


def dry_run(*arguments: str) -> list[str]:
    """The command lines `just` evaluates for `arguments`, without running them."""

    environment = {key: value for key, value in os.environ.items() if key != "JUST_JOBS"}
    completed = subprocess.run(
        ["just", "--dry-run", *arguments], cwd=REPOSITORY, env=environment,
        capture_output=True, text=True, timeout=120,
    )
    if completed.returncode != 0:
        raise AssertionError(completed.stderr)
    return completed.stderr.splitlines()


def dockerfile_commands() -> list[str]:
    """Each shell command of the Dockerfile's RUN instructions, its continuation lines joined."""

    text = (REPOSITORY / "Dockerfile.al2023").read_text(encoding="utf-8")
    joined = re.sub(r"\\\n\s*", " ", text)
    commands = []
    for line in joined.splitlines():
        if not line.startswith("RUN "):
            continue
        commands += [part.strip() for part in re.split(r"&&|\|\||;", line.removeprefix("RUN "))]
    return commands


class JobTests(unittest.TestCase):
    def test_each_job_says_where_its_parallelism_comes_from(self) -> None:
        for name, jobs in JOBS.items():
            text = workflow(name)
            for job in jobs:
                with self.subTest(workflow=name, job=job):
                    comment = job_comment(text, job)
                    self.assertIn("comes from the sizing owner, scripts/build_parallelism.py", comment)
                    self.assertIn("count here is a global decision for the human under AGENTS.md", comment)

    def test_no_job_sets_a_count(self) -> None:
        for name, jobs in JOBS.items():
            text = workflow(name)
            for job in jobs:
                with self.subTest(workflow=name, job=job):
                    section = job_section(text, job)
                    counts = re.findall(r"(?m)^\s+(CARGO_BUILD_JOBS|JUST_JOBS|NERVIX_PARALLELISM): *(\S.*)$",
                                        section)
                    self.assertEqual(counts, [])
                    self.assertIsNone(re.search(r"--jobs[ =][0-9]|\s-j ?[0-9]", section))

    def test_the_loom_build_carries_no_debug_information(self) -> None:
        # The loom job's instrumented server build fits its 32 GB runner at the owner's 14 to 16
        # compilers only without debug information: full debug information ran out of memory and
        # line tables left 2 GiB spare (the human's decision of 2026-12-15, Build Parallelism 09).
        manifest = tomllib.loads((REPOSITORY / "Cargo.toml").read_text(encoding="utf-8"))
        self.assertEqual(manifest["profile"]["loom"]["debug"], 0)
        self.assertNotIn("CARGO_PROFILE_LOOM", job_section(workflow("check.yaml"), "loom"))

    def test_each_job_records_the_owners_decisions_and_publishes_them(self) -> None:
        for name, jobs in JOBS.items():
            text = workflow(name)
            for job in jobs:
                with self.subTest(workflow=name, job=job):
                    section = job_section(text, job)
                    if "uses: ./.github/actions/runner-load" in section:
                        # The action records the decisions beside the runner's load.
                        self.assertIn("phase: start", section)
                        self.assertIn("phase: finish", section)
                        continue
                    self.assertIn(f'echo "{RECORD}=${{RUNNER_TEMP}}/build-parallelism.log" >> "${{GITHUB_ENV}}"', section)
                    self.assertIn(f'python3 scripts/{OWNER} summary "${{RUNNER_TEMP}}/build-parallelism.log"', section)
                    retained = ("${{ runner.temp }}/build-parallelism.log" if job != "benchmark"
                                else '"${RUNNER_TEMP}/nervix-benchmarks/build-parallelism.log"')
                    self.assertIn(retained, section)

    def test_the_runner_load_action_records_and_publishes_the_decisions(self) -> None:
        action = (REPOSITORY / ".github/actions/runner-load/action.yml").read_text(encoding="utf-8")
        start = step_section(action.replace("\n    - name:", "\n      - name:"), "Record build parallelism decisions")
        self.assertIn("if: inputs.phase == 'start'", start)
        self.assertIn(f'echo "{RECORD}=${{RUNNER_TEMP}}/build-parallelism.log" >> "${{GITHUB_ENV}}"', start)
        published = step_section(action.replace("\n    - name:", "\n      - name:"), "Publish build parallelism decisions")
        self.assertIn("if: always() && inputs.phase == 'finish'", published)
        self.assertIn(f'python3 scripts/{OWNER} summary "${{RUNNER_TEMP}}/build-parallelism.log"', published)
        upload = step_section(action.replace("\n    - name:", "\n      - name:"), "Upload runner load")
        self.assertIn("${{ runner.temp }}/build-parallelism.log", upload)

    def test_steps_whose_recipes_do_not_size_themselves_start_them_sized(self) -> None:
        checks = workflow("check.yaml")
        extra = job_section(checks, "extra-tests")
        for command in (
            "just sized test-capability-docs",
            "just sized coverage-crap-report-runner",
            "just sized coverage-paced-simulation-python",
            "just sized coverage-connector-matrix",
            "just sized qualify-typed-ratchet-cache",
            "just sized coverage-typed-ratchet-python",
            "just sized test-primitives-compile ''",
        ):
            with self.subTest(command=command):
                self.assertRegex(extra, rf"(?m)^\s+(run: )?{re.escape(command)}$")
        turmoil = step_section(job_section(checks, "turmoil"), "Build the Turmoil simulations")
        self.assertIn("just sized build-web-console\n", turmoil)


class RecipeTests(unittest.TestCase):
    def owner_run(self, *arguments: str) -> tuple[list[str], list[str]]:
        """The owner's run a recipe starts, and the nested `just` it runs."""

        command = shlex.split(dry_run(*arguments)[-1])
        owner = next(index for index, word in enumerate(command) if Path(word).name == OWNER)
        self.assertEqual(command[owner + 1], "run", command)
        separator = command.index("--")
        options, nested = command[owner + 2:separator], command[separator + 1:]
        self.assertEqual(options[options.index("--recipe-jobs") + 1], "")
        self.assertEqual(Path(nested[0]).name, "just", command)
        return options, nested

    def test_build_recipes_start_in_a_run_of_the_owner_with_their_arguments(self) -> None:
        for arguments, expected in (
            (("test-scenarios-coverage-build",), ["test-scenarios-coverage-build-targets"]),
            (("test-coverage-binaries",), ["test-coverage-binaries-targets"]),
            (("build-client-conformance-tests",), ["build-client-conformance-tests-targets"]),
            (("build-bolero",), ["build-bolero-targets", ""]),
            (("build-bolero", "server registry"), ["build-bolero-targets", "server registry"]),
            (("prepare-bolero-shard", "2/3"), ["prepare-bolero-shard-targets", "2/3"]),
            (("test-licensing-production-smoke", "--name", "one node"),
             ["test-licensing-production-smoke-targets", "--name", "one node"]),
            (("test-loom-qualification", "1/2"), ["test-loom-qualification-targets", "1/2"]),
            # The Kani recipes: the pinned verifier's build, then the proofs, whose builds the
            # verifier starts through the `cargo` on PATH, the owner's shim in its run.
            (("install-kani",), ["install-kani-targets"]),
            (("test-kani",), ["test-kani-targets", ""]),
            (("test-kani", "relay"), ["test-kani-targets", "relay"]),
            (("test-kani-inventory", "target/kani/run.json"), ["test-kani-inventory-targets", "target/kani/run.json"]),
            (("sized", "build-web-console"), ["build-web-console"]),
            (("sized", "test-primitives-compile", ""), ["test-primitives-compile", ""]),
        ):
            with self.subTest(arguments=arguments):
                _, nested = self.owner_run(*arguments)
                self.assertEqual(nested[-len(expected):], expected)

    def test_the_scenario_builds_start_together_and_the_owner_admits_each(self) -> None:
        dumped = subprocess.run(["just", "--show", "test-scenarios-coverage-build-targets"], cwd=REPOSITORY,
                                capture_output=True, text=True, check=True).stdout
        self.assertIn("test-scenarios-coverage-build-targets: build-deps coverage-clean-workspace "
                      "test-scenarios-coverage-binaries\n", dumped)
        binaries = subprocess.run(["just", "--show", "test-scenarios-coverage-binaries"], cwd=REPOSITORY,
                                  capture_output=True, text=True, check=True).stdout
        self.assertIn("[parallel]\n", binaries)

    def test_single_cargo_builds_ask_the_owner_for_their_compilers(self) -> None:
        for arguments, step in (
            (("bench-primitives", "--sample-size", "20"), "bench-primitives"),
            (("test-expiry-map-miri",), "expiry-map-miri"),
            (("test-relay-channel-miri",), "relay-channel-miri"),
            (("test-expiry-map-mutants",), "expiry-map-mutants"),
        ):
            with self.subTest(arguments=arguments):
                commands = [shlex.split(line) for line in dry_run(*arguments)]
                asked = [command for command in commands if any(Path(word).name == OWNER for word in command)]
                self.assertEqual(len(asked), 1, commands)
                owner = next(index for index, word in enumerate(asked[0]) if Path(word).name == OWNER)
                self.assertEqual(asked[0][owner + 1:owner + 4], ["cargo", step, "--"])
        for recipe, step in (("benchmark-ci", "nervix-benchmark"), ("test-relay-channel-mutants", "relay-channel-mutants")):
            with self.subTest(recipe=recipe):
                shown = subprocess.run(["just", "--show", recipe], cwd=REPOSITORY,
                                       capture_output=True, text=True, check=True).stdout
                self.assertIn(f"{{{{ build_parallelism }}}} cargo {step} --", shown)

    def test_the_image_build_copies_the_owners_decisions_into_the_record(self) -> None:
        shown = subprocess.run(["just", "--show", "docker-build-linux"], cwd=REPOSITORY,
                               capture_output=True, text=True, check=True).stdout
        self.assertIn('. 2>&1 | tee "${build_output}" || build_status=$?\n', shown)
        expression = re.search(r"sed -nE '([^']+)' \"\$\{build_output\}\" >> \"\$\{NERVIX_PARALLELISM_RECORD\}\"", shown)
        self.assertIsNotNone(expression, shown)
        assert expression is not None
        decision = ("build parallelism time=2026-12-14T06:00:00.000+00:00 step='cargo build (app)' mode=measured "
                    "cargo_jobs=16 decision=start reason='first active step'")
        progress = "\n".join((
            "#40 [builder 24/24] RUN --mount=type=cache,target=/app/target cargo build",
            f"#40 12.034 {decision}",
            "#40 13.500    Compiling nervix-server v0.1.0 (/app)",
            "#41 CACHED",
            f"#42 0.411 {decision.replace('cargo build (app)', 'flatc')}",
        )) + "\n"
        extracted = subprocess.run(["sed", "-nE", expression.group(1)], input=progress,
                                   capture_output=True, text=True, check=True).stdout
        self.assertEqual(extracted.splitlines(), [decision, decision.replace("cargo build (app)", "flatc")])


class DockerfileTests(unittest.TestCase):
    def setUp(self) -> None:
        self.commands = dockerfile_commands()

    def test_the_builder_holds_the_owner_before_its_first_build(self) -> None:
        text = (REPOSITORY / "Dockerfile.al2023").read_text(encoding="utf-8")
        copied = text.index("COPY --chmod=0755 scripts/build_parallelism.py /usr/local/bin/build-parallelism\n")
        self.assertLess(copied, text.index("make -j"))
        self.assertGreater(copied, text.index("ln -s /usr/bin/python3.13 /usr/local/bin/python3"))

    def test_every_build_takes_its_compilers_from_the_owner(self) -> None:
        # A compiler a build starts, as each command names it.
        tools = {"cargo": [], "make -j": [], "cmake --build": [], "trunk build": [], "maturin build": [],
                 "cargo-sonic sonic": [], "scripts/wasm_bindgen.py install": []}
        for command in self.commands:
            for tool in tools:
                if re.search(rf"(?:^|[\s(=\"]){re.escape(tool)}(?:[\s\")]|$)", command):
                    tools[tool].append(command)
        self.assertGreater(len(tools["cargo"]), 5, self.commands)
        for command in tools["cargo"]:
            with self.subTest(command=command):
                self.assertRegex(command, r"build-parallelism (cargo [a-z-]+ --|run --target-dir \S+ --recipe-jobs '' --)")
        for tool in ("make -j", "cmake --build"):
            self.assertEqual(len(tools[tool]), 1, tool)
            for command in tools[tool]:
                with self.subTest(command=command):
                    self.assertRegex(command, r'(-j|--parallel )"\$\(build-parallelism jobs [a-z-]+\)"')
        for tool in ("trunk build", "maturin build", "cargo-sonic sonic", "scripts/wasm_bindgen.py install"):
            self.assertTrue(tools[tool], tool)
            for command in tools[tool]:
                with self.subTest(command=command):
                    self.assertIn("build-parallelism run --target-dir /app/target --recipe-jobs '' --", command)

    def test_cargo_sonic_may_start_every_payload_and_the_owner_admits_each(self) -> None:
        sonic = next(command for command in self.commands if "cargo-sonic sonic" in command)
        self.assertIn('--parallelism="${sonic_payloads}"', sonic)
        counted = next(command for command in self.commands if command.startswith("sonic_payloads="))
        self.assertEqual(
            counted,
            '''sonic_payloads="$(( $(printf '%s\\n' "${SONIC_TARGET_CPUS}" | tr ',' '\\n' | grep -c .) + 1 ))"''',
        )


if __name__ == "__main__":
    unittest.main()
