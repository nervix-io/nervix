"""The CI validation shards include the Rust structural gate on the checked-out revision."""

from __future__ import annotations

import json
import os
import re
import shlex
import subprocess
import unittest
from pathlib import Path

from scripts.tests.test_native_coverage import job_section, step_section


def dependencies(recipes: dict[str, dict], name: str) -> set[str]:
    """Every recipe a named recipe depends on, transitively."""
    found: set[str] = set()
    pending = [name]
    while pending:
        current = pending.pop()
        for dependency in recipes[current]["dependencies"]:
            recipe = dependency["recipe"]
            if recipe not in found:
                found.add(recipe)
                pending.append(recipe)
    return found


REPOSITORY = Path(__file__).resolve().parents[2]

# The recipe that runs the gate, and the command it runs: the gate measures the repository holding
# the working directory, and an argument such as `--show` or `--root` would replace its verdict.
GATE_RECIPE = "ratchet"
# The caller's build directory also owns the instrumented native-coverage runner.
CARGO_TARGET_DIRECTORY = Path(os.environ.get("CARGO_TARGET_DIR", str(REPOSITORY / "target")))
GATE_COMMAND = [str(CARGO_TARGET_DIRECTORY / "typed-ratchet/source/debug/nervix-ratchet"), "gate"]


class ValidationEntrypointTests(unittest.TestCase):
    """The Check workflow's `checks` job runs the gate, and every other check of `just validate`.

    A passing `checks` result stands in for local validation only while its shards, together, run
    on the checked-out revision what `just validate` runs: each check in at least one shard,
    formatting checked instead of applied, and the gate in exactly one shard, after that shard's
    lints, with no argument. The gate refusals themselves are tested by the Rust owner.
    """

    def setUp(self) -> None:
        dumped = subprocess.run(
            ["just", "--dump", "--dump-format", "json"], cwd=REPOSITORY, capture_output=True, text=True, check=True,
        )
        self.recipes = json.loads(dumped.stdout)["recipes"]
        workflow = (REPOSITORY / ".github/workflows/check.yaml").read_text(encoding="utf-8")
        self.job = job_section(workflow, "checks")

    def dry_run(self, *arguments: str, environment: dict[str, str] | None = None) -> list[str]:
        """The command lines `just` evaluates for `arguments`, without running them."""

        completed = subprocess.run(
            ["just", "--dry-run", *arguments], cwd=REPOSITORY, env=environment,
            capture_output=True, text=True, timeout=120,
        )
        self.assertEqual(completed.returncode, 0, completed.stderr)
        return completed.stderr.splitlines()

    def managed_run(self, *arguments: str,
                    environment: dict[str, str] | None = None) -> tuple[list[str], list[str]]:
        command = shlex.split(self.dry_run(*arguments, environment=environment)[-1])
        self.assertEqual(Path(command[1]).name, "build_parallelism.py", command)
        self.assertEqual(command[2], "run", command)
        separator = command.index("--")
        nested = command[separator + 1:]
        self.assertEqual(Path(nested[0]).name, "just", command)
        return command[3:separator], nested

    def nested_recipe(self, *arguments: str) -> str:
        """The recipe a `run-with-jobs` entry point hands to its nested `just`, its last argument."""
        _, nested = self.managed_run(*arguments)
        return nested[-1]

    def shard_recipes(self) -> dict[str, str]:
        """Each shard of the job's matrix, as its Validate step passes it, and the part it runs."""

        matrix = re.search(r"^        shard: \[(?P<values>[^\]]+)\]\n", self.job, re.MULTILINE)
        assert matrix is not None, "the checks job declares no shard matrix"
        values = [value.strip() for value in matrix.group("values").split(",")]
        shards = {}
        for value in values:
            shard = f"{value}/{len(values)}"
            shards[shard] = self.nested_recipe("validate-ci", shard)
        return shards

    def work(self, *roots: str) -> set[str]:
        """What running `roots` runs: each recipe with a body, and each dependency given arguments.

        A recipe without a body only groups others, so how each side groups its checks never
        matters. A dependency with arguments is one particular run of its recipe, such as one
        Clippy lane, so a lane that one side drops is missing from that side's work.
        """

        reached = set(roots)
        for root in roots:
            reached |= dependencies(self.recipes, root)
        work = set()
        for name in reached:
            recipe = self.recipes[name]
            if recipe["body"]:
                work.add(name)
            for dependency in recipe["dependencies"]:
                if dependency["arguments"]:
                    work.add(f"{name} -> {dependency['recipe']} {json.dumps(dependency['arguments'])}")
        return work

    def gate_runs(self, recipe: str) -> int:
        return sum(1 for line in self.dry_run(recipe)
                   if line.startswith("gate=(") and line.endswith(")")
                   and shlex.split(line[len("gate=("):-1]) == GATE_COMMAND)

    def test_validation_and_lint_entry_points_start_the_sizing_owner_without_a_fixed_cap(self) -> None:
        environment = {key: value for key, value in os.environ.items() if key != "JUST_JOBS"}
        targets = {"validate": "validate-targets", "validate-ci": "validate-ci-targets", "lint": "lint-targets",
                   "cargo-clippy": "clippy-targets", "cargo-clippy-shuttle": "shuttle-clippy-targets",
                   "cargo-clippy-loom": "loom-clippy-targets", "cargo-clippy-deloxide": "deloxide-clippy-targets",
                   "lint-typed-ratchet": "typed-ratchet-clippy-targets"}
        for entry, recipe in targets.items():
            with self.subTest(entry=entry):
                options, nested = self.managed_run(entry, environment=environment)
                self.assertEqual(options[options.index("--recipe-jobs") + 1], "")
                self.assertNotIn("--jobs", nested)
                self.assertEqual(nested[-1], recipe)
                if entry != "lint-typed-ratchet":
                    self.assertIn("clippy-target", dependencies(self.recipes, recipe))
        # A shard alone, as the checks job passes it, keeps the owner's sizing.
        for shard, recipe in (("1/2", "validate-ci-shard-1"), ("2/2", "validate-ci-shard-2")):
            with self.subTest(shard=shard):
                options, nested = self.managed_run("validate-ci", shard, environment=environment)
                self.assertEqual(options[options.index("--recipe-jobs") + 1], "")
                self.assertNotIn("--jobs", nested)
                self.assertEqual(nested[-1], recipe)

    def test_explicit_just_job_overrides_reach_both_the_owner_and_just(self) -> None:
        environment = {**os.environ, "JUST_JOBS": "5"}
        for arguments, expected in (
            (("validate-ci", "1/2"), "5"), (("--jobs", "3", "lint"), "3"),
            (("--jobs", "3", "validate", "2"), "2"), (("validate-ci", "2/2", "1"), "1"),
        ):
            with self.subTest(arguments=arguments):
                options, nested = self.managed_run(*arguments, environment=environment)
                self.assertEqual(options[options.index("--recipe-jobs") + 1], expected)
                self.assertEqual(nested[nested.index("--jobs") + 1], expected)

    def test_clippy_configurations_ask_the_owner_before_each_cargo_process(self) -> None:
        commands = self.dry_run("shuttle-clippy-targets", "typed-ratchet-clippy-targets")
        clippy = [shlex.split(line) for line in commands if " clippy --package " in line]
        self.assertGreater(len(clippy), 2)
        for command in clippy:
            with self.subTest(command=command):
                owner = next(index for index, word in enumerate(command)
                             if Path(word).name == "build_parallelism.py")
                self.assertEqual(command[owner + 1], "cargo")
                self.assertEqual(command[owner + 3], "--")
                self.assertIn("/", command[owner + 2])

    def test_other_ci_jobs_keep_their_explicit_cargo_values(self) -> None:
        checks = (REPOSITORY / ".github/workflows/check.yaml").read_text(encoding="utf-8")
        self.assertIn('      CARGO_BUILD_JOBS: "8"\n', job_section(checks, "loom"))
        bolero = (REPOSITORY / ".github/workflows/bolero.yaml").read_text(encoding="utf-8")
        prepare = step_section(job_section(bolero, "bolero-fuzz"), "Prepare this shard's declared server harnesses")
        self.assertIn('          CARGO_BUILD_JOBS: "1"\n', prepare)

    def test_every_shard_validates_the_checked_out_revision(self) -> None:
        # The job runs for every pull request and push, and no shard's failure cancels the other.
        self.assertIsNone(re.search(r"^    if:", self.job, re.MULTILINE))
        self.assertIn("      fail-fast: false\n", self.job)
        checkout = step_section(self.job, "Checkout")
        self.assertIn("uses: actions/checkout@v4", checkout)
        self.assertIsNone(re.search(r"^          (ref|path|repository):", checkout, re.MULTILINE))
        validate = step_section(self.job, "Validate")
        # The shard is the only argument: the sizing owner decides how much runs at once.
        self.assertIn('          just validate-ci "${SHARD}"\n', validate)
        self.assertEqual(validate.count("just validate-ci"), 1, validate)
        self.assertIn("          SHARD: ${{ matrix.shard }}/${{ strategy.job-total }}\n", validate)
        self.assertIn("          NERVIX_PARALLELISM_RECORD: ${{ runner.temp }}/build-parallelism/decisions.log\n",
                      validate)
        self.assertNotRegex(validate, r"(?m)^\s+(CARGO_BUILD_JOBS|NERVIX_PARALLELISM|JUST_JOBS):")
        self.assertNotRegex(self.job, r"(?m)^\s+(CARGO_BUILD_JOBS|JUST_JOBS):")
        # Whatever the verdict, the owner's decisions reach the job summary and a retained artifact
        # beside the runner-load record.
        summary = step_section(self.job, "Publish build parallelism decisions")
        self.assertIn("        if: always()\n", summary)
        self.assertIn('scripts/build_parallelism.py summary "${RUNNER_TEMP}/build-parallelism/decisions.log"'
                      ' >> "${GITHUB_STEP_SUMMARY}"', summary)
        upload = step_section(self.job, "Upload build parallelism decisions")
        self.assertIn("        if: always()\n", upload)
        self.assertIn("          name: build-parallelism-checks-${{ matrix.shard }}\n", upload)
        self.assertIn("          path: ${{ runner.temp }}/build-parallelism\n", upload)
        for key in ("if", "continue-on-error", "working-directory"):
            with self.subTest(key=key):
                self.assertIsNone(re.search(rf"^        {key}:", validate, re.MULTILINE))
        shards = self.shard_recipes()
        self.assertGreater(len(shards), 1)
        self.assertEqual(len(set(shards.values())), len(shards), shards)

    def test_exactly_one_shard_runs_the_gate_after_its_lints_with_no_argument(self) -> None:
        shards = self.shard_recipes()
        gated = [shard for shard, recipe in shards.items() if GATE_RECIPE in dependencies(self.recipes, recipe)]
        self.assertEqual(len(gated), 1, shards)
        for shard, recipe in shards.items():
            with self.subTest(shard=shard):
                self.assertEqual(self.gate_runs(recipe), 1 if shard in gated else 0)
        part = self.recipes[shards[gated[0]]]
        order = [dependency["recipe"] for dependency in part["dependencies"]]
        # The part names the gate itself, so the gate never runs only because another check reads
        # its catalog. Its dependencies run in order: everything before the gate has finished when
        # it starts, and everything after it reads what it wrote.
        self.assertIn(GATE_RECIPE, order)
        self.assertNotIn("parallel", part["attributes"])
        for later in order[order.index(GATE_RECIPE) + 1:]:
            with self.subTest(after=later):
                self.assertIn(GATE_RECIPE, dependencies(self.recipes, later))
        reached = dependencies(self.recipes, shards[gated[0]]) | {shards[gated[0]]}
        for name in sorted(reached):
            for dependency in self.recipes[name]["dependencies"]:
                if dependency["recipe"] == GATE_RECIPE:
                    with self.subTest(dependent=name):
                        self.assertEqual(dependency["arguments"], [])

    def test_the_shards_together_run_every_check_validate_runs(self) -> None:
        shards = list(self.shard_recipes().values())
        local = self.nested_recipe("validate", "4")
        everything = self.nested_recipe("validate-ci")
        self.assertEqual(self.gate_runs(local), 1)
        self.assertEqual(self.gate_runs(everything), 1)
        self.assertIn("fmt", dependencies(self.recipes, local))
        self.assertTrue(any("fmt-check" in dependencies(self.recipes, shard) for shard in shards))
        validated = self.work(local) - self.work("fmt")
        checked = self.work(*shards) - self.work("fmt-check")
        self.assertEqual(sorted(validated - checked), [], "`just validate` runs these, and no CI shard does")
        self.assertEqual(sorted(checked - validated), [], "a CI shard runs these, and `just validate` does not")
        # Without a shard, `just validate-ci` runs both parts.
        self.assertEqual(self.work(everything), self.work(*shards))


if __name__ == "__main__":
    unittest.main()
