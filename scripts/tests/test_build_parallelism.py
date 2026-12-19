"""Qualify build sizing, machine readings and the run's live step leases."""

from __future__ import annotations

from contextlib import ExitStack, redirect_stderr, redirect_stdout
from dataclasses import replace
import fcntl
import io
import os
from pathlib import Path
import select
import shlex
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from scripts import build_parallelism as sizing
from scripts.check_mode_dependencies import Commands


GIB = 1024**3
REPOSITORY = Path(__file__).resolve().parents[2]
# These tests decide for fixture steps with made-up readings. A record their caller keeps, such as
# the one a CI job publishes while validation runs these tests, must not receive those decisions.
CALLER_ENVIRONMENT = patch.dict(os.environ)
# Nor may the memory shares the caller's other runs hold decide for them. Every run of a user on the
# host holds its steps' shares in one directory under the temporary directory
# (sizing.shares_directory), so in this process and in every process the tests start, the temporary
# directory is the module's own: the only shares there are those a test holds itself.
OWN_TEMPORARY_DIRECTORY = ExitStack()


def setUpModule() -> None:
    CALLER_ENVIRONMENT.start()
    os.environ.pop(sizing.RECORD_ENV, None)
    own = OWN_TEMPORARY_DIRECTORY.enter_context(tempfile.TemporaryDirectory(prefix="build-parallelism-tests-"))
    os.environ["TMPDIR"] = own
    OWN_TEMPORARY_DIRECTORY.enter_context(patch.object(tempfile, "tempdir", own))


def tearDownModule() -> None:
    OWN_TEMPORARY_DIRECTORY.close()
    CALLER_ENVIRONMENT.stop()


class DecisionTests(unittest.TestCase):
    def readings(self, **changes) -> sizing.Readings:
        defaults = dict(affinity_cpus=24, detected_cpus=24, quota_cpus=None,
                        quota_available=True, idle_cpus=24.0,
                        available_memory=8 * 1024**3, memory_pressure=0.0)
        defaults.update(changes)
        return sizing.Readings(**defaults)

    def test_measured_uses_all_idle_cpus_and_less_when_busy(self) -> None:
        idle = sizing.decide(sizing.Mode.MEASURED, self.readings(), active_steps=1)
        busy = sizing.decide(sizing.Mode.MEASURED, self.readings(idle_cpus=3.6), active_steps=1)
        self.assertTrue(idle.start)
        self.assertTrue(busy.start)
        self.assertEqual(idle.compiler_jobs, "24")
        self.assertEqual(busy.compiler_jobs, "3")

    def test_measured_starts_another_step_when_running_builds_free_cpus(self) -> None:
        busy = self.readings(affinity_cpus=8, idle_cpus=0.0)
        finishing = replace(busy, idle_cpus=4.0)
        self.assertFalse(sizing.decide(sizing.Mode.MEASURED, busy, active_steps=4).start)
        decision = sizing.decide(sizing.Mode.MEASURED, finishing, active_steps=4)
        self.assertTrue(decision.start)
        self.assertEqual(decision.compiler_jobs, "4")
        self.assertIsNone(decision.step_limit)

    def test_measured_waits_for_cpu_memory_and_pressure_and_starts_alone(self) -> None:
        cases = (
            ({"idle_cpus": 0.5}, "no idle CPU"),
            ({"available_memory": sizing.MEMORY_FLOOR_BYTES}, "low available memory"),
            ({"memory_pressure": sizing.MEMORY_PRESSURE_WARNING}, "memory pressure"),
        )
        for changes, reason in cases:
            with self.subTest(changes=changes):
                readings = self.readings(**changes)
                wait = sizing.decide(sizing.Mode.MEASURED, readings, active_steps=1)
                alone = sizing.decide(sizing.Mode.MEASURED, readings, active_steps=0)
                self.assertFalse(wait.start)
                self.assertEqual(wait.reason, reason)
                self.assertTrue(alone.start)
                self.assertEqual(alone.reason, "first active step")

    def test_measured_decides_without_a_memory_pressure_reading(self) -> None:
        # A machine that cannot report memory pressure, such as Blacksmith's runners, is still
        # measured: its steps start and wait on idle CPUs, available memory and their memory
        # shares (Decision 2 of Build Parallelism 04, 2026-12-14).
        unread = self.readings(memory_pressure=None)
        beside = sizing.decide(sizing.Mode.MEASURED, unread, active_steps=1)
        self.assertEqual((beside.start, beside.reason), (True, "CPU and memory available"))
        self.assertIsNone(beside.step_limit)
        self.assertEqual(beside.compiler_jobs, "24")
        alone = sizing.decide(sizing.Mode.MEASURED, unread, active_steps=0)
        self.assertEqual((alone.start, alone.reason), (True, "first active step"))
        for changes, reason in (
            ({"idle_cpus": 0.5}, "no idle CPU"),
            ({"available_memory": sizing.MEMORY_FLOOR_BYTES}, "low available memory"),
        ):
            with self.subTest(changes=changes):
                readings = self.readings(memory_pressure=None, **changes)
                wait = sizing.decide(sizing.Mode.MEASURED, readings, active_steps=1)
                self.assertEqual((wait.start, wait.reason), (False, reason))
                self.assertIsNone(wait.step_limit)
        share = sizing.ALL_TARGETS_SHARE_BYTES
        held = (sizing.HeldShare("ordinary-server/nervix-server", share, 4 * GIB),)
        crowded = sizing.decide(sizing.Mode.MEASURED, self.readings(memory_pressure=None, available_memory=12 * GIB),
                                1, share=share, held=held)
        self.assertEqual((crowded.start, crowded.reason), (False, "memory share does not fit"))

    def test_full_and_cautious_apply_affinity_and_quota(self) -> None:
        for count, readings in (
            (10, self.readings(affinity_cpus=10, quota_cpus=12)),
            (7, self.readings(quota_cpus=7)),
            (1, self.readings(quota_cpus=1)),
        ):
            with self.subTest(count=count):
                full = sizing.decide(sizing.Mode.FULL, readings, active_steps=50)
                cautious = sizing.decide(sizing.Mode.CAUTIOUS, readings, active_steps=1)
                self.assertTrue(full.start)
                self.assertEqual(full.compiler_jobs, str(count))
                self.assertFalse(cautious.start)
                self.assertEqual(cautious.compiler_jobs, str(max(1, count // 4)))
                self.assertEqual(cautious.step_limit, 1)

    def test_missing_readings_affect_only_the_setting_that_needs_them(self) -> None:
        cpu = sizing.decide(sizing.Mode.MEASURED, self.readings(idle_cpus=None), active_steps=1)
        memory = sizing.decide(sizing.Mode.MEASURED, self.readings(available_memory=None), active_steps=1)
        quota = sizing.decide(sizing.Mode.FULL, self.readings(quota_available=False), active_steps=1)
        self.assertEqual(cpu.compiler_jobs, "6")
        self.assertEqual(memory.compiler_jobs, "24")
        self.assertEqual(quota.compiler_jobs, "6")
        self.assertFalse(cpu.start)
        self.assertFalse(memory.start)
        # Without its CPU or memory readings a measured step cannot be judged, so steps take turns.
        for decision in (cpu, memory):
            self.assertEqual((decision.step_limit, decision.reason), (sizing.CAUTIOUS_STEPS, "readings unavailable"))

    def test_overrides_apply_to_their_setting_in_each_mode(self) -> None:
        readings = self.readings(idle_cpus=0, available_memory=0)
        for mode in sizing.Mode:
            with self.subTest(mode=mode):
                explicit = sizing.decide(mode, readings, active_steps=6,
                                         recipe_jobs=7, cargo_override="8")
                self.assertTrue(explicit.start)
                self.assertEqual(explicit.step_limit, 7)
                self.assertEqual(explicit.compiler_jobs, "8")
        self.assertFalse(sizing.decide(sizing.Mode.MEASURED, readings, 1, cargo_override="4").start)
        ci = sizing.decide(sizing.Mode.MEASURED, self.readings(idle_cpus=3.6), 1, recipe_jobs=4)
        self.assertTrue(ci.start)
        self.assertEqual(ci.step_limit, 4)
        self.assertEqual(ci.compiler_jobs, "3")

    def test_runner_grant_follows_the_mode_and_is_at_least_one_cpu(self) -> None:
        cases = (
            (sizing.Mode.MEASURED, {"idle_cpus": 21.9}, 21, "idle CPUs"),
            (sizing.Mode.MEASURED, {"idle_cpus": 0.4}, 1, "idle CPUs"),
            (sizing.Mode.MEASURED, {"idle_cpus": 30.0, "quota_cpus": 8}, 8, "idle CPUs"),
            (sizing.Mode.FULL, {"idle_cpus": 0.0}, 24, "full mode"),
            (sizing.Mode.CAUTIOUS, {}, 6, "cautious mode"),
            (sizing.Mode.CAUTIOUS, {"affinity_cpus": 3, "detected_cpus": 3}, 1, "cautious mode"),
            (sizing.Mode.MEASURED, {"idle_cpus": None}, 6, "readings unavailable"),
            (sizing.Mode.FULL, {"quota_available": False}, 6, "readings unavailable"),
            (sizing.Mode.MEASURED, {"affinity_cpus": None}, 6, "readings unavailable"),
        )
        for mode, changes, cpus, reason in cases:
            with self.subTest(mode=mode, changes=changes):
                readings = self.readings(**changes)
                self.assertEqual(sizing.grant_cpus(mode, readings), sizing.CpuGrant(cpus, reason))
                # A step's compiler jobs are the same grant, so builds and runners agree.
                self.assertEqual(sizing.decide(mode, readings, 0).compiler_jobs, str(cpus))

    def test_a_runner_reports_its_grant_where_the_run_keeps_its_decisions(self) -> None:
        readings = self.readings(idle_cpus=9.5)
        with tempfile.TemporaryDirectory() as directory, \
                patch.object(sizing, "read_machine", return_value=readings):
            with patch.dict(os.environ, {sizing.MODE_ENV: "measured"}), \
                    patch.object(sizing, "held_shares", return_value=()), \
                    redirect_stderr(io.StringIO()) as output:
                os.environ.pop(sizing.RUN_ENV, None)
                self.assertEqual(sizing.size_runner("scenarios"), sizing.RunnerSize(9, 24, follows_load=True))
                self.assertEqual(sizing.size_runner("scenarios", GIB), sizing.RunnerSize(7, 24, follows_load=True))
            line, sized_by_memory = output.getvalue().splitlines()
            self.assertRegex(line, r"step='scenarios' pid=\d+ mode=measured ")
            self.assertIn("runner_memory_per_cpu_bytes=n/a active_steps=unavailable step_limit=none "
                          "cargo_jobs=n/a runner_cpus=9 decision=start reason='idle CPUs'", line)
            self.assertIn(f"runner_memory_per_cpu_bytes={GIB} active_steps=unavailable", sized_by_memory)
            self.assertIn("runner_cpus=7 decision=start reason='memory for its CPUs'", sized_by_memory)
            log = Path(directory) / sizing.DECISIONS_FILE
            log.touch()
            with patch.dict(os.environ, {sizing.MODE_ENV: "full", sizing.RUN_ENV: directory}), \
                    redirect_stderr(io.StringIO()) as output:
                self.assertEqual(sizing.size_runner("typed ratchet"), sizing.RunnerSize(24, 24, follows_load=False))
            self.assertEqual(output.getvalue(), "")
            self.assertRegex(log.read_text(), r"step='typed ratchet' pid=\d+ mode=full ")
            self.assertIn("runner_cpus=24 decision=start reason='full mode'", log.read_text())

    def test_only_a_measured_grant_follows_the_load(self) -> None:
        cases = (
            (sizing.Mode.MEASURED, {"idle_cpus": 9.5}, True),
            # Measured mode without a reading falls back, and the next measurement may read again.
            (sizing.Mode.MEASURED, {"idle_cpus": None}, True),
            (sizing.Mode.FULL, {"idle_cpus": 9.5}, False),
            (sizing.Mode.CAUTIOUS, {"idle_cpus": 9.5}, False),
        )
        for mode, changes, follows_load in cases:
            with self.subTest(mode=mode, changes=changes), \
                    patch.object(sizing, "read_machine", return_value=self.readings(**changes)), \
                    patch.dict(os.environ, {sizing.MODE_ENV: mode}), \
                    redirect_stderr(io.StringIO()):
                for name in (sizing.RUN_ENV, sizing.RECORD_ENV):
                    os.environ.pop(name, None)
                self.assertIs(sizing.size_runner("unit tests").follows_load, follows_load)

    def test_a_running_runner_grows_by_one_idle_cpu_at_a_time_while_the_step_checks_pass(self) -> None:
        # Decisions 5 and 6 of Build Parallelism 05 (2026-12-15): a measured run whose work waits
        # adds an idle CPU, one per answer, while the checks that admit another measured step pass.
        crowding = (sizing.HeldShare("ordinary-server/nervix-server", sizing.ALL_TARGETS_SHARE_BYTES, 2 * GIB),)
        cases = (
            (sizing.Mode.MEASURED, {"idle_cpus": 5.6}, (), 1, "idle CPUs"),
            (sizing.Mode.MEASURED, {"idle_cpus": 30.0, "quota_cpus": 8}, (), 1, "idle CPUs"),
            (sizing.Mode.MEASURED, {"memory_pressure": None}, (), 1, "idle CPUs"),
            (sizing.Mode.MEASURED, {"idle_cpus": 0.9}, (), 0, "no idle CPU"),
            (sizing.Mode.MEASURED, {"available_memory": sizing.MEMORY_FLOOR_BYTES}, (), 0,
             "low available memory"),
            # 8 GiB are available, and a held share may still take 9 of them.
            (sizing.Mode.MEASURED, {}, crowding, 0, "low available memory"),
            (sizing.Mode.MEASURED, {"memory_pressure": sizing.MEMORY_PRESSURE_WARNING}, (), 0,
             "memory pressure"),
            (sizing.Mode.MEASURED, {"idle_cpus": None}, (), 0, "readings unavailable"),
            (sizing.Mode.MEASURED, {"available_memory": None}, (), 0, "readings unavailable"),
            (sizing.Mode.MEASURED, {"affinity_cpus": None}, (), 0, "readings unavailable"),
            (sizing.Mode.FULL, {}, (), 0, "full mode keeps its first grant"),
            (sizing.Mode.CAUTIOUS, {}, (), 0, "cautious mode keeps its first grant"),
        )
        for mode, changes, held, cpus, reason in cases:
            with self.subTest(mode=mode, changes=changes, held=held):
                grant = sizing.growth_grant(mode, self.readings(**changes), held)
                self.assertEqual(grant, sizing.CpuGrant(cpus, reason))

    def test_a_running_runner_adds_a_cpu_only_when_the_memory_it_declares_for_one_fits(self) -> None:
        per_cpu = 3 * GIB
        holding = lambda resident: (sizing.HeldShare("ordinary-server/nervix-server",
                                                     sizing.ALL_TARGETS_SHARE_BYTES, resident),)
        cases = (
            # 8 GiB are available: two CPUs' memory fits above the floor, and one is added.
            ({}, (), 1, "idle CPUs"),
            ({"available_memory": 4 * GIB}, (), 1, "idle CPUs"),
            ({"available_memory": 4 * GIB - 1}, (), 0, "memory for another CPU does not fit"),
            # A held share that may still take 4 GiB leaves 4; one that may take 5 leaves 3.
            ({}, holding(7 * GIB), 1, "idle CPUs"),
            ({}, holding(6 * GIB), 0, "memory for another CPU does not fit"),
            # The checks of a measured step come first.
            ({"idle_cpus": 0.5}, (), 0, "no idle CPU"),
            ({"available_memory": sizing.MEMORY_FLOOR_BYTES}, (), 0, "low available memory"),
        )
        for changes, held, cpus, reason in cases:
            with self.subTest(changes=changes, held=held):
                grant = sizing.growth_grant(sizing.Mode.MEASURED, self.readings(**changes), held, per_cpu)
                self.assertEqual(grant, sizing.CpuGrant(cpus, reason))

    def test_a_runner_starts_with_no_more_cpus_than_the_memory_it_declares_fits(self) -> None:
        # Decision 6 of Build Parallelism 05 (2026-12-15), with the readings of the runs behind it.
        scenarios, conformance = 3 * GIB, GIB // 2
        held = (sizing.HeldShare("ordinary-server/nervix-server", sizing.ALL_TARGETS_SHARE_BYTES, 2 * GIB),)
        cases = (
            # The run beside just validate: 11.33 idle CPUs and 17,475,473,408 bytes available.
            (sizing.Mode.MEASURED, {"idle_cpus": 11.33, "available_memory": 17_475_473_408}, (),
             scenarios, 5, "memory for its CPUs"),
            # An idle CI scenario shard: 8 CPUs and 32,206,159,872 bytes available.
            (sizing.Mode.MEASURED, {"affinity_cpus": 8, "detected_cpus": 8, "idle_cpus": 8.0,
                                    "available_memory": 32_206_159_872}, (), scenarios, 8, "idle CPUs"),
            # The idle client-conformance runner: 16 CPUs and 64,797,618,176 bytes available.
            (sizing.Mode.MEASURED, {"affinity_cpus": 16, "detected_cpus": 16, "idle_cpus": 16.0,
                                    "available_memory": 64_797_618_176}, (), conformance, 16, "idle CPUs"),
            # Without room for one CPU's memory, a run still starts with one.
            (sizing.Mode.MEASURED, {"idle_cpus": 11.0, "available_memory": 2 * GIB}, (),
             scenarios, 1, "memory for its CPUs"),
            # A held share that may still take 9 of 16 GiB leaves room for two CPUs.
            (sizing.Mode.MEASURED, {"available_memory": 16 * GIB}, held, scenarios, 2, "memory for its CPUs"),
            (sizing.Mode.MEASURED, {"idle_cpus": 11.0, "available_memory": 2 * GIB}, (), None, 11, "idle CPUs"),
            (sizing.Mode.MEASURED, {"available_memory": None}, (), scenarios, 6, "readings unavailable"),
            (sizing.Mode.FULL, {"available_memory": 2 * GIB}, (), scenarios, 24, "full mode"),
            (sizing.Mode.CAUTIOUS, {"available_memory": 2 * GIB}, (), scenarios, 6, "cautious mode"),
        )
        for mode, changes, shares, per_cpu, cpus, reason in cases:
            with self.subTest(mode=mode, changes=changes, per_cpu=per_cpu):
                grant = sizing.runner_grant(mode, self.readings(**changes), shares, per_cpu)
                self.assertEqual(grant, sizing.CpuGrant(cpus, reason))

    def test_a_growing_runner_reads_the_cpus_over_a_whole_second_and_a_starting_one_does_not(self) -> None:
        # Decision 9 of Build Parallelism 05: a 25 ms reading kept finding an idle CPU while the
        # scenarios the last answers added had not yet loaded the CPUs.
        self.assertEqual(sizing.GROWTH_SAMPLE_SECONDS, 1.0)
        with patch.object(sizing, "read_machine", return_value=self.readings()) as read, \
                patch.object(sizing, "held_shares", return_value=()), \
                patch.dict(os.environ, {sizing.MODE_ENV: "measured"}), \
                redirect_stderr(io.StringIO()):
            for name in (sizing.RUN_ENV, sizing.RECORD_ENV):
                os.environ.pop(name, None)
            sizing.grow_runner("scenarios", 3 * GIB)
            grown = read.call_args
            sizing.size_runner("scenarios", 3 * GIB)
            started = read.call_args
        self.assertEqual(grown.kwargs, {"sample_seconds": sizing.GROWTH_SAMPLE_SECONDS})
        self.assertEqual(started.kwargs, {})

    def test_a_growing_runner_reports_each_answer_with_the_shares_held(self) -> None:
        held = (sizing.HeldShare("ordinary-server/nervix-server", sizing.LIBRARY_SHARE_BYTES, 7 * GIB),)
        for readings, cpus, line in (
            (self.readings(idle_cpus=6.2), 1, "runner_cpus=1 decision=start reason='idle CPUs'"),
            (self.readings(idle_cpus=0.2), 0, "runner_cpus=0 decision=wait reason='no idle CPU'"),
        ):
            with self.subTest(cpus=cpus), \
                    patch.object(sizing, "read_machine", return_value=readings), \
                    patch.object(sizing, "held_shares", return_value=held), \
                    patch.dict(os.environ, {sizing.MODE_ENV: "measured"}), \
                    redirect_stderr(io.StringIO()) as output:
                for name in (sizing.RUN_ENV, sizing.RECORD_ENV):
                    os.environ.pop(name, None)
                self.assertEqual(sizing.grow_runner("scenarios"), cpus)
            self.assertRegex(output.getvalue(), r"step='scenarios' pid=\d+ mode=measured ")
            self.assertIn("shares_held=1 ", output.getvalue())
            self.assertIn(line, output.getvalue())

    def test_the_runner_commands_answer_from_one_measurement_and_keep_the_callers_threads(self) -> None:
        readings = self.readings(idle_cpus=11.2)
        started: list[tuple[list[str], dict[str, str]]] = []

        def start(executable: str, arguments: list[str], environment: dict[str, str]) -> None:
            started.append((arguments, environment))

        with patch.object(sizing, "read_machine", return_value=readings), \
                patch.object(sizing.os, "execvpe", side_effect=start), \
                patch.dict(os.environ, {sizing.MODE_ENV: "measured"}), \
                redirect_stderr(io.StringIO()):
            for name in (sizing.RUN_ENV, sizing.TEST_THREADS_ENV, sizing.RUNNER_CPUS_ENV):
                os.environ.pop(name, None)
            with patch("sys.stdout", new_callable=io.StringIO) as answer:
                self.assertEqual(sizing.main(["cpus", "scenarios"]), 0)
            self.assertEqual(answer.getvalue(), "cpus=11 usable_cpus=24 follows_load=yes\n")
            with patch.object(sizing, "held_shares", return_value=()), \
                    patch("sys.stdout", new_callable=io.StringIO) as answer:
                self.assertEqual(sizing.main(["grow", "scenarios"]), 0)
                self.assertEqual(sizing.main(["cpus", "scenarios", "--memory-per-cpu", str(3 * GIB)]), 0)
                self.assertEqual(sizing.main(["grow", "scenarios", "--memory-per-cpu", str(3 * GIB)]), 0)
                self.assertEqual(sizing.main(["grow", "scenarios", "--memory-per-cpu", str(8 * GIB)]), 0)
            # 8 GiB are available: two CPUs' 3 GiB fit above the floor, and no 8 GiB CPU does.
            self.assertEqual(answer.getvalue(),
                             "cpus=1\ncpus=2 usable_cpus=24 follows_load=yes\ncpus=1\ncpus=0\n")
            with patch.dict(os.environ, {sizing.MODE_ENV: "full"}), \
                    patch("sys.stdout", new_callable=io.StringIO) as answer:
                self.assertEqual(sizing.main(["cpus", "scenarios"]), 0)
            self.assertEqual(answer.getvalue(), "cpus=24 usable_cpus=24 follows_load=no\n")
            sizing.main(["runner", "unit tests", "--", "cargo", "test"])
            os.environ[sizing.TEST_THREADS_ENV] = "1"
            sizing.main(["runner", "unit tests", "cargo", "test", "--", "--exact"])
        (first, granted), (second, explicit) = started
        self.assertEqual(first, ["cargo", "test"])
        self.assertEqual((granted[sizing.RUNNER_CPUS_ENV], granted[sizing.TEST_THREADS_ENV]), ("11", "11"))
        self.assertEqual(second, ["cargo", "test", "--", "--exact"])
        self.assertEqual((explicit[sizing.RUNNER_CPUS_ENV], explicit[sizing.TEST_THREADS_ENV]), ("11", "1"))

    def test_cargo_cli_override_has_native_precedence_and_stops_at_separator(self) -> None:
        for arguments, value in (
            (["check", "--jobs", "4"], "4"), (["check", "--jobs=-1"], "-1"),
            (["+toolchain", "clippy", "-j5"], "5"), (["build", "-j", "default"], "default"),
            (["test", "--", "--jobs", "4"], "8"),
        ):
            with self.subTest(arguments=arguments):
                self.assertEqual(sizing.cargo_job_override(arguments, "8"), value)

    def test_a_share_starts_beside_held_shares_only_where_it_fits(self) -> None:
        all_targets, library = sizing.ALL_TARGETS_SHARE_BYTES, sizing.LIBRARY_SHARE_BYTES
        readings = self.readings(available_memory=29 * GIB)
        grown = sizing.HeldShare("ordinary-server/nervix-server", all_targets, 4 * GIB)
        # Each all-targets check that holds 4 GiB may still take 7 GiB.
        self.assertEqual(grown.growth, 7 * GIB)
        two = (grown, replace(grown, step="deloxide/nervix-server"))
        three = (*two, replace(grown, step="deloxide-order/nervix-server"))
        self.assertEqual(sizing.memory_left(readings, three), 8 * GIB)
        self.assertTrue(sizing.decide(sizing.Mode.MEASURED, readings, 2, share=all_targets, held=two).start)
        wait = sizing.decide(sizing.Mode.MEASURED, readings, 3, share=all_targets, held=three)
        self.assertFalse(wait.start)
        self.assertEqual(wait.reason, "memory share does not fit")
        self.assertTrue(sizing.decide(sizing.Mode.MEASURED, readings, 3, share=library, held=three).start)
        # A step without a share needs only the floor, after the shares' growth.
        self.assertTrue(sizing.decide(sizing.Mode.MEASURED, readings, 3, held=three).start)
        full = sizing.decide(sizing.Mode.MEASURED, self.readings(available_memory=22 * GIB), 3, held=three)
        self.assertFalse(full.start)
        self.assertEqual(full.reason, "low available memory")

    def test_a_share_counts_what_its_processes_do_not_hold_yet(self) -> None:
        share = sizing.LIBRARY_SHARE_BYTES
        self.assertEqual(sizing.HeldShare("unread", share, None).growth, share)
        self.assertEqual(sizing.HeldShare("starting", share, GIB).growth, share - GIB)
        self.assertEqual(sizing.HeldShare("outgrown", share, share + GIB).growth, 0)

    def test_shares_never_stop_a_run_or_the_host_from_progressing(self) -> None:
        all_targets, library = sizing.ALL_TARGETS_SHARE_BYTES, sizing.LIBRARY_SHARE_BYTES
        small = self.readings(available_memory=2 * GIB)
        alone = sizing.decide(sizing.Mode.MEASURED, small, 0, share=all_targets)
        self.assertTrue(alone.start)
        self.assertEqual(alone.reason, "first active step")
        # Beside this run's own steps, a share that does not fit waits for them to end.
        beside = sizing.decide(sizing.Mode.MEASURED, small, 2, share=library)
        self.assertFalse(beside.start)
        self.assertEqual(beside.reason, "memory share does not fit")
        # Another run's share holds back this run's first share step until it fits, never a step
        # without a share.
        other = (sizing.HeldShare("other/nervix-server", all_targets, GIB),)
        roomy = self.readings(available_memory=20 * GIB)
        held_back = sizing.decide(sizing.Mode.MEASURED, roomy, 0, share=all_targets, held=other)
        self.assertFalse(held_back.start)
        self.assertEqual(held_back.reason, "memory share does not fit")
        self.assertTrue(sizing.decide(sizing.Mode.MEASURED, roomy, 0, share=library, held=other).start)
        self.assertTrue(sizing.decide(sizing.Mode.MEASURED, small, 0, held=other).start)

    def test_modes_and_explicit_counts_keep_their_meaning_beside_shares(self) -> None:
        share = sizing.ALL_TARGETS_SHARE_BYTES
        nothing_left = self.readings(available_memory=0)
        held = (sizing.HeldShare("other/nervix-server", share, None),)
        self.assertTrue(sizing.decide(sizing.Mode.FULL, nothing_left, 5, share=share, held=held).start)
        explicit = sizing.decide(sizing.Mode.MEASURED, nothing_left, 5, recipe_jobs=2, share=share, held=held)
        self.assertTrue(explicit.start)
        cautious = sizing.decide(sizing.Mode.CAUTIOUS, nothing_left, 0, share=share, held=held)
        self.assertFalse(cautious.start)
        self.assertEqual(cautious.reason, "memory share does not fit")
        self.assertTrue(sizing.decide(sizing.Mode.CAUTIOUS, nothing_left, 0, share=share).start)
        unreadable = self.readings(available_memory=None)
        self.assertFalse(sizing.decide(sizing.Mode.MEASURED, unreadable, 0, share=share, held=held).start)
        self.assertTrue(sizing.decide(sizing.Mode.MEASURED, unreadable, 0, held=held).start)


class ShareSelectionTests(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        (self.root / "Cargo.toml").write_text('[package]\nname = "nervix-server"\n\n[workspace]\n'
                                              'members = ["crates/primitives"]\n', encoding="utf-8")
        self.member = self.root / "crates/primitives"
        (self.member / "src").mkdir(parents=True)
        (self.member / "Cargo.toml").write_text('[package]\nname = "nervix-primitives"\n', encoding="utf-8")

    def test_a_command_holds_the_share_of_what_cargo_compiles(self) -> None:
        all_targets, library = sizing.ALL_TARGETS_SHARE_BYTES, sizing.LIBRARY_SHARE_BYTES
        root_manifest = str(self.root / "Cargo.toml")
        cases: tuple[tuple[tuple[str, ...], int | None], ...] = (
            (("clippy", "--package", "nervix-server", "--all-targets", "-q"), all_targets),
            (("clippy", "--package", "nervix-server", "--all-targets", "--package", "nervix-scenarios",
              "--features", "benchmarks testing"), all_targets),
            (("clippy", "--package", "nervix-server", "--lib", "--profile", "test", "--features", "loom"), library),
            (("clippy", "--package", "nervix-server", "--lib", "--bins", "--features", "deloxide"), library),
            (("clippy", "--package", "nervix-scenarios", "--test", "whole_nodes_turmoil"), library),
            (("+nightly-2026-11-21", "check", "-p", "nervix-server", "--tests"), all_targets),
            (("build", "-pnervix-server"), library),
            (("test", "--package=nervix-server@0.1.0"), library),
            (("check", "--workspace", "--all-targets"), all_targets),
            (("clippy",), library),
            (("clippy", f"--manifest-path={root_manifest}", "--all-targets"), all_targets),
            (("clippy", "--package", "nervix-primitives", "--all-targets"), None),
            (("clippy", "--manifest-path", "crates/primitives/Cargo.toml"), None),
            (("clippy", "--package", "nervix-primitives", "--", "--package", "nervix-server"), None),
            (("tree", "--package", "nervix-server"), None),
            (("metadata",), None),
            ((), None),
        )
        for arguments, expected in cases:
            with self.subTest(arguments=arguments):
                self.assertEqual(sizing.cargo_share(list(arguments), self.root), expected)
        # Inside a member, Cargo compiles that member.
        self.assertIsNone(sizing.cargo_share(["clippy", "--all-targets"], self.member / "src"))

    def test_a_package_cargo_cannot_name_counts_as_every_package(self) -> None:
        for name, manifest in (("virtual", '[workspace]\nmembers = []\n'), ("unreadable", "[package\n")):
            with self.subTest(manifest=name):
                directory = self.root / name
                directory.mkdir()
                (directory / "Cargo.toml").write_text(manifest, encoding="utf-8")
                self.assertEqual(sizing.cargo_share(["check"], directory), sizing.LIBRARY_SHARE_BYTES)
        outside = tempfile.TemporaryDirectory()
        self.addCleanup(outside.cleanup)
        self.assertEqual(sizing.default_packages(Path(outside.name)), frozenset())
        self.assertIsNone(sizing.cargo_share(["check"], Path(outside.name)))


class ShareLeaseTests(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.shares = self.root / "shares"
        self.shares.mkdir()

    def wait_for(self, path: Path, process: subprocess.Popen[bytes]) -> None:
        deadline = time.monotonic() + 10
        while not path.exists() and process.poll() is None and time.monotonic() < deadline:
            time.sleep(0.01)
        self.assertTrue(path.exists())

    def holder(self, code: str) -> subprocess.Popen[bytes]:
        process = subprocess.Popen([sys.executable, "-c", code], start_new_session=True)
        self.addCleanup(self.stop, process)
        return process

    def stop(self, process: subprocess.Popen[bytes]) -> None:
        if process.poll() is None:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait(timeout=5)

    def test_a_held_share_is_read_whole_with_its_processes_and_leaves_with_its_step(self) -> None:
        with sizing.hold_share(self.shares, "ordinary-server/nervix-server", sizing.LIBRARY_SHARE_BYTES):
            (held,) = sizing.held_shares(self.shares)
            self.assertEqual(held.step, "ordinary-server/nervix-server")
            self.assertEqual(held.share, sizing.LIBRARY_SHARE_BYTES)
            self.assertIsNotNone(held.resident)
            self.assertGreater(held.resident or 0, 0)
        self.assertEqual(sizing.held_shares(self.shares), ())
        self.assertEqual(sorted(path.name for path in self.shares.iterdir()), [])

    def test_the_next_reader_removes_the_share_of_a_step_that_ended_without_releasing_it(self) -> None:
        marker = self.root / "holding"
        code = (f"import sys, time\nfrom pathlib import Path\nsys.path.insert(0, {str(REPOSITORY)!r})\n"
                "from scripts import build_parallelism as sizing\n"
                f"with sizing.hold_share(Path({str(self.shares)!r}), 'holder', {sizing.ALL_TARGETS_SHARE_BYTES}):\n"
                f"    Path({str(marker)!r}).touch()\n    time.sleep(60)\n")
        process = self.holder(code)
        self.wait_for(marker, process)
        (held,) = sizing.held_shares(self.shares)
        self.assertEqual(held.step, "holder")
        self.assertGreater(held.resident or 0, 0)
        os.killpg(process.pid, signal.SIGKILL)
        process.wait(timeout=5)
        self.assertEqual(sizing.held_shares(self.shares), ())
        self.assertEqual(list(self.shares.glob("share-*.lock")), [])
        # A held lease whose content names no share counts for nothing and stays with its holder;
        # once nothing holds it, the next reader removes it like any other.
        unreadable = self.shares / "share-unreadable.lock"
        unreadable.write_text("not a lease\n", encoding="utf-8")
        with unreadable.open("rb") as lease:
            fcntl.flock(lease, fcntl.LOCK_EX)
            self.assertEqual(sizing.held_shares(self.shares), ())
            self.assertTrue(unreadable.exists())
        self.assertEqual(sizing.held_shares(self.shares), ())
        self.assertFalse(unreadable.exists())

    def test_resident_memory_counts_every_descendant_through_either_reading(self) -> None:
        marker = self.root / "allocated"
        child = (f"b = b'x' * (64 * 1024 * 1024)\nfrom pathlib import Path\nPath({str(marker)!r}).touch()\n"
                 "import time\ntime.sleep(60)\n")
        parent = f"import subprocess, sys\nsubprocess.run([sys.executable, '-c', {child!r}])\n"
        process = self.holder(parent)
        self.wait_for(marker, process)
        through_lists = sizing.tree_resident_bytes(process.pid)
        with patch.object(sizing, "process_children", return_value=None):
            through_scan = sizing.tree_resident_bytes(process.pid)
        for resident in (through_lists, through_scan):
            self.assertIsNotNone(resident)
            self.assertGreaterEqual(resident or 0, 64 * 1024 * 1024)
        self.stop(process)
        self.assertIsNone(sizing.tree_resident_bytes(process.pid, self.root / "no-proc"))

    def test_the_process_readers_skip_what_ends_or_cannot_be_read(self) -> None:
        proc = self.root / "proc"
        page = os.sysconf("SC_PAGESIZE")

        def process(pid: int, parent: int, resident: int | None, children: str | None) -> None:
            entry = proc / str(pid)
            (entry / "task" / str(pid)).mkdir(parents=True)
            (entry / "stat").write_bytes(f"{pid} (name with ) and spaces) S {parent} 0\n".encode())
            if resident is not None:
                (entry / "statm").write_text(f"10 {resident} 0 0 0 0 0\n", encoding="ascii")
            if children is not None:
                (entry / "task" / str(pid) / "children").write_text(children, encoding="ascii")

        # The root lists its children twice over two threads, one of which has already ended.
        process(10, 1, 3, "11 12 ")
        (proc / "10" / "task" / "13").mkdir()
        (proc / "10" / "task" / "13" / "children").write_text("11\n", encoding="ascii")
        process(11, 10, 4, "")
        process(12, 10, None, None)
        (proc / "self").mkdir()
        (proc / "20").mkdir()
        (proc / "21").mkdir()
        (proc / "21" / "stat").write_bytes(b"21 (broken)\n")
        self.assertEqual(sizing.tree_resident_bytes(10, proc), 7 * page)
        parents = {parent: sorted(children) for parent, children in sizing.parent_map(proc).items()}
        self.assertEqual(parents, {1: [10], 10: [11, 12]})
        self.assertIsNone(sizing.process_children(30, proc))
        self.assertIsNone(sizing.process_children(12, proc))

    def test_a_lease_that_disappears_or_names_no_share_counts_for_nothing(self) -> None:
        (self.shares / "share-gone.lock").symlink_to(self.root / "missing")
        for name, content in (("short", "garbage\n"), ("words", "holder share step\n")):
            lease = self.shares / f"share-{name}.lock"
            lease.write_text(content, encoding="utf-8")
        handles = [(self.shares / f"share-{name}.lock").open("rb") for name in ("short", "words")]
        try:
            for handle in handles:
                fcntl.flock(handle, fcntl.LOCK_EX)
            self.assertEqual(sizing.held_shares(self.shares), ())
        finally:
            for handle in handles:
                handle.close()


class ReaderTests(unittest.TestCase):
    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.proc = self.root / "proc"
        self.cgroups = self.root / "cgroup"
        self.write(self.proc / "self/cgroup", "0::/outer/inner\n")
        self.write(self.cgroups / "cgroup.controllers", "cpu memory\n")
        self.write(self.proc / "meminfo", "MemFree: 7 kB\nMemAvailable: 700 kB\n")
        self.write(self.proc / "pressure/memory", "some avg10=2.50 avg60=1.00 avg300=0.02 total=9\n")

    def write(self, path: Path, text: str) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)

    def test_ancestral_limit_includes_reclaimable_pages_and_clamps_at_limit(self) -> None:
        outer = self.cgroups / "outer"
        inner = outer / "inner"
        self.write(outer / "memory.max", "200000\n")
        self.write(outer / "memory.current", "180000\n")
        self.write(outer / "memory.stat", "anon 9000\ninactive_file 30000\n")
        self.write(inner / "memory.max", "100000\n")
        self.write(inner / "memory.current", "80000\n")
        self.write(inner / "memory.stat", "inactive_file 115000\n")
        self.write(outer / "cpu.max", "250000 100000\n")
        self.write(inner / "cpu.max", "max 100000\n")
        levels = sizing.cgroup_levels(self.proc, self.cgroups)
        self.assertEqual(levels, (inner, outer, self.cgroups))
        self.assertEqual(sizing.available_memory(self.proc, levels), 50000)
        self.assertEqual(sizing.cpu_quotas(levels), (sizing.CpuQuota(outer, 250000, 100000),))
        with patch.object(sizing.os, "sched_getaffinity", return_value={0, 1, 2, 3}, create=True), \
                patch.object(sizing, "sample_idle", return_value=1.25):
            readings = sizing.read_machine(self.proc, self.cgroups)
        self.assertEqual(readings.usable_cpus, 3)
        self.assertEqual(readings.idle_cpus, 1.25)
        self.assertEqual(sizing.memory_pressure(self.proc), 2.5)

    def test_bad_and_missing_readings_are_unavailable(self) -> None:
        inner = self.cgroups / "outer/inner"
        self.write(inner / "cpu.max", "invalid 100000\n")
        self.write(inner / "memory.max", "500000\n")
        self.write(self.proc / "pressure/memory", "some avg10=NaN\n")
        levels = sizing.cgroup_levels(self.proc, self.cgroups)
        self.assertIsNone(sizing.cpu_quotas(levels))
        self.assertIsNone(sizing.available_memory(self.proc, levels))
        self.assertIsNone(sizing.memory_pressure(self.proc))
        (self.proc / "self/cgroup").unlink()
        self.assertIsNone(sizing.cgroup_levels(self.proc, self.cgroups))

    def test_cpu_sample_uses_only_affinity_and_excludes_guest_double_counting(self) -> None:
        before = ["cpu0 100 0 100 200 10 0 0 0 0 0", "cpu1 100 0 100 200 10 0 0 0 0 0",
                  "cpu2 100 0 100 200 10 0 0 0 0 0"]
        after = ["cpu0 102 0 100 202 10 0 0 0 2 0", "cpu1 104 0 100 200 10 0 0 0 0 0",
                 "cpu2 100 0 100 204 9 0 0 0 0 0"]
        affinity = {0, 2}
        first = sizing.cpu_times("\n".join(before), affinity)
        last = sizing.cpu_times("\n".join(after), affinity)
        self.assertEqual(sizing.idle_cpu_count(first, last), 1.5)
        self.assertIsNone(sizing.cpu_times("cpu2 malformed", affinity))
        self.assertIsNone(sizing.idle_cpu_count(first, first))
        self.assertEqual(sizing.idle_cpu_count(first, {**last, 2: first[2]}), 0.5)

    def test_a_cpu_sample_lasts_as_long_as_its_caller_asks(self) -> None:
        counters = {cpu: sizing.CpuTime(0, 0, 0) for cpu in range(4)}
        later = {cpu: sizing.CpuTime(0, 2, 2) for cpu in range(4)}
        expected = sizing.idle_cpu_count(counters, later)
        for asked, slept in ((None, sizing.CPU_SAMPLE_SECONDS),
                             (sizing.GROWTH_SAMPLE_SECONDS, sizing.GROWTH_SAMPLE_SECONDS)):
            with self.subTest(asked=asked), \
                    patch.object(sizing, "cpu_times", side_effect=[counters, later]), \
                    patch.object(sizing.time, "sleep") as sleep:
                arguments = () if asked is None else (asked,)
                self.assertEqual(sizing.sample_idle(self.proc, set(counters), (), *arguments), expected)
            sleep.assert_called_once_with(slept)
        with patch.object(sizing.os, "sched_getaffinity", return_value={0, 1}, create=True), \
                patch.object(sizing, "cpu_quotas", return_value=()), \
                patch.object(sizing, "sample_idle", return_value=1.0) as sample:
            sizing.read_machine(self.proc, self.cgroups, sample_seconds=sizing.GROWTH_SAMPLE_SECONDS)
        self.assertEqual(sample.call_args.args[-1], sizing.GROWTH_SAMPLE_SECONDS)

    def test_quota_activity_limits_idle_cpu_even_when_the_host_is_quiet(self) -> None:
        quota = sizing.CpuQuota(self.cgroups / "outer", 200000, 100000)
        counters = {cpu: sizing.CpuTime(0, 0, 0) for cpu in range(4)}
        later = {cpu: sizing.CpuTime(0, 3, 0) for cpu in range(4)}
        with patch.object(sizing, "cpu_times", side_effect=[counters, later]), \
                patch.object(sizing, "quota_usage", side_effect=[10000, 47500]), \
                patch.object(sizing.time, "monotonic_ns", side_effect=[0, 25_000_000]), \
                patch.object(sizing.time, "sleep"):
            self.assertEqual(sizing.sample_idle(self.proc, set(counters), (quota,)), 0.5)


class ProcessTests(unittest.TestCase):
    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.target = Path(self.directory.name)
        self.command = [sys.executable, str(Path(sizing.__file__).resolve())]

    def managed_environment(self, **values: str) -> dict[str, str]:
        return {**os.environ, sizing.MODE_ENV: "cautious", sizing.RUN_ENV: str(self.target), **values}

    def wait_for(self, path: Path, process: subprocess.Popen) -> None:
        deadline = time.monotonic() + 5
        while not path.exists() and process.poll() is None and time.monotonic() < deadline:
            time.sleep(0.01)
        self.assertTrue(path.exists())

    def test_killed_step_releases_its_run_slot(self) -> None:
        holding = self.target / "holding"
        started = self.target / "started"
        env = self.managed_environment()
        holder = subprocess.Popen([*self.command, "step", "holder", "--", sys.executable, "-c",
                                   f"from pathlib import Path; Path({str(holding)!r}).touch(); "
                                   "import time; time.sleep(60)"], env=env, stderr=subprocess.DEVNULL,
                                  start_new_session=True)
        try:
            self.wait_for(holding, holder)
            second = subprocess.Popen([*self.command, "step", "second", "--", sys.executable, "-c",
                                       f"from pathlib import Path; Path({str(started)!r}).touch()"],
                                      env=env, stderr=subprocess.PIPE, text=True)
            try:
                self.assertTrue(select.select([second.stderr], [], [], 5)[0])
                self.assertIn("decision=wait", second.stderr.readline())
                self.assertFalse(started.exists())
                os.killpg(holder.pid, signal.SIGKILL)
                holder.wait(timeout=5)
                _, output = second.communicate(timeout=5)
                self.assertEqual(second.returncode, 0, output)
                self.assertTrue(started.exists())
                self.assertIn("decision=start", output)
            finally:
                if second.poll() is None:
                    second.kill()
                    second.wait(timeout=5)
                second.stderr.close()
        finally:
            if holder.poll() is None:
                os.killpg(holder.pid, signal.SIGKILL)
                holder.wait(timeout=5)

    def test_a_detached_child_cannot_keep_a_finished_steps_slot(self) -> None:
        pid_file = self.target / "detached-pid"
        code = (
            "from pathlib import Path\n"
            "import subprocess, sys\n"
            "helper = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'],\n"
            "                          close_fds=False, start_new_session=True,\n"
            "                          stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)\n"
            f"Path({str(pid_file)!r}).write_text(str(helper.pid))\n"
        )
        environment = self.managed_environment()
        try:
            first = subprocess.run([*self.command, "step", "first", "--", sys.executable, "-c", code],
                                   env=environment, capture_output=True, text=True, timeout=8)
            self.assertEqual(first.returncode, 0, first.stderr)
            self.assertTrue(pid_file.is_file())
            second = subprocess.run([*self.command, "step", "second", "--", "true"],
                                    env=environment, capture_output=True, text=True, timeout=8)
            self.assertEqual(second.returncode, 0, second.stderr)
            self.assertIn("active_steps=0", second.stderr)
        finally:
            if pid_file.exists():
                os.kill(int(pid_file.read_text()), signal.SIGTERM)

    def test_invalid_mode_refuses_before_running_command(self) -> None:
        result = subprocess.run([*self.command, "run", "--target-dir", str(self.target),
                                 "--recipe-jobs", "", "--", "false"],
                                env=self.managed_environment(**{sizing.MODE_ENV: "fast"}),
                                capture_output=True, text=True, timeout=5)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("measured, full, cautious", result.stderr)

    def runner_environment(self, **values: str) -> dict[str, str]:
        environment = {key: value for key, value in os.environ.items()
                       if key not in (sizing.RUN_ENV, sizing.TEST_THREADS_ENV, sizing.RUNNER_CPUS_ENV)}
        return {**environment, sizing.MODE_ENV: "cautious", **values}

    def test_a_runner_starts_with_its_grant_and_keeps_an_explicit_test_thread_count(self) -> None:
        cpus = max(1, sizing.read_machine().usable_cpus // sizing.CAUTIOUS_CPU_DIVISOR)
        show = (f"import os; print(os.environ[{sizing.RUNNER_CPUS_ENV!r}], "
                f"os.environ[{sizing.TEST_THREADS_ENV!r}])")
        for inherited, threads in (({}, str(cpus)), ({sizing.TEST_THREADS_ENV: ""}, str(cpus)),
                                   ({sizing.TEST_THREADS_ENV: "1"}, "1")):
            with self.subTest(inherited=inherited):
                result = subprocess.run([*self.command, "runner", "unit tests", "--", sys.executable,
                                         "-c", show],
                                        env=self.runner_environment(**inherited),
                                        capture_output=True, text=True, timeout=10)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(result.stdout.split(), [str(cpus), threads])
                self.assertIn(f"runner_cpus={cpus} decision=start reason='cautious mode'", result.stderr)

    def test_cpus_prints_the_grant_for_a_runner_that_asks_itself(self) -> None:
        usable = sizing.read_machine().usable_cpus
        result = subprocess.run([*self.command, "cpus", "scenarios"], env=self.runner_environment(),
                                capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout,
                         f"cpus={max(1, usable // sizing.CAUTIOUS_CPU_DIVISOR)} usable_cpus={usable} "
                         "follows_load=no\n")
        self.assertRegex(result.stderr, r"step='scenarios' pid=\d+ mode=cautious ")

    def test_grow_prints_what_a_running_runner_may_add(self) -> None:
        result = subprocess.run([*self.command, "grow", "scenarios"], env=self.runner_environment(),
                                capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout, "cpus=0\n")
        self.assertRegex(result.stderr, r"step='scenarios' pid=\d+ mode=cautious ")
        self.assertIn("runner_cpus=0 decision=wait reason='cautious mode keeps its first grant'", result.stderr)

    def test_a_runner_refuses_an_invalid_mode_before_starting(self) -> None:
        started = self.target / "started"
        for operation in (["cpus", "scenarios"], ["grow", "scenarios"],
                          ["runner", "unit tests", "--", "touch", str(started)]):
            with self.subTest(operation=operation[0]):
                result = subprocess.run([*self.command, *operation],
                                        env=self.runner_environment(**{sizing.MODE_ENV: "fast"}),
                                        capture_output=True, text=True, timeout=5)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(result.stdout, "")
                self.assertIn("measured, full, cautious", result.stderr)
        self.assertFalse(started.exists())

    def test_a_runner_refuses_memory_per_cpu_that_is_not_a_positive_byte_count(self) -> None:
        for operation in ("cpus", "grow"):
            for value in ("0", "-1", "many", "3GiB"):
                with self.subTest(operation=operation, value=value):
                    result = subprocess.run([*self.command, operation, "scenarios", "--memory-per-cpu", value],
                                            env=self.runner_environment(), capture_output=True, text=True,
                                            timeout=5)
                    self.assertEqual(result.returncode, 2)
                    self.assertEqual(result.stdout, "")
                    self.assertIn("--memory-per-cpu", result.stderr)

    def test_waiting_step_reads_again_before_starting_and_a_failed_launch_releases_its_lease(self) -> None:
        # No memory share is held where these steps look (setUpModule): only the readings and the
        # run's own steps decide, so the second step waits exactly once.
        idle = sizing.Readings(4, 4, None, True, 4, 8 * 1024**3, 0)
        output = io.StringIO()
        with redirect_stderr(output), \
                patch.object(sizing, "read_machine", side_effect=[idle, replace(idle, idle_cpus=0), idle]), \
                patch.object(sizing.time, "sleep"):
            with sizing.admit("first", sizing.Mode.CAUTIOUS, self.target, None, None, cargo=False):
                with self.assertRaisesRegex(OSError, "launch failed"):
                    with sizing.admit("second", sizing.Mode.MEASURED, self.target, None, None, cargo=True):
                        self.assertEqual(sizing.count_live_steps(self.target), 2)
                        raise OSError("launch failed")
                self.assertEqual(sizing.count_live_steps(self.target), 1)
        _, wait, start = output.getvalue().splitlines()
        self.assertIn("cargo_jobs=1 runner_cpus=n/a decision=wait", wait)
        self.assertIn("cargo_jobs=4 runner_cpus=n/a decision=start", start)
        self.assertEqual(sizing.count_live_steps(self.target), 0)

    def test_run_wraps_nested_cargo_without_replacing_explicit_jobs_or_the_compiler_cache(self) -> None:
        tools = self.target / "tools"
        tools.mkdir()
        cargo = tools / "cargo"
        cargo.write_text('#!/bin/sh\nprintf "%s %s %s\\n" "$CARGO_BUILD_JOBS" "$RUSTC_WRAPPER" "$*"\n')
        cargo.chmod(0o755)
        interpreter_shim = tools / "python3"
        interpreter_shim.write_text("#!/bin/sh\nexit 29\n", encoding="utf-8")
        interpreter_shim.chmod(0o755)
        nested = self.target / "nested"
        nested.mkdir()
        env = self.managed_environment(PATH=f"{tools}{os.pathsep}{os.environ['PATH']}",
                                       RUSTC_WRAPPER="configured-kache", CARGO_BUILD_JOBS="8")
        result = subprocess.run([*self.command, "run", "--target-dir", str(self.target),
                                 "--recipe-jobs", "2", "--", "sh", "-ec",
                                 f'test "$NERVIX_PARALLELISM_PYTHON" = {shlex.quote(sys.executable)}; '
                                 'cd "$1"; cargo build 2>cargo.stderr; cargo clippy --jobs=3; '
                                 'NERVIX_LINT_ADMISSION=report cargo check', "test", str(nested)],
                                env=env, capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.splitlines(), ["8 configured-kache build",
                                                     "8 configured-kache clippy --jobs=3",
                                                     "8 configured-kache check"])
        self.assertEqual(result.stderr.count("decision=start"), 2, result.stderr)
        self.assertIn("step_limit=2 cargo_jobs=8", result.stderr)
        self.assertIn("step_limit=2 cargo_jobs=3", result.stderr)
        self.assertEqual((nested / "cargo.stderr").read_text(), "")
        self.assertFalse(list(self.target.glob("build-steps-*")))

    def test_a_build_other_than_cargo_asks_for_its_compiler_jobs(self) -> None:
        record = self.target / "build-parallelism.log"
        environment = {**os.environ, sizing.MODE_ENV: "full", sizing.RECORD_ENV: str(record)}
        for inherited in (sizing.RUN_ENV, sizing.RECIPE_JOBS_ENV, sizing.CARGO_JOBS_ENV):
            environment.pop(inherited, None)
        decided = subprocess.run([*self.command, "jobs", "sysbench"], env=environment,
                                 capture_output=True, text=True, timeout=10)
        self.assertEqual(decided.returncode, 0, decided.stderr)
        # Standard output is exactly the decided count, which `make -j` reads.
        self.assertRegex(decided.stdout, r"\A[1-9][0-9]*\n\Z")
        decision = sizing.recorded_decision(decided.stderr.strip())
        self.assertIsNotNone(decision, decided.stderr)
        self.assertEqual((decision.step, decision.start), ("sysbench", True))
        self.assertIn(" mode=full ", decided.stderr)
        self.assertIn(f"cargo_jobs={decided.stdout.strip()} runner_cpus=n/a decision=start", decided.stderr)
        self.assertEqual(record.read_text(encoding="utf-8").count("step='sysbench'"), 1)

        explicit = subprocess.run([*self.command, "jobs", "flatc"],
                                  env={**environment, sizing.CARGO_JOBS_ENV: "3"},
                                  capture_output=True, text=True, timeout=10)
        self.assertEqual((explicit.returncode, explicit.stdout), (0, "3\n"), explicit.stderr)
        for invalid in ("0", "many"):
            with self.subTest(invalid=invalid):
                refused = subprocess.run([*self.command, "jobs", "flatc"],
                                         env={**environment, sizing.CARGO_JOBS_ENV: invalid},
                                         capture_output=True, text=True, timeout=10)
                self.assertNotEqual(refused.returncode, 0)
                self.assertEqual(refused.stdout, "")
                self.assertIn("a build needs a positive number of jobs", refused.stderr)

    def test_python_validator_admits_its_cargo_call_and_captures_its_output(self) -> None:
        shim = self.target / "cargo"
        shim.write_text("#!/bin/sh\nexit 29\n", encoding="utf-8")
        shim.chmod(0o755)
        tools = self.target / "tools"
        tools.mkdir()
        cargo = tools / "cargo"
        cargo.write_text('#!/bin/sh\nprintf "%s %s\\n" "$CARGO_BUILD_JOBS" "$*"; echo cargo-diagnostic >&2\n',
                         encoding="utf-8")
        cargo.chmod(0o755)
        log = self.target / sizing.DECISIONS_FILE
        log.touch()
        with patch.dict(os.environ, self.managed_environment(PATH=f"{self.target}{os.pathsep}{tools}",
                                                            CARGO_BUILD_JOBS="7")):
            self.assertEqual(Commands(self.target).run(["cargo", "tree"]), "7 tree\n")
        self.assertIn("cargo_jobs=7 runner_cpus=n/a decision=start", log.read_text())
        self.assertEqual(sizing.count_live_steps(self.target), 0)

    def test_a_share_waits_for_the_growth_other_shares_still_need(self) -> None:
        shares = self.target / "shares"
        shares.mkdir()
        cramped = sizing.Readings(16, 16, None, True, 16.0, 10 * GIB, 0.0)
        roomy = replace(cramped, available_memory=30 * GIB)
        output = io.StringIO()
        with redirect_stderr(output), patch.object(sizing, "shares_directory", return_value=shares), \
                patch.object(sizing, "read_machine", side_effect=[cramped, cramped, roomy]), \
                patch.object(sizing.time, "sleep"):
            with sizing.hold_share(shares, "other-run/nervix-server", sizing.ALL_TARGETS_SHARE_BYTES):
                with sizing.admit("loom-2/nervix-server", sizing.Mode.MEASURED, self.target, None, None,
                                  cargo=True, share=sizing.LIBRARY_SHARE_BYTES) as decision:
                    self.assertTrue(decision.start)
                    self.assertEqual({held.step for held in sizing.held_shares(shares)},
                                     {"other-run/nervix-server", "loom-2/nervix-server"})
                    self.assertEqual(sizing.count_live_steps(self.target), 1)
                self.assertEqual([held.step for held in sizing.held_shares(shares)], ["other-run/nervix-server"])
        wait, start = output.getvalue().splitlines()
        self.assertIn(f"memory_share_bytes={sizing.LIBRARY_SHARE_BYTES} shares_held=1", wait)
        self.assertIn("decision=wait reason='memory share does not fit'", wait)
        self.assertIn("decision=start reason='first active step'", start)
        self.assertEqual(sizing.count_live_steps(self.target), 0)

    def test_steps_that_wait_for_nothing_still_hold_their_share_for_the_host(self) -> None:
        shares = self.target / "shares"
        shares.mkdir()
        nothing_left = sizing.Readings(16, 16, None, True, 0.0, 0, 50.0)
        share = sizing.ALL_TARGETS_SHARE_BYTES
        output = io.StringIO()
        with redirect_stderr(output), patch.object(sizing, "shares_directory", return_value=shares), \
                patch.object(sizing, "read_machine", return_value=nothing_left):
            with sizing.hold_share(shares, "other-run/nervix-server", share):
                for directory, recipe_jobs, mode, reason, unshared in (
                    (None, None, sizing.Mode.MEASURED, "outside a run", "first active step"),
                    (self.target, 2, sizing.Mode.MEASURED, "explicit recipe jobs", "explicit recipe jobs"),
                    (self.target, None, sizing.Mode.FULL, "full mode", "full mode"),
                ):
                    # A step without a share starts too, and holds nothing.
                    for step_share, holding, started in ((share, 2, reason), (None, 1, unshared)):
                        with self.subTest(reason=started, share=step_share):
                            with sizing.admit("package/nervix-server", mode, directory, recipe_jobs, None,
                                              cargo=True, share=step_share) as decision:
                                self.assertTrue(decision.start)
                                self.assertEqual(decision.reason, started)
                                self.assertEqual(len(sizing.held_shares(shares)), holding)
                            self.assertEqual(len(sizing.held_shares(shares)), 1)
        self.assertEqual(sizing.count_live_steps(self.target), 0)

    def test_a_record_keeps_each_decision_line_as_it_is_made_inside_a_run_or_outside_one(self) -> None:
        record = self.target / "kept" / "decisions.log"
        tools = self.target / "tools"
        tools.mkdir()
        cargo = tools / "cargo"
        cargo.write_text('#!/bin/sh\ncat "$' + sizing.RECORD_ENV + '"\n', encoding="utf-8")
        cargo.chmod(0o755)
        environment = {key: value for key, value in os.environ.items()
                       if key not in (sizing.RUN_ENV, sizing.RECIPE_JOBS_ENV, sizing.CARGO_JOBS_ENV)}
        environment.update({sizing.RECORD_ENV: str(record), sizing.MODE_ENV: "measured",
                            "TMPDIR": str(self.target), "PATH": f"{tools}{os.pathsep}{os.environ['PATH']}"})
        # Outside a run, a Cargo command is the step that decides.
        outside = subprocess.run([*self.command, "cargo", "outside-step", "--", "tree"], env=environment,
                                 capture_output=True, text=True, timeout=10, cwd=self.target)
        self.assertEqual(outside.returncode, 0, outside.stderr)
        # The command already finds its own decision there: a step that never ends, such as one a
        # job's time limit kills, still leaves its decision in the record.
        self.assertIn("step='outside-step'", outside.stderr)
        self.assertEqual(outside.stdout, outside.stderr)
        show = ["sh", "-c", 'cat "$1"', "show", str(record)]
        inside = subprocess.run([*self.command, "run", "--target-dir", str(self.target), "--recipe-jobs", "",
                                 "--", *self.command, "step", "inside-step", "--", *show],
                                env=environment, capture_output=True, text=True, timeout=10)
        self.assertEqual(inside.returncode, 0, inside.stderr)
        self.assertEqual(inside.stdout, outside.stderr + inside.stderr)
        # The record adds to the run's own log and its output, and each line stays as written there.
        kept = record.read_text(encoding="utf-8")
        self.assertEqual(kept, outside.stderr + inside.stderr)
        recorded = [sizing.recorded_decision(line) for line in kept.splitlines()]
        self.assertEqual([(decision.step, decision.start) for decision in recorded if decision is not None],
                         [("outside-step", True), ("inside-step", True)])

    def test_a_record_is_kept_only_in_the_absolute_file_named(self) -> None:
        record = self.target / "nested" / "decisions.log"
        with patch.dict(os.environ, {sizing.RECORD_ENV: ""}):
            sizing.record("unnamed")
        self.assertEqual(list(self.target.iterdir()), [])
        with patch.dict(os.environ, {sizing.RECORD_ENV: "decisions.log"}):
            with self.assertRaisesRegex(ValueError, "NERVIX_PARALLELISM_RECORD must name an absolute file"):
                sizing.record("relative")
        with patch.dict(os.environ, {sizing.RECORD_ENV: str(record)}):
            sizing.record("first")
            sizing.record("second")
        self.assertEqual(record.read_text(encoding="utf-8"), "first\nsecond\n")

    def test_a_cargo_step_outside_a_run_holds_its_share_while_cargo_runs(self) -> None:
        tools = self.target / "tools"
        tools.mkdir()
        shares = self.target / f"nervix-build-memory-{os.getuid()}"
        cargo = tools / "cargo"
        cargo.write_text(f"#!/bin/sh\ncat {shlex.quote(str(shares))}/share-*.lock\n", encoding="utf-8")
        cargo.chmod(0o755)
        environment = {key: value for key, value in os.environ.items()
                       if key not in (sizing.RUN_ENV, sizing.RECIPE_JOBS_ENV, sizing.MODE_ENV)}
        environment.update(TMPDIR=str(self.target), PATH=f"{tools}{os.pathsep}{os.environ['PATH']}")
        result = subprocess.run([*self.command, "cargo", "package/nervix-server", "--", "clippy",
                                 "--package", "nervix-server", "--all-targets"],
                                env=environment, capture_output=True, text=True, timeout=10, cwd=self.target)
        self.assertEqual(result.returncode, 0, result.stderr)
        holder, share, step = result.stdout.rstrip("\n").split(" ", 2)
        self.assertTrue(holder.isdecimal())
        self.assertEqual(int(share), sizing.ALL_TARGETS_SHARE_BYTES)
        self.assertEqual(step, "package/nervix-server")
        self.assertIn(f"memory_share_bytes={sizing.ALL_TARGETS_SHARE_BYTES}", result.stderr)
        self.assertIn("decision=start", result.stderr)
        self.assertEqual(list(shares.glob("share-*.lock")), [])


class SummaryTests(unittest.TestCase):
    @staticmethod
    def line(moment: str, step: str, pid: int, decision: str, reason: str, *,
             share: int | None, held: int, left: int) -> str:
        memory_share = "none" if share is None else str(share)
        return (f"build parallelism time=2026-12-14T10:{moment}.000+00:00 step={step!r} pid={pid} mode=measured "
                "affinity_cpus=16 quota_cpus=unlimited usable_cpus=16 busy_cpus=8.00 idle_cpus=8.00 "
                f"available_memory_bytes={30 * GIB} memory_psi_some_avg10=0.0 "
                f"memory_share_bytes={memory_share} shares_held={held} memory_left_bytes={left} "
                f"active_steps=2 step_limit=none cargo_jobs=8 decision={decision} reason={reason!r}")

    def test_the_summary_counts_starts_shares_waits_and_the_longest_waits(self) -> None:
        library, all_targets = sizing.LIBRARY_SHARE_BYTES, sizing.ALL_TARGETS_SHARE_BYTES
        server, loom = "ordinary-server/nervix-server", "loom-2/nervix-server"
        primitives = "foundation/nervix-primitives"
        record = "\n".join((
            self.line("00:00", server, 11, "start", "first active step", share=all_targets, held=0, left=30 * GIB),
            self.line("00:05", loom, 12, "wait", "memory share does not fit", share=library, held=2, left=5 * GIB),
            self.line("00:15", loom, 12, "wait", "memory share does not fit", share=library, held=2, left=5 * GIB),
            "    Checking nervix-primitives v0.1.0",
            self.line("00:35", loom, 12, "start", "CPU and memory available", share=library, held=1, left=8 * GIB),
            self.line("00:36", primitives, 13, "start", "CPU and memory available", share=None, held=2, left=2 * GIB),
        ))
        summary = sizing.summarize(record)
        self.assertIn("| Started | 3 |\n| Started holding a memory share | 2 (1 of 7.0 GiB, 1 of 11.0 GiB) |\n"
                      "| Waited before starting | 1 |\n| Most memory shares held at a start | 2 |\n"
                      "| Least memory left at a start, after the held shares' growth | 2.0 GiB |\n", summary)
        self.assertIn("| memory share does not fit | 2 |", summary)
        self.assertIn(f"| {loom} | 7.0 GiB | 30 s | CPU and memory available |", summary)

    def test_a_written_decision_reads_back_whole(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        run = Path(directory.name)
        (run / sizing.DECISIONS_FILE).touch()
        readings = sizing.Readings(16, 16, None, True, 12.5, 20 * GIB, 0.5)
        held = (sizing.HeldShare("ordinary-server/nervix-server", sizing.ALL_TARGETS_SHARE_BYTES, 4 * GIB),)
        decision = sizing.Decision(False, "12", None, "memory share does not fit")
        step = "cargo check (o'brien)"
        sizing.report(step, sizing.Mode.MEASURED, readings, decision, run, cargo=True, active=3,
                      share=sizing.LIBRARY_SHARE_BYTES, held=held)
        (line,) = (run / sizing.DECISIONS_FILE).read_text(encoding="utf-8").splitlines()
        recorded = sizing.recorded_decision(line)
        assert recorded is not None, line
        self.assertEqual(recorded, sizing.RecordedDecision(
            recorded.time, step, str(os.getpid()), False, "memory share does not fit",
            sizing.LIBRARY_SHARE_BYTES, 1, 13 * GIB))

    def test_a_summary_without_shares_or_waits_and_lines_that_are_not_decisions(self) -> None:
        line = self.line("00:00", "foundation/nervix-primitives", 13, "start", "first active step",
                         share=None, held=0, left=30 * GIB)
        summary = sizing.summarize(line)
        self.assertIn("| Started holding a memory share | 0 |\n| Waited before starting | 0 |\n", summary)
        self.assertNotIn("| Wait reported |", summary)
        self.assertNotIn("| Step that waited longest |", summary)
        for broken in (line.replace(" reason='first active step'", ""), line.replace("10:00:00.000", "noon"),
                       line.replace("step='foundation/nervix-primitives'", "step=42"),
                       line.replace("step='foundation/nervix-primitives'", "step='unterminated")):
            with self.subTest(broken=broken):
                self.assertIsNone(sizing.recorded_decision(broken))

    def test_a_summary_of_waits_alone_or_of_starts_without_memory_readings(self) -> None:
        # A job stopped while every step waited, or a machine without memory readings.
        waiting = self.line("00:00", "ordinary-server/nervix-server", 11, "wait", "memory share does not fit",
                            share=sizing.ALL_TARGETS_SHARE_BYTES, held=1, left=3 * GIB)
        summary = sizing.summarize(waiting)
        self.assertIn("| Started | 0 |\n| Started holding a memory share | 0 |\n| Waited before starting | 0 |\n\n",
                      summary)
        self.assertIn("| memory share does not fit | 1 |", summary)
        unmeasured = (waiting.replace("decision=wait", "decision=start")
                      .replace(f"memory_left_bytes={3 * GIB}", "memory_left_bytes=unavailable"))
        summary = sizing.summarize(unmeasured)
        self.assertTrue(summary.endswith("| Waited before starting | 0 |\n"
                                         "| Most memory shares held at a start | 1 |\n"), summary)

    def test_a_record_without_a_decision_says_so(self) -> None:
        self.assertEqual(sizing.summarize("    Checking nervix v0.1.0\n"),
                         "## Build parallelism\n\nNo step decision was recorded.\n")
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        output = io.StringIO()
        with redirect_stdout(output):
            self.assertEqual(sizing.main(["summary", str(Path(directory.name) / "missing.log")]), 0)
        self.assertIn("No step decision was recorded.", output.getvalue())


if __name__ == "__main__":
    unittest.main()
