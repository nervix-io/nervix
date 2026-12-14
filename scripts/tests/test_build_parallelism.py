"""Qualify build sizing, machine readings and the run's live step leases."""

from __future__ import annotations

from contextlib import redirect_stderr
from dataclasses import replace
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
                    redirect_stderr(io.StringIO()) as output:
                os.environ.pop(sizing.RUN_ENV, None)
                self.assertEqual(sizing.size_runner("scenarios"), sizing.RunnerSize(9, 24))
            line = output.getvalue()
            self.assertIn("step='scenarios' mode=measured", line)
            self.assertIn("active_steps=unavailable step_limit=none cargo_jobs=n/a runner_cpus=9 "
                          "decision=start reason='idle CPUs'", line)
            log = Path(directory) / sizing.DECISIONS_FILE
            log.touch()
            with patch.dict(os.environ, {sizing.MODE_ENV: "full", sizing.RUN_ENV: directory}), \
                    redirect_stderr(io.StringIO()) as output:
                self.assertEqual(sizing.size_runner("typed ratchet"), sizing.RunnerSize(24, 24))
            self.assertEqual(output.getvalue(), "")
            self.assertIn("step='typed ratchet' mode=full", log.read_text())
            self.assertIn("runner_cpus=24 decision=start reason='full mode'", log.read_text())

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
            self.assertEqual(answer.getvalue(), "cpus=11 usable_cpus=24\n")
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
                         f"cpus={max(1, usable // sizing.CAUTIOUS_CPU_DIVISOR)} usable_cpus={usable}\n")
        self.assertIn("step='scenarios' mode=cautious", result.stderr)

    def test_a_runner_refuses_an_invalid_mode_before_starting(self) -> None:
        started = self.target / "started"
        for operation in (["cpus", "scenarios"],
                          ["runner", "unit tests", "--", "touch", str(started)]):
            with self.subTest(operation=operation[0]):
                result = subprocess.run([*self.command, *operation],
                                        env=self.runner_environment(**{sizing.MODE_ENV: "fast"}),
                                        capture_output=True, text=True, timeout=5)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(result.stdout, "")
                self.assertIn("measured, full, cautious", result.stderr)
        self.assertFalse(started.exists())

    def test_waiting_step_reads_again_before_starting_and_a_failed_launch_releases_its_lease(self) -> None:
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


if __name__ == "__main__":
    unittest.main()
