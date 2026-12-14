#!/usr/bin/env python3
"""Size validation and lint steps, and the test runners, from current host capacity."""

from __future__ import annotations

import argparse
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import StrEnum
import fcntl
import math
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
from typing import NoReturn


MODE_ENV = "NERVIX_PARALLELISM"
RUN_ENV = "NERVIX_PARALLELISM_RUN"
RECIPE_JOBS_ENV = "NERVIX_PARALLELISM_RECIPE_JOBS"
INTERPRETER_ENV = "NERVIX_PARALLELISM_PYTHON"
CARGO_JOBS_ENV = "CARGO_BUILD_JOBS"
# A runner started through `runner` reads the CPUs granted to it here. libtest reads its own
# thread count, which stays an explicit override when the caller already set it.
RUNNER_CPUS_ENV = "NERVIX_PARALLELISM_CPUS"
TEST_THREADS_ENV = "RUST_TEST_THREADS"

# These defaults change build parallelism globally. Changes need the agreement described in
# AGENTS.md. Cautious reserves a single step and a quarter of the available compiler slots.
CAUTIOUS_STEPS = 1
CAUTIOUS_CPU_DIVISOR = 4
# Admit another measured step once there is room for at least one whole compiler job.
MINIMUM_IDLE_CPUS = 1
# Keep headroom equal to two of kache's minimum 512 MiB slots, what it charges a first-time link.
# kache still weighs individual compiles and links. Match its Linux PSI warning threshold.
MEMORY_FLOOR_BYTES = 1024**3
MEMORY_PRESSURE_WARNING = 10.0

# Two nominal /proc/stat ticks on Linux's common USER_HZ=100, plus scheduling margin.
CPU_SAMPLE_SECONDS = 0.025
WAIT_SAMPLE_SECONDS = 0.25
WAIT_REPORT_SECONDS = 10.0
OUTPUT_POLL_SECONDS = 0.1
DECISIONS_FILE = "decisions.log"
UNAVAILABLE = "unavailable"


class Mode(StrEnum):
    MEASURED = "measured"
    FULL = "full"
    CAUTIOUS = "cautious"


def mode_from_environment() -> Mode:
    provided = os.environ.get(MODE_ENV, Mode.MEASURED)
    try:
        return Mode(provided)
    except ValueError:
        modes = ", ".join(Mode)
        raise ValueError(f"{MODE_ENV}={provided!r}; choose {modes}") from None


@dataclass(frozen=True)
class Readings:
    affinity_cpus: int | None
    detected_cpus: int
    quota_cpus: int | None
    quota_available: bool
    idle_cpus: float | None
    available_memory: int | None
    memory_pressure: float | None

    @property
    def usable_cpus(self) -> int:
        count = self.affinity_cpus or self.detected_cpus
        if self.quota_cpus is not None:
            count = min(count, self.quota_cpus)
        return count


@dataclass(frozen=True)
class Decision:
    start: bool
    compiler_jobs: str
    step_limit: int | None
    reason: str


@dataclass(frozen=True)
class CpuGrant:
    cpus: int
    reason: str


def grant_cpus(mode: Mode, readings: Readings) -> CpuGrant:
    """The CPUs a step or a test runner may use now, from the mode and the readings alone."""
    cpu_capacity_known = readings.affinity_cpus is not None and readings.quota_available
    usable = readings.usable_cpus
    if mode == Mode.FULL and cpu_capacity_known:
        return CpuGrant(usable, "full mode")
    if mode == Mode.MEASURED and cpu_capacity_known and readings.idle_cpus is not None:
        return CpuGrant(max(1, math.floor(min(usable, readings.idle_cpus))), "idle CPUs")
    reason = "cautious mode" if mode == Mode.CAUTIOUS else "readings unavailable"
    return CpuGrant(max(1, usable // CAUTIOUS_CPU_DIVISOR), reason)


def decide(mode: Mode, readings: Readings, active_steps: int, *,
           recipe_jobs: int | None = None, cargo_override: str | None = None) -> Decision:
    """Decide one step and one Cargo job limit using only observations and overrides."""
    cpu_capacity_known = readings.affinity_cpus is not None and readings.quota_available
    usable = readings.usable_cpus
    idle = None
    if readings.idle_cpus is not None:
        idle = math.floor(min(usable, readings.idle_cpus))

    if cargo_override is not None:
        jobs = cargo_override
    else:
        jobs = str(grant_cpus(mode, readings).cpus)

    if recipe_jobs is not None:
        # The just scheduler already holds the explicit slot until this recipe finishes.
        return Decision(True, jobs, recipe_jobs, "explicit recipe jobs")
    if mode == Mode.FULL:
        return Decision(True, jobs, None, "full mode")
    if mode == Mode.CAUTIOUS:
        return Decision(active_steps < CAUTIOUS_STEPS, jobs, CAUTIOUS_STEPS, "cautious mode")
    if (not cpu_capacity_known or idle is None or readings.available_memory is None
            or readings.memory_pressure is None):
        return Decision(active_steps < CAUTIOUS_STEPS, jobs, CAUTIOUS_STEPS, "readings unavailable")
    if active_steps == 0:
        return Decision(True, jobs, None, "first active step")
    if idle < MINIMUM_IDLE_CPUS:
        return Decision(False, jobs, None, "no idle CPU")
    if readings.available_memory <= MEMORY_FLOOR_BYTES:
        return Decision(False, jobs, None, "low available memory")
    if readings.memory_pressure >= MEMORY_PRESSURE_WARNING:
        return Decision(False, jobs, None, "memory pressure")
    # Idle CPUs already account for the running steps, including builds using one CPU to finish.
    return Decision(True, jobs, None, "CPU and memory available")


def read_text(path: Path) -> str | None:
    try:
        return path.read_text(encoding="ascii")
    except (OSError, UnicodeError):
        return None


def unsigned(text: str) -> int | None:
    if not text.isascii() or not text.isdecimal() or len(text) > 20:
        return None
    return int(text)


def cgroup_levels(proc: Path, hierarchy: Path) -> tuple[Path, ...] | None:
    membership = read_text(proc / "self/cgroup")
    if membership is None or not (hierarchy / "cgroup.controllers").is_file():
        return None
    for line in membership.splitlines():
        if not line.startswith("0::/"):
            continue
        group = Path(line[3:].lstrip("/"))
        if ".." in group.parts:
            return None
        level = hierarchy / group
        if not level.is_dir():
            return None
        return (level, *(parent for parent in level.parents if parent.is_relative_to(hierarchy)))
    return None


def limit_text(path: Path, unlimited: str) -> str | None:
    try:
        return path.read_text(encoding="ascii").strip()
    except FileNotFoundError:
        # A level without this controller inherits its parent's limit. A disappearing level is a
        # failed reading. The actual hierarchy root has no limits of its own.
        return unlimited if path.parent.is_dir() else None
    except (OSError, UnicodeError):
        return None


@dataclass(frozen=True)
class CpuQuota:
    group: Path
    quota: int
    period: int

    @property
    def slots(self) -> int:
        return (self.quota + self.period - 1) // self.period


def cpu_quotas(levels: tuple[Path, ...] | None) -> tuple[CpuQuota, ...] | None:
    if levels is None:
        return None
    quotas = []
    for level in levels:
        limit = limit_text(level / "cpu.max", "max 100000")
        if limit is None:
            return None
        fields = limit.split()
        if len(fields) != 2:
            return None
        quota, period_text = fields
        period = unsigned(period_text)
        if not period:
            return None
        if quota != "max":
            bandwidth = unsigned(quota)
            if not bandwidth:
                return None
            quotas.append(CpuQuota(level, bandwidth, period))
    return tuple(quotas)


def available_memory(proc: Path, levels: tuple[Path, ...] | None) -> int | None:
    meminfo = read_text(proc / "meminfo")
    if meminfo is None or levels is None:
        return None
    available = None
    for line in meminfo.splitlines():
        key, _, value = line.partition(":")
        if key == "MemAvailable":
            fields = value.split()
            if len(fields) == 2 and fields[1] == "kB":
                kib = unsigned(fields[0])
                if kib is not None:
                    available = kib * 1024
            break
    if available is None:
        return None
    # Match the ratchet's host_memory.rs: cgroup headroom includes reclaimable inactive file
    # pages and cannot exceed the limit. A namespaced mount may expose a limited level as root.
    for level in levels:
        maximum = limit_text(level / "memory.max", "max")
        if maximum == "max":
            continue
        limit = unsigned(maximum) if maximum is not None else None
        current = read_text(level / "memory.current")
        usage = unsigned(current.strip()) if current is not None else None
        stats = read_text(level / "memory.stat")
        if limit is None or usage is None or stats is None:
            return None
        inactive_file = named_counter(stats, "inactive_file") or 0
        headroom = min(limit, max(0, limit - usage + inactive_file))
        available = min(available, headroom)
    return available


def named_counter(text: str, key: str) -> int | None:
    for line in text.splitlines():
        name, _, value = line.partition(" ")
        if name == key:
            return unsigned(value)
    return None


def memory_pressure(proc: Path) -> float | None:
    text = read_text(proc / "pressure/memory")
    if text is not None:
        for line in text.splitlines():
            fields = line.split()
            if not fields or fields[0] != "some":
                continue
            for field in fields[1:]:
                if field.startswith("avg10="):
                    try:
                        pressure = float(field.removeprefix("avg10="))
                    except ValueError:
                        return None
                    return pressure if 0 <= pressure <= 100 else None
    return None


@dataclass(frozen=True)
class CpuTime:
    busy: int
    idle: int
    io_wait: int


def cpu_times(text: str | None, affinity: set[int]) -> dict[int, CpuTime] | None:
    if text is None:
        return None
    cpus = {}
    for line in text.splitlines():
        fields = line.split()
        if not fields or not fields[0].startswith("cpu"):
            continue
        cpu = unsigned(fields[0].removeprefix("cpu"))
        if cpu not in affinity:
            continue
        try:
            user, nice, system, idle, io_wait, irq, soft_irq, steal = map(int, fields[1:9])
        except ValueError:
            return None
        # Guest time is already counted as user/nice time. Steal time is unavailable to the run.
        if min(user, nice, system, idle, io_wait, irq, soft_irq, steal) < 0:
            return None
        cpus[cpu] = CpuTime(user + nice + system + irq + soft_irq + steal, idle, io_wait)
    return cpus if cpus.keys() == affinity else None


def idle_cpu_count(first: dict[int, CpuTime] | None, last: dict[int, CpuTime] | None) -> float | None:
    if not first or not last or first.keys() != last.keys():
        return None
    idle_cpus = 0.0
    observed_ticks = False
    for cpu, before in first.items():
        after = last[cpu]
        busy = after.busy - before.busy
        idle = after.idle - before.idle
        if busy < 0 or idle < 0:
            return None
        # Linux may decrease iowait. Only a positive delta counts towards schedulable idle time.
        idle += max(0, after.io_wait - before.io_wait)
        ticks = busy + idle
        # Tickless CPUs can report no change during a short sample. Give those CPUs no idle
        # credit and use the rest of the sample if there was any measured CPU time.
        if ticks > 0:
            observed_ticks = True
            idle_cpus += idle / ticks
    return idle_cpus if observed_ticks else None


def quota_usage(quota: CpuQuota) -> int | None:
    text = read_text(quota.group / "cpu.stat")
    return named_counter(text, "usage_usec") if text is not None else None


def sample_idle(proc: Path, affinity: set[int], quotas: tuple[CpuQuota, ...]) -> float | None:
    start = time.monotonic_ns()
    first = cpu_times(read_text(proc / "stat"), affinity)
    if first is None:
        return None
    usage = [quota_usage(quota) for quota in quotas]
    time.sleep(CPU_SAMPLE_SECONDS)
    last = cpu_times(read_text(proc / "stat"), affinity)
    idle = idle_cpu_count(first, last)
    if idle is None:
        return None
    elapsed_usec = (time.monotonic_ns() - start) / 1000
    for quota, before in zip(quotas, usage, strict=True):
        after = quota_usage(quota)
        if before is None or after is None or after < before:
            return None
        occupied = (after - before) / elapsed_usec
        idle = min(idle, max(0.0, quota.quota / quota.period - occupied))
    return idle


def read_machine(proc: Path = Path("/proc"), hierarchy: Path = Path("/sys/fs/cgroup")) -> Readings:
    try:
        affinity = os.sched_getaffinity(0)
    except (AttributeError, OSError):
        affinity = None
    levels = cgroup_levels(proc, hierarchy)
    quotas = cpu_quotas(levels)
    idle = sample_idle(proc, affinity, quotas) if affinity and quotas is not None else None
    return Readings(
        affinity_cpus=len(affinity) if affinity else None,
        detected_cpus=os.cpu_count() or 1,
        quota_cpus=min((quota.slots for quota in quotas), default=None) if quotas else None,
        quota_available=quotas is not None,
        idle_cpus=idle,
        available_memory=available_memory(proc, levels),
        memory_pressure=memory_pressure(proc),
    )


def report(step: str, mode: Mode, readings: Readings, decision: Decision,
           directory: Path | None, *, cargo: bool, active: int | None = None,
           runner_cpus: int | None = None) -> None:
    def show(value: int | float | None) -> str:
        return UNAVAILABLE if value is None else str(value)

    quota = "unlimited"
    if not readings.quota_available:
        quota = UNAVAILABLE
    elif readings.quota_cpus is not None:
        quota = str(readings.quota_cpus)
    busy = idle = UNAVAILABLE
    if readings.idle_cpus is not None:
        effective_idle = min(readings.idle_cpus, readings.usable_cpus)
        idle = f"{effective_idle:.2f}"
        busy = f"{readings.usable_cpus - effective_idle:.2f}"
    action = "start" if decision.start else "wait"
    step_limit = "none" if decision.step_limit is None else str(decision.step_limit)
    now = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
    line = (f"build parallelism time={now} step={step!r} mode={mode} "
            f"affinity_cpus={show(readings.affinity_cpus)} quota_cpus={quota} "
            f"usable_cpus={readings.usable_cpus} busy_cpus={busy} idle_cpus={idle} "
            f"available_memory_bytes={show(readings.available_memory)} "
            f"memory_psi_some_avg10={show(readings.memory_pressure)} "
            f"active_steps={show(active)} step_limit={step_limit} "
            f"cargo_jobs={decision.compiler_jobs if cargo else 'n/a'} "
            f"runner_cpus={'n/a' if runner_cpus is None else runner_cpus} "
            f"decision={action} reason={decision.reason!r}")
    if directory is not None:
        # Shell substitutions and Python callers capture Cargo's output. Write to the run's
        # separate stream so their output keeps its original format and decisions stay visible.
        decision_log = directory / DECISIONS_FILE
        if decision_log.is_file():
            with decision_log.open("ab", buffering=0) as output:
                output.write((line + "\n").encode())
            return
    print(line, file=sys.stderr, flush=True)


def count_live_steps(directory: Path) -> int:
    active = 0
    for path in directory.glob("active-*.lock"):
        with path.open("rb") as lease:
            try:
                fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                active += 1
            else:
                path.unlink()
    return active


@contextmanager
def admit(step: str, mode: Mode, directory: Path | None, recipe_jobs: int | None,
          cargo_override: str | None, *, cargo: bool) -> Iterator[Decision]:
    if directory is None or recipe_jobs is not None or mode == Mode.FULL:
        readings = read_machine()
        decision = decide(mode, readings, 0, recipe_jobs=recipe_jobs, cargo_override=cargo_override)
        report(step, mode, readings, decision, directory, cargo=cargo)
        yield decision
        return

    next_report = 0.0
    descriptor = None
    try:
        with (directory / "admission.lock").open("ab") as lock:
            while True:
                fcntl.flock(lock, fcntl.LOCK_EX)
                active = count_live_steps(directory)
                readings = read_machine()
                decision = decide(mode, readings, active, cargo_override=cargo_override)
                if decision.start:
                    # The launcher owns the lease. The kernel releases it when the launcher
                    # exits, including after SIGKILL. The next admission removes the file.
                    descriptor, _ = tempfile.mkstemp(prefix="active-", suffix=".lock", dir=directory)
                    fcntl.flock(descriptor, fcntl.LOCK_EX)
                fcntl.flock(lock, fcntl.LOCK_UN)

                now = time.monotonic()
                if decision.start or now >= next_report:
                    report(step, mode, readings, decision, directory, cargo=cargo, active=active)
                    next_report = now + WAIT_REPORT_SECONDS
                if decision.start:
                    break
                time.sleep(WAIT_SAMPLE_SECONDS)
        yield decision
    finally:
        # If launching failed, fall through with the original allocation available to waiters.
        if descriptor is not None:
            os.close(descriptor)


def cargo_job_override(arguments: list[str], inherited: str | None) -> str | None:
    override = inherited
    for index, argument in enumerate(arguments):
        if argument == "--":
            break
        if argument in ("-j", "--jobs") and index + 1 < len(arguments):
            override = arguments[index + 1]
        elif argument.startswith("--jobs="):
            override = argument.removeprefix("--jobs=")
        elif argument.startswith("-j") and len(argument) > 2:
            override = argument.removeprefix("-j").removeprefix("=")
    return override


def remove_run_shim(path: str, directory: str | None) -> str:
    if not directory:
        return path
    return os.pathsep.join(part for part in path.split(os.pathsep) if part != directory)


def cargo_step_name(arguments: list[str]) -> str:
    cargo_arguments = arguments[1:] if arguments and arguments[0].startswith("+") else arguments
    operation = cargo_arguments[0] if cargo_arguments else ""
    return f"cargo {operation} ({Path.cwd().name})"


@contextmanager
def prepare_command(name: str, arguments: list[str], *,
                    cargo: bool) -> Iterator[tuple[list[str], dict[str, str], bool]]:
    """Keep a step's lease while the caller runs its prepared command."""
    environment = dict(os.environ)
    directory_text = environment.get(RUN_ENV)
    directory = Path(directory_text) if directory_text else None
    override = None
    if cargo:
        path = remove_run_shim(environment.get("PATH", os.defpath), directory_text)
        environment["PATH"] = path
        executable = shutil.which("cargo", path=path)
        if executable is None:
            raise FileNotFoundError("cargo executable not found on PATH")
        override = cargo_job_override(arguments, environment.get(CARGO_JOBS_ENV))
        arguments = [executable, *arguments]
        if "NERVIX_LINT_ADMISSION" in environment:
            # These analysis invocations belong to the ratchet's existing configuration runner
            # and memory-admission queue, independently of the builds of the ratchet tools.
            yield arguments, environment, False
            return

    if not cargo and directory is None:
        yield arguments, environment, False
        return
    mode = mode_from_environment()
    recipe_setting = environment.get(RECIPE_JOBS_ENV)
    recipe_jobs = int(recipe_setting) if recipe_setting else None
    with admit(name, mode, directory, recipe_jobs, override, cargo=cargo) as decision:
        if cargo and override is None:
            environment[CARGO_JOBS_ENV] = decision.compiler_jobs
        leased = directory is not None and recipe_jobs is None and mode != Mode.FULL
        yield arguments, environment, leased


def step_command(name: str, arguments: list[str], *, cargo: bool) -> int:
    with prepare_command(name, arguments, cargo=cargo) as (command, environment, leased):
        if not leased:
            os.execvpe(command[0], command, environment)
        # Close descriptors in the child so a helper that stays alive after Cargo exits cannot
        # retain the step's lease.
        return subprocess.run(command, env=environment, close_fds=True, check=False).returncode


@dataclass(frozen=True)
class RunnerSize:
    """What a test runner may start: the CPUs granted to it and the CPUs the process may use."""

    cpus: int
    usable_cpus: int


def size_runner(name: str) -> RunnerSize:
    """Measure right before a test runner starts and report the CPUs it may use.

    The runner turns the grant into its own count with a property it declares beside itself, such
    as scenarios per CPU, and keeps its own explicit override. It always starts: nothing waits for
    a test runner's lease, and its decision only sizes it.
    """
    mode = mode_from_environment()
    readings = read_machine()
    grant = grant_cpus(mode, readings)
    directory = os.environ.get(RUN_ENV)
    report(name, mode, readings, Decision(True, str(grant.cpus), None, grant.reason),
           Path(directory) if directory else None, cargo=False, runner_cpus=grant.cpus)
    return RunnerSize(grant.cpus, readings.usable_cpus)


def runner_command(name: str, arguments: list[str]) -> NoReturn:
    """Start a test runner with the CPUs granted to it, and libtest's threads unless already set."""
    size = size_runner(name)
    environment = dict(os.environ)
    environment[RUNNER_CPUS_ENV] = str(size.cpus)
    if not environment.get(TEST_THREADS_ENV):
        environment[TEST_THREADS_ENV] = str(size.cpus)
    os.execvpe(arguments[0], arguments, environment)


def run_command(target: Path, jobs: str, arguments: list[str]) -> int:
    mode = mode_from_environment()
    if jobs and (unsigned(jobs) is None or int(jobs) == 0):
        raise ValueError(f"recipe jobs must be a positive integer, got {jobs!r}")
    target.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="build-steps-", dir=target.resolve()) as directory:
        state = Path(directory)
        # Resolve the interpreter once, including when the caller uses a version manager.
        # Nested recipes and the Cargo shim can reuse it without another interpreter lookup.
        interpreter = sys.executable or "python3"
        script = Path(__file__).resolve()
        shim = state / "cargo"
        shim.write_text(f'#!/bin/sh\nexec {shlex.quote(interpreter)} {shlex.quote(str(script))} '
                        'cargo-shim "$@"\n', encoding="utf-8")
        shim.chmod(0o700)
        decision_log = state / DECISIONS_FILE
        decision_log.touch()
        environment = dict(os.environ)
        path = remove_run_shim(environment.get("PATH", os.defpath), environment.get(RUN_ENV))
        environment[MODE_ENV] = mode
        environment[RUN_ENV] = directory
        environment[RECIPE_JOBS_ENV] = jobs
        environment[INTERPRETER_ENV] = interpreter
        environment["PATH"] = directory + os.pathsep + path
        with decision_log.open(encoding="utf-8") as output, subprocess.Popen(arguments, env=environment) as child:
            while True:
                sys.stderr.write(output.read())
                sys.stderr.flush()
                try:
                    status = child.wait(OUTPUT_POLL_SECONDS)
                except subprocess.TimeoutExpired:
                    continue
                sys.stderr.write(output.read())
                sys.stderr.flush()
                return status


def main(arguments: list[str]) -> int:
    if arguments[:1] == ["cargo-shim"]:
        arguments = arguments[1:]
        return step_command(cargo_step_name(arguments), arguments, cargo=True)

    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="operation", required=True)
    run = commands.add_parser("run", help="start a validation invocation")
    run.add_argument("--target-dir", type=Path, required=True)
    run.add_argument("--recipe-jobs", required=True)
    run.add_argument("command", nargs=argparse.REMAINDER)
    cpus = commands.add_parser("cpus", help="print the CPUs a test runner may use now")
    cpus.add_argument("name")
    for operation in ("step", "cargo", "runner"):
        command = commands.add_parser(operation)
        command.add_argument("name")
        command.add_argument("command", nargs=argparse.REMAINDER)
    parsed = parser.parse_args(arguments)
    if parsed.operation == "cpus":
        size = size_runner(parsed.name)
        print(f"cpus={size.cpus} usable_cpus={size.usable_cpus}", flush=True)
        return 0
    remaining = parsed.command
    if remaining and remaining[0] == "--":
        remaining = remaining[1:]
    if not remaining:
        parser.error("a command must follow --")
    if parsed.operation == "run":
        return run_command(parsed.target_dir, parsed.recipe_jobs, remaining)
    if parsed.operation == "runner":
        return runner_command(parsed.name, remaining)
    return step_command(parsed.name, remaining, cargo=parsed.operation == "cargo")


if __name__ == "__main__":
    try:
        status = main(sys.argv[1:])
        sys.exit(status if status >= 0 else 128 - status)
    except (OSError, ValueError) as error:
        sys.exit(f"build parallelism: {error}")
