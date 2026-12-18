#!/usr/bin/env python3
"""Size validation and lint steps, and the test runners, from current host capacity."""

from __future__ import annotations

import argparse
import ast
from collections import Counter
from collections.abc import Iterator
from contextlib import AbstractContextManager, ExitStack, contextmanager, nullcontext
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from enum import StrEnum
import fcntl
import math
import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
import tomllib
from typing import NoReturn


MODE_ENV = "NERVIX_PARALLELISM"
RUN_ENV = "NERVIX_PARALLELISM_RUN"
RECIPE_JOBS_ENV = "NERVIX_PARALLELISM_RECIPE_JOBS"
INTERPRETER_ENV = "NERVIX_PARALLELISM_PYTHON"
# An absolute file every decision line is also appended to as it is made, inside a run or outside
# one, such as a CI job's retained record.
RECORD_ENV = "NERVIX_PARALLELISM_RECORD"
CARGO_JOBS_ENV = "CARGO_BUILD_JOBS"
# The Cargo commands that compile the packages they select, aliases included.
COMPILING_OPERATIONS = frozenset({"b", "bench", "build", "c", "check", "clippy", "d", "doc", "fix",
                                  "r", "run", "rustc", "rustdoc", "t", "test"})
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
# A running test runner adds at most one CPU for each answer, so the load its new work brings shows
# in the next reading before it adds more. Beside just validate, one answer that added nine CPUs
# took a scenario run from 33 slots to 48 at once and overloaded the host (Decision 6 of Build
# Parallelism 05, 2026-12-15).
GROWTH_CPUS_PER_ANSWER = 1
MEMORY_PRESSURE_WARNING = 10.0
# A step whose Cargo command compiles the server holds a share of memory from its start to its end,
# and another step starts only where its own share, or the floor above, fits beside the growth the
# held shares may still take. kache weighs a compilation by the peak memory it last measured for
# that crate name on the same machine: a fresh CI runner has measured nothing, and the server's
# small binary target overwrites what its library measured, so kache let up to six checks of the
# server start together and the 32 GB runner ran out of memory in Check 48887704333. Measured on
# 2026-12-14 with the server recompiling, as a tested merge makes it on nearly every Check run: a
# step that checks all of the server's targets peaked at 10.80 GiB, its library and its test build
# side by side, and a step that checks only the library or one test target at 6.32 GiB, the test
# build. Each share is the smallest whole GiB above its peak. nervix-scenarios is the one package
# that depends on nervix-server.
SERVER_PACKAGES = frozenset({"nervix-server", "nervix-scenarios"})
ALL_TARGETS_SHARE_BYTES = 11 * 1024**3
LIBRARY_SHARE_BYTES = 7 * 1024**3

# Two nominal /proc/stat ticks on Linux's common USER_HZ=100, plus scheduling margin.
CPU_SAMPLE_SECONDS = 0.025
# A running test runner's growth question reads the CPUs idle over a whole second. A 25 ms reading
# kept finding an idle CPU beside validation's steps, which start and finish in bursts, while the
# scenarios the runner had just added had not yet loaded the CPUs (Decision 9 of Build
# Parallelism 05, 2026-12-17).
GROWTH_SAMPLE_SECONDS = 1.0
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


@dataclass(frozen=True)
class HeldShare:
    """A memory share a running step holds on the host, and what its processes hold now."""

    step: str
    share: int
    resident: int | None

    @property
    def growth(self) -> int:
        """What the share may still take: all of it when its processes cannot be read."""
        return max(0, self.share - (self.resident or 0))


def memory_left(readings: Readings, held: tuple[HeldShare, ...]) -> int | None:
    """The memory available once every held share has grown to its size."""
    if readings.available_memory is None:
        return None
    return readings.available_memory - sum(share.growth for share in held)


def lacks_room(idle: int, left: int, readings: Readings) -> str | None:
    """Why the machine has no room for more measured work now, or None when it has.

    These checks admit another measured step beside running ones and let a running test runner
    grow: an idle CPU, memory above the floor once held shares have grown, and no memory pressure.
    """
    if idle < MINIMUM_IDLE_CPUS:
        return "no idle CPU"
    if left <= MEMORY_FLOOR_BYTES:
        return "low available memory"
    # A kernel without pressure stall information, as on Blacksmith's runners, leaves the step to
    # its CPUs, memory and share (the human's decision of 2026-12-14, Build Parallelism 04).
    if readings.memory_pressure is not None and readings.memory_pressure >= MEMORY_PRESSURE_WARNING:
        return "memory pressure"
    return None


def fitting_cpus(left: int, memory_per_cpu: int) -> int:
    """The CPUs whose declared memory fits in what is left above the floor."""
    return max(0, (left - MEMORY_FLOOR_BYTES) // memory_per_cpu)


def runner_grant(mode: Mode, readings: Readings, held: tuple[HeldShare, ...],
                 memory_per_cpu: int | None) -> CpuGrant:
    """The CPUs a test runner may use as it starts.

    A runner that declares the memory its work takes for each CPU gets, in measured mode, no more
    CPUs than that memory fits in above the floor and the growth of the shares held, and always one
    (Decision 6 of Build Parallelism 05). Full and cautious grants do not follow the load.
    """
    grant = grant_cpus(mode, readings)
    if mode != Mode.MEASURED or memory_per_cpu is None:
        return grant
    left = memory_left(readings, held)
    if left is None:
        return CpuGrant(max(1, readings.usable_cpus // CAUTIOUS_CPU_DIVISOR), "readings unavailable")
    fitting = fitting_cpus(left, memory_per_cpu)
    if fitting >= grant.cpus:
        return grant
    return CpuGrant(max(1, fitting), "memory for its CPUs")


def growth_grant(mode: Mode, readings: Readings, held: tuple[HeldShare, ...],
                 memory_per_cpu: int | None = None) -> CpuGrant:
    """The further CPUs a test runner that is already running may add now.

    Only a measured grant follows the load, so a runner in full or cautious mode keeps its first
    grant. A measured runner whose work waits may add a CPU idle beside it, as long as the checks
    that admit another measured step pass and the memory it declares for one more CPU fits
    (Decisions 5 and 6 of Build Parallelism 05).
    """
    if mode != Mode.MEASURED:
        return CpuGrant(0, f"{mode} mode keeps its first grant")
    cpu_capacity_known = readings.affinity_cpus is not None and readings.quota_available
    left = memory_left(readings, held)
    if not cpu_capacity_known or readings.idle_cpus is None or left is None:
        return CpuGrant(0, "readings unavailable")
    idle = math.floor(min(readings.usable_cpus, readings.idle_cpus))
    reason = lacks_room(idle, left, readings)
    if reason is not None:
        return CpuGrant(0, reason)
    if memory_per_cpu is not None and fitting_cpus(left, memory_per_cpu) < GROWTH_CPUS_PER_ANSWER:
        return CpuGrant(0, "memory for another CPU does not fit")
    return CpuGrant(min(idle, GROWTH_CPUS_PER_ANSWER), "idle CPUs")


def decide(mode: Mode, readings: Readings, active_steps: int, *,
           recipe_jobs: int | None = None, cargo_override: str | None = None,
           share: int | None = None, held: tuple[HeldShare, ...] = ()) -> Decision:
    """Decide one step and one Cargo job limit using only observations, overrides and shares."""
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
    left = memory_left(readings, held)
    # A share starts beside held shares only where it fits; with none held it always may, so the
    # shares of a run, and of several runs on one host, always progress.
    share_fits = share is None or not held or (left is not None and left >= share)
    if mode == Mode.CAUTIOUS:
        if active_steps >= CAUTIOUS_STEPS:
            return Decision(False, jobs, CAUTIOUS_STEPS, "cautious mode")
        if not share_fits:
            return Decision(False, jobs, CAUTIOUS_STEPS, "memory share does not fit")
        return Decision(True, jobs, CAUTIOUS_STEPS, "cautious mode")
    if not cpu_capacity_known or idle is None or left is None:
        start = active_steps < CAUTIOUS_STEPS and share_fits
        return Decision(start, jobs, CAUTIOUS_STEPS, "readings unavailable")
    if active_steps == 0:
        if not share_fits:
            return Decision(False, jobs, None, "memory share does not fit")
        return Decision(True, jobs, None, "first active step")
    reason = lacks_room(idle, left, readings)
    if reason is not None:
        return Decision(False, jobs, None, reason)
    if share is not None and left < share:
        return Decision(False, jobs, None, "memory share does not fit")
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


def positive_bytes(text: str) -> int:
    """A positive byte count given on the command line, such as a runner's memory per CPU."""
    count = unsigned(text)
    if count is None or count == 0:
        raise argparse.ArgumentTypeError(f"expected a positive number of bytes, got {text!r}")
    return count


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


def sample_idle(proc: Path, affinity: set[int], quotas: tuple[CpuQuota, ...],
                seconds: float = CPU_SAMPLE_SECONDS) -> float | None:
    start = time.monotonic_ns()
    first = cpu_times(read_text(proc / "stat"), affinity)
    if first is None:
        return None
    usage = [quota_usage(quota) for quota in quotas]
    time.sleep(seconds)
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


def read_machine(proc: Path = Path("/proc"), hierarchy: Path = Path("/sys/fs/cgroup"), *,
                 sample_seconds: float = CPU_SAMPLE_SECONDS) -> Readings:
    try:
        affinity = os.sched_getaffinity(0)
    except (AttributeError, OSError):
        affinity = None
    levels = cgroup_levels(proc, hierarchy)
    quotas = cpu_quotas(levels)
    idle = sample_idle(proc, affinity, quotas, sample_seconds) if affinity and quotas is not None else None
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
           share: int | None = None, held: tuple[HeldShare, ...] = (),
           runner_cpus: int | None = None, runner_memory_per_cpu: int | None = None) -> None:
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
    memory_share = "none" if share is None else str(share)
    line = (f"build parallelism time={now} step={step!r} pid={os.getpid()} mode={mode} "
            f"affinity_cpus={show(readings.affinity_cpus)} quota_cpus={quota} "
            f"usable_cpus={readings.usable_cpus} busy_cpus={busy} idle_cpus={idle} "
            f"available_memory_bytes={show(readings.available_memory)} "
            f"memory_psi_some_avg10={show(readings.memory_pressure)} "
            f"memory_share_bytes={memory_share} shares_held={len(held)} "
            f"memory_left_bytes={show(memory_left(readings, held))} "
            f"runner_memory_per_cpu_bytes={'n/a' if runner_memory_per_cpu is None else runner_memory_per_cpu} "
            f"active_steps={show(active)} step_limit={step_limit} "
            f"cargo_jobs={decision.compiler_jobs if cargo else 'n/a'} "
            f"runner_cpus={'n/a' if runner_cpus is None else runner_cpus} "
            f"decision={action} reason={decision.reason!r}")
    record(line)
    if directory is not None:
        # Shell substitutions and Python callers capture Cargo's output. Write to the run's
        # separate stream so their output keeps its original format and decisions stay visible.
        decision_log = directory / DECISIONS_FILE
        if decision_log.is_file():
            with decision_log.open("ab", buffering=0) as output:
                output.write((line + "\n").encode())
            return
    print(line, file=sys.stderr, flush=True)


def record(line: str) -> None:
    """Append a decision line to the file NERVIX_PARALLELISM_RECORD names, when it names one."""
    path = os.environ.get(RECORD_ENV)
    if not path:
        return
    if not os.path.isabs(path):
        raise ValueError(f"{RECORD_ENV} must name an absolute file, got {path!r}")
    os.makedirs(os.path.dirname(path), exist_ok=True)
    # Steps decide side by side; one unbuffered append per line keeps each line whole.
    with open(path, "ab", buffering=0) as output:
        output.write((line + "\n").encode())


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
def run_lease(directory: Path) -> Iterator[None]:
    """Count a started step in its run until its command ends.

    The launcher owns the lease. The kernel releases it when the launcher exits, including after
    SIGKILL, and the run's next admission removes the file.
    """
    descriptor, _ = tempfile.mkstemp(prefix="active-", suffix=".lock", dir=directory)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX)
        yield
    finally:
        os.close(descriptor)


def shares_directory() -> Path:
    """Where the steps of every run of this user on the host hold their memory shares, as the
    typed ratchet's analyses share one admission queue per user and host."""
    return Path(tempfile.gettempdir()) / f"nervix-build-memory-{os.getuid()}"


def default_packages(directory: Path) -> frozenset[str] | None:
    """The packages a Cargo command run in `directory` compiles when it selects none: the package
    of the nearest manifest, none without a manifest, and None, every member, for a workspace
    root without a package of its own or a manifest that cannot be read."""
    for candidate in (directory, *directory.parents):
        manifest = candidate / "Cargo.toml"
        if not manifest.is_file():
            continue
        try:
            document = tomllib.loads(manifest.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, tomllib.TOMLDecodeError):
            return None
        package = document.get("package")
        name = package.get("name") if isinstance(package, dict) else None
        if isinstance(name, str):
            return frozenset({name})
        return None
    return frozenset()


def cargo_share(arguments: list[str], directory: Path) -> int | None:
    """The memory share of a Cargo command run in `directory`, or None when it compiles neither
    server package. Cargo's own selection decides: `--package`, `--workspace`, `--manifest-path`,
    or otherwise the working directory's package. `--all-targets` and `--tests` check the
    library and its test build side by side."""
    words = arguments[1:] if arguments and arguments[0].startswith("+") else arguments
    if not words or words[0] not in COMPILING_OPERATIONS:
        return None
    selected: set[str] = set()
    every_package = all_targets = False
    manifest_directory = directory
    options = iter(words[1:])
    for word in options:
        if word == "--":
            break
        if word in ("-p", "--package"):
            selected.add(next(options, ""))
        elif word == "--manifest-path":
            manifest_directory = (directory / next(options, "")).parent
        elif word.startswith("--package="):
            selected.add(word.removeprefix("--package="))
        elif word.startswith("--manifest-path="):
            manifest_directory = (directory / word.removeprefix("--manifest-path=")).parent
        elif word.startswith("-p"):
            selected.add(word.removeprefix("-p").removeprefix("="))
        elif word in ("--workspace", "--all"):
            every_package = True
        elif word in ("--all-targets", "--tests"):
            all_targets = True
    if not selected and not every_package:
        defaults = default_packages(manifest_directory)
        if defaults is None:
            every_package = True
        else:
            selected.update(defaults)
    # A package specification may add a version: name@version, or name:version.
    names = {re.split(r"[@:]", specification, maxsplit=1)[0] for specification in selected}
    if not every_package and names.isdisjoint(SERVER_PACKAGES):
        return None
    return ALL_TARGETS_SHARE_BYTES if all_targets else LIBRARY_SHARE_BYTES


def process_children(pid: int, proc: Path) -> list[int] | None:
    """A process's children from its threads' lists, or None when a list cannot be read."""
    try:
        threads = sorted((proc / str(pid) / "task").iterdir())
    except OSError:
        return None
    children: list[int] = []
    for thread in threads:
        text = read_text(thread / "children")
        if text is None:
            return None
        children.extend(int(child) for child in text.split() if child.isdecimal())
    return children


def parent_map(proc: Path) -> dict[int, list[int]]:
    """Every process's children, from the parent each process names in its stat line."""
    children: dict[int, list[int]] = {}
    for entry in proc.iterdir():
        if not entry.name.isdecimal():
            continue
        try:
            stat = (entry / "stat").read_bytes()
        except OSError:
            continue
        # The command name in parentheses may hold spaces; the parent follows the state.
        fields = stat.rpartition(b")")[2].split()
        if len(fields) < 2 or not fields[1].isdigit():
            continue
        children.setdefault(int(fields[1]), []).append(int(entry.name))
    return children


def tree_resident_bytes(root: int, proc: Path = Path("/proc")) -> int | None:
    """The resident memory of a process and its descendants, or None once the process has ended."""
    page_size = os.sysconf("SC_PAGESIZE")
    parents: dict[int, list[int]] | None = None
    total = 0
    pending = [root]
    seen: set[int] = set()
    while pending:
        pid = pending.pop()
        if pid in seen:
            continue
        seen.add(pid)
        statm = read_text(proc / str(pid) / "statm")
        fields = statm.split() if statm is not None else []
        resident = unsigned(fields[1]) if len(fields) > 1 else None
        if resident is None:
            if pid == root:
                return None
            continue
        total += resident * page_size
        children = process_children(pid, proc)
        if children is None:
            if parents is None:
                parents = parent_map(proc)
            children = parents.get(pid, [])
        pending.extend(children)
    return total


def held_shares(directory: Path, proc: Path = Path("/proc")) -> tuple[HeldShare, ...]:
    """The memory shares held on the host now. A lease its step no longer locks is removed."""
    held = []
    for path in sorted(directory.glob("share-*.lock")):
        try:
            with path.open("rb") as lease:
                try:
                    fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    text = lease.read().decode("utf-8", "replace")
                else:
                    path.unlink(missing_ok=True)
                    continue
        except FileNotFoundError:
            continue
        fields = text.rstrip("\n").split(" ", 2)
        if len(fields) != 3:
            continue
        holder, share = unsigned(fields[0]), unsigned(fields[1])
        if holder is None or share is None:
            continue
        held.append(HeldShare(fields[2], share, tree_resident_bytes(holder, proc)))
    return tuple(held)


@contextmanager
def hold_share(directory: Path, step: str, share: int) -> Iterator[None]:
    """Hold a step's memory share on the host until its command ends. The lease is written and
    locked under another name and then renamed, so a reader only ever finds it whole and held."""
    descriptor, pending = tempfile.mkstemp(prefix="pending-", suffix=".lock", dir=directory)
    pending_path = Path(pending)
    lease = pending_path.with_name("share-" + pending_path.name.removeprefix("pending-"))
    try:
        os.write(descriptor, f"{os.getpid()} {share} {step}\n".encode())
        fcntl.flock(descriptor, fcntl.LOCK_EX)
        os.rename(pending_path, lease)
        yield
    finally:
        lease.unlink(missing_ok=True)
        pending_path.unlink(missing_ok=True)
        os.close(descriptor)


@contextmanager
def host_admission(directory: Path) -> Iterator[None]:
    """Decide one step's share at a time on the host, so two runs never place their shares into
    the same memory."""
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (directory / "admission.lock").open("ab") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def share_decision(directory: Path, share: int | None) -> AbstractContextManager[None]:
    """What one decision holds: the host's admission when the step has a share to place."""
    if share is None:
        return nullcontext()
    return host_admission(directory)


@contextmanager
def admit(step: str, mode: Mode, directory: Path | None, recipe_jobs: int | None,
          cargo_override: str | None, *, cargo: bool, share: int | None = None) -> Iterator[Decision]:
    shares = shares_directory()
    with ExitStack() as holding:
        if directory is None or recipe_jobs is not None or mode == Mode.FULL:
            with share_decision(shares, share):
                readings = read_machine()
                held = held_shares(shares)
                decision = decide(mode, readings, 0, recipe_jobs=recipe_jobs, cargo_override=cargo_override,
                                  share=share, held=held)
                if not decision.start:
                    # A step outside a run waits for nothing, and the runs on the host count its share.
                    decision = replace(decision, start=True, reason="outside a run")
                if share is not None:
                    holding.enter_context(hold_share(shares, step, share))
            report(step, mode, readings, decision, directory, cargo=cargo, share=share, held=held)
            yield decision
            return

        next_report = 0.0
        with (directory / "admission.lock").open("ab") as lock:
            while True:
                fcntl.flock(lock, fcntl.LOCK_EX)
                with share_decision(shares, share):
                    active = count_live_steps(directory)
                    readings = read_machine()
                    held = held_shares(shares)
                    decision = decide(mode, readings, active, cargo_override=cargo_override,
                                      share=share, held=held)
                    if decision.start:
                        holding.enter_context(run_lease(directory))
                        if share is not None:
                            holding.enter_context(hold_share(shares, step, share))
                fcntl.flock(lock, fcntl.LOCK_UN)

                now = time.monotonic()
                if decision.start or now >= next_report:
                    report(step, mode, readings, decision, directory, cargo=cargo, active=active,
                           share=share, held=held)
                    next_report = now + WAIT_REPORT_SECONDS
                if decision.start:
                    break
                time.sleep(WAIT_SAMPLE_SECONDS)
        # If launching fails, leaving this context releases the leases to the waiters.
        yield decision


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
    share = None
    if cargo:
        path = remove_run_shim(environment.get("PATH", os.defpath), directory_text)
        environment["PATH"] = path
        executable = shutil.which("cargo", path=path)
        if executable is None:
            raise FileNotFoundError("cargo executable not found on PATH")
        override = cargo_job_override(arguments, environment.get(CARGO_JOBS_ENV))
        share = cargo_share(arguments, Path.cwd())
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
    with admit(name, mode, directory, recipe_jobs, override, cargo=cargo, share=share) as decision:
        if cargo and override is None:
            environment[CARGO_JOBS_ENV] = decision.compiler_jobs
        # A held share stays on the host while the launcher waits for its command.
        leased = (directory is not None and recipe_jobs is None and mode != Mode.FULL) or share is not None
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
    """What a test runner may start: the CPUs granted to it and the CPUs the process may use.

    `follows_load` says whether the grant came from the machine's load, which only measured mode
    reads. A runner that starts its processes one after another asks again before each one while
    it is set, and otherwise keeps the first grant for the whole run, since asking again in full
    or cautious mode would return the same answer and still cost a measurement.
    """

    cpus: int
    usable_cpus: int
    follows_load: bool


def size_runner(name: str, memory_per_cpu: int | None = None) -> RunnerSize:
    """Measure right before a test runner starts and report the CPUs it may use.

    The runner turns the grant into its own count with a property it declares beside itself, such
    as scenarios per CPU, and keeps its own explicit override. A runner that declares the memory
    its work takes for each CPU gets no more CPUs than that memory fits in. It always starts:
    nothing waits for a test runner's lease, and its decision only sizes it.
    """
    mode = mode_from_environment()
    readings = read_machine()
    held = held_shares(shares_directory()) if memory_per_cpu is not None else ()
    grant = runner_grant(mode, readings, held, memory_per_cpu)
    directory = os.environ.get(RUN_ENV)
    report(name, mode, readings, Decision(True, str(grant.cpus), None, grant.reason),
           Path(directory) if directory else None, cargo=False, held=held, runner_cpus=grant.cpus,
           runner_memory_per_cpu=memory_per_cpu)
    return RunnerSize(grant.cpus, readings.usable_cpus, follows_load=mode == Mode.MEASURED)


def grow_runner(name: str, memory_per_cpu: int | None = None) -> int:
    """Measure while a running test runner's work waits, and report the CPUs it may add now.

    The runner asks only while its grant follows the load, and turns the CPUs into its own count
    with the property it declares beside itself, up to its own maximum.
    """
    mode = mode_from_environment()
    readings = read_machine(sample_seconds=GROWTH_SAMPLE_SECONDS)
    held = held_shares(shares_directory())
    grant = growth_grant(mode, readings, held, memory_per_cpu)
    directory = os.environ.get(RUN_ENV)
    report(name, mode, readings, Decision(grant.cpus > 0, str(grant.cpus), None, grant.reason),
           Path(directory) if directory else None, cargo=False, held=held, runner_cpus=grant.cpus,
           runner_memory_per_cpu=memory_per_cpu)
    return grant.cpus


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


def jobs_command(name: str) -> int:
    """Print how many compiler jobs a build tool other than Cargo may start now, as `make -j` takes.

    The count is the one a Cargo invocation of the same step would get, explicit override included.
    """
    mode = mode_from_environment()
    readings = read_machine()
    jobs = decide(mode, readings, 0, cargo_override=os.environ.get(CARGO_JOBS_ENV)).compiler_jobs
    if unsigned(jobs) is None or int(jobs) == 0:
        raise ValueError(f"{CARGO_JOBS_ENV}={jobs!r}; a build needs a positive number of jobs")
    directory = os.environ.get(RUN_ENV)
    decision = Decision(True, jobs, None, "compiler jobs of a build other than Cargo")
    report(name, mode, readings, decision, Path(directory) if directory else None, cargo=True)
    print(jobs, flush=True)
    return 0


# A decision line's fields: a quoted Python string, as the step and reason are written, or a word.
DECISION_FIELD = re.compile(r"""(\w+)=('(?:[^'\\]|\\.)*'|"(?:[^"\\]|\\.)*"|\S+)""")


@dataclass(frozen=True)
class RecordedDecision:
    time: datetime
    step: str
    launcher: str
    start: bool
    reason: str
    share: int | None
    shares_held: int
    memory_left: int | None


@dataclass(frozen=True)
class WaitedStep:
    seconds: float
    decision: RecordedDecision


def recorded_decision(line: str) -> RecordedDecision | None:
    """One decision line of a record, or None for any other line."""
    if not line.startswith("build parallelism "):
        return None
    fields = dict(DECISION_FIELD.findall(line))
    try:
        step = ast.literal_eval(fields["step"])
        reason = ast.literal_eval(fields["reason"])
        moment = datetime.fromisoformat(fields["time"])
    except (KeyError, ValueError, SyntaxError):
        return None
    if not isinstance(step, str) or not isinstance(reason, str):
        return None
    return RecordedDecision(moment, step, fields.get("pid", step), fields.get("decision") == "start",
                            reason, unsigned(fields.get("memory_share_bytes", "")),
                            unsigned(fields.get("shares_held", "")) or 0,
                            unsigned(fields.get("memory_left_bytes", "")))


def gibibytes(count: int) -> str:
    return f"{count / 1024**3:.1f} GiB"


def summarize(record: str) -> str:
    """A Markdown summary of a decision record, for a CI job's summary."""
    decisions = [decision for line in record.splitlines()
                 if (decision := recorded_decision(line)) is not None]
    if not decisions:
        return "## Build parallelism\n\nNo step decision was recorded.\n"
    starts = [decision for decision in decisions if decision.start]
    waits = Counter(decision.reason for decision in decisions if not decision.start)
    waiting_since: dict[str, datetime] = {}
    waited: list[WaitedStep] = []
    for decision in decisions:
        if not decision.start:
            waiting_since.setdefault(decision.launcher, decision.time)
            continue
        since = waiting_since.pop(decision.launcher, None)
        if since is not None:
            waited.append(WaitedStep((decision.time - since).total_seconds(), decision))
    shared = Counter(decision.share for decision in starts if decision.share is not None)
    holding = str(sum(shared.values()))
    if shared:
        holding += " (" + ", ".join(f"{count} of {gibibytes(size)}" for size, count in sorted(shared.items())) + ")"
    lines = ["## Build parallelism", "", "| Steps | |", "| --- | ---: |",
             f"| Started | {len(starts)} |", f"| Started holding a memory share | {holding} |",
             f"| Waited before starting | {len(waited)} |"]
    if starts:
        lines.append(f"| Most memory shares held at a start | {max(decision.shares_held for decision in starts)} |")
    lefts = [decision.memory_left for decision in starts if decision.memory_left is not None]
    if lefts:
        lines.append(f"| Least memory left at a start, after the held shares' growth | {gibibytes(min(lefts))} |")
    lines.append("")
    if waits:
        lines += ["| Wait reported | Decisions |", "| --- | ---: |"]
        lines += [f"| {reason} | {count} |" for reason, count in waits.most_common()]
        lines.append("")
    longest = sorted(waited, key=lambda step: step.seconds, reverse=True)[:10]
    if longest:
        lines += ["| Step that waited longest | Share | Waited | Reason at its start |",
                  "| --- | ---: | ---: | --- |"]
        for step in longest:
            share = "none" if step.decision.share is None else gibibytes(step.decision.share)
            lines.append(f"| {step.decision.step} | {share} | {step.seconds:.0f} s | {step.decision.reason} |")
        lines.append("")
    return "\n".join(lines)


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
    grow = commands.add_parser("grow", help="print the further CPUs a running test runner may add now")
    for runner in (cpus, grow):
        runner.add_argument("name")
        runner.add_argument("--memory-per-cpu", type=positive_bytes, metavar="BYTES",
                            help="the memory the runner's work takes for each CPU it is granted; in "
                                 "measured mode the owner grants no more CPUs than that fits in")
    for operation in ("step", "cargo", "runner"):
        command = commands.add_parser(operation)
        command.add_argument("name")
        command.add_argument("command", nargs=argparse.REMAINDER)
    counted = commands.add_parser("jobs", help="print the compiler jobs a build other than Cargo may start now")
    counted.add_argument("name")
    summary = commands.add_parser("summary", help="summarize a decision record in Markdown")
    summary.add_argument("record", type=Path)
    parsed = parser.parse_args(arguments)
    if parsed.operation == "cpus":
        size = size_runner(parsed.name, parsed.memory_per_cpu)
        follows_load = "yes" if size.follows_load else "no"
        print(f"cpus={size.cpus} usable_cpus={size.usable_cpus} follows_load={follows_load}", flush=True)
        return 0
    if parsed.operation == "grow":
        print(f"cpus={grow_runner(parsed.name, parsed.memory_per_cpu)}", flush=True)
        return 0
    if parsed.operation == "jobs":
        return jobs_command(parsed.name)
    if parsed.operation == "summary":
        # A job that ended before validation started has recorded nothing; that is not a failure.
        recorded = parsed.record.read_text(encoding="utf-8") if parsed.record.is_file() else ""
        print(summarize(recorded), end="")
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
