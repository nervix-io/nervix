"""Measure a running Nervix node's idle wake-up proxy from Linux thread counters."""

import argparse
import json
from pathlib import Path
import platform
import time


def thread_counters(task_directory: Path) -> dict[tuple[int, int], int]:
    counters = {}
    for thread in task_directory.iterdir():
        # starttime is field 22. The parenthesized command name may contain spaces and ')'.
        stat = (thread / "stat").read_text().rsplit(")", 1)[1].split()
        thread_id = int(thread.name)
        start_time = int(stat[19])
        status = dict(
            line.split(":", 1) for line in (thread / "status").read_text().splitlines()
        )
        counters[(thread_id, start_time)] = int(status["voluntary_ctxt_switches"])
    if not counters:
        raise ValueError(f"No live threads in {task_directory}")
    return counters


def snapshot(pid: int) -> tuple[float, dict[tuple[int, int], int]]:
    start = time.monotonic()
    counters = thread_counters(Path(f"/proc/{pid}/task"))
    return (start + time.monotonic()) / 2, counters


def interval(pid: int, before, after) -> dict:
    start, first = before
    end, last = after
    if first.keys() != last.keys():
        raise ValueError(f"Node {pid} changed its threads during the sample")
    changes = [last[thread] - first[thread] for thread in first]
    if any(change < 0 for change in changes):
        raise ValueError(f"Node {pid} reset its thread counters during the sample")
    elapsed = end - start
    count = sum(changes)
    return {
        "pid": pid,
        "seconds": elapsed,
        "threads": len(first),
        "voluntary_context_switches": count,
        "voluntary_context_switches_per_second": count / elapsed,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("seconds", type=int)
    parser.add_argument("pid", type=int, nargs="+")
    args = parser.parse_args()
    if args.seconds <= 0 or any(pid <= 0 for pid in args.pid):
        parser.error("the sample duration and process IDs must be positive")
    if len(args.pid) != len(set(args.pid)):
        parser.error("provide each node process ID once")
    try:
        before = {pid: snapshot(pid) for pid in args.pid}
        time.sleep(args.seconds)
        after = {pid: snapshot(pid) for pid in args.pid}
        nodes = [interval(pid, before[pid], after[pid]) for pid in args.pid]
    except (OSError, ValueError) as error:
        parser.exit(1, f"Measurement failed. {error}\n")
    print(json.dumps({"host": platform.node(), "kernel": platform.release(), "nodes": nodes}, indent=2))


if __name__ == "__main__":
    main()
