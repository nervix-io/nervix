#!/usr/bin/env python3
"""Interval Prometheus exposition scraper for the prometheus-exposition chaos scenario.

Runs inside the pinned Python tool image using only the standard library. Every interval it scrapes
each node's Prometheus endpoint over HTTP, parses the configured metric family and series, and
writes one NDJSON ledger line per round to standard output (flushed immediately) until the
controller creates its stop file.
"""

from __future__ import annotations

import argparse
import http.client
import json
import pathlib
import re
import sys
import time


def wall_ms() -> int:
    return time.time_ns() // 1_000_000


def parse_targets(raw: str) -> list[tuple[str, str]]:
    targets: list[tuple[str, str]] = []
    for item in raw.split(","):
        item = item.strip()
        if not item:
            continue
        if "=" not in item:
            raise ValueError(f"target '{item}' must have form NODE=HOST:PORT")
        node, addr = item.split("=", 1)
        targets.append((node.strip(), addr.strip()))
    if not targets:
        raise ValueError("at least one scrape target is required")
    return targets


def parse_exposition(
    body: str,
    metric: str,
    domain: str,
    emitter: str,
    region: str,
) -> dict:
    help_prefix = f"# HELP {metric} "
    type_prefix = f"# TYPE {metric} "
    sample_prefix = f"{metric}{{"
    help_lines = 0
    type_lines = 0
    family_samples = 0
    matching_values: list[float] = []
    label_pattern = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:\\.|[^"\\])*)"')

    for raw_line in body.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if line.startswith(help_prefix):
            help_lines += 1
            continue
        if line.startswith(type_prefix):
            type_lines += 1
            continue
        if line.startswith("#"):
            continue
        if line.startswith(sample_prefix):
            family_samples += 1
            brace_end = line.find("}")
            if brace_end == -1:
                continue
            labels_str = line[len(sample_prefix) : brace_end]
            rest = line[brace_end + 1 :].strip().split()
            if not rest:
                continue
            labels = dict(label_pattern.findall(labels_str))
            if (
                labels.get("domain") == domain
                and labels.get("emitter") == emitter
                and labels.get("region") == region
            ):
                try:
                    matching_values.append(float(rest[0]))
                except ValueError:
                    pass
        elif line.startswith(f"{metric} "):
            family_samples += 1

    return {
        "help_lines": help_lines,
        "type_lines": type_lines,
        "family_samples": family_samples,
        "sample_count": len(matching_values),
        "value": matching_values[0] if len(matching_values) == 1 else None,
        "values": matching_values,
    }


def scrape_one(
    node: str,
    addr: str,
    host_header: str,
    path: str,
    timeout_seconds: float,
    metric: str,
    domain: str,
    emitter: str,
    region: str,
) -> dict:
    host, _, port_str = addr.rpartition(":")
    port = int(port_str) if port_str else 8080
    conn: http.client.HTTPConnection | None = None
    try:
        conn = http.client.HTTPConnection(host, port, timeout=timeout_seconds)
        conn.request("GET", path, headers={"Host": host_header, "Connection": "close"})
        resp = conn.getresponse()
        body = resp.read().decode("utf-8", errors="replace")
        entry = {
            "node": node,
            "status": resp.status,
            "error": None,
        }
        if resp.status == 200:
            entry.update(parse_exposition(body, metric, domain, emitter, region))
        else:
            entry.update(
                {
                    "help_lines": 0,
                    "type_lines": 0,
                    "family_samples": 0,
                    "sample_count": 0,
                    "value": None,
                    "values": [],
                }
            )
        return entry
    except Exception as exc:  # noqa: BLE001
        return {
            "node": node,
            "status": None,
            "error": f"{type(exc).__name__}: {exc}",
            "help_lines": 0,
            "type_lines": 0,
            "family_samples": 0,
            "sample_count": 0,
            "value": None,
            "values": [],
        }
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:  # noqa: BLE001
                pass


def read_phase(control_dir: pathlib.Path) -> tuple[str, str | None]:
    phase_file = control_dir / "prometheus-phase.json"
    if not phase_file.exists():
        return ("warmup", None)
    try:
        data = json.loads(phase_file.read_text(encoding="utf-8"))
        phase = str(data.get("phase", "warmup"))
        killed = data.get("killed_node")
        return (phase, str(killed) if killed else None)
    except Exception:  # noqa: BLE001
        return ("warmup", None)


def main() -> int:
    parser = argparse.ArgumentParser(description="Scrape Prometheus exposition endpoints on every node.")
    parser.add_argument("--host", required=True)
    parser.add_argument("--path", required=True)
    parser.add_argument("--targets", required=True)
    parser.add_argument("--metric", required=True)
    parser.add_argument("--domain", required=True)
    parser.add_argument("--emitter", required=True)
    parser.add_argument("--region", default="us")
    parser.add_argument("--interval-ms", type=int, default=250)
    parser.add_argument("--timeout-seconds", type=float, default=5.0)
    parser.add_argument("--control", required=True)
    args = parser.parse_args()

    targets = parse_targets(args.targets)
    control_dir = pathlib.Path(args.control)
    stop_file = control_dir / "stop-prometheus-scraper"
    interval_s = max(0.05, args.interval_ms / 1000.0)

    round_num = 0
    while not stop_file.exists():
        started = time.monotonic()
        round_num += 1
        phase, killed_node = read_phase(control_dir)
        nodes = [
            scrape_one(
                node=node,
                addr=addr,
                host_header=args.host,
                path=args.path,
                timeout_seconds=args.timeout_seconds,
                metric=args.metric,
                domain=args.domain,
                emitter=args.emitter,
                region=args.region,
            )
            for node, addr in targets
        ]
        # Re-read phase after the round in case a kill started mid-round so the verifier knows
        # whether a node went down while the round was in flight.
        phase_after, killed_after = read_phase(control_dir)
        entry = {
            "kind": "scrape_round",
            "round": round_num,
            "at_ms": wall_ms(),
            "phase": phase,
            "phase_after": phase_after,
            "killed_node": killed_node,
            "killed_node_after": killed_after,
            "nodes": nodes,
        }
        sys.stdout.write(json.dumps(entry, separators=(",", ":"), sort_keys=True) + "\n")
        sys.stdout.flush()

        elapsed = time.monotonic() - started
        remaining = interval_s - elapsed
        if remaining > 0 and not stop_file.exists():
            time.sleep(remaining)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
