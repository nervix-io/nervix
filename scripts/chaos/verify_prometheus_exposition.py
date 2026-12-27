#!/usr/bin/env python3
"""Verifier for the prometheus-exposition chaos scenario.

Judges the interval scrape ledger and negative-outcome snapshots against the exposition lifecycle
guarantees:
  - Every scrape of every live node returns HTTP 200 (the killed node may fail while dead, and
    during its restart may answer transport error or 503 only before its first HTTP 200).
  - No node ever exposes two copies of the family, and at most one node exposes the family in any
    scrape round.
  - Before the owner kill, the initial owner exposes the family monotonically up to at least
    warmup_count while non-owners serve empty 200 exposition.
  - After the owner kill, a surviving node takes ownership and exposes the family with its counter
    reset exactly once (strictly lower than the pre-crash maximum), then growing monotonically.
  - After the former owner restarts and installs routes, it answers empty 200 exposition and never
    exposes stale series.
  - Zero negative acknowledgements and zero emitter failures.
"""

from __future__ import annotations

import argparse
import json
import pathlib
import sys


def load_ndjson(path: pathlib.Path) -> list[dict]:
    records: list[dict] = []
    for lineno, raw in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
        line = raw.strip()
        if not line:
            continue
        try:
            obj = json.loads(line)
        except json.JSONDecodeError as exc:
            raise ValueError(f"{path}:{lineno}: invalid JSON: {exc}") from exc
        if obj.get("kind") == "scrape_round":
            records.append(obj)
    return records


def add_symptom(symptoms: list[dict], name: str, detail: str, count: int | None = None) -> None:
    entry: dict = {"name": name, "detail": detail}
    if count is not None:
        entry["count"] = count
    symptoms.append(entry)


def verify(
    rounds: list[dict],
    initial_owner: str,
    new_owner: str,
    warmup_count: int,
    post_failover_min: int,
    neg_before: dict | None,
    neg_after: dict | None,
) -> dict:
    symptoms: list[dict] = []

    if not rounds:
        add_symptom(symptoms, "scrape-failures", "scrape ledger recorded zero rounds", 1)
        return {
            "scenario": "prometheus-exposition",
            "verdict_file": "prometheus-exposition/verdict.json",
            "verdict": "fail",
            "summary": {"rounds": 0},
            "symptoms": symptoms,
        }

    scrape_failures: list[dict] = []
    duplicate_events: list[dict] = []
    stale_owner_events: list[dict] = []

    pre_crash_values: list[float] = []
    post_crash_values: list[float] = []
    observed_series: list[tuple[int, str, float]] = []
    restarted_owner_saw_200 = False
    restarted_owner_empty_200_count = 0

    for entry in rounds:
        round_num = int(entry["round"])
        phase = entry.get("phase", "")
        phase_after = entry.get("phase_after", phase)
        killed = entry.get("killed_node")
        killed_after = entry.get("killed_node_after")
        nodes = entry.get("nodes", [])

        exposing_nodes: list[str] = []
        for sample in nodes:
            node = sample["node"]
            status = sample.get("status")
            error = sample.get("error")
            type_lines = int(sample.get("type_lines", 0))
            family_samples = int(sample.get("family_samples", 0))
            sample_count = int(sample.get("sample_count", 0))
            value = sample.get("value")

            node_killed = node == killed or node == killed_after
            in_restart = phase == "owner-restarted" or phase_after == "owner-restarted"

            if node_killed:
                # The killed container is intentionally dead during this round.
                pass
            elif in_restart and node == initial_owner and not restarted_owner_saw_200:
                if status == 200 and error is None:
                    restarted_owner_saw_200 = True
                elif status == 503 or status is None:
                    # Expected while container boots or before routes install.
                    pass
                else:
                    scrape_failures.append(
                        {"round": round_num, "node": node, "phase": phase, "status": status, "error": error}
                    )
            else:
                if status != 200 or error is not None:
                    scrape_failures.append(
                        {"round": round_num, "node": node, "phase": phase, "status": status, "error": error}
                    )

            if status == 200 and error is None:
                if type_lines > 1 or family_samples > 1 or sample_count > 1:
                    duplicate_events.append(
                        {
                            "round": round_num,
                            "node": node,
                            "type_lines": type_lines,
                            "family_samples": family_samples,
                            "sample_count": sample_count,
                        }
                    )
                if type_lines > 0 or family_samples > 0 or sample_count > 0:
                    exposing_nodes.append(node)

                if in_restart and node == initial_owner:
                    if type_lines > 0 or family_samples > 0 or sample_count > 0:
                        stale_owner_events.append(
                            {
                                "round": round_num,
                                "node": node,
                                "type_lines": type_lines,
                                "family_samples": family_samples,
                                "value": value,
                            }
                        )
                    else:
                        restarted_owner_empty_200_count += 1

                if sample_count == 1 and value is not None:
                    observed_series.append((round_num, node, float(value)))
                    if phase == "warmup" and node == initial_owner:
                        pre_crash_values.append(float(value))
                    elif phase in ("owner-killed", "owner-restarted") and node == new_owner:
                        post_crash_values.append(float(value))

        if len(exposing_nodes) > 1:
            duplicate_events.append(
                {
                    "round": round_num,
                    "nodes": exposing_nodes,
                    "reason": "multiple nodes exposed the family in the same scrape round",
                }
            )

    if scrape_failures:
        add_symptom(
            symptoms,
            "scrape-failures",
            f"{len(scrape_failures)} unexpected scrape failure(s); first={scrape_failures[0]}",
            len(scrape_failures),
        )

    if duplicate_events:
        add_symptom(
            symptoms,
            "duplicate-family-exposure",
            f"{len(duplicate_events)} duplicate family exposure(s); first={duplicate_events[0]}",
            len(duplicate_events),
        )

    if stale_owner_events:
        add_symptom(
            symptoms,
            "stale-owner-exposure",
            f"restarted former owner '{initial_owner}' exposed stale family {len(stale_owner_events)} time(s); "
            f"first={stale_owner_events[0]}",
            len(stale_owner_events),
        )

    if not restarted_owner_saw_200 or restarted_owner_empty_200_count == 0:
        add_symptom(
            symptoms,
            "scrape-failures",
            f"restarted former owner '{initial_owner}' never served an empty HTTP 200 exposition",
            1,
        )

    pre_crash_max = max(pre_crash_values) if pre_crash_values else 0.0
    if not pre_crash_values or pre_crash_max < warmup_count:
        add_symptom(
            symptoms,
            "no-pre-crash-exposure",
            f"initial owner '{initial_owner}' reached max {pre_crash_max} before kill, expected >= {warmup_count}",
            1,
        )

    post_crash_min = min(post_crash_values) if post_crash_values else 0.0
    post_crash_max = max(post_crash_values) if post_crash_values else 0.0
    if not post_crash_values or post_crash_max < post_failover_min:
        add_symptom(
            symptoms,
            "family-not-moved",
            f"new owner '{new_owner}' reached max {post_crash_max} after failover, expected >= {post_failover_min}",
            1,
        )

    # Count downward counter resets across the full observed timeline and verify owner consistency.
    resets: list[dict] = []
    same_owner_decreases: list[dict] = []
    unexpected_owners: list[dict] = []
    prev_node: str | None = None
    prev_val: float | None = None
    for round_num, node, val in observed_series:
        if node not in (initial_owner, new_owner):
            unexpected_owners.append({"round": round_num, "node": node, "value": val})
        if prev_val is not None:
            if val < prev_val:
                event = {
                    "round": round_num,
                    "from_node": prev_node,
                    "to_node": node,
                    "from_value": prev_val,
                    "to_value": val,
                }
                resets.append(event)
                if prev_node == node:
                    same_owner_decreases.append(event)
        prev_node = node
        prev_val = val

    if unexpected_owners:
        add_symptom(
            symptoms,
            "family-not-moved",
            f"unexpected node exposed the family: first={unexpected_owners[0]}",
            len(unexpected_owners),
        )

    if len(resets) != 1 or same_owner_decreases or (
        pre_crash_values and post_crash_values and post_crash_min >= pre_crash_max
    ):
        add_symptom(
            symptoms,
            "counter-reset-count-mismatch",
            f"expected exactly 1 counter reset across failover (pre_max={pre_crash_max}, "
            f"post_min={post_crash_min}, post_max={post_crash_max}, resets={resets}, "
            f"same_owner_decreases={same_owner_decreases})",
            len(resets),
        )

    # Optional negative-outcome check (rejected messages / failed publishes / nacks).
    if neg_before is not None and neg_after is not None:
        neg_ack_delta = 0
        emitter_fail_delta = 0
        for key, after_val in neg_after.items():
            before_val = neg_before.get(key, 0)
            if not isinstance(after_val, (int, float)) or not isinstance(before_val, (int, float)):
                continue
            delta = int(after_val) - int(before_val)
            if delta <= 0:
                continue
            if "nack" in key or "negative" in key:
                neg_ack_delta += delta
            else:
                emitter_fail_delta += delta
        if neg_ack_delta > 0:
            add_symptom(
                symptoms,
                "negative-acknowledgements",
                f"negative acknowledgements increased by {neg_ack_delta}",
                neg_ack_delta,
            )
        if emitter_fail_delta > 0:
            add_symptom(
                symptoms,
                "emitter-failures",
                f"emitter negative outcomes increased by {emitter_fail_delta}",
                emitter_fail_delta,
            )

    summary = {
        "rounds": len(rounds),
        "initial_owner": initial_owner,
        "new_owner": new_owner,
        "pre_crash_max": pre_crash_max,
        "post_crash_min": post_crash_min,
        "post_crash_max": post_crash_max,
        "resets": len(resets),
        "restarted_owner_empty_200_rounds": restarted_owner_empty_200_count,
        "scrape_failures": len(scrape_failures),
        "duplicate_events": len(duplicate_events),
        "stale_owner_events": len(stale_owner_events),
    }
    return {
        "scenario": "prometheus-exposition",
        "verdict_file": "prometheus-exposition/verdict.json",
        "verdict": "pass" if not symptoms else "fail",
        "summary": summary,
        "symptoms": symptoms,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Verify prometheus-exposition chaos scrape evidence.")
    parser.add_argument("--ledger", required=True)
    parser.add_argument("--meta", required=True)
    parser.add_argument("--result", required=True)
    parser.add_argument("--negative-outcomes", nargs=2, metavar=("BEFORE", "AFTER"))
    args = parser.parse_args()

    try:
        rounds = load_ndjson(pathlib.Path(args.ledger))
        meta = json.loads(pathlib.Path(args.meta).read_text(encoding="utf-8"))
        neg_before = None
        neg_after = None
        if args.negative_outcomes:
            neg_before = json.loads(pathlib.Path(args.negative_outcomes[0]).read_text(encoding="utf-8"))
            neg_after = json.loads(pathlib.Path(args.negative_outcomes[1]).read_text(encoding="utf-8"))
        verdict = verify(
            rounds=rounds,
            initial_owner=str(meta["initial_owner"]),
            new_owner=str(meta["new_owner"]),
            warmup_count=int(meta["warmup_count"]),
            post_failover_min=int(meta["post_failover_min"]),
            neg_before=neg_before,
            neg_after=neg_after,
        )
    except Exception as exc:  # noqa: BLE001
        sys.stderr.write(f"prometheus-exposition verifier error: {exc}\n")
        return 2

    pathlib.Path(args.result).write_text(
        json.dumps(verdict, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    sys.stdout.write(json.dumps(verdict, indent=2, sort_keys=True) + "\n")
    return 0 if verdict["verdict"] == "pass" else 1


if __name__ == "__main__":
    raise SystemExit(main())
