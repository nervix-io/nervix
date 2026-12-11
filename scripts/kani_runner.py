"""Pinned sequential proofs; evidence stays under target/kani/results."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from datetime import datetime, timezone
from pathlib import Path
import re
import subprocess
import sys
from tempfile import TemporaryDirectory
import tomllib

ROOT = Path(__file__).resolve().parent.parent
INVENTORY = ROOT / "tests/kani-inventory.toml"


def inventory() -> tuple[dict, list[dict]]:
    data = tomllib.loads(INVENTORY.read_text())
    assert data["version"] == 1
    assert data["kani_commit"] == "87c87010eda7797d7fa14033ca68bcbe17184a63"
    proofs = data["proof"]
    assert proofs and len({p["id"] for p in proofs}) == len(proofs)
    assert len({(p["package"], p["harness"]) for p in proofs}) == len(proofs)
    for proof in proofs:
        required = ("id", "package", "harness", "source", "solver", "bound", "assumptions", "invariant")
        assert all(proof[k] for k in required)
        assert proof["witnesses"] > 0 and proof["timeout_seconds"] > 0
        source = ROOT / proof["source"]
        assert source.is_file(), source
        name = re.escape(proof["harness"].split("::")[-1])
        assert re.search(r"fn\s+" + name + r"\s*\(", source.read_text()), proof["id"]
    return data, proofs


def check_record(record: dict, proof: dict, data: dict) -> None:
    assert record["schema_version"] == "0.1.0"
    assert record["kani_commit"] == data["kani_commit"]
    assert record["tools"]["cbmc"].startswith(data["cbmc_version"])
    assert data["rustc_commit"][:8] in record["tools"]["rustc"]
    assert record["target"] == data["target"]
    assert record["run_state"] == "COMPLETE" and record["outcome"]["kind"] == "COMPLETED"
    assert record["harness_selection"]["matched_count"] == 1
    assert not record["harness_selection"]["unmatched_filters"]
    assert len(record["harnesses"]) == 1
    harness = record["harnesses"][0]
    assert harness["name"].endswith(proof["harness"]), harness["name"]
    assert harness["file"] == proof["source"]
    assert harness["outcome"] == {"kind": "COMPLETED", "verdict": "SUCCESS"}
    assert harness["resolved_solver"] == proof["solver"]
    assert harness["n_failed"] == 0 and not harness["unsupported_constructs"]
    checks = harness["checks"]
    assert checks["total"] > 0 and checks["success"] == checks["total"]
    covers = harness["covers"]
    assert covers["total"] == proof["witnesses"]
    assert len(covers["satisfied"]) == proof["witnesses"]
    incomplete = ("unsatisfiable", "unreachable", "undetermined", "error", "unknown", "other")
    assert not any(covers[key] for key in incomplete)


def metadata_files(build_dir: Path, target: str, package: str) -> set[Path]:
    package_build = build_dir / "kani" / target / "debug/build" / package
    return set(package_build.glob("*/out/*.kani-metadata.json"))


def compiled_harnesses(files: set[Path], context: str) -> set[tuple[str, str]]:
    assert files, f"No compiled Kani metadata for {context}"
    compiled = set()
    for source in files:
        metadata = json.loads(source.read_text())
        for harness in metadata["proof_harnesses"]:
            compiled.add((harness["pretty_name"], harness["original_file"]))
    return compiled


def check_compiled_discovery(
    build_dir: Path, target: str, package: str, all_proofs: list[dict]
) -> None:
    compiled = compiled_harnesses(metadata_files(build_dir, target, package), package)
    registered = {(p["harness"], p["source"]) for p in all_proofs if p["package"] == package}
    assert compiled == registered, (
        f"Proof inventory differs from compiled discovery for {package}: "
        f"compiled={sorted(compiled)}, registered={sorted(registered)}"
    )


def check_compiled_selection(
    build_dir: Path, target: str, proof: dict, previous_files: set[Path]
) -> None:
    current_files = metadata_files(build_dir, target, proof["package"])
    compiled = compiled_harnesses(current_files - previous_files, proof["id"])
    expected = {(proof["harness"], proof["source"])}
    assert compiled == expected, (
        f"Compiled selection differs for {proof['id']}: "
        f"compiled={sorted(compiled)}, selected={sorted(expected)}"
    )


def run(selected: list[dict], all_proofs: list[dict], data: dict) -> None:
    source_dir = ROOT / "target/kani-src"
    driver = source_dir / "scripts/cargo-kani"
    if not driver.is_file():
        raise RuntimeError("Run just install-kani before test-kani")
    if subprocess.check_output(["git", "-C", str(source_dir), "rev-parse", "HEAD"], text=True).strip() != data["kani_commit"]:
        raise RuntimeError("Kani source is not at the inventory pin")
    patch_hash = hashlib.sha256((ROOT / "tools/kani/retain-wrapper.patch").read_bytes()).hexdigest()
    build_id = f"{data['kani_commit']}:{patch_hash}:{data['rust_toolchain']}:{data['cbmc_version']}"
    marker = source_dir / "target/kani/.nervix-build-id"
    if not marker.is_file() or marker.read_text().strip() != build_id:
        raise RuntimeError("Kani build does not match the pinned wrapper integration; run just install-kani")
    lint_manifest = ROOT / "tools/nervix-lint/Cargo.toml"
    subprocess.run(
        ["cargo", "build", "--quiet", "--manifest-path", str(lint_manifest), "-p", "nervix-kani-evidence"],
        check=True,
    )
    evidence_reader = ROOT / "tools/nervix-lint/target/debug/nervix-kani-evidence"
    env = os.environ.copy()
    backend = Path.home() / ".kani" / f"kani-{data['kani_version']}" / "bin"
    env["PATH"] = f"{source_dir / 'scripts'}:{backend}:{env['PATH']}"
    env["RUSTC"] = subprocess.check_output(
        ["rustup", "which", "rustc", "--toolchain", data["rust_toolchain"]], text=True
    ).strip()
    env["RUSTFLAGS"] = "-Znext-solver=coherence"
    env["RUSTDOCFLAGS"] = "-Znext-solver=coherence"
    revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    worktree_status = subprocess.check_output(["git", "status", "--porcelain=v1"], cwd=ROOT, text=True)
    attempt = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    result_dir = ROOT / "target/kani/results" / revision / attempt
    result_dir.mkdir(parents=True, exist_ok=True)
    state = "dirty" if worktree_status else "clean"
    (result_dir / "revision.txt").write_text(f"HEAD {revision}\nworking_tree {state}\n{worktree_status}")
    cargo_kani = ["cargo", f"+{data['rust_toolchain']}", "kani"]
    target = data["target"]
    with TemporaryDirectory(prefix="build-", dir=ROOT / "target/kani") as build:
        # The two modes compile different harness sets. A fresh target for this run
        # keeps cached metadata from another invocation out of both checks.
        discovery = Path(build) / "discovery"
        verification = Path(build) / "verification"
        for package in dict.fromkeys(proof["package"] for proof in selected):
            command = [*cargo_kani, "-p", package, "--only-codegen", "--target-dir", str(discovery)]
            log_file = result_dir / f"{package}.discovery.log"
            with log_file.open("w") as log:
                discovery_result = subprocess.run(
                    command, cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT,
                    timeout=600, check=False,
                )
            if discovery_result.returncode:
                raise RuntimeError(f"Kani package discovery failed for {package}; see {log_file}")
            check_compiled_discovery(discovery, target, package, all_proofs)

        for proof in selected:
            json_file = result_dir / f"{proof['id']}.json"
            log_file = result_dir / f"{proof['id']}.log"
            json_file.unlink(missing_ok=True)
            previous_files = metadata_files(verification, target, proof["package"])
            command = [
                *cargo_kani, "-p", proof["package"], "--target-dir", str(verification),
                "--exact", "--harness", proof["harness"], "--solver", proof["solver"],
                "--output-format", "terse", "--concrete-playback", "print",
                "-Z", "concrete-playback", "-Z", "export-json", "-Z", "unstable-options",
                "--export-json", str(json_file), "--harness-timeout", f"{proof['timeout_seconds']}s",
            ]
            with log_file.open("w") as log:
                process = subprocess.run(
                    command, cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT,
                    timeout=600, check=False,
                )
            if not json_file.exists():
                raise RuntimeError(f"Kani wrote no evidence for {proof['id']}; see {log_file}")
            record = json.loads(json_file.read_text())
            try:
                check_record(record, proof, data)
            except (AssertionError, KeyError, TypeError) as error:
                raise RuntimeError(f"Incomplete or failed proof {proof['id']}; see {json_file} and {log_file}") from error
            subprocess.run(
                [
                    str(evidence_reader), str(json_file), data["kani_commit"], data["cbmc_version"],
                    data["rustc_commit"][:8], target, proof["harness"], proof["source"],
                    proof["solver"], str(proof["witnesses"]), str(result_dir / f"{proof['id']}-typed.json"),
                ],
                check=True,
            )
            if process.returncode:
                raise RuntimeError(f"Kani failed with {process.returncode}; see {log_file}")
            check_compiled_selection(verification, target, proof, previous_files)
            print(f"{proof['id']}: 1 proof and {proof['witnesses']} witnesses verified; {json_file}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=("validate", "test"))
    parser.add_argument("filter", nargs="?")
    args = parser.parse_args()
    data, proofs = inventory()
    if args.action == "validate":
        print(f"{len(proofs)} registered Kani proof(s)")
        return
    selected = [p for p in proofs if not args.filter or args.filter in p["id"]]
    if not selected:
        parser.error(f"no proof matches {args.filter!r}")
    run(selected, proofs, data)


if __name__ == "__main__":
    try:
        main()
    except (RuntimeError, AssertionError, KeyError, subprocess.TimeoutExpired) as error:
        print(error, file=sys.stderr)
        sys.exit(1)
