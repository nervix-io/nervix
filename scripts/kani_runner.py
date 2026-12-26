"""Pinned sequential proofs; evidence stays under target/kani/results.

`test [filter]` verifies every registered proof whose identifier contains the filter, or the
whole inventory without one. It first compiles each selected package's harnesses and holds them
to the inventory, then runs the verifier on one harness at a time and keeps each proof's typed
evidence and raw log under `target/kani/results/<revision>/<attempt>/`. The attempt's `run.json`
records the revision and its working tree, the inventory's digest, the pinned verifier, the
discovered, selected, executed and completed counts, each package's discovery, each proof's
outcome with its wall and solver time, the time per proof family and in all, and the largest peak
memory of a process the run started. The run stops at its first failure, and the record names that
failure and every proof the run never reached. `--record PATH` also writes the record there, and
`--owner-tests` first runs the selected packages' ordinary unit tests, with the threads the sizing
owner grants them, and records their time.

`verify RECORD --revision SHA` judges a record as the `kani` CI job does: every registered proof
discovered and verified on that revision of a clean checkout, with its evidence beside the record.
It prints the record's summary, appends it to `GITHUB_STEP_SUMMARY` when CI sets one, and exits 1
when the record falls short. `identity` names the pinned verifier for the job's compiler cache.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
import hashlib
import json
import os
from datetime import datetime, timezone
from pathlib import Path
import re
import resource
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
import tomllib

ROOT = Path(__file__).resolve().parent.parent
INVENTORY = ROOT / "tests/kani-inventory.toml"
WRAPPER_PATCH = ROOT / "tools/kani/retain-wrapper.patch"
RESULTS = ROOT / "target/kani/results"
# The sizing owner, which grants the proof packages' unit tests their threads as it grants every
# other test runner's, and the interpreter a run of it resolved for the scripts it starts.
SIZING_OWNER = ROOT / "scripts/build_parallelism.py"
OWNER_INTERPRETER = "NERVIX_PARALLELISM_PYTHON"
RECORD_SCHEMA = 1
# Bounds one verifier invocation; each proof's registered timeout bounds the solver inside it.
INVOCATION_TIMEOUT = 600
# The solver time the verifier reports for a harness in its terse output.
SOLVER_TIME = re.compile(r"^Verification Time: ([0-9]+(?:\.[0-9]+)?)s$", re.MULTILINE)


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


def digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def verifier(data: Mapping[str, object]) -> dict[str, object]:
    """The pinned verifier of a run: its driver and wrapper integration, the compiler that builds
    the proofs, the backend that solves them and the target."""
    return {
        "kani_commit": data["kani_commit"],
        "kani_version": data["kani_version"],
        "wrapper_patch_sha256": digest(WRAPPER_PATCH),
        "rust_toolchain": data["rust_toolchain"],
        "rustc_commit": data["rustc_commit"],
        "cbmc_version": data["cbmc_version"],
        "target": data["target"],
    }


def identity(data: Mapping[str, object]) -> str:
    """Names the pinned verifier in a cache key, so another driver, wrapper integration, compiler,
    backend or target never shares the cache of this one."""
    return (
        f"kani-{str(data['kani_commit'])[:12]}-{digest(WRAPPER_PATCH)[:12]}"
        f"-{data['rust_toolchain']}-cbmc-{data['cbmc_version']}-{data['target']}"
    )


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
) -> int:
    compiled = compiled_harnesses(metadata_files(build_dir, target, package), package)
    registered = {(p["harness"], p["source"]) for p in all_proofs if p["package"] == package}
    assert compiled == registered, (
        f"Proof inventory differs from compiled discovery for {package}: "
        f"compiled={sorted(compiled)}, registered={sorted(registered)}"
    )
    return len(compiled)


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


def relative(path: Path) -> str:
    return path.relative_to(ROOT).as_posix()


def launcher(source_dir: Path) -> list[str]:
    """The pinned build's own launcher, started as cargo starts a subcommand.

    `cargo kani` would let cargo choose: cargo searches Cargo's bin directory first when PATH does
    not list it, as on some CI runners, and there the released `cargo-kani` that `just install-kani`
    installs answered instead of this build. The driver selects its pinned toolchain for the builds
    it starts."""
    return [str(source_dir / "scripts/cargo-kani"), "kani"]


def invoke(command: list[str], log_file: Path, env: Mapping[str, str] | None = None) -> tuple[int | None, float]:
    """Runs one command to its log and returns its status, or None when it outlived its bound,
    with its wall time."""
    started = time.monotonic()
    with log_file.open("w") as log:
        try:
            status = subprocess.run(
                command, cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT,
                timeout=INVOCATION_TIMEOUT, check=False,
            ).returncode
        except subprocess.TimeoutExpired:
            status = None
    return status, round(time.monotonic() - started, 3)


def solver_seconds(log_file: Path) -> float | None:
    """The solver time the verifier reported in a proof's log, when it reported one."""
    reported = SOLVER_TIME.findall(log_file.read_text(errors="replace")) if log_file.is_file() else []
    return round(sum(float(seconds) for seconds in reported), 3) if reported else None


def new_record(
    revision: str, working_tree: str, attempt: str, data: Mapping[str, object],
    selected: Sequence[dict], all_proofs: Sequence[dict], selection: str | None,
) -> dict:
    return {
        "schema": RECORD_SCHEMA,
        "revision": revision,
        "working_tree": working_tree,
        "attempt": attempt,
        "directory": f"{relative(RESULTS)}/{revision}/{attempt}",
        "inventory_sha256": digest(INVENTORY),
        "verifier": verifier(data),
        "selection": {
            "filter": selection or None,
            "complete_inventory": [p["id"] for p in selected] == [p["id"] for p in all_proofs],
        },
        "owner_tests": None,
        "packages": [],
        "proofs": [
            {
                "id": proof["id"], "package": proof["package"], "harness": proof["harness"],
                "witnesses": proof["witnesses"], "outcome": "not-run",
            }
            for proof in selected
        ],
        "verdict": "failed",
        "failure": None,
    }


def finish(record: dict, seconds: float, peak_rss_kib: int) -> dict:
    """Completes a record with its counts, its time per proof family and in all, and the largest
    peak memory of a process the run started."""
    proofs = record["proofs"]
    record["counts"] = {
        "discovered": sum(p["compiled"] for p in record["packages"] if p["outcome"] == "discovered"),
        "selected": len(proofs),
        "executed": sum(p["outcome"] != "not-run" for p in proofs),
        "completed": sum(p["outcome"] == "verified" for p in proofs),
    }
    families: dict[str, dict] = {}
    for package in record["packages"]:
        families[package["package"]] = {
            "package": package["package"], "proofs": 0, "verified": 0,
            "discovery_seconds": package["seconds"], "proof_seconds": 0.0, "solver_seconds": 0.0,
        }
    for proof in proofs:
        family = families.setdefault(proof["package"], {
            "package": proof["package"], "proofs": 0, "verified": 0,
            "discovery_seconds": None, "proof_seconds": 0.0, "solver_seconds": 0.0,
        })
        family["proofs"] += 1
        family["verified"] += proof["outcome"] == "verified"
        family["proof_seconds"] = round(family["proof_seconds"] + (proof.get("seconds") or 0.0), 3)
        family["solver_seconds"] = round(family["solver_seconds"] + (proof.get("solver_seconds") or 0.0), 3)
    record["families"] = list(families.values())
    record["seconds"] = round(seconds, 3)
    record["peak_process_rss_kib"] = peak_rss_kib
    return record


def write_record(record: Mapping[str, object], paths: Sequence[Path]) -> None:
    text = json.dumps(record, indent=2) + "\n"
    for path in paths:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)


def owner_tests_command(packages: Sequence[str]) -> list[str]:
    """The selected packages' unit tests, started as a test runner of the sizing owner, as `just test`
    starts the workspace's. Right before they start, the owner grants them CPUs, and libtest takes
    one thread for each unless the caller set `RUST_TEST_THREADS`."""
    interpreter = os.environ.get(OWNER_INTERPRETER) or sys.executable or "python3"
    return [
        interpreter, str(SIZING_OWNER), "runner", "unit tests (Kani proof packages)", "--",
        "cargo", "test", "--lib", *(argument for package in packages for argument in ("-p", package)),
    ]


def run_owner_tests(record: dict, packages: Sequence[str], result_dir: Path) -> None:
    """The selected packages' ordinary unit tests, built and run beside the proofs as the baseline
    their time is read against."""
    log_file = result_dir / "owner-unit-tests.log"
    status, seconds = invoke(owner_tests_command(packages), log_file)
    outcome = "passed" if status == 0 else "timeout" if status is None else "failed"
    record["owner_tests"] = {
        "packages": list(packages), "outcome": outcome, "seconds": seconds, "log": relative(log_file),
    }
    if outcome != "passed":
        raise RuntimeError(f"The proof packages' unit tests {outcome}; see {relative(log_file)}")


def discover(
    record: dict, package: str, cargo_kani: list[str], env: Mapping[str, str], discovery: Path,
    target: str, all_proofs: list[dict], result_dir: Path,
) -> None:
    log_file = result_dir / f"{package}.discovery.log"
    entry = {"package": package, "outcome": "failed", "compiled": 0, "log": relative(log_file)}
    record["packages"].append(entry)
    command = [*cargo_kani, "-p", package, "--only-codegen", "--target-dir", str(discovery)]
    status, entry["seconds"] = invoke(command, log_file, env)
    try:
        if status is None:
            raise RuntimeError(f"Kani package discovery outlived {INVOCATION_TIMEOUT} s for {package}; see {relative(log_file)}")
        if status:
            raise RuntimeError(f"Kani package discovery failed for {package}; see {relative(log_file)}")
        entry["compiled"] = check_compiled_discovery(discovery, target, package, all_proofs)
    except (RuntimeError, AssertionError) as error:
        entry["reason"] = str(error)
        raise
    entry["outcome"] = "discovered"


def verify_proof(
    entry: dict, proof: dict, cargo_kani: list[str], env: Mapping[str, str], verification: Path,
    data: Mapping[str, object], evidence_reader: Path, result_dir: Path,
) -> None:
    json_file = result_dir / f"{proof['id']}.json"
    typed_file = result_dir / f"{proof['id']}-typed.json"
    log_file = result_dir / f"{proof['id']}.log"
    json_file.unlink(missing_ok=True)
    target = str(data["target"])
    previous_files = metadata_files(verification, target, proof["package"])
    command = [
        *cargo_kani, "-p", proof["package"], "--target-dir", str(verification),
        "--exact", "--harness", proof["harness"], "--solver", proof["solver"],
        "--output-format", "terse", "--concrete-playback", "print",
        "-Z", "concrete-playback", "-Z", "export-json", "-Z", "unstable-options",
        "--export-json", str(json_file), "--harness-timeout", f"{proof['timeout_seconds']}s",
    ]
    status, seconds = invoke(command, log_file, env)
    entry.update(outcome="failed", seconds=seconds, solver_seconds=solver_seconds(log_file), log=relative(log_file))
    try:
        if status is None:
            entry["outcome"] = "timeout"
            raise RuntimeError(f"Kani outlived {INVOCATION_TIMEOUT} s for {proof['id']}; see {relative(log_file)}")
        if not json_file.exists():
            raise RuntimeError(f"Kani wrote no evidence for {proof['id']}; see {relative(log_file)}")
        evidence = subprocess.run(
            [
                str(evidence_reader), str(json_file), str(data["kani_commit"]), str(data["cbmc_version"]),
                str(data["rustc_commit"])[:8], target, proof["harness"], proof["source"],
                proof["solver"], str(proof["witnesses"]), str(typed_file),
            ],
            check=False,
        )
        if evidence.returncode:
            raise RuntimeError(
                f"Incomplete or failed proof {proof['id']}; see {relative(json_file)} and {relative(log_file)}"
            )
        if status:
            raise RuntimeError(f"Kani failed with {status}; see {relative(log_file)}")
        check_compiled_selection(verification, target, proof, previous_files)
    except (RuntimeError, AssertionError) as error:
        entry["reason"] = str(error)
        raise
    entry.update(outcome="verified", evidence=relative(typed_file), report=relative(json_file))
    print(f"{proof['id']}: 1 proof and {proof['witnesses']} witnesses verified; {json_file}")


def run(
    selected: list[dict], all_proofs: list[dict], data: dict, selection: str | None = None,
    record_path: Path | None = None, owner_tests: bool = False,
) -> dict:
    started = time.monotonic()
    if record_path:
        # A run that fails before it records anything must not leave an earlier record behind.
        record_path.unlink(missing_ok=True)
    source_dir = ROOT / "target/kani-src"
    driver = source_dir / "scripts/cargo-kani"
    if not driver.is_file():
        raise RuntimeError("Run just install-kani before test-kani")
    if subprocess.check_output(["git", "-C", str(source_dir), "rev-parse", "HEAD"], text=True).strip() != data["kani_commit"]:
        raise RuntimeError("Kani source is not at the inventory pin")
    build_id = f"{data['kani_commit']}:{digest(WRAPPER_PATCH)}:{data['rust_toolchain']}:{data['cbmc_version']}"
    marker = source_dir / "target/kani/.nervix-build-id"
    if not marker.is_file() or marker.read_text().strip() != build_id:
        raise RuntimeError("Kani build does not match the pinned wrapper integration; run just install-kani")
    lint_manifest = ROOT / "tools/nervix-lint/Cargo.toml"
    # `just test-kani` starts the runner in a run of the sizing owner, whose cargo shim leads PATH:
    # this build, the unit tests' build and every build the verifier starts pass through it, so the
    # owner admits each one and sizes its compilers right before it starts.
    subprocess.run(
        ["cargo", "build", "--quiet", "--manifest-path", str(lint_manifest), "-p", "nervix-kani-evidence"],
        check=True,
    )
    evidence_reader = ROOT / "tools/nervix-lint/target/debug/nervix-kani-evidence"
    env = os.environ.copy()
    backend = Path.home() / ".kani" / f"kani-{data['kani_version']}" / "bin"
    # Neither directory holds a `cargo`, so the `cargo` the verifier starts for each proof package's
    # build is still the one the rest of PATH names: the owner's shim in a run of the owner.
    env["PATH"] = f"{source_dir / 'scripts'}:{backend}:{env['PATH']}"
    env["RUSTC"] = subprocess.check_output(
        ["rustup", "which", "rustc", "--toolchain", data["rust_toolchain"]], text=True
    ).strip()
    env["RUSTFLAGS"] = "-Znext-solver=coherence"
    env["RUSTDOCFLAGS"] = "-Znext-solver=coherence"
    revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    worktree_status = subprocess.check_output(["git", "status", "--porcelain=v1"], cwd=ROOT, text=True)
    attempt = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    result_dir = RESULTS / revision / attempt
    result_dir.mkdir(parents=True, exist_ok=True)
    state = "dirty" if worktree_status else "clean"
    (result_dir / "revision.txt").write_text(f"HEAD {revision}\nworking_tree {state}\n{worktree_status}")
    record = new_record(revision, state, attempt, data, selected, all_proofs, selection)
    records = [result_dir / "run.json", *([record_path] if record_path else [])]
    cargo_kani = launcher(source_dir)
    target = str(data["target"])
    packages = list(dict.fromkeys(proof["package"] for proof in selected))
    try:
        if owner_tests:
            run_owner_tests(record, packages, result_dir)
        with TemporaryDirectory(prefix="build-", dir=ROOT / "target/kani") as build:
            # The two modes compile different harness sets. A fresh target for this run
            # keeps cached metadata from another invocation out of both checks.
            discovery = Path(build) / "discovery"
            verification = Path(build) / "verification"
            for package in packages:
                discover(record, package, cargo_kani, env, discovery, target, all_proofs, result_dir)
            for entry, proof in zip(record["proofs"], selected):
                verify_proof(entry, proof, cargo_kani, env, verification, data, evidence_reader, result_dir)
        record["verdict"] = "verified"
    except (RuntimeError, AssertionError) as error:
        record["failure"] = str(error)
        raise
    finally:
        finish(record, time.monotonic() - started, resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss)
        write_record(record, records)
        counts = record["counts"]
        print(
            f"{counts['completed']} of {counts['selected']} selected proof(s) verified after compiled "
            f"discovery of {counts['discovered']} harness(es); record: {records[0]}"
        )
    return record


def judge(record: Mapping | None, revision: str, data: Mapping[str, object], proofs: Sequence[dict]) -> list[str]:
    """Every reason a run record falls short of the complete inventory, verified on `revision`."""
    if record is None:
        return ["there is no run record: the proofs never finished a run"]
    try:
        return _judge(record, revision, data, proofs)
    except (KeyError, TypeError, AttributeError) as error:
        return [f"the run record is malformed: {error!r}"]


def _judge(record: Mapping, revision: str, data: Mapping[str, object], proofs: Sequence[dict]) -> list[str]:
    if record["schema"] != RECORD_SCHEMA:
        return [f"the run record has schema {record['schema']!r}, not {RECORD_SCHEMA}"]
    problems = []
    if record["revision"] != revision:
        problems.append(f"the record is of revision {record['revision']}, not of the tested revision {revision}")
    if record["working_tree"] != "clean":
        problems.append("the run's working tree held changes beyond its revision")
    if record["inventory_sha256"] != digest(INVENTORY):
        problems.append("the record is of another proof inventory than this revision's")
    if record["verifier"] != verifier(data):
        problems.append("the record names another verifier than the inventory pins")
    directory = f"{relative(RESULTS)}/{record['revision']}/{record['attempt']}"
    if record["directory"] != directory:
        problems.append(f"the record's evidence lies in {record['directory']}, not in its attempt's {directory}")
    if record["verdict"] != "verified":
        problems.append(f"the run failed: {record['failure']}")
    registered = [proof["id"] for proof in proofs]
    selected = [proof["id"] for proof in record["proofs"]]
    if not record["selection"]["complete_inventory"] or selected != registered:
        missing = [proof for proof in registered if proof not in selected]
        problems.append(f"the run selected {len(selected)} of the {len(registered)} registered proofs; it lacks {missing}")
    by_package: dict[str, int] = {}
    for proof in proofs:
        by_package[proof["package"]] = by_package.get(proof["package"], 0) + 1
    discovered = {package["package"]: package for package in record["packages"]}
    for package, count in by_package.items():
        entry = discovered.get(package)
        if entry is None:
            problems.append(f"{package}: its harnesses were never discovered")
        elif entry["outcome"] != "discovered" or entry["compiled"] != count:
            problems.append(f"{package}: discovery {entry['outcome']} with {entry['compiled']} of {count} registered harnesses")
    for proof in record["proofs"]:
        if proof["outcome"] != "verified":
            reason = f": {proof['reason']}" if proof.get("reason") else ""
            problems.append(f"{proof['id']}: {proof['outcome']}{reason}")
            continue
        expected = {"evidence": f"{directory}/{proof['id']}-typed.json", "report": f"{directory}/{proof['id']}.json"}
        for kind, path in expected.items():
            if proof.get(kind) != path or not (ROOT / path).is_file():
                problems.append(f"{proof['id']}: its {kind} {path} is missing")
    counts = record["counts"]
    for count in ("discovered", "selected", "executed", "completed"):
        if counts[count] != len(registered):
            problems.append(f"the run {count} {counts[count]} of the {len(registered)} registered proofs")
    return problems


def render(record: object, problems: Sequence[str]) -> str:
    verdict = "verified" if not problems else "refused"
    if not isinstance(record, Mapping):
        lines = [f"## Kani proofs: {verdict}", ""]
    else:
        lines = [f"## Kani proofs of revision `{record.get('revision')}`: {verdict}", ""]
        try:
            lines += _render_record(record)
        except (KeyError, TypeError, AttributeError, ValueError):
            lines += ["The run record is malformed.", ""]
    if problems:
        lines += ["Refused because:", ""]
        lines += [f"- {problem}" for problem in problems]
    return "\n".join(lines).rstrip() + "\n"


def _render_record(record: Mapping) -> list[str]:
    counts = record["counts"]
    lines = [
        f"{counts['completed']} of {counts['selected']} selected proofs verified after compiled discovery of "
        f"{counts['discovered']} harnesses, {counts['executed']} executed, in {record['seconds']:.1f} s. "
        f"The largest process the run started peaked at {record['peak_process_rss_kib'] / 1024:.0f} MiB.",
        "",
    ]
    owners = record.get("owner_tests")
    if owners:
        lines += [
            f"The proof packages' ordinary unit tests {owners['outcome']} in {owners['seconds']:.1f} s, "
            "built and run on this runner before the proofs.",
            "",
        ]
    lines += [
        "| Family | Proofs | Verified | Discovery | Proof runs | Solver |",
        "| --- | ---: | ---: | ---: | ---: | ---: |",
    ]
    for family in record["families"]:
        discovery = family["discovery_seconds"]
        lines.append(
            f"| `{family['package']}` | {family['proofs']} | {family['verified']} | "
            f"{'—' if discovery is None else f'{discovery:.1f} s'} | {family['proof_seconds']:.1f} s | "
            f"{family['solver_seconds']:.1f} s |"
        )
    lines += ["", "| Proof | Outcome | Run | Solver |", "| --- | --- | ---: | ---: |"]
    for proof in record["proofs"]:
        seconds = proof.get("seconds")
        solver = proof.get("solver_seconds")
        lines.append(
            f"| `{proof['id']}` | {proof['outcome']} | {'—' if seconds is None else f'{seconds:.1f} s'} | "
            f"{'—' if solver is None else f'{solver:.1f} s'} |"
        )
    return lines + [""]


def verify(record_path: Path, revision: str, data: Mapping[str, object], proofs: Sequence[dict]) -> int:
    record = None
    try:
        record = json.loads(record_path.read_text())
    except FileNotFoundError:
        problems = judge(None, revision, data, proofs)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        problems = [f"the run record {record_path} is unreadable: {error}"]
    else:
        problems = judge(record, revision, data, proofs)
    summary = render(record, problems)
    sys.stdout.write(summary)
    step_summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if step_summary:
        with open(step_summary, "a", encoding="utf-8") as output:
            output.write(summary)
    return 1 if problems else 0


def main() -> int:
    parser = argparse.ArgumentParser()
    actions = parser.add_subparsers(dest="action", required=True)
    actions.add_parser("validate", help="check the inventory without running a solver")
    actions.add_parser("identity", help="name the pinned verifier for a cache key")
    test = actions.add_parser("test", help="verify the selected proofs and record the run")
    test.add_argument("filter", nargs="?")
    test.add_argument("--record", type=Path, help="also write the run's record here")
    test.add_argument("--owner-tests", action="store_true", help="first run the proof packages' unit tests")
    check = actions.add_parser("verify", help="judge a run record for the complete inventory")
    check.add_argument("record", type=Path)
    check.add_argument("--revision", required=True)
    args = parser.parse_args()
    data, proofs = inventory()
    if args.action == "validate":
        print(f"{len(proofs)} registered Kani proof(s)")
        return 0
    if args.action == "identity":
        print(identity(data))
        return 0
    if args.action == "verify":
        return verify(args.record, args.revision, data, proofs)
    selected = [p for p in proofs if not args.filter or args.filter in p["id"]]
    if not selected:
        parser.error(f"no proof matches {args.filter!r}")
    run(selected, proofs, data, args.filter, args.record, args.owner_tests)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (RuntimeError, AssertionError, KeyError, subprocess.TimeoutExpired) as error:
        print(error, file=sys.stderr)
        sys.exit(1)
