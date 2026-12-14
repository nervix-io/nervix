#!/usr/bin/env python3

"""Check the security-service review for each Nervix FIPS release image."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from pathlib import Path, PurePosixPath

from scripts import fips_module, fips_service_artifacts
from scripts.fips_module import COMMIT, DIGEST, IDENTIFIER, SHA256, Fields, FipsError

INVENTORY = Path("tests/fips-services.toml")
REPORTS = {
    "image": "image.toml",
    "source": "source-review.txt",
    "cargo": "cargo-build-graph.toml",
    "linkage": "native-linkage.toml",
    "loads": "runtime-loads.toml",
    "operations": "operations.toml",
}
OUTCOMES = ("approved", "refused", "non-security", "unreachable")
CUSTOMER_MANAGED = "customer-managed"
TYPED_REFUSAL = re.compile(r"[a-zA-Z_][a-zA-Z0-9_]*(?:::[a-zA-Z_][a-zA-Z0-9_]*)+")


@dataclass(frozen=True)
class Operation:
    identifier: str
    outcome: str
    owner: str
    sources: tuple[str, ...]
    scope: str
    reason: str
    service: str | None
    parameters: tuple[str, ...]
    indicator_unavailable: str | None
    qualification_blocker: str | None
    # The module manifest's assumptions an approved operation's coverage rests on.
    assumptions: tuple[str, ...]


def parse_inventory(text: str) -> dict[str, Operation]:
    fields = Fields(fips_module.parse_evidence(text, "service inventory"), "the service inventory")
    inventory: dict[str, Operation] = {}
    for row in fields.tables("operation", "operation"):
        identifier = row.text("id", IDENTIFIER, "a service identifier")
        outcome = row.choice("outcome", (*OUTCOMES, CUSTOMER_MANAGED))
        owner = row.text("owner")
        sources = row.texts("sources", empty=False)
        scope = row.text("scope")
        reason = row.text("reason")
        service = None
        parameters = ()
        indicator_unavailable = None
        qualification_blocker = None
        assumptions: tuple[str, ...] = ()
        if outcome == "approved":
            service = row.text("service")
            parameters = row.texts("parameters", empty=False)
            indicator_unavailable = row.text("indicator_unavailable", required=False)
            qualification_blocker = row.text("qualification_blocker", required=False)
            assumptions = row.texts("assumptions", required=False, empty=False)
        row.finish()
        assert identifier is not None and outcome is not None and owner is not None
        assert scope is not None and reason is not None
        if identifier in inventory:
            raise FipsError(f"the service inventory declares {identifier} twice")
        inventory[identifier] = Operation(
            identifier, outcome, owner, sources, scope, reason, service, parameters,
            indicator_unavailable, qualification_blocker, assumptions,
        )
    fields.finish()
    return inventory


def check_sources(inventory: Mapping[str, Operation], root: Path) -> None:
    for operation in inventory.values():
        for source in operation.sources:
            path = PurePosixPath(source)
            if path.is_absolute() or ".." in path.parts or not path.parts or not (root / path).exists():
                raise FipsError(f"{operation.identifier}: {source!r} does not name a repository source")


def check_assumptions(inventory: Mapping[str, Operation], manifest: fips_module.Manifest) -> None:
    """Hold each operation's assumptions to the module manifest, which declares every one and
    names it in every claim the module's evidence supports."""

    declared = {assumption.id for assumption in manifest.assumptions}
    for operation in inventory.values():
        for identifier in operation.assumptions:
            if identifier not in declared:
                raise FipsError(
                    f"{operation.identifier}: rests on assumption {identifier!r}, which the module manifest does not declare"
                )
            if identifier not in manifest.module.assumptions:
                raise FipsError(
                    f"{operation.identifier}: rests on assumption {identifier!r}, which the module's claims do not name"
                )


@dataclass(frozen=True)
class ImageIdentity:
    target: str
    revision: str
    digest: str

    def compare(self, fields: Fields) -> None:
        for name, expected in (("target", self.target), ("revision", self.revision), ("digest", self.digest)):
            actual = fields.text(name)
            if actual is not None and actual != expected:
                fields.fail(f"{fields.where}: {name} {actual!r} does not match the selected candidate's {expected!r}")


def _digest(path: Path) -> str:
    with path.open("rb") as report:
        if not report.read(1):
            raise FipsError(f"{path}: empty evidence")
        report.seek(0)
        return hashlib.file_digest(report, "sha256").hexdigest()


def evidence_hashes(directory: Path, inventory: Path) -> dict[str, str]:
    digests = {name: _digest(directory / path) for name, path in REPORTS.items()}
    digests["inventory"] = _digest(inventory)
    return digests


def _check_review(
    fields: Fields, identity: ImageIdentity, as_of: date, built_on: object, digests: Mapping[str, str],
) -> None:
    identity.compare(fields)
    fields.text("reviewer")
    fields.url("review")
    reviewed = fields.day("reviewed_on")
    expires = fields.day("expires_on")
    if reviewed is not None and type(built_on) is date and reviewed < built_on:
        fields.fail(f"{fields.where}: review predates the image built on {built_on}")
    if reviewed is not None and expires is not None and not reviewed <= as_of <= expires:
        fields.fail(f"{fields.where}: {as_of} is outside the review dates {reviewed} through {expires}")
    hashes = fields.table("sha256", "the reviewed evidence hashes")
    if hashes is not None:
        for source, observed in digests.items():
            reviewed_hash = hashes.text(source, SHA256, "a sha256 evidence hash")
            if reviewed_hash is not None and reviewed_hash != observed:
                hashes.fail(f"{source} evidence changed since the review")
        hashes.finish()


def _check_parameters(fields: Fields, operation: Operation) -> None:
    parameters = fields.table("parameters", f"{operation.identifier} parameters")
    if parameters is None:
        return
    for name in operation.parameters:
        value = parameters.get(name)
        if isinstance(value, str) and value.strip():
            continue
        if value is not None and type(value) not in (int, bool):
            parameters.fail(f"{parameters.where}: {name} needs an observed value")
    parameters.finish()


def _check_approval(fields: Fields, operation: Operation) -> None:
    service = fields.text("service")
    if service is not None and service != operation.service:
        fields.fail(f"{operation.identifier}: expected {operation.service}, observed {service}")
    indicator = fields.choice("indicator", ("approved", "unavailable", "unapproved"))
    if indicator == "unapproved":
        fields.fail(f"{operation.identifier}: the module indicated an unapproved operation")
    if indicator == "unavailable" and operation.indicator_unavailable is None:
        fields.fail(f"{operation.identifier}: the module service indicator is required")
    _check_parameters(fields, operation)


def _check_observations(
    fields: Fields, identity: ImageIdentity, inventory: Mapping[str, Operation], files: set[str],
) -> None:
    identity.compare(fields)
    seen: set[str] = set()
    for observation in fields.tables("operation", "observed operation"):
        identifier = observation.text("id", IDENTIFIER, "a service identifier")
        if identifier is None:
            continue
        if identifier in seen:
            observation.fail(f"{identifier}: more than one observation for the same operation")
            continue
        seen.add(identifier)
        operation = inventory.get(identifier)
        if operation is None:
            observation.fail(f"{identifier}: unaccounted security operation or configuration")
            continue
        if operation.outcome == CUSTOMER_MANAGED:
            observation.fail(f"{identifier}: customer connector use belongs in the source review")
            continue
        outcome = observation.choice("outcome", OUTCOMES)
        fips_service_artifacts.evidence_file(observation, files)
        if outcome != operation.outcome:
            observation.fail(f"{identifier}: expected {operation.outcome}, observed {outcome}")
        elif outcome == "approved":
            _check_approval(observation, operation)
        elif outcome == "refused":
            observation.text("refusal", TYPED_REFUSAL, "a typed refusal from the owning path")
            if observation.flag("before_effect") is False:
                observation.fail(f"{identifier}: refusal happened after a security effect")
        observation.finish()
    for missing in sorted(inventory.keys() - seen):
        operation = inventory[missing]
        if operation.outcome != CUSTOMER_MANAGED:
            fields.fail(f"{missing}: no evidence for the required {operation.outcome} outcome")
    fields.finish()


def _check_evidence_files(directory: Path, files: set[str], reviewed: Fields) -> None:
    hashes = reviewed.table("artifacts", "the reviewed evidence attachments")
    if hashes is None:
        return
    for name in sorted(files - {REPORTS["source"]}):
        expected = hashes.text(name, SHA256, "a sha256 artifact hash")
        if expected is None:
            continue
        path = directory / name
        try:
            resolved = path.resolve(strict=True)
            if not resolved.is_relative_to(directory.resolve() / "artifacts"):
                hashes.fail(f"{name}: an evidence attachment must be under artifacts/")
                continue
            actual = _digest(resolved)
        except (FipsError, OSError) as error:
            hashes.fail(f"{name}: the reviewed attachment could not be read: {error}")
            continue
        if expected != actual:
            hashes.fail(f"{name}: the reviewed attachment has changed")
    hashes.finish()


def _read(path: Path) -> dict[str, object]:
    return fips_module.parse_evidence(path.read_text(encoding="utf-8"), str(path))


def _record(path: Path) -> tuple[dict[str, object], str]:
    contents = path.read_bytes()
    if not contents:
        raise FipsError(f"{path}: empty evidence")
    return fips_module.parse_evidence(contents.decode("utf-8"), str(path)), hashlib.sha256(contents).hexdigest()


def _load_reports(directory: Path, digests: dict[str, str]) -> dict[str, dict[str, object]]:
    records: dict[str, dict[str, object]] = {}
    for name, filename in REPORTS.items():
        path = directory / filename
        if name == "image":
            continue
        if name == "source":
            digests[name] = _digest(path)
            continue
        records[name], digests[name] = _record(path)
    return records


def _artifact_fields(report: str, data: object, identity: ImageIdentity, problems: list[str]) -> Fields:
    fields = Fields(data, report, problems)
    identity.compare(fields)
    return fields


def _module_executables(image: dict[str, object]) -> set[str]:
    paths: set[str] = set()
    executables = image.get("executable")
    if isinstance(executables, list):
        for executable in executables:
            if isinstance(executable, dict) and isinstance(executable.get("path"), str):
                paths.add(executable["path"])
    return paths


def judge(
    module: fips_module.Manifest, identity: ImageIdentity, as_of: date, directory: Path,
    inventory: Mapping[str, Operation], inventory_digest: str,
) -> list[str]:
    """Return every failed condition for the named candidate. A missing input refuses the release."""

    problems = [
        f"{operation.identifier}: qualification pending. {operation.qualification_blocker}"
        for operation in inventory.values()
        if operation.qualification_blocker is not None
    ]
    try:
        image, image_digest = _record(directory / REPORTS["image"])
        verdict = fips_module.judge_release(module, identity.target, as_of, image)
        problems.extend(reason.text for reason in verdict.reasons)
        identity.compare(Fields(image, "the image evidence", problems))
        digests = {"image": image_digest, "inventory": inventory_digest}
        records = _load_reports(directory, digests)
        review = Fields(_read(directory / "review.toml"), "the service review", problems)
        _check_review(review, identity, as_of, image.get("built_on"), digests)
        cargo = _artifact_fields("the Cargo build graph", records["cargo"], identity, problems)
        native = _artifact_fields("the native linkage evidence", records["linkage"], identity, problems)
        loads = _artifact_fields("the runtime load evidence", records["loads"], identity, problems)
        files = fips_service_artifacts.check_artifacts(
            cargo, native, loads, review, module.module, _module_executables(image),
            {name: operation.outcome for name, operation in inventory.items()},
            requires_cuda=module.target(identity.target).accelerator == "cuda",
        )
        _check_observations(
            Fields(records["operations"], "the operation evidence", problems), identity, inventory, files
        )
        _check_evidence_files(directory, files, review)
        review.finish()
    except (FipsError, OSError, UnicodeError) as error:
        problems.append(str(error))
    return problems


def _release_images(images: Sequence[str], targets: Sequence[str]) -> dict[str, str]:
    selected: dict[str, str] = {}
    for item in images:
        target, _, digest = item.partition("=")
        if target not in targets or not DIGEST.fullmatch(digest):
            raise FipsError(f"--image {item!r} must name a requested target and its sha256 digest")
        if target in selected:
            raise FipsError(f"--image was given twice for {target!r}")
        selected[target] = digest
    missing = sorted(set(targets) - selected.keys())
    if missing:
        raise FipsError(f"--image is required for {', '.join(missing)}")
    if len(set(selected.values())) != len(selected):
        raise FipsError("two release targets use the same image digest")
    return selected


def _run_release(
    options: argparse.Namespace, manifest: fips_module.Manifest, inventory: Mapping[str, Operation],
    inventory_digest: str,
) -> int:
    as_of = date.fromisoformat(options.as_of)
    targets = options.target or [target.id for target in manifest.targets]
    if not COMMIT.fullmatch(options.revision):
        raise FipsError("--revision must be the full Git revision of the release candidate")
    digests = _release_images(options.image, targets)
    results: dict[str, list[str]] = {}
    for target in targets:
        manifest.target(target)
        if target in results:
            raise FipsError(f"target {target!r} was requested twice")
        results[target] = judge(
            manifest, ImageIdentity(target, options.revision, digests[target]), as_of, options.evidence / target,
            inventory, inventory_digest,
        )
    if options.json:
        print(json.dumps(results, indent=2))
    else:
        for target, problems in results.items():
            print(f"{target}: {'refused' if problems else 'security services accounted for'}")
            for problem in problems:
                print(f"  {problem}")
    return int(any(results.values()))


def main(arguments: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("."))
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("check", help="hold the service inventory to the source tree")
    hashes = commands.add_parser("hashes", help="print the fingerprints of one candidate's evidence")
    hashes.add_argument("candidate", type=Path)
    release = commands.add_parser("release", help="judge the reviewed evidence for the candidate images")
    release.add_argument("--as-of", required=True)
    release.add_argument("--revision", required=True)
    release.add_argument("--evidence", required=True, type=Path)
    release.add_argument("--image", action="append", default=[], metavar="TARGET=DIGEST")
    release.add_argument("--target", action="append", default=[])
    release.add_argument("--json", action="store_true")
    options = parser.parse_args(arguments)
    inventory_path = options.root / INVENTORY
    try:
        inventory_bytes = inventory_path.read_bytes()
        inventory = parse_inventory(inventory_bytes.decode("utf-8"))
        check_sources(inventory, options.root)
        manifest = fips_module.parse_manifest((options.root / fips_module.MANIFEST).read_text(encoding="utf-8"))
        check_assumptions(inventory, manifest)
        if options.command == "check":
            print(f"{len(inventory)} security-service operations are mapped to repository sources")
            return 0
        if options.command == "hashes":
            fingerprints = evidence_hashes(options.candidate, inventory_path)
            print("[sha256]")
            for report, digest in fingerprints.items():
                print(f'{report} = "{digest}"')
            return 0
        return _run_release(options, manifest, inventory, hashlib.sha256(inventory_bytes).hexdigest())
    except (FipsError, OSError, ValueError) as error:
        print(f"fips service error: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
