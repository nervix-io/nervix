#!/usr/bin/env python3

"""Decide what a Nervix FIPS image may claim about the validated AWS-LC module it embeds.

`tests/fips-module.toml` records the AWS-LC FIPS module the FIPS builds link (the crate, its
checksum and the AWS-LC source commit it bundles), the CMVP certificates and security advisories
that decide whether a validated-module claim holds, the images the claim is for, the porting rule
and its caveat, the operator's obligations, the dated recheck of the certificates and advisories,
written confirmations for host operating systems, and the assumptions a claim rests on where only
AWS, the certificate holder, or atsec, the lab, could settle a question. The FIPS Module Claims
section of docs/src/cryptography.md explains every field and verdict.

`check` holds the manifest to the repository: Cargo.lock selects exactly the pinned crate version
and checksum, the symbol prefix follows that version, the crypto boundary verifies the version
string the manifest pins, every target names a stage its Dockerfile defines, and the crate's
source, when Cargo has downloaded it, bundles the pinned AWS-LC commit.

`inspect --build fips|ordinary [--require-module] PATH...` or `inspect --build ... --image IMAGE`
reads each executable's symbols and dynamic section and refuses one that links an AWS-LC module
other than its build's, two modules, another libcrypto or a cryptography library it loads, or,
in a FIPS build, lacks the module's statically linked version symbol. `build-record --target-dir
DIR` writes how a FIPS build built its module, from the settings the crate's build script reported
reading; the FIPS image builder runs both. `evidence --image IMAGE --target ID` records a built FIPS
image's evidence for `release`, with Docker: what the image is, the build record it carries, and
how each executable that links the module links it and what it reports when it runs.

`release --as-of DATE [--target ID]... [--image FILE]...` decides, for each target, whether a
release on that date may claim the validated module. An active certificate for the module's linkage
must list its exact source and version; no advisory may affect the pinned module; the certificates
and advisories must have been rechecked at most `max_age_days` before the date; the target's
operating system must be one the certificate lists; its build must enable the FIPS module; no
assumption the claim rests on may be refuted; and the image's evidence must identify it completely,
built with the crate settings the approved build requires and none it forbids. A claim that rests
on an assumption nobody has confirmed names it.

`deployment --as-of DATE --image FILE --host FILE [--target ID]` classifies one deployment of a
released image: `tested` on an operational environment the certificate lists, `ported` under the
Management Manual's porting rule on any other host running the listed operating system,
`ported-with-confirmation` on a host operating system a recorded written confirmation names, and
otherwise no claim, with every reason.

`release` and `deployment` print a report, or JSON with `--json`, and exit 0 when every judged claim
holds, 1 when one does not, and 2 for a usage, manifest or file error; `inspect` exits 1 when an
executable departs from its build's one module. Run them as `python3 -m scripts.fips_module`.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import tempfile
import tomllib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from pathlib import Path

MANIFEST = Path("tests/fips-module.toml")
LOCKFILE = Path("Cargo.lock")
# The crypto boundary's declaration of the version a FIPS build's module must report at start.
BOUNDARY_SOURCE = Path("crates/crypto/src/provider.rs")
BOUNDARY_VERSION = re.compile(r'^pub const FIPS_MODULE_VERSION: &str = "([^"]*)";$', re.MULTILINE)

COMMIT = re.compile(r"[0-9a-f]{40}")
SHA256 = re.compile(r"[0-9a-f]{64}")
DIGEST = re.compile(r"sha256:[0-9a-f]{64}")
HTTPS = re.compile(r"https://\S+")
IDENTIFIER = re.compile(r"[a-z0-9][a-z0-9.-]*")
ADVISORY = re.compile(r"[A-Z][A-Z0-9]*-[0-9A-Za-z-]+")
# An environment variable a crate's build script reads, such as AWS_LC_FIPS_SYS_USE_SYSTEM.
SETTING = re.compile(r"[A-Z][A-Z0-9_]*")
# A Dockerfile stage: `FROM <image> AS <name>`, with any flags before the image.
STAGE = re.compile(r"^FROM\s+\S.*\s+AS\s+(\S+)\s*$", re.IGNORECASE | re.MULTILINE)

LINKAGES = ("static", "dynamic")
CERTIFICATE_STATUSES = ("active", "historical", "revoked")
ADVISORY_STATUSES = ("fixed", "not-affected", "affected")
ASSUMPTION_STATUSES = ("assumed", "confirmed", "refuted")
PARTIES = ("AWS", "atsec")
ACCELERATORS = ("none", "cuda")
# The architecture `uname -m` reports on a host that runs each image platform.
ARCHITECTURES = {"linux/amd64": "x86_64", "linux/arm64": "aarch64"}
# What a CUDA image's evidence names beside its module.
CUDA_LIBRARIES = ("cuda", "cudnn", "onnxruntime")
NO_HYPERVISOR = "none"
# `nm` marks a symbol defined in the text section of the executable with T: the module is linked
# into the executable, not loaded from a shared library.
STATIC_SYMBOL = "T"
VERSION_SYMBOL = "awslc_version_string"

TESTED = "tested"
PORTED = "ported"
CONFIRMED_PORT = "ported-with-confirmation"
NO_CLAIM = "none"
NO_CLAIM_TEXT = "no validated-module claim"


class FipsError(Exception):
    """A manifest, evidence file or request the check cannot judge."""


class Fields:
    """The keys of one TOML table, read one at a time.

    A manifest table refuses its first missing, malformed or unknown key with a FipsError. An
    evidence table collects every such problem instead: an incomplete record refuses the claim, not
    the command.
    """

    def __init__(self, value: object, where: str, problems: list[str] | None = None) -> None:
        self.where = where
        self.problems = problems
        self.read: set[str] = set()
        self.values: dict[str, object] = value if isinstance(value, dict) else {}
        if not isinstance(value, dict):
            self.fail(f"{where} is not a table")

    def fail(self, message: str) -> None:
        if self.problems is None:
            raise FipsError(message)
        self.problems.append(message)

    def get(self, key: str, required: bool = True) -> object | None:
        self.read.add(key)
        if key not in self.values:
            if required:
                self.fail(f"{self.where} lacks {key}")
            return None
        return self.values[key]

    def present(self, key: str) -> bool:
        return key in self.values

    def text(self, key: str, pattern: re.Pattern[str] | None = None, meaning: str = "",
             required: bool = True) -> str | None:
        value = self.get(key, required)
        if value is None:
            return None
        if not isinstance(value, str) or not value.strip():
            self.fail(f"{self.where}: {key} must be non-empty text")
            return None
        if pattern is not None and not pattern.fullmatch(value):
            self.fail(f"{self.where}: {key} {value!r} is not {meaning}")
            return None
        return value

    def choice(self, key: str, choices: Sequence[str]) -> str | None:
        value = self.text(key)
        if value is not None and value not in choices:
            self.fail(f"{self.where}: {key} {value!r} is not one of {', '.join(choices)}")
            return None
        return value

    def url(self, key: str) -> str | None:
        return self.text(key, HTTPS, "an https URL")

    def day(self, key: str, required: bool = True) -> date | None:
        value = self.get(key, required)
        if value is None:
            return None
        if type(value) is not date:
            self.fail(f"{self.where}: {key} must be a date such as 2026-12-08")
            return None
        return value

    def integer(self, key: str) -> int | None:
        value = self.get(key)
        if value is None:
            return None
        if not isinstance(value, int) or isinstance(value, bool):
            self.fail(f"{self.where}: {key} must be a whole number")
            return None
        return value

    def flag(self, key: str) -> bool | None:
        value = self.get(key)
        if value is None:
            return None
        if not isinstance(value, bool):
            self.fail(f"{self.where}: {key} must be true or false")
            return None
        return value

    def texts(self, key: str, required: bool = True, empty: bool = True) -> tuple[str, ...]:
        value = self.get(key, required)
        if value is None:
            return ()
        if not isinstance(value, list) or not all(isinstance(item, str) and item.strip() for item in value):
            self.fail(f"{self.where}: {key} must be a list of non-empty text")
            return ()
        if not value and not empty:
            self.fail(f"{self.where}: {key} is empty")
            return ()
        if len(set(value)) != len(value):
            self.fail(f"{self.where}: {key} names an entry twice")
            return ()
        return tuple(value)

    def table(self, key: str, where: str, required: bool = True) -> Fields | None:
        value = self.get(key, required)
        if value is None:
            return None
        return Fields(value, where, self.problems)

    def tables(self, key: str, where: str, required: bool = True) -> list[Fields]:
        value = self.get(key, required)
        if value is None:
            return []
        if not isinstance(value, list) or not value:
            self.fail(f"{self.where}: {key} must be one or more tables")
            return []
        return [Fields(item, f"{where} {index + 1}", self.problems) for index, item in enumerate(value)]

    def finish(self) -> None:
        unknown = sorted(set(self.values) - self.read)
        if unknown:
            self.fail(f"{self.where} has unknown keys: {', '.join(unknown)}")


@dataclass(frozen=True)
class Module:
    name: str
    crate: str
    crate_version: str
    crate_checksum: str
    source_repository: str
    source_commit: str
    source_branch: str
    version_string: str
    linkage: str
    symbol_prefix: str
    build: str
    # The crate's build settings an approved build sets to exactly these values, and those that
    # change the compiled module or replace it with another, which it never sets.
    required_build_settings: Mapping[str, str]
    forbidden_build_settings: tuple[str, ...]
    assumptions: tuple[str, ...]


@dataclass(frozen=True)
class CertifiedVersion:
    version_string: str
    source_commit: str
    source_archive_sha256: str | None
    affected_by: tuple[str, ...]


@dataclass(frozen=True)
class Environment:
    os: str
    os_id: str
    os_version_id: str
    platform: str
    processor: str
    architecture: str


@dataclass(frozen=True)
class Certificate:
    number: int
    module: str
    standard: str
    level: int
    linkage: str
    status: str
    validated: date
    sunset: date
    lab: str
    url: str
    security_policy: str
    caveat: str
    versions: tuple[CertifiedVersion, ...]
    environments: tuple[Environment, ...]


@dataclass(frozen=True)
class Advisory:
    id: str
    aliases: tuple[str, ...]
    summary: str
    published: date
    url: str
    affects: str
    module: str
    fix_commit: str | None
    note: str | None


@dataclass(frozen=True)
class Assumption:
    id: str
    status: str
    statement: str
    basis: str
    against: str
    tracking: str
    answered_by: str | None
    answered_on: date | None
    reference: str | None


@dataclass(frozen=True)
class Recheck:
    date: date
    max_age_days: int
    by: str
    sources: tuple[str, ...]
    findings: str


@dataclass(frozen=True)
class Port:
    rule: str
    basis: str
    caveat: str


@dataclass(frozen=True)
class Target:
    id: str
    description: str
    dockerfile: str
    stage: str
    platform: str
    os: str
    os_id: str
    os_version_id: str
    fips_build: bool
    accelerator: str

    @property
    def architecture(self) -> str:
        return ARCHITECTURES[self.platform]


@dataclass(frozen=True)
class HostConfirmation:
    os_id: str
    os_version_ids: tuple[str, ...]
    confirmed_by: str
    confirmed_on: date
    reference: str
    scope: str


@dataclass(frozen=True)
class Manifest:
    module: Module
    certificates: tuple[Certificate, ...]
    advisories: tuple[Advisory, ...]
    assumptions: tuple[Assumption, ...]
    recheck: Recheck
    port: Port
    obligations: tuple[str, ...]
    targets: tuple[Target, ...]
    confirmations: tuple[HostConfirmation, ...]

    def target(self, identifier: str) -> Target:
        for target in self.targets:
            if target.id == identifier:
                return target
        declared = ", ".join(target.id for target in self.targets)
        raise FipsError(f"the manifest declares no target {identifier!r}; it declares {declared}")

    def assumption(self, identifier: str) -> Assumption:
        return next(assumption for assumption in self.assumptions if assumption.id == identifier)

    def certificate(self, number: int) -> Certificate:
        return next(certificate for certificate in self.certificates if certificate.number == number)


def parse_manifest(text: str) -> Manifest:
    """The manifest, or a FipsError naming the first fact it lacks or misstates."""

    try:
        document = tomllib.loads(text)
    except tomllib.TOMLDecodeError as error:
        raise FipsError(f"the manifest is not TOML: {error}") from error
    root = Fields(document, "the manifest")
    module = _module(root.table("module", "[module]"))
    certificates = tuple(_certificate(table) for table in root.tables("certificate", "certificate"))
    advisories = tuple(_advisory(table) for table in root.tables("advisory", "advisory", required=False))
    assumptions = tuple(_assumption(table) for table in root.tables("assumption", "assumption", required=False))
    recheck = _recheck(root.table("recheck", "[recheck]"))
    port = _port(root.table("port", "[port]"))
    operator = root.table("operator", "[operator]")
    obligations = operator.texts("obligations", empty=False)  # type: ignore[union-attr]
    operator.finish()  # type: ignore[union-attr]
    targets = tuple(_target(table) for table in root.tables("target", "target"))
    confirmations = tuple(
        _confirmation(table) for table in root.tables("host_os_confirmation", "host_os_confirmation", required=False)
    )
    root.finish()
    manifest = Manifest(
        module, certificates, advisories, assumptions, recheck, port, obligations, targets, confirmations
    )
    _cross_check(manifest)
    return manifest


def _module(table: Fields | None) -> Module:
    assert table is not None
    module = Module(
        name=table.text("name"),  # type: ignore[arg-type]
        crate=table.text("crate", IDENTIFIER, "a crate name"),  # type: ignore[arg-type]
        crate_version=table.text("crate_version", re.compile(r"\d+\.\d+\.\d+"), "a crate version"),  # type: ignore[arg-type]
        crate_checksum=table.text("crate_checksum", SHA256, "a SHA-256 checksum"),  # type: ignore[arg-type]
        source_repository=table.url("source_repository"),  # type: ignore[arg-type]
        source_commit=table.text("source_commit", COMMIT, "a full 40-character commit"),  # type: ignore[arg-type]
        source_branch=table.text("source_branch"),  # type: ignore[arg-type]
        version_string=table.text("version_string"),  # type: ignore[arg-type]
        linkage=table.choice("linkage", LINKAGES),  # type: ignore[arg-type]
        symbol_prefix=table.text("symbol_prefix", re.compile(r"[a-z0-9_]+_"), "a symbol prefix"),  # type: ignore[arg-type]
        build=table.text("build"),  # type: ignore[arg-type]
        required_build_settings=_settings(table.get("required_build_settings")),
        forbidden_build_settings=table.texts("forbidden_build_settings"),
        assumptions=table.texts("assumptions"),
    )
    table.finish()
    for name in module.forbidden_build_settings:
        if not SETTING.fullmatch(name):
            raise FipsError(f"[module]: forbidden_build_settings names {name!r}, which is not a build setting")
    both = sorted(set(module.required_build_settings) & set(module.forbidden_build_settings))
    if both:
        raise FipsError(f"[module] both requires and forbids {', '.join(both)}")
    return module


def _settings(value: object) -> dict[str, str]:
    if not isinstance(value, dict) or not all(
        isinstance(name, str) and SETTING.fullmatch(name) and isinstance(setting, str) and setting
        for name, setting in value.items()
    ):
        raise FipsError("[module]: required_build_settings must map each build setting to its text value")
    return dict(value)


def _certificate(table: Fields) -> Certificate:
    number = table.integer("number")
    where = f"certificate #{number}"
    versions = []
    for version in table.tables("version", f"{where} version"):
        versions.append(
            CertifiedVersion(
                version_string=version.text("version_string"),  # type: ignore[arg-type]
                source_commit=version.text("source_commit", COMMIT, "a full 40-character commit"),  # type: ignore[arg-type]
                source_archive_sha256=version.text(
                    "source_archive_sha256", SHA256, "a SHA-256 checksum", required=False
                ),
                affected_by=version.texts("affected_by", required=False),
            )
        )
        version.finish()
    environments = []
    for environment in table.tables("environment", f"{where} environment"):
        environments.append(
            Environment(
                os=environment.text("os"),  # type: ignore[arg-type]
                os_id=environment.text("os_id"),  # type: ignore[arg-type]
                os_version_id=environment.text("os_version_id"),  # type: ignore[arg-type]
                platform=environment.text("platform"),  # type: ignore[arg-type]
                processor=environment.text("processor"),  # type: ignore[arg-type]
                architecture=environment.choice("architecture", tuple(ARCHITECTURES.values())),  # type: ignore[arg-type]
            )
        )
        environment.finish()
    certificate = Certificate(
        number=number,  # type: ignore[arg-type]
        module=table.text("module"),  # type: ignore[arg-type]
        standard=table.text("standard"),  # type: ignore[arg-type]
        level=table.integer("level"),  # type: ignore[arg-type]
        linkage=table.choice("linkage", LINKAGES),  # type: ignore[arg-type]
        status=table.choice("status", CERTIFICATE_STATUSES),  # type: ignore[arg-type]
        validated=table.day("validated"),  # type: ignore[arg-type]
        sunset=table.day("sunset"),  # type: ignore[arg-type]
        lab=table.text("lab"),  # type: ignore[arg-type]
        url=table.url("url"),  # type: ignore[arg-type]
        security_policy=table.url("security_policy"),  # type: ignore[arg-type]
        caveat=table.text("caveat"),  # type: ignore[arg-type]
        versions=tuple(versions),
        environments=tuple(environments),
    )
    table.finish()
    if certificate.sunset <= certificate.validated:
        raise FipsError(f"{where} reaches its sunset {certificate.sunset} before its validation {certificate.validated}")
    return certificate


def _advisory(table: Fields) -> Advisory:
    advisory = Advisory(
        id=table.text("id", ADVISORY, "an advisory identifier such as CVE-2026-134056"),  # type: ignore[arg-type]
        aliases=table.texts("aliases", required=False),
        summary=table.text("summary"),  # type: ignore[arg-type]
        published=table.day("published"),  # type: ignore[arg-type]
        url=table.url("url"),  # type: ignore[arg-type]
        affects=table.text("affects"),  # type: ignore[arg-type]
        module=table.choice("module", ADVISORY_STATUSES),  # type: ignore[arg-type]
        fix_commit=table.text("fix_commit", COMMIT, "a full 40-character commit", required=False),
        note=table.text("note", required=False),
    )
    table.finish()
    if (advisory.module == "fixed") != (advisory.fix_commit is not None):
        raise FipsError(f"advisory {advisory.id}: a fix commit is recorded exactly when the module is fixed")
    return advisory


def _assumption(table: Fields) -> Assumption:
    assumption = Assumption(
        id=table.text("id", IDENTIFIER, "a lowercase identifier"),  # type: ignore[arg-type]
        status=table.choice("status", ASSUMPTION_STATUSES),  # type: ignore[arg-type]
        statement=table.text("statement"),  # type: ignore[arg-type]
        basis=table.text("basis"),  # type: ignore[arg-type]
        against=table.text("against"),  # type: ignore[arg-type]
        tracking=table.url("tracking"),  # type: ignore[arg-type]
        answered_by=table.text("answered_by", required=False),
        answered_on=table.day("answered_on", required=False),
        reference=table.text("reference", required=False),
    )
    table.finish()
    answer = (assumption.answered_by, assumption.answered_on, assumption.reference)
    if assumption.status == "assumed" and any(part is not None for part in answer):
        raise FipsError(f"assumption {assumption.id} is open, so it records no answer")
    if assumption.status != "assumed" and any(part is None for part in answer):
        raise FipsError(f"assumption {assumption.id} is {assumption.status}: record answered_by, answered_on and reference")
    if assumption.answered_by is not None and assumption.answered_by not in PARTIES:
        raise FipsError(f"assumption {assumption.id}: only {' or '.join(PARTIES)} can answer it")
    return assumption


def _recheck(table: Fields | None) -> Recheck:
    assert table is not None
    recheck = Recheck(
        date=table.day("date"),  # type: ignore[arg-type]
        max_age_days=table.integer("max_age_days"),  # type: ignore[arg-type]
        by=table.text("by"),  # type: ignore[arg-type]
        sources=table.texts("sources", empty=False),
        findings=table.text("findings"),  # type: ignore[arg-type]
    )
    table.finish()
    if recheck.max_age_days < 1:
        raise FipsError("[recheck]: max_age_days must be at least 1")
    if not all(HTTPS.fullmatch(source) for source in recheck.sources):
        raise FipsError("[recheck]: every source must be an https URL")
    return recheck


def _port(table: Fields | None) -> Port:
    assert table is not None
    port = Port(table.text("rule"), table.text("basis"), table.text("caveat"))  # type: ignore[arg-type]
    table.finish()
    return port


def _target(table: Fields) -> Target:
    target = Target(
        id=table.text("id", IDENTIFIER, "a lowercase identifier"),  # type: ignore[arg-type]
        description=table.text("description"),  # type: ignore[arg-type]
        dockerfile=table.text("dockerfile"),  # type: ignore[arg-type]
        stage=table.text("stage"),  # type: ignore[arg-type]
        platform=table.choice("platform", tuple(ARCHITECTURES)),  # type: ignore[arg-type]
        os=table.text("os"),  # type: ignore[arg-type]
        os_id=table.text("os_id"),  # type: ignore[arg-type]
        os_version_id=table.text("os_version_id"),  # type: ignore[arg-type]
        fips_build=table.flag("fips_build"),  # type: ignore[arg-type]
        accelerator=table.choice("accelerator", ACCELERATORS),  # type: ignore[arg-type]
    )
    table.finish()
    return target


def _confirmation(table: Fields) -> HostConfirmation:
    confirmation = HostConfirmation(
        os_id=table.text("os_id"),  # type: ignore[arg-type]
        os_version_ids=table.texts("os_version_ids", empty=False),
        confirmed_by=table.choice("confirmed_by", PARTIES),  # type: ignore[arg-type]
        confirmed_on=table.day("confirmed_on"),  # type: ignore[arg-type]
        reference=table.text("reference"),  # type: ignore[arg-type]
        scope=table.text("scope"),  # type: ignore[arg-type]
    )
    table.finish()
    return confirmation


def _unique(kind: str, names: Sequence[object]) -> None:
    repeated = sorted({str(name) for name in names if names.count(name) > 1})
    if repeated:
        raise FipsError(f"the manifest declares {kind} {', '.join(repeated)} more than once")


def _cross_check(manifest: Manifest) -> None:
    """Every reference names a declared entry, and no affected certified source is called fixed."""

    _unique("certificate", [certificate.number for certificate in manifest.certificates])
    _unique("advisory", [advisory.id for advisory in manifest.advisories])
    _unique("assumption", [assumption.id for assumption in manifest.assumptions])
    _unique("target", [target.id for target in manifest.targets])
    _unique("a confirmation for", [confirmation.os_id for confirmation in manifest.confirmations])
    assumptions = {assumption.id for assumption in manifest.assumptions}
    for identifier in manifest.module.assumptions:
        if identifier not in assumptions:
            raise FipsError(f"[module] rests on assumption {identifier!r}, which the manifest does not declare")
    advisories = {advisory.id: advisory for advisory in manifest.advisories}
    for certificate in manifest.certificates:
        for version in certificate.versions:
            for identifier in version.affected_by:
                advisory = advisories.get(identifier)
                if advisory is None:
                    raise FipsError(
                        f"certificate #{certificate.number} names advisory {identifier}, which the manifest does not declare"
                    )
                if version.source_commit == manifest.module.source_commit and advisory.module != "affected":
                    raise FipsError(
                        f"the module is pinned to {version.version_string} at {version.source_commit}, which "
                        f"{identifier} affects, so the advisory must say the module is affected"
                    )


def parse_evidence(text: str, what: str) -> dict[str, object]:
    """An image or host evidence record; its fields are judged by the claim it is offered for."""

    try:
        return tomllib.loads(text)
    except tomllib.TOMLDecodeError as error:
        raise FipsError(f"the {what} is not TOML: {error}") from error


def check_repository(manifest: Manifest, root: Path, cargo_home: Path | None = None) -> tuple[list[str], list[str]]:
    """Every way the manifest disagrees with the repository, and notes on what was not verified."""

    problems: list[str] = []
    notes: list[str] = []
    _check_lock(manifest.module, root, problems)
    _check_prefix(manifest.module, problems)
    _check_boundary_version(manifest.module, root, problems)
    for target in manifest.targets:
        _check_stage(target, root, problems)
    _check_crate_source(manifest.module, cargo_home or _cargo_home(), problems, notes)
    return problems, notes


def _check_lock(module: Module, root: Path, problems: list[str]) -> None:
    try:
        lock = tomllib.loads((root / LOCKFILE).read_text(encoding="utf-8"))
    except (OSError, tomllib.TOMLDecodeError) as error:
        problems.append(f"{LOCKFILE} cannot be read: {error}")
        return
    packages = [
        package for package in lock.get("package", []) if isinstance(package, dict) and package.get("name") == module.crate
    ]
    update = f"update {MANIFEST} with its version, checksum, bundled commit and symbol prefix, and recheck it"
    if not packages:
        problems.append(f"{LOCKFILE} selects no {module.crate}, but the manifest pins {module.crate} {module.crate_version}")
        return
    if len(packages) > 1:
        versions = ", ".join(sorted(str(package.get("version")) for package in packages))
        problems.append(f"{LOCKFILE} selects {module.crate} {versions}: the product links one module")
        return
    package = packages[0]
    if package.get("version") != module.crate_version:
        problems.append(
            f"{LOCKFILE} selects {module.crate} {package.get('version')}, but the manifest pins "
            f"{module.crate_version}: {update}"
        )
    elif package.get("checksum") != module.crate_checksum:
        problems.append(
            f"{LOCKFILE} records checksum {package.get('checksum')} for {module.crate} {module.crate_version}, "
            f"but the manifest pins {module.crate_checksum}"
        )


def _check_prefix(module: Module, problems: list[str]) -> None:
    # aws-lc-fips-sys prefixes every symbol with its crate name and version: aws_lc_fips_0_14_4_.
    stem = module.crate.removesuffix("-sys").replace("-", "_")
    expected = f"{stem}_{module.crate_version.replace('.', '_')}_"
    if module.symbol_prefix != expected:
        problems.append(
            f"the symbol prefix {module.symbol_prefix} does not follow {module.crate} {module.crate_version}, "
            f"which prefixes {expected}"
        )


def _check_boundary_version(module: Module, root: Path, problems: list[str]) -> None:
    """The version a FIPS server's start verifies its module reports is the one the manifest pins."""

    try:
        source = (root / BOUNDARY_SOURCE).read_text(encoding="utf-8")
    except OSError as error:
        problems.append(f"{BOUNDARY_SOURCE} cannot be read: {error}")
        return
    declared = BOUNDARY_VERSION.findall(source)
    if len(declared) != 1:
        problems.append(
            f"{BOUNDARY_SOURCE} declares FIPS_MODULE_VERSION {len(declared)} times; it declares once the version "
            f"a FIPS build's module must report"
        )
        return
    if declared[0] != module.version_string:
        problems.append(
            f"{BOUNDARY_SOURCE} verifies that a FIPS build's module reports {declared[0]!r}, but the manifest pins "
            f"{module.version_string!r}: change both with the module's crate"
        )


def _check_stage(target: Target, root: Path, problems: list[str]) -> None:
    try:
        stages = set(STAGE.findall((root / target.dockerfile).read_text(encoding="utf-8")))
    except OSError:
        problems.append(f"target {target.id} names {target.dockerfile}, which does not exist")
        return
    if target.stage not in stages:
        problems.append(f"target {target.id} names stage {target.stage}, which {target.dockerfile} does not define")


def _cargo_home() -> Path:
    configured = os.environ.get("CARGO_HOME")
    return Path(configured) if configured else Path.home() / ".cargo"


def _check_crate_source(module: Module, cargo_home: Path, problems: list[str], notes: list[str]) -> None:
    manifests = sorted((cargo_home / "registry" / "src").glob(f"*/{module.crate}-{module.crate_version}/Cargo.toml"))
    if not manifests:
        notes.append(
            f"the bundled AWS-LC commit is not verified: Cargo has not downloaded {module.crate} "
            f"{module.crate_version} under {cargo_home}"
        )
        return
    for path in manifests:
        try:
            package = tomllib.loads(path.read_text(encoding="utf-8")).get("package", {})
        except (OSError, tomllib.TOMLDecodeError) as error:
            problems.append(f"{path} cannot be read: {error}")
            continue
        commit = package.get("metadata", {}).get(module.crate, {}).get("commit-hash")
        if commit != module.source_commit:
            problems.append(f"{path} bundles AWS-LC {commit}, but the manifest pins {module.source_commit}")
        else:
            notes.append(f"{module.crate} {module.crate_version} bundles aws/aws-lc {commit}, as the manifest pins")


@dataclass(frozen=True)
class Reason:
    """Why a claim does not hold: a stable kind for tools and a sentence for people."""

    kind: str
    text: str


@dataclass(frozen=True)
class ReleaseVerdict:
    target: str
    certificate: int | None
    reasons: tuple[Reason, ...]
    # The open assumptions the claim rests on, and those AWS or atsec confirmed.
    assumptions: tuple[Assumption, ...]
    confirmed: tuple[Assumption, ...]

    @property
    def claimable(self) -> bool:
        return not self.reasons


def judge_release(manifest: Manifest, target_id: str, as_of: date,
                  image: Mapping[str, object] | None) -> ReleaseVerdict:
    """Whether a release of one target on a date may claim the validated module, and why not."""

    target = manifest.target(target_id)
    reasons: list[Reason] = []
    certificate = _applicable_certificate(manifest, as_of, reasons)
    for advisory in manifest.advisories:
        if advisory.module == "affected":
            reasons.append(
                Reason("advisory", f"{advisory.id} ({advisory.summary}) affects the pinned module: {advisory.affects}")
            )
    _judge_recheck(manifest.recheck, as_of, reasons)
    _judge_operating_system(manifest, target, certificate, reasons)
    if not target.fips_build:
        reasons.append(Reason("no-fips-build", f"no Nervix build of {target.id} enables the FIPS module yet"))
    unconfirmed: list[Assumption] = []
    confirmed: list[Assumption] = []
    for identifier in manifest.module.assumptions:
        assumption = manifest.assumption(identifier)
        if assumption.status == "refuted":
            reasons.append(
                Reason(
                    "assumption-refuted",
                    f"{assumption.answered_by} refuted assumption {assumption.id} on {assumption.answered_on} "
                    f"({assumption.reference}): {assumption.statement}",
                )
            )
        elif assumption.status == "confirmed":
            confirmed.append(assumption)
        else:
            unconfirmed.append(assumption)
    reasons.extend(_image_reasons(manifest, target, as_of, image))
    return ReleaseVerdict(
        target.id,
        None if certificate is None else certificate.number,
        tuple(reasons),
        tuple(unconfirmed),
        tuple(confirmed),
    )


def _applicable_certificate(manifest: Manifest, as_of: date, reasons: list[Reason]) -> Certificate | None:
    """The first certificate that covers the pinned module on the date, or why none does."""

    module = manifest.module
    refusals: list[Reason] = []
    for certificate in manifest.certificates:
        name = f"#{certificate.number} ({certificate.module})"
        if certificate.linkage != module.linkage:
            refusals.append(
                Reason(
                    "certificate-inapplicable",
                    f"inapplicable certificate: {name} covers the {certificate.linkage} module, and Nervix links "
                    f"the module {module.linkage}ally",
                )
            )
        elif certificate.status != "active":
            refusals.append(Reason("certificate-not-active", f"certificate {name} is {certificate.status}"))
        elif as_of < certificate.validated:
            refusals.append(
                Reason("certificate-not-active", f"certificate {name} was validated on {certificate.validated}, after {as_of}")
            )
        elif as_of >= certificate.sunset:
            refusals.append(
                Reason("certificate-expired", f"certificate {name} reached its sunset date {certificate.sunset}")
            )
        elif not any(
            version.source_commit == module.source_commit and version.version_string == module.version_string
            for version in certificate.versions
        ):
            listed = "; ".join(f"{version.version_string} at {version.source_commit}" for version in certificate.versions)
            refusals.append(
                Reason(
                    "wrong-source",
                    f"wrong source: {name} lists {listed}, not {module.version_string} at {module.source_commit}",
                )
            )
        else:
            return certificate
    reasons.extend(refusals)
    return None


def _judge_recheck(recheck: Recheck, as_of: date, reasons: list[Reason]) -> None:
    age = (as_of - recheck.date).days
    if age < 0:
        reasons.append(
            Reason(
                "stale-recheck",
                f"the certificates and advisories were rechecked on {recheck.date}, after {as_of}, so the recheck "
                "cannot have informed this release",
            )
        )
    elif age > recheck.max_age_days:
        reasons.append(
            Reason(
                "stale-recheck",
                f"the certificates and advisories were last rechecked on {recheck.date}, {age} days before "
                f"{as_of}; a release needs a recheck at most {recheck.max_age_days} days old",
            )
        )


def _judge_operating_system(manifest: Manifest, target: Target, certificate: Certificate | None,
                            reasons: list[Reason]) -> None:
    certificates = (
        [certificate]
        if certificate is not None
        else [candidate for candidate in manifest.certificates if candidate.linkage == manifest.module.linkage]
    )
    listed = {
        (environment.os_id, environment.os_version_id): environment.os
        for candidate in certificates
        for environment in candidate.environments
    }
    if certificates and (target.os_id, target.os_version_id) not in listed:
        numbers = ", ".join(f"#{candidate.number}" for candidate in certificates)
        names = ", ".join(sorted(set(listed.values())))
        reasons.append(
            Reason("unlisted-os", f"the image's operating system, {target.os}, is not one {numbers} lists ({names})")
        )


def _image_reasons(manifest: Manifest, target: Target, as_of: date,
                   image: Mapping[str, object] | None) -> list[Reason]:
    """Every way the image evidence fails to identify an approved FIPS build of the target."""

    if image is None:
        return [
            Reason(
                "image-evidence",
                "no image evidence: nothing identifies the image's digest, revision, operating system or module",
            )
        ]
    problems: list[str] = []
    settings: list[str] = []
    fields = Fields(dict(image), "the image evidence", problems)
    named = fields.text("target")
    if named is not None and named != target.id:
        problems.append(f"the image evidence is for target {named}, not {target.id}")
    fields.text("image")
    fields.text("digest", DIGEST, "a sha256 image digest")
    fields.text("revision", COMMIT, "a full 40-character Git revision")
    platform = fields.text("platform")
    if platform is not None and platform != target.platform:
        problems.append(f"the image is for {platform}, not {target.platform}")
    os_id, os_version_id = fields.text("os_id"), fields.text("os_version_id")
    if os_id is not None and os_version_id is not None and (os_id, os_version_id) != (target.os_id, target.os_version_id):
        problems.append(f"the image runs {os_id} {os_version_id}, not {target.os}")
    built_on = fields.day("built_on")
    if built_on is not None and built_on > as_of:
        problems.append(f"the image was built on {built_on}, after {as_of}")
    module = fields.table("module", "the image evidence's [module]")
    if module is not None:
        _module_problems(manifest.module, module, problems, settings)
    executables = fields.tables("executable", "the image evidence's executable")
    for executable in executables:
        _executable_problems(manifest.module, executable, problems)
    _accelerator_problems(target, fields, problems)
    fields.finish()
    return [Reason("image-evidence", f"incomplete image identity: {problem}") for problem in problems] + [
        Reason("build-settings", setting) for setting in settings
    ]


def _module_problems(module: Module, fields: Fields, problems: list[str], settings: list[str]) -> None:
    version = fields.text("crate_version")
    if version is not None and version != module.crate_version:
        problems.append(f"the image was built with {module.crate} {version}, not {module.crate_version}")
    checksum = fields.text("crate_checksum", SHA256, "a SHA-256 checksum")
    if checksum is not None and checksum != module.crate_checksum:
        problems.append(f"the image's {module.crate} has checksum {checksum}, not {module.crate_checksum}")
    recorded = fields.get("build_settings")
    if recorded is not None:
        if isinstance(recorded, dict) and all(
            isinstance(name, str) and isinstance(value, str) for name, value in recorded.items()
        ):
            settings.extend(_setting_problems(module, recorded))
        else:
            problems.append(f"{fields.where}: build_settings must map each setting the build read to its text value")
    fields.finish()


def _setting_problems(module: Module, recorded: Mapping[str, str]) -> list[str]:
    """How the build's recorded settings depart from the approved build of the module."""

    problems = []
    for name, value in module.required_build_settings.items():
        actual = recorded.get(name)
        if actual != value:
            done = f"did not set {name}" if actual is None else f"set {name} to {actual!r}"
            problems.append(f"the build {done}; the approved build sets it to {value!r}")
    for name in sorted(recorded):
        for forbidden in module.forbidden_build_settings:
            # The crate also reads a setting suffixed with the Cargo target, such as _x86_64_unknown_linux_gnu.
            if name == forbidden or re.fullmatch(re.escape(forbidden) + r"_[a-z0-9_]+", name):
                problems.append(f"the build set {name}, which changes the compiled module or replaces it")
    return problems


def _executable_problems(module: Module, fields: Fields, problems: list[str]) -> None:
    path = fields.text("path") or fields.where
    symbol = fields.text("version_symbol")
    if symbol is not None and symbol != STATIC_SYMBOL:
        problems.append(
            f"{path}: {module.symbol_prefix}{VERSION_SYMBOL} is {symbol!r}, not a statically linked text symbol "
            f"({STATIC_SYMBOL})"
        )
    if fields.flag("approved_mode") is False:
        problems.append(f"{path} did not start in approved mode with its self-tests and integrity test passed")
    reported = fields.text("reported_version")
    if reported is not None and reported != module.version_string:
        problems.append(f"{path} reports {reported!r}, not {module.version_string!r}")
    fields.finish()


def _accelerator_problems(target: Target, fields: Fields, problems: list[str]) -> None:
    if target.accelerator == "none":
        if fields.present("accelerator"):
            fields.get("accelerator")
            problems.append(f"the image evidence records an accelerator, but {target.id} has none")
        return
    accelerator = fields.table("accelerator", "the image evidence's [accelerator]")
    if accelerator is None:
        return
    kind = accelerator.text("kind")
    if kind is not None and kind != target.accelerator:
        problems.append(f"the image's accelerator is {kind}, not {target.accelerator}")
    for library in CUDA_LIBRARIES:
        accelerator.text(library)
    accelerator.finish()


@dataclass(frozen=True)
class DeploymentVerdict:
    target: str
    deployment_class: str
    certificate: int | None
    reasons: tuple[Reason, ...]
    basis: str
    caveat: str | None
    assumptions: tuple[Assumption, ...]
    confirmed: tuple[Assumption, ...]
    obligations: tuple[str, ...]
    confirmation: HostConfirmation | None
    host: str


@dataclass(frozen=True)
class HostRecord:
    os_id: str
    os_version_id: str
    architecture: str
    platform: str
    hypervisor: str

    def describe(self) -> str:
        return f"{self.platform} ({self.os_id} {self.os_version_id}, {self.architecture}, hypervisor {self.hypervisor})"


def judge_deployment(manifest: Manifest, as_of: date, image: Mapping[str, object] | None,
                     host: Mapping[str, object] | None, target_id: str | None = None) -> DeploymentVerdict:
    """The class of one deployment of a released image on one host, with every reason it has none."""

    named = image.get("target") if image is not None else None
    identifier = target_id or (named if isinstance(named, str) else None)
    if identifier is None:
        raise FipsError("name the target: the image evidence does not name one")
    target = manifest.target(identifier)
    release = judge_release(manifest, target.id, as_of, image)
    reasons = list(release.reasons)
    record = _host_record(target, as_of, image, host, reasons)
    deployment_class, basis, caveat, confirmation = NO_CLAIM, NO_CLAIM_TEXT, None, None
    if not reasons and record is not None and release.certificate is not None:
        certificate = manifest.certificate(release.certificate)
        deployment_class, basis, caveat, confirmation = _classify(manifest, certificate, record, reasons)
    claimed = deployment_class != NO_CLAIM
    return DeploymentVerdict(
        target=target.id,
        deployment_class=deployment_class,
        certificate=release.certificate if claimed else None,
        reasons=tuple(reasons),
        basis=basis,
        caveat=caveat,
        assumptions=release.assumptions,
        confirmed=release.confirmed,
        obligations=manifest.obligations,
        confirmation=confirmation,
        host="an unrecorded host" if record is None else record.describe(),
    )


def _host_record(target: Target, as_of: date, image: Mapping[str, object] | None,
                 host: Mapping[str, object] | None, reasons: list[Reason]) -> HostRecord | None:
    """The host's facts the class depends on, or None with the reasons the record is unusable."""

    if host is None:
        reasons.append(
            Reason("host-evidence", "no host evidence: nothing records the host's operating system, platform or hypervisor")
        )
        return None
    problems: list[str] = []
    fields = Fields(dict(host), "the host evidence", problems)
    digest = fields.text("image_digest", DIGEST, "a sha256 image digest")
    expected = image.get("digest") if image is not None else None
    if digest is not None and isinstance(expected, str) and digest != expected:
        problems.append(f"the host runs image {digest}, not {expected}")
    recorded = fields.day("recorded_on")
    if recorded is not None and recorded > as_of:
        problems.append(f"the host was recorded on {recorded}, after {as_of}")
    os_id, os_version_id = fields.text("os_id"), fields.text("os_version_id")
    fields.text("kernel")
    architecture = fields.text("architecture")
    fields.text("processor")
    platform, hypervisor = fields.text("platform"), fields.text("hypervisor")
    tracing_absent = fields.flag("tracing_tools_absent")
    fields.text("nvidia_driver", required=target.accelerator == "cuda")
    fields.finish()
    reasons.extend(Reason("host-evidence", f"incomplete host evidence: {problem}") for problem in problems)
    if tracing_absent is False:
        reasons.append(
            Reason(
                "tracing-tools",
                "the host evidence does not attest that the tracing tools the security policy forbids in the "
                "operational environment are absent",
            )
        )
    if architecture is not None and architecture != target.architecture:
        reasons.append(
            Reason("architecture", f"the host is {architecture}, and {target.id} is built for {target.architecture}")
        )
    if None in (os_id, os_version_id, architecture, platform, hypervisor):
        return None
    return HostRecord(os_id, os_version_id, architecture, platform, hypervisor)  # type: ignore[arg-type]


def _classify(manifest: Manifest, certificate: Certificate, record: HostRecord,
              reasons: list[Reason]) -> tuple[str, str, str | None, HostConfirmation | None]:
    operating_system = (record.os_id, record.os_version_id)
    environments = [
        environment
        for environment in certificate.environments
        if (environment.os_id, environment.os_version_id) == operating_system
    ]
    port = manifest.port
    if environments:
        if record.hypervisor == NO_HYPERVISOR:
            for environment in environments:
                if environment.platform == record.platform and environment.architecture == record.architecture:
                    return (
                        TESTED,
                        f"#{certificate.number} lists this operational environment: {environment.os} on "
                        f"{environment.platform} ({environment.processor}) without a hypervisor",
                        None,
                        None,
                    )
        return PORTED, f"{port.rule}: {port.basis}", port.caveat, None
    for confirmation in manifest.confirmations:
        if confirmation.os_id == record.os_id and record.os_version_id in confirmation.os_version_ids:
            return (
                CONFIRMED_PORT,
                f"{port.rule}, with {confirmation.confirmed_by}'s written confirmation of {confirmation.confirmed_on} "
                f"({confirmation.reference}): {confirmation.scope}",
                port.caveat,
                confirmation,
            )
    reasons.append(
        Reason(
            "host-os-unconfirmed",
            f"the host runs {record.os_id} {record.os_version_id}, which #{certificate.number} does not list, and no "
            "written confirmation from AWS or atsec covers it",
        )
    )
    return NO_CLAIM, NO_CLAIM_TEXT, None, None


def _assumption_lines(assumptions: Sequence[Assumption], confirmed: Sequence[Assumption]) -> list[str]:
    lines = [
        f"  - rests on unconfirmed assumption {assumption.id}: {assumption.statement} Tracked at {assumption.tracking}."
        for assumption in assumptions
    ]
    lines += [
        f"  - {assumption.answered_by} confirmed assumption {assumption.id} on {assumption.answered_on} "
        f"({assumption.reference})."
        for assumption in confirmed
    ]
    return lines


def render_release(manifest: Manifest, as_of: date, verdicts: Sequence[ReleaseVerdict]) -> str:
    module = manifest.module
    lines = [
        f"FIPS module: {module.version_string}, {module.crate} {module.crate_version} "
        f"(aws/aws-lc {module.source_commit}), linked {module.linkage}",
        f"Judged as of {as_of}; certificates and advisories last rechecked on {manifest.recheck.date}",
        "",
    ]
    for verdict in verdicts:
        target = manifest.target(verdict.target)
        if verdict.claimable:
            certificate = manifest.certificate(verdict.certificate)  # type: ignore[arg-type]
            lines.append(
                f"{target.id} ({target.description}): may claim the module validated under CMVP certificate "
                f"#{certificate.number} ({certificate.module})"
            )
            lines += _assumption_lines(verdict.assumptions, verdict.confirmed)
        else:
            lines.append(f"{target.id} ({target.description}): {NO_CLAIM_TEXT}")
            lines += [f"  - {reason.text}" for reason in verdict.reasons]
    return "\n".join(lines) + "\n"


def render_deployment(verdict: DeploymentVerdict) -> str:
    if verdict.deployment_class == NO_CLAIM:
        lines = [f"{verdict.target} on {verdict.host}: {NO_CLAIM_TEXT}"]
        lines += [f"  - {reason.text}" for reason in verdict.reasons]
        return "\n".join(lines) + "\n"
    lines = [
        f"{verdict.target} on {verdict.host}: {verdict.deployment_class}, CMVP certificate #{verdict.certificate}",
        f"  Basis: {verdict.basis}",
    ]
    if verdict.caveat is not None:
        lines.append(f"  Caveat: {verdict.caveat}")
    lines += _assumption_lines(verdict.assumptions, verdict.confirmed)
    lines.append("  The operator:")
    lines += [f"  - {obligation}" for obligation in verdict.obligations]
    return "\n".join(lines) + "\n"


def _assumption_record(assumption: Assumption) -> dict[str, object]:
    return {
        "id": assumption.id,
        "status": assumption.status,
        "statement": assumption.statement,
        "tracking": assumption.tracking,
        "answered_by": assumption.answered_by,
        "answered_on": None if assumption.answered_on is None else assumption.answered_on.isoformat(),
        "reference": assumption.reference,
    }


def release_record(manifest: Manifest, as_of: date, verdicts: Sequence[ReleaseVerdict]) -> dict[str, object]:
    module = manifest.module
    return {
        "as_of": as_of.isoformat(),
        "module": {
            "version_string": module.version_string,
            "crate": module.crate,
            "crate_version": module.crate_version,
            "source_commit": module.source_commit,
            "linkage": module.linkage,
        },
        "recheck": {"date": manifest.recheck.date.isoformat(), "max_age_days": manifest.recheck.max_age_days},
        "targets": [
            {
                "target": verdict.target,
                "claim": verdict.claimable,
                "certificate": verdict.certificate,
                "reasons": [{"kind": reason.kind, "text": reason.text} for reason in verdict.reasons],
                "assumptions": [_assumption_record(assumption) for assumption in verdict.assumptions],
                "confirmed": [_assumption_record(assumption) for assumption in verdict.confirmed],
            }
            for verdict in verdicts
        ],
    }


def deployment_record(as_of: date, verdict: DeploymentVerdict) -> dict[str, object]:
    confirmation = verdict.confirmation
    return {
        "as_of": as_of.isoformat(),
        "target": verdict.target,
        "host": verdict.host,
        "class": verdict.deployment_class,
        "certificate": verdict.certificate,
        "basis": verdict.basis,
        "caveat": verdict.caveat,
        "reasons": [{"kind": reason.kind, "text": reason.text} for reason in verdict.reasons],
        "assumptions": [_assumption_record(assumption) for assumption in verdict.assumptions],
        "confirmed": [_assumption_record(assumption) for assumption in verdict.confirmed],
        "obligations": list(verdict.obligations),
        "confirmation": None
        if confirmation is None
        else {
            "os_id": confirmation.os_id,
            "os_version_ids": list(confirmation.os_version_ids),
            "confirmed_by": confirmation.confirmed_by,
            "confirmed_on": confirmation.confirmed_on.isoformat(),
            "reference": confirmation.reference,
        },
    }


# An AWS-LC module's symbol prefix, which names its crate and version: aws_lc_0_47_0_ for aws-lc-sys
# 0.47.0 and aws_lc_fips_0_14_4_ for aws-lc-fips-sys 0.14.4.
MODULE_PREFIX = re.compile(r"aws_lc_(fips_)?([0-9]+)_([0-9]+)_([0-9]+)_")
ORDINARY_CRATE = "aws-lc-sys"
BUILDS = ("fips", "ordinary")
# libcrypto functions an executable defines globally without AWS-LC's prefix when it statically links
# another libcrypto beside the module. AWS-LC prefixes its own libcrypto; its libssl keeps the
# OpenSSL names, so SSL_* functions say nothing, and a second libssl would collide with them.
OPENSSL_API = ("CRYPTO_malloc", "EVP_DigestInit_ex", "EVP_EncryptInit_ex", "RAND_bytes", "SHA256_Init")
# A shared library that implements cryptography: OpenSSL's libssl or libcrypto, or another AWS-LC.
CRYPTO_LIBRARY = re.compile(r"lib(ssl|crypto|aws_lc[a-z0-9_]*)\.so")
# `nm` types of a symbol the executable does not define: undefined, and weak undefined.
UNDEFINED = frozenset({"U", "w", "v"})
ELF_MAGIC = b"\x7fELF"


@dataclass(frozen=True, order=True)
class LinkedModule:
    """An AWS-LC module an executable links, as its symbol prefix names it."""

    crate: str
    version: str

    @property
    def prefix(self) -> str:
        stem = self.crate.removesuffix("-sys").replace("-", "_")
        return f"{stem}_{self.version.replace('.', '_')}_"

    def render(self) -> str:
        return f"{self.crate} {self.version}"


@dataclass(frozen=True)
class ExecutableInspection:
    """What one executable links and loads, and every way that departs from its build's one module."""

    path: str
    modules: tuple[LinkedModule, ...]
    # The `nm` type of the build's module's prefixed awslc_version_string, when it links that module.
    version_symbol: str | None
    needed: tuple[str, ...]
    problems: tuple[str, ...]


def parse_symbols(text: str) -> dict[str, str]:
    """Each symbol `nm -P` lists with its type, the defining entry when a name is listed twice."""

    symbols: dict[str, str] = {}
    for line in text.splitlines():
        fields = line.split()
        # A portable line is `name type [value [size]]`; nm prints no other line for an executable.
        if len(fields) < 2 or len(fields[1]) != 1:
            continue
        name, kind = fields[0], fields[1]
        if symbols.get(name, "U") in UNDEFINED:
            symbols[name] = kind
    return symbols


def parse_needed(text: str) -> tuple[str, ...]:
    """The shared libraries `readelf -d` lists as needed."""

    return tuple(re.findall(r"\(NEEDED\)\s+Shared library: \[([^\]]+)\]", text))


def inspect_executable(path: str, symbols_text: str, dynamic_text: str, expected: LinkedModule,
                       require_module: bool) -> ExecutableInspection:
    """Judge one executable against the one module its build links.

    It may link that module alone, statically, or no AWS-LC module at all when it does no
    cryptography and the caller does not require the module; it links no second module and defines
    and loads no other OpenSSL-compatible library.
    """

    symbols = parse_symbols(symbols_text)
    linked: set[LinkedModule] = set()
    for name, kind in symbols.items():
        prefix = MODULE_PREFIX.match(name)
        if kind in UNDEFINED or prefix is None:
            continue
        crate = "aws-lc-fips-sys" if prefix.group(1) else ORDINARY_CRATE
        linked.add(LinkedModule(crate, ".".join(prefix.group(2, 3, 4))))
    modules = tuple(sorted(linked))
    problems: list[str] = []
    if len(modules) > 1:
        listed = ", ".join(module.render() for module in modules)
        problems.append(f"{path} links {len(modules)} AWS-LC modules, {listed}; its build links one, {expected.render()}")
    elif modules and modules[0] != expected:
        problems.append(f"{path} links {modules[0].render()}, but its build links {expected.render()}")
    elif not modules and require_module:
        problems.append(f"{path} links no AWS-LC module, but its build links {expected.render()} into it")
    version_symbol = None
    # The security policy's check: the FIPS module's version function linked into the executable.
    # An ordinary build links only the module functions it calls, which need not include it.
    if expected in linked and expected.crate != ORDINARY_CRATE:
        version_symbol = symbols.get(expected.prefix + VERSION_SYMBOL)
        if version_symbol != STATIC_SYMBOL:
            problems.append(
                f"{path}: {expected.prefix}{VERSION_SYMBOL} is {version_symbol or 'absent'}, not a statically linked "
                f"text symbol ({STATIC_SYMBOL})"
            )
    foreign = []
    for name in OPENSSL_API:
        kind = symbols.get(name)
        # A global definition: nm writes a local symbol's type in lowercase.
        if kind is not None and kind.isupper() and kind not in UNDEFINED:
            foreign.append(name)
    if foreign:
        problems.append(
            f"{path} defines {', '.join(foreign)} outside AWS-LC's prefix: it links another OpenSSL-compatible library"
        )
    needed = parse_needed(dynamic_text)
    loaded = [library for library in needed if CRYPTO_LIBRARY.match(library)]
    if loaded:
        problems.append(f"{path} loads {', '.join(loaded)}, a cryptography library beside its module")
    return ExecutableInspection(path, modules, version_symbol, needed, tuple(problems))


def build_module(build: str, manifest: Manifest, root: Path) -> LinkedModule:
    """The one module a build links: the manifest's FIPS module, or the ordinary module Cargo.lock selects."""

    if build == "fips":
        return LinkedModule(manifest.module.crate, manifest.module.crate_version)
    try:
        lock = tomllib.loads((root / LOCKFILE).read_text(encoding="utf-8"))
    except (OSError, tomllib.TOMLDecodeError) as error:
        raise FipsError(f"{LOCKFILE} cannot be read: {error}") from error
    versions = sorted(
        str(package.get("version"))
        for package in lock.get("package", [])
        if isinstance(package, dict) and package.get("name") == ORDINARY_CRATE
    )
    if len(versions) != 1:
        raise FipsError(f"{LOCKFILE} selects {len(versions)} versions of {ORDINARY_CRATE}; the ordinary build links one")
    return LinkedModule(ORDINARY_CRATE, versions[0])


def inspection_record(inspection: ExecutableInspection) -> dict[str, object]:
    return {
        "path": inspection.path,
        "modules": [module.render() for module in inspection.modules],
        "version_symbol": inspection.version_symbol,
        "needed": list(inspection.needed),
        "problems": list(inspection.problems),
    }


def _elf_files(paths: Sequence[Path]) -> list[Path]:
    """The ELF files the paths name: each file, and every ELF file inside each directory."""

    found: list[Path] = []
    for path in paths:
        if path.is_dir():
            found.extend(candidate for candidate in sorted(path.rglob("*")) if _is_elf(candidate))
        elif _is_elf(path):
            found.append(path)
        else:
            raise FipsError(f"{path} is not an ELF file")
    if not found:
        raise FipsError("the paths name no ELF file to inspect")
    return found


def _is_elf(path: Path) -> bool:
    if not path.is_file() or path.is_symlink():
        return False
    with path.open("rb") as file:
        return file.read(len(ELF_MAGIC)) == ELF_MAGIC


def _tool_output(command: Sequence[str]) -> str:
    try:
        return subprocess.run(command, check=True, capture_output=True, text=True).stdout
    except (OSError, subprocess.CalledProcessError) as error:
        raise FipsError(f"{' '.join(command)} failed: {error}") from error


def _run_inspect(manifest: Manifest, root: Path, build: str, paths: Sequence[Path], require_module: bool,
                 tools: Mapping[str, str], as_json: bool) -> int:
    expected = build_module(build, manifest, root)
    inspections = []
    for path in _elf_files(paths):
        symbols = _tool_output([tools["nm"], "-P", str(path)])
        dynamic = _tool_output([tools["readelf"], "-d", str(path)])
        inspections.append(inspect_executable(str(path), symbols, dynamic, expected, require_module))
    return _report_inspections(inspections, as_json)


def _run_inspect_image(manifest: Manifest, root: Path, build: str, image: str, platform: str,
                       tools: Mapping[str, str], as_json: bool) -> int:
    expected = build_module(build, manifest, root)
    with tempfile.TemporaryDirectory() as directory:
        workdir = Path(directory)
        _copy_from_image(tools["docker"], image, platform, (*IMAGE_EXECUTABLES, IMAGE_BUNDLE), workdir)
        inspections = _inspect_image_executables(workdir, expected, tools)
    return _report_inspections(inspections, as_json)


def _report_inspections(inspections: Sequence[ExecutableInspection], as_json: bool) -> int:
    if as_json:
        print(json.dumps([inspection_record(inspection) for inspection in inspections], indent=2))
    else:
        for inspection in inspections:
            linked = ", ".join(module.render() for module in inspection.modules) or "no AWS-LC module"
            symbol = f", {VERSION_SYMBOL} {inspection.version_symbol}" if inspection.version_symbol else ""
            print(f"{inspection.path}: {linked}{symbol}")
    problems = [problem for inspection in inspections for problem in inspection.problems]
    for problem in problems:
        print(f"fips module inspection problem: {problem}", file=sys.stderr)
    return 1 if problems else 0


# A setting the FIPS crate's build script reads, as it reports it to Cargo: AWS_LC_FIPS_SYS_USE_SYSTEM,
# or its form for one target, such as AWS_LC_FIPS_SYS_USE_SYSTEM_x86_64_unknown_linux_gnu.
REPORTED_SETTING = re.compile(r"^cargo::?rerun-if-env-changed=(AWS_LC_FIPS_SYS_[A-Za-z0-9_]+)$", re.MULTILINE)


def build_script_outputs(target_dir: Path, crate: str) -> list[Path]:
    """What each build of the crate's build script under a Cargo target directory printed.

    Cargo keeps it at `build/<crate>/<hash>/run/stdout`, and at `build/<crate>-<hash>/output` before
    its build directory layout.
    """

    outputs = sorted(target_dir.glob(f"**/build/{crate}/*/run/stdout"))
    outputs.extend(sorted(target_dir.glob(f"**/build/{crate}-*/output")))
    return outputs


def build_record(manifest: Manifest, root: Path, target_dir: Path, environment: Mapping[str, str]) -> str:
    """The [module] table of a FIPS build's image evidence, as TOML: the crate the build's Cargo.lock
    selected and every setting the crate's build script reported reading that the build set, with
    its value."""

    module = manifest.module
    problems: list[str] = []
    _check_lock(module, root, problems)
    if problems:
        raise FipsError(problems[0])
    outputs = build_script_outputs(target_dir, module.crate)
    if not outputs:
        raise FipsError(f"{target_dir} holds no build of {module.crate}, so no build settings can be recorded")
    reported: set[str] = set()
    for output in outputs:
        reported.update(REPORTED_SETTING.findall(output.read_text(encoding="utf-8", errors="replace")))
    settings = {name: environment[name] for name in sorted(reported) if name in environment}
    lines = [
        "# How the FIPS module of this build was built: the [module] table of its image evidence.",
        "[module]",
        f"crate_version = {json.dumps(module.crate_version)}",
        f"crate_checksum = {json.dumps(module.crate_checksum)}",
        "",
        "[module.build_settings]",
    ]
    lines.extend(f"{name} = {json.dumps(value)}" for name, value in settings.items())
    return "\n".join(lines) + "\n"


def _run_build_record(manifest: Manifest, root: Path, target_dir: Path, output: Path | None) -> int:
    record = build_record(manifest, root, target_dir, os.environ)
    if output is None:
        sys.stdout.write(record)
    else:
        output.write_text(record, encoding="utf-8")
    return 0


# Where a Nervix image keeps its executables: cargo-sonic's loader, which picks the payload of the
# host's CPU from the bundle beside it, the CLI and the formatter; and, in a FIPS image, the record of
# how its module was built.
IMAGE_EXECUTABLES = ("/usr/local/bin/nervix-server", "/usr/local/bin/nervix-cli", "/usr/local/bin/nervix-plexus-format")
IMAGE_BUNDLE = "/usr/local/bin/nervix-server.bundle"
IMAGE_BUILD_RECORD = "/usr/share/nervix/fips/build.toml"
# Executables that do the product's cryptography, so a FIPS image links its module into each: every
# payload of the server's bundle, and the CLI.
CRYPTOGRAPHIC = (IMAGE_BUNDLE + "/", "/usr/local/bin/nervix-cli")
REVISION_LABEL = "org.opencontainers.image.revision"
# The CUDA image's runtime libraries, as its packages and ONNX Runtime's library name them.
CUDA_PACKAGES = {"cuda": "cuda-cudart-", "cudnn": "libcudnn9-cuda-"}
ONNXRUNTIME_LIBRARY = re.compile(r"libonnxruntime\.so\.([0-9]+(?:\.[0-9]+)+)$")


@dataclass(frozen=True)
class ExecutableFacts:
    """One executable of an image: how it links, and, when it links the module, what it reports."""

    inspection: ExecutableInspection
    # The executable's `crypto-module` JSON, and whether that command succeeded.
    report: Mapping[str, object] | None
    succeeded: bool


@dataclass(frozen=True)
class ImageFacts:
    """What Docker says about a built image and what its files say, for its evidence."""

    image: str
    metadata: Mapping[str, object]
    os_release: str
    build_record: str
    executables: tuple[ExecutableFacts, ...]
    # The CUDA image's installed package versions and ONNX Runtime library names.
    packages: Mapping[str, str]
    libraries: tuple[str, ...]


def _os_release(text: str) -> dict[str, str]:
    values = {}
    for line in text.splitlines():
        name, separator, value = line.partition("=")
        if separator:
            values[name.strip()] = value.strip().strip('"')
    return values


def _toml_value(value: object) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, date):
        return value.isoformat()
    return json.dumps(str(value))


def image_evidence(manifest: Manifest, target_id: str, facts: ImageFacts) -> str:
    """The image evidence TOML the release check reads, from one built FIPS image's facts.

    Refuses an image whose executables link anything but the FIPS module, or that lacks what its
    evidence must record; records each executable's own report of its module as observed.
    """

    target = manifest.target(target_id)
    if not target.fips_build:
        raise FipsError(f"target {target.id} is no FIPS build, so its image carries no FIPS evidence")
    problems = [problem for executable in facts.executables for problem in executable.inspection.problems]
    if problems:
        raise FipsError("the image's executables do not link the FIPS module alone: " + "; ".join(problems))
    metadata = facts.metadata
    labels = metadata.get("Config", {}).get("Labels") or {}
    created = str(metadata.get("Created", ""))
    os_release = _os_release(facts.os_release)
    try:
        record = tomllib.loads(facts.build_record)
    except tomllib.TOMLDecodeError as error:
        raise FipsError(f"{IMAGE_BUILD_RECORD} is not TOML: {error}") from error
    module = record.get("module")
    if not isinstance(module, dict) or not isinstance(module.get("build_settings"), dict):
        raise FipsError(f"{IMAGE_BUILD_RECORD} holds no [module] table with its build_settings")
    fields: dict[str, object] = {
        "target": target.id,
        "image": facts.image,
        "digest": metadata.get("Id", ""),
        "platform": f"{metadata.get('Os', '')}/{metadata.get('Architecture', '')}",
        "revision": labels.get(REVISION_LABEL, ""),
        "os_id": os_release.get("ID", ""),
        "os_version_id": os_release.get("VERSION_ID", ""),
    }
    lines = [f"{name} = {_toml_value(value)}" for name, value in fields.items()]
    try:
        lines.append(f"built_on = {_toml_value(date.fromisoformat(created[:10]))}")
    except ValueError as error:
        raise FipsError(f"the image's creation time {created!r} is not a date") from error
    lines += ["", "[module]"]
    lines += [f"{name} = {_toml_value(module.get(name, ''))}" for name in ("crate_version", "crate_checksum")]
    settings = ", ".join(f"{name} = {_toml_value(value)}" for name, value in module["build_settings"].items())
    lines.append(f"build_settings = {{ {settings} }}")
    claimed = [executable for executable in facts.executables if executable.inspection.modules]
    for executable in claimed:
        inspection = executable.inspection
        report = executable.report or {}
        lines += [
            "",
            "[[executable]]",
            f"path = {_toml_value(inspection.path)}",
            f"version_symbol = {_toml_value(inspection.version_symbol or '')}",
            f"approved_mode = {_toml_value(executable.succeeded and report.get('approved_mode') is True)}",
            f"reported_version = {_toml_value(report.get('version', ''))}",
        ]
    missing = [
        executable.inspection.path
        for executable in facts.executables
        if executable.inspection.path.startswith(CRYPTOGRAPHIC) and not executable.inspection.modules
    ]
    if missing:
        raise FipsError(f"{', '.join(missing)} link no AWS-LC module, but a FIPS image links its module into each")
    if target.accelerator == "cuda":
        accelerator = {"kind": "cuda"}
        for field, prefix in CUDA_PACKAGES.items():
            versions = sorted({version for name, version in facts.packages.items() if name.startswith(prefix)})
            if len(versions) != 1:
                raise FipsError(f"the CUDA image holds {len(versions)} versions of {prefix}*: {versions}")
            accelerator[field] = versions[0]
        onnxruntime = sorted({match.group(1) for name in facts.libraries if (match := ONNXRUNTIME_LIBRARY.search(name))})
        if len(onnxruntime) != 1:
            raise FipsError(f"the CUDA image holds {len(onnxruntime)} ONNX Runtime libraries: {onnxruntime}")
        accelerator["onnxruntime"] = onnxruntime[0]
        lines += ["", "[accelerator]"] + [f"{name} = {_toml_value(value)}" for name, value in accelerator.items()]
    text = "\n".join(lines) + "\n"
    reasons = _image_reasons(manifest, target, date.max, tomllib.loads(text))
    if reasons:
        raise FipsError("the image's evidence is incomplete: " + "; ".join(reason.text for reason in reasons))
    return text


def _last_json(text: str) -> Mapping[str, object] | None:
    """The JSON object an executable's `crypto-module` printed as its last line, if it printed one."""

    lines = [line for line in text.splitlines() if line.strip()]
    if not lines:
        return None
    try:
        value = json.loads(lines[-1])
    except json.JSONDecodeError:
        return None
    return value if isinstance(value, dict) else None


def _copy_from_image(docker: str, image: str, platform: str, paths: Sequence[str], workdir: Path) -> None:
    """Copy files out of an image, each to its own path under the working directory. A path that is
    a symbolic link, such as Amazon Linux's /etc/os-release, is copied as the file it names."""

    container = _tool_output([docker, "create", "--platform", platform, image]).strip()
    try:
        for path in paths:
            destination = workdir / path.lstrip("/")
            destination.parent.mkdir(parents=True, exist_ok=True)
            _tool_output([docker, "cp", "--follow-link", f"{container}:{path}", str(destination)])
    finally:
        _tool_output([docker, "rm", container])


def _inspect_image_executables(workdir: Path, expected: LinkedModule,
                               tools: Mapping[str, str]) -> list[ExecutableInspection]:
    """Inspect an image's executables, copied under the working directory, by their paths in the
    image: each cryptographic one must link the build's module, and none may link another."""

    inspections = []
    copied = [workdir / path.lstrip("/") for path in (*IMAGE_EXECUTABLES, IMAGE_BUNDLE)]
    for local in _elf_files(copied):
        path = "/" + str(local.relative_to(workdir))
        symbols = _tool_output([tools["nm"], "-P", str(local)])
        dynamic = _tool_output([tools["readelf"], "-d", str(local)])
        inspections.append(inspect_executable(path, symbols, dynamic, expected, path.startswith(CRYPTOGRAPHIC)))
    return inspections


def _image_facts(manifest: Manifest, image: str, target: Target, tools: Mapping[str, str], workdir: Path) -> ImageFacts:
    """Gather an image's evidence facts with Docker: its metadata, its files, how each executable
    links, and what each executable that links the module reports when it runs in the image."""

    docker = tools["docker"]
    try:
        metadata = json.loads(_tool_output([docker, "image", "inspect", image]))[0]
    except (json.JSONDecodeError, IndexError) as error:
        raise FipsError(f"docker describes no image {image}") from error
    _copy_from_image(docker, image, target.platform, (*IMAGE_EXECUTABLES, IMAGE_BUNDLE, "/etc/os-release",
                                                       IMAGE_BUILD_RECORD), workdir)
    expected = LinkedModule(manifest.module.crate, manifest.module.crate_version)
    run = [docker, "run", "--rm", "--platform", target.platform]
    executables = []
    for inspection in _inspect_image_executables(workdir, expected, tools):
        path = inspection.path
        report, succeeded = None, False
        if inspection.modules:
            completed = subprocess.run([*run, "--entrypoint", path, image, "crypto-module"], capture_output=True, text=True)
            report, succeeded = _last_json(completed.stdout), completed.returncode == 0
        executables.append(ExecutableFacts(inspection, report, succeeded))
    packages: dict[str, str] = {}
    libraries: tuple[str, ...] = ()
    if target.accelerator == "cuda":
        listing = _tool_output([*run, "--entrypoint", "rpm", image, "-qa", "--queryformat", "%{NAME} %{VERSION}\\n"])
        for line in listing.splitlines():
            name, _, version = line.partition(" ")
            packages[name] = version
        libraries = tuple(_tool_output([*run, "--entrypoint", "ls", image, "-1", "/usr/local/lib"]).split())
    return ImageFacts(
        image=image,
        metadata=metadata,
        os_release=(workdir / "etc/os-release").read_text(encoding="utf-8"),
        build_record=(workdir / IMAGE_BUILD_RECORD.lstrip("/")).read_text(encoding="utf-8"),
        executables=tuple(executables),
        packages=packages,
        libraries=libraries,
    )


def _run_evidence(manifest: Manifest, image: str, target_id: str, tools: Mapping[str, str], output: Path | None) -> int:
    target = manifest.target(target_id)
    with tempfile.TemporaryDirectory() as directory:
        evidence = image_evidence(manifest, target.id, _image_facts(manifest, image, target, tools, Path(directory)))
    if output is None:
        sys.stdout.write(evidence)
    else:
        output.write_text(evidence, encoding="utf-8")
    return 0


def _date(text: str) -> date:
    try:
        return date.fromisoformat(text)
    except ValueError as error:
        raise FipsError(f"--as-of {text!r} is not a date such as 2026-12-08") from error


def _read_evidence(path: Path, what: str) -> dict[str, object]:
    return parse_evidence(path.read_text(encoding="utf-8"), f"{what} {path}")


def _run_check(manifest: Manifest, root: Path) -> int:
    problems, notes = check_repository(manifest, root)
    for problem in problems:
        print(f"fips module manifest problem: {problem}", file=sys.stderr)
    if problems:
        return 1
    module = manifest.module
    print(f"{MANIFEST} agrees with the repository:")
    print(f"  module: {module.version_string} from {module.crate} {module.crate_version}, aws/aws-lc {module.source_commit}")
    for certificate in manifest.certificates:
        print(f"  certificate #{certificate.number}: {certificate.module}, {certificate.status}, sunset {certificate.sunset}")
    print(f"  targets: {', '.join(target.id for target in manifest.targets)}")
    print(f"  certificates and advisories rechecked on {manifest.recheck.date}")
    for note in notes:
        print(f"  note: {note}")
    return 0


def _run_release(manifest: Manifest, as_of: date, targets: Sequence[str], images: Sequence[Path], as_json: bool) -> int:
    evidence: dict[str, dict[str, object]] = {}
    for path in images:
        record = _read_evidence(path, "image evidence")
        named = record.get("target")
        if not isinstance(named, str):
            raise FipsError(f"image evidence {path} names no target")
        manifest.target(named)
        if named in evidence:
            raise FipsError(f"two image evidence files are for target {named}")
        evidence[named] = record
    selected = list(targets) or [target.id for target in manifest.targets]
    verdicts = [judge_release(manifest, target, as_of, evidence.get(target)) for target in selected]
    if as_json:
        print(json.dumps(release_record(manifest, as_of, verdicts), indent=2))
    else:
        sys.stdout.write(render_release(manifest, as_of, verdicts))
    return 0 if all(verdict.claimable for verdict in verdicts) else 1


def _run_deployment(manifest: Manifest, as_of: date, image: Path, host: Path, target: str | None, as_json: bool) -> int:
    verdict = judge_deployment(
        manifest, as_of, _read_evidence(image, "image evidence"), _read_evidence(host, "host evidence"), target
    )
    if as_json:
        print(json.dumps(deployment_record(as_of, verdict), indent=2))
    else:
        sys.stdout.write(render_deployment(verdict))
    return 0 if verdict.deployment_class != NO_CLAIM else 1


def main(arguments: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--root", type=Path, default=Path("."), help="the repository root")
    parser.add_argument("--manifest", type=Path, help=f"the manifest, by default <root>/{MANIFEST}")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("check", help="hold the manifest to the repository")
    release = commands.add_parser("release", help="decide each target's claim for a release on a date")
    release.add_argument("--as-of", required=True, help="the release date, such as 2026-12-08")
    release.add_argument("--target", action="append", default=[], help="judge only this target; repeatable")
    release.add_argument("--image", action="append", type=Path, default=[], help="an image evidence file; repeatable")
    release.add_argument("--json", action="store_true", help="print the verdicts as JSON")
    deployment = commands.add_parser("deployment", help="classify one deployment of an image on a host")
    deployment.add_argument("--as-of", required=True, help="the date to judge on, such as 2026-12-08")
    deployment.add_argument("--image", type=Path, required=True, help="the image's evidence file")
    deployment.add_argument("--host", type=Path, required=True, help="the host's evidence file")
    deployment.add_argument("--target", help="the image's target, when its evidence does not name it")
    deployment.add_argument("--json", action="store_true", help="print the verdict as JSON")
    inspect = commands.add_parser(
        "inspect", help="refuse executables that link an AWS-LC module other than their build's, or a second one"
    )
    inspect.add_argument("--build", choices=BUILDS, required=True, help="the build the executables come from")
    inspect.add_argument("--require-module", action="store_true", help="every executable links the build's module")
    inspect.add_argument("--nm", default="nm", help="the nm program, such as llvm-nm-23")
    inspect.add_argument("--readelf", default="readelf", help="the readelf program, such as llvm-readelf-23")
    inspect.add_argument("--json", action="store_true", help="print each executable's inspection as JSON")
    inspect.add_argument("--image", help="inspect this image's executables, which it copies out with docker")
    inspect.add_argument("--platform", default="linux/amd64", help="the image's platform, with --image")
    inspect.add_argument("--docker", default="docker", help="the docker program, with --image")
    inspect.add_argument("paths", nargs="*", type=Path, help="executables, or directories of them")
    record = commands.add_parser(
        "build-record", help="record how a FIPS build built the module, for its image evidence's [module] table"
    )
    record.add_argument("--target-dir", type=Path, required=True, help="the build's Cargo target directory")
    record.add_argument("--output", type=Path, help="the file to write, by default standard output")
    evidence = commands.add_parser("evidence", help="record a built FIPS image's evidence for the release check")
    evidence.add_argument("--image", required=True, help="the image reference, such as nervix:fips")
    evidence.add_argument("--target", required=True, help="the manifest target the image is for")
    evidence.add_argument("--output", type=Path, help="the file to write, by default standard output")
    evidence.add_argument("--docker", default="docker", help="the docker program")
    evidence.add_argument("--nm", default="nm", help="the nm program, such as llvm-nm-23")
    evidence.add_argument("--readelf", default="readelf", help="the readelf program, such as llvm-readelf-23")
    options = parser.parse_args(arguments)
    try:
        path = options.manifest or options.root / MANIFEST
        manifest = parse_manifest(path.read_text(encoding="utf-8"))
        if options.command == "check":
            return _run_check(manifest, options.root)
        if options.command == "evidence":
            tools = {"docker": options.docker, "nm": options.nm, "readelf": options.readelf}
            return _run_evidence(manifest, options.image, options.target, tools, options.output)
        if options.command == "build-record":
            return _run_build_record(manifest, options.root, options.target_dir, options.output)
        if options.command == "inspect":
            tools = {"docker": options.docker, "nm": options.nm, "readelf": options.readelf}
            if options.image is not None:
                if options.paths or options.require_module:
                    raise FipsError("--image inspects the image's own executables; name no paths or --require-module")
                return _run_inspect_image(
                    manifest, options.root, options.build, options.image, options.platform, tools, options.json
                )
            if not options.paths:
                raise FipsError("name the executables to inspect, or an --image")
            return _run_inspect(
                manifest, options.root, options.build, options.paths, options.require_module, tools, options.json
            )
        as_of = _date(options.as_of)
        if options.command == "release":
            return _run_release(manifest, as_of, options.target, options.image, options.json)
        return _run_deployment(manifest, as_of, options.image, options.host, options.target, options.json)
    except (FipsError, OSError) as error:
        print(f"fips module error: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
