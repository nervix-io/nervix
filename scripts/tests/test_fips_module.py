"""Exercise the FIPS module manifest, its repository check and the claims it decides.

Every fixture below is a manifest, image or host record the release check reads. The positive
manifest describes a future the repository has not reached: a certificate that lists the pinned
source, Amazon Linux 2023 images built with the FIPS module and a fresh recheck. Each negative
fixture changes one fact of it and must lose the claim for the reason it names. The inspection,
build record and image evidence tests read executables, build outputs and images through stand-ins
for nm, readelf and docker.
"""

from __future__ import annotations

import io
import json
import os
import re
import tempfile
import tomllib
import unittest
from contextlib import redirect_stderr, redirect_stdout
from unittest import mock
from datetime import date
from pathlib import Path

from scripts import fips_module
from scripts.fips_module import FipsError, LinkedModule

ROOT = Path(__file__).resolve().parents[2]
SOURCE = "b67630c7c8d83d418f036233679525f432f5a9fd"
CERTIFIED = "1276fc7d9cd0f509000294e9657914c3a23e65d2"
FIX = "7ee1ee18d2a0dda1ebecac0b7aea1c82d243fe23"
CHECKSUM = "b744eed18cd75d814effdf2aba2880f912abe0fe1c327b361341d31aba9a7005"
DIGEST = "sha256:" + "a" * 64
REVISION = "0123456789abcdef0123456789abcdef01234567"
AS_OF = date(2027, 3, 1)

MANIFEST = f"""
[module]
name = "AWS-LC FIPS"
crate = "aws-lc-fips-sys"
crate_version = "0.14.4"
crate_checksum = "{CHECKSUM}"
source_repository = "https://github.com/aws/aws-lc"
source_commit = "{SOURCE}"
source_branch = "fips-2025-09-12-lts"
version_string = "AWS-LC FIPS 4.2.0"
linkage = "static"
symbol_prefix = "aws_lc_fips_0_14_4_"
build = "The crate's own CMake build of its bundled source with FIPS=1."
required_build_settings = {{ AWS_LC_FIPS_SYS_USE_SYSTEM = "0" }}
forbidden_build_settings = ["AWS_LC_FIPS_SYS_NO_ASM", "AWS_LC_FIPS_SYS_SMALL"]
assumptions = ["crate-build"]

[[certificate]]
number = 5596
module = "AWS-LC 4 Cryptographic Module (static)"
standard = "FIPS 140-3"
level = 1
linkage = "static"
status = "active"
validated = 2026-11-19
sunset = 2031-11-18
lab = "atsec information security corporation"
url = "https://csrc.nist.gov/projects/cryptographic-module-validation-program/certificate/5596"
security_policy = "https://csrc.nist.gov/CSRC/media/projects/cryptographic-module-validation-program/documents/security-policies/140sp5596.pdf"
caveat = "When operated in approved mode."

[[certificate.version]]
version_string = "AWS-LC FIPS 4.0.0"
source_commit = "{CERTIFIED}"
affected_by = ["CVE-2026-134056"]

[[certificate.version]]
version_string = "AWS-LC FIPS 4.2.0"
source_commit = "{SOURCE}"

[[certificate.environment]]
os = "Amazon Linux 2023"
os_id = "amzn"
os_version_id = "2023"
platform = "c6i.metal"
processor = "Intel Xeon Platinum 8375C"
architecture = "x86_64"

[[certificate.environment]]
os = "Amazon Linux 2023"
os_id = "amzn"
os_version_id = "2023"
platform = "r8g.metal-24xl"
processor = "AWS Graviton4"
architecture = "aarch64"

[[advisory]]
id = "CVE-2026-134056"
aliases = ["GHSA-h63c-583w-4qfw"]
summary = "Out-of-bounds write in padded block cipher decryption"
published = 2026-11-23
url = "https://github.com/aws/aws-lc/security/advisories/GHSA-h63c-583w-4qfw"
affects = "AWS-LC-FIPS 4.x >= 4.0.0, < 4.2.0"
module = "fixed"
fix_commit = "{FIX}"

[[assumption]]
id = "crate-build"
status = "assumed"
statement = "The crate's build is an accepted installation of the module."
basis = "AWS presents the crate as the way to embed the module."
against = "Section 11.1 names another build method."
tracking = "https://app.clickup.com/t/86bd96097"

[recheck]
date = 2027-02-27
max_age_days = 7
by = "a release engineer"
sources = ["https://csrc.nist.gov/projects/cryptographic-module-validation-program/certificate/5596"]
findings = "Active; the certificate lists AWS-LC FIPS 4.2.0."

[port]
rule = "FIPS 140-3 Management Manual 7.9.2"
basis = "A user may port a Level 1 software module to any general-purpose platform that supports the listed operating system."
caveat = "The CMVP makes no statement as to the correct operation of the module when ported."

[operator]
obligations = ["Use no ptrace, gdb or strace in the operational environment (security policy section 6.2)."]

[[target]]
id = "cpu-linux-amd64"
description = "Nervix CPU image for linux/amd64"
dockerfile = "Dockerfile"
stage = "cpu"
platform = "linux/amd64"
os = "Amazon Linux 2023"
os_id = "amzn"
os_version_id = "2023"
fips_build = true
accelerator = "none"

[[target]]
id = "cpu-linux-arm64"
description = "Nervix CPU image for linux/arm64"
dockerfile = "Dockerfile"
stage = "cpu"
platform = "linux/arm64"
os = "Amazon Linux 2023"
os_id = "amzn"
os_version_id = "2023"
fips_build = true
accelerator = "none"

[[target]]
id = "cuda-linux-amd64"
description = "Nervix CUDA image for linux/amd64"
dockerfile = "Dockerfile"
stage = "cuda"
platform = "linux/amd64"
os = "Amazon Linux 2023"
os_id = "amzn"
os_version_id = "2023"
fips_build = true
accelerator = "cuda"
"""

CONFIRMATION = """
[[host_os_confirmation]]
os_id = "ubuntu"
os_version_ids = ["24.04"]
confirmed_by = "atsec"
confirmed_on = 2027-01-15
reference = "atsec letter of 2027-01-15"
scope = "An Amazon Linux 2023 container on an Ubuntu 24.04 host counts as Amazon Linux 2023."
"""

IMAGE = f"""
target = "cpu-linux-amd64"
image = "ghcr.io/nervix-io/nervix:1.0.0-fips-amd64"
digest = "{DIGEST}"
platform = "linux/amd64"
revision = "{REVISION}"
os_id = "amzn"
os_version_id = "2023"
built_on = 2027-02-28

[module]
crate_version = "0.14.4"
crate_checksum = "{CHECKSUM}"
build_settings = {{ AWS_LC_FIPS_SYS_USE_SYSTEM = "0" }}

[[executable]]
path = "/usr/local/bin/nervix-server.bundle/x86_2d64/nervix-server"
version_symbol = "T"
approved_mode = true
reported_version = "AWS-LC FIPS 4.2.0"

[[executable]]
path = "/usr/local/bin/nervix-cli"
version_symbol = "T"
approved_mode = true
reported_version = "AWS-LC FIPS 4.2.0"
"""

CUDA_IMAGE = (
    IMAGE.replace('target = "cpu-linux-amd64"', 'target = "cuda-linux-amd64"')
    + """
[accelerator]
kind = "cuda"
cuda = "13.2.2"
cudnn = "9.25.1"
onnxruntime = "1.30.0"
"""
)

HOST = f"""
image_digest = "{DIGEST}"
recorded_on = 2027-02-28
os_id = "amzn"
os_version_id = "2023"
kernel = "6.1.158-180.294.amzn2023.x86_64"
architecture = "x86_64"
processor = "Intel(R) Xeon(R) Platinum 8375C CPU @ 2.90GHz"
platform = "c6i.metal"
hypervisor = "none"
tracing_tools_absent = true
"""

CARGO_LOCK = f"""
version = 4

[[package]]
name = "aws-lc-fips-sys"
version = "0.14.4"
source = "registry+https://github.com/rust-lang/crates.io-index"
checksum = "{CHECKSUM}"

[[package]]
name = "aws-lc-sys"
version = "0.47.0"
source = "registry+https://github.com/rust-lang/crates.io-index"
checksum = "{"b" * 64}"
"""

DOCKERFILE = """
FROM --platform=$BUILDPLATFORM ${BASE} AS builder
FROM ${BASE} AS runtime
FROM runtime AS cpu
FROM runtime AS cuda
"""

BOUNDARY = """\
/// The version AWS-LC's FIPS module reports in a FIPS build.
pub const FIPS_MODULE_VERSION: &str = "AWS-LC FIPS 4.2.0";
"""


def write_boundary(root: Path, text: str = BOUNDARY) -> None:
    source = root / fips_module.BOUNDARY_SOURCE
    source.parent.mkdir(parents=True, exist_ok=True)
    source.write_text(text, encoding="utf-8")


def replaced(text: str, old: str, new: str) -> str:
    """The fixture with one fact changed; the fact must occur exactly once."""
    assert text.count(old) == 1, f"the fixture holds {old!r} {text.count(old)} times"
    return text.replace(old, new)


def manifest(text: str = MANIFEST) -> fips_module.Manifest:
    return fips_module.parse_manifest(text)


def image(text: str = IMAGE) -> dict[str, object]:
    return fips_module.parse_evidence(text, "image evidence")


def host(text: str = HOST) -> dict[str, object]:
    return fips_module.parse_evidence(text, "host evidence")


def kinds(reasons: tuple[fips_module.Reason, ...]) -> set[str]:
    return {reason.kind for reason in reasons}


def release(text: str = MANIFEST, evidence: str | None = IMAGE, target: str = "cpu-linux-amd64",
            as_of: date = AS_OF) -> fips_module.ReleaseVerdict:
    return fips_module.judge_release(manifest(text), target, as_of, None if evidence is None else image(evidence))


def deployment(text: str = MANIFEST, evidence: str | None = IMAGE, record: str | None = HOST,
               as_of: date = AS_OF, target: str | None = None) -> fips_module.DeploymentVerdict:
    return fips_module.judge_deployment(
        manifest(text),
        as_of,
        None if evidence is None else image(evidence),
        None if record is None else host(record),
        target,
    )


class RepositoryManifestTests(unittest.TestCase):
    """The manifest in the repository describes what the repository builds."""

    def setUp(self) -> None:
        self.manifest = fips_module.parse_manifest((ROOT / fips_module.MANIFEST).read_text(encoding="utf-8"))

    def test_the_repository_manifest_agrees_with_the_repository(self) -> None:
        problems, _notes = fips_module.check_repository(self.manifest, ROOT)
        self.assertEqual(problems, [])

    def test_it_pins_the_fixed_source_and_never_the_affected_certified_one(self) -> None:
        module = self.manifest.module
        self.assertEqual(module.crate, "aws-lc-fips-sys")
        for advisory in self.manifest.advisories:
            self.assertNotEqual(advisory.module, "affected", advisory.id)
        for certificate in self.manifest.certificates:
            for version in certificate.versions:
                if version.affected_by:
                    self.assertNotEqual(version.source_commit, module.source_commit, version.version_string)

    def test_every_target_is_refused_while_no_certificate_lists_the_pinned_source(self) -> None:
        listed = any(
            version.source_commit == self.manifest.module.source_commit
            for certificate in self.manifest.certificates
            for version in certificate.versions
        )
        for target in self.manifest.targets:
            verdict = fips_module.judge_release(self.manifest, target.id, self.manifest.recheck.date, None)
            self.assertFalse(verdict.claimable, target.id)
            self.assertIn("image-evidence", kinds(verdict.reasons), target.id)
            if not listed:
                self.assertIn("wrong-source", kinds(verdict.reasons), target.id)
            if not target.fips_build:
                self.assertIn("no-fips-build", kinds(verdict.reasons), target.id)

    def test_it_covers_the_three_supported_targets(self) -> None:
        targets = {(target.platform, target.accelerator) for target in self.manifest.targets}
        self.assertEqual(targets, {("linux/amd64", "none"), ("linux/arm64", "none"), ("linux/amd64", "cuda")})

    def test_every_claim_rests_on_a_recorded_assumption_with_its_tracking_task(self) -> None:
        identifiers = {assumption.id for assumption in self.manifest.assumptions}
        self.assertTrue(set(self.manifest.module.assumptions) <= identifiers)
        for assumption in self.manifest.assumptions:
            self.assertTrue(assumption.tracking.startswith("https://app.clickup.com/t/"), assumption.id)


class ManifestValidationTests(unittest.TestCase):
    def test_the_positive_manifest_parses(self) -> None:
        parsed = manifest()
        self.assertEqual([target.id for target in parsed.targets],
                         ["cpu-linux-amd64", "cpu-linux-arm64", "cuda-linux-amd64"])
        self.assertEqual(parsed.certificates[0].number, 5596)
        self.assertEqual(parsed.recheck.date, date(2027, 2, 27))

    def test_malformed_manifests_are_refused(self) -> None:
        cases = {
            "an unknown table": MANIFEST + "\n[extra]\nkey = 1\n",
            "an unknown module key": replaced(MANIFEST, 'linkage = "static"\nsymbol', 'linkage = "static"\nflavour = "x"\nsymbol'),
            "a short commit": replaced(MANIFEST, f'source_commit = "{SOURCE}"\nsource_branch', 'source_commit = "b67630c7"\nsource_branch'),
            "a malformed checksum": replaced(MANIFEST, f'crate_checksum = "{CHECKSUM}"', 'crate_checksum = "abc"'),
            "an unknown linkage": replaced(MANIFEST, 'linkage = "static"\nsymbol', 'linkage = "shared"\nsymbol'),
            "an unknown certificate status": replaced(MANIFEST, 'status = "active"', 'status = "pending"'),
            "a sunset before validation": replaced(MANIFEST, "sunset = 2031-11-18", "sunset = 2025-01-01"),
            "an unknown assumption": replaced(MANIFEST, 'assumptions = ["crate-build"]', 'assumptions = ["nothing"]'),
            "a fixed advisory without its fix": replaced(MANIFEST, f'fix_commit = "{FIX}"\n', ""),
            "an unknown advisory": replaced(MANIFEST, 'affected_by = ["CVE-2026-134056"]', 'affected_by = ["CVE-1"]'),
            "a duplicate target": MANIFEST + MANIFEST[MANIFEST.index("[[target]]"):MANIFEST.index("[[target]]", MANIFEST.index("[[target]]") + 1)],
            "an unknown platform": replaced(MANIFEST, 'platform = "linux/arm64"', 'platform = "linux/riscv64"'),
            "an unknown architecture": replaced(MANIFEST, 'architecture = "aarch64"', 'architecture = "arm"'),
            "no target": MANIFEST[: MANIFEST.index("[[target]]")],
            "no recheck sources": replaced(MANIFEST, 'sources = ["https://csrc.nist.gov/projects/cryptographic-module-validation-program/certificate/5596"]', "sources = []"),
            "a non-positive recheck age": replaced(MANIFEST, "max_age_days = 7", "max_age_days = 0"),
            "an answer for an open assumption": replaced(MANIFEST, 'status = "assumed"', 'status = "assumed"\nanswered_by = "AWS"'),
            "a confirmed assumption without its answer": replaced(MANIFEST, 'status = "assumed"', 'status = "confirmed"'),
            "an unknown confirming party": MANIFEST + CONFIRMATION.replace('confirmed_by = "atsec"', 'confirmed_by = "a forum"'),
            "a plain-text URL": replaced(MANIFEST, 'source_repository = "https://github.com/aws/aws-lc"', 'source_repository = "github.com/aws/aws-lc"'),
            "an accelerator the check does not know": replaced(MANIFEST, 'accelerator = "cuda"', 'accelerator = "rocm"'),
            "a setting both required and forbidden": replaced(
                MANIFEST, 'forbidden_build_settings = ["AWS_LC_FIPS_SYS_NO_ASM"', 'forbidden_build_settings = ["AWS_LC_FIPS_SYS_USE_SYSTEM"'
            ),
            "a lowercase setting": replaced(MANIFEST, '{ AWS_LC_FIPS_SYS_USE_SYSTEM = "0" }', '{ use_system = "0" }'),
            "a setting without a text value": replaced(MANIFEST, '{ AWS_LC_FIPS_SYS_USE_SYSTEM = "0" }', "{ AWS_LC_FIPS_SYS_USE_SYSTEM = 0 }"),
            "a forbidden setting that is no setting": replaced(MANIFEST, '"AWS_LC_FIPS_SYS_SMALL"]', '"small builds"]'),
            "a level that is not a number": replaced(MANIFEST, "level = 1", 'level = "one"'),
            "a flag that is not true or false": MANIFEST.replace("fips_build = true", 'fips_build = "yes"', 1),
            "a date that is text": replaced(MANIFEST, "published = 2026-11-23", 'published = "2026-11-23"'),
            "a date with a time": replaced(MANIFEST, "validated = 2026-11-19", "validated = 2026-11-19T00:00:00"),
            "sources that are not a list": replaced(
                MANIFEST,
                'sources = ["https://csrc.nist.gov/projects/cryptographic-module-validation-program/certificate/5596"]',
                'sources = "https://csrc.nist.gov"',
            ),
            "a source that is no URL": replaced(
                MANIFEST,
                'sources = ["https://csrc.nist.gov/projects/cryptographic-module-validation-program/certificate/5596"]',
                'sources = ["the NIST website"]',
            ),
            "a repeated alias": replaced(MANIFEST, 'aliases = ["GHSA-h63c-583w-4qfw"]', 'aliases = ["GHSA-h63c-583w-4qfw", "GHSA-h63c-583w-4qfw"]'),
            "a module that is not a table": replaced(MANIFEST, "[module]\n", "module = 1\n[other]\n"),
            "an answer from another party": replaced(
                MANIFEST,
                'status = "assumed"',
                'status = "confirmed"\nanswered_by = "a forum"\nanswered_on = 2027-01-20\nreference = "a post"',
            ),
        }
        for case, text in cases.items():
            with self.subTest(case), self.assertRaises(FipsError):
                manifest(text)

    def test_an_advisory_the_certified_version_suffers_must_affect_a_module_pinned_to_it(self) -> None:
        # Pinning the certified 4.0.0 while calling its advisory fixed would ship a known-affected
        # version under a certificate number.
        downgraded = replaced(MANIFEST, f'source_commit = "{SOURCE}"\nsource_branch', f'source_commit = "{CERTIFIED}"\nsource_branch')
        with self.assertRaisesRegex(FipsError, "CVE-2026-134056"):
            manifest(downgraded)

    def test_toml_errors_are_fips_errors(self) -> None:
        with self.assertRaises(FipsError):
            fips_module.parse_manifest("[module")
        with self.assertRaises(FipsError):
            fips_module.parse_evidence("target = ", "image evidence")


class ReleaseTests(unittest.TestCase):
    def test_complete_evidence_on_a_listed_source_may_claim_and_names_its_assumption(self) -> None:
        verdict = release()
        self.assertTrue(verdict.claimable, verdict.reasons)
        self.assertEqual(verdict.certificate, 5596)
        self.assertEqual([assumption.id for assumption in verdict.assumptions], ["crate-build"])

    def test_a_confirmed_assumption_is_no_longer_named_as_unconfirmed(self) -> None:
        confirmed = replaced(
            MANIFEST,
            'status = "assumed"',
            'status = "confirmed"\nanswered_by = "AWS"\nanswered_on = 2027-01-20\nreference = "AWS support case 1"',
        )
        verdict = release(confirmed)
        self.assertTrue(verdict.claimable, verdict.reasons)
        self.assertEqual(verdict.assumptions, ())
        self.assertEqual([assumption.id for assumption in verdict.confirmed], ["crate-build"])

    def test_a_source_no_certificate_lists_is_the_wrong_source(self) -> None:
        unlisted = replaced(
            MANIFEST,
            f'[[certificate.version]]\nversion_string = "AWS-LC FIPS 4.2.0"\nsource_commit = "{SOURCE}"\n',
            "",
        )
        verdict = release(unlisted)
        self.assertFalse(verdict.claimable)
        self.assertIn("wrong-source", kinds(verdict.reasons))
        self.assertIsNone(verdict.certificate)

    def test_a_listed_commit_under_another_version_name_is_the_wrong_source(self) -> None:
        renamed = replaced(MANIFEST, 'version_string = "AWS-LC FIPS 4.2.0"\nsource_commit', 'version_string = "AWS-LC FIPS 4.2.1"\nsource_commit')
        self.assertIn("wrong-source", kinds(release(renamed).reasons))

    def test_an_expired_certificate_cannot_carry_the_claim(self) -> None:
        verdict = release(as_of=date(2031, 11, 18))
        self.assertIn("certificate-expired", kinds(verdict.reasons))

    def test_a_certificate_that_is_not_active_cannot_carry_the_claim(self) -> None:
        for status in ("historical", "revoked"):
            with self.subTest(status):
                verdict = release(replaced(MANIFEST, 'status = "active"', f'status = "{status}"'))
                self.assertIn("certificate-not-active", kinds(verdict.reasons))

    def test_a_date_before_the_validation_has_no_certificate(self) -> None:
        text = replaced(MANIFEST, "date = 2027-02-27", "date = 2026-11-17")
        verdict = release(text, as_of=date(2026, 11, 18))
        self.assertIn("certificate-not-active", kinds(verdict.reasons))

    def test_a_certificate_for_the_dynamic_module_does_not_cover_a_static_link(self) -> None:
        verdict = release(replaced(MANIFEST, 'linkage = "static"\nstatus', 'linkage = "dynamic"\nstatus'))
        self.assertIn("certificate-inapplicable", kinds(verdict.reasons))

    def test_an_image_on_an_operating_system_the_certificate_does_not_list_is_refused(self) -> None:
        debian = MANIFEST.replace('os = "Amazon Linux 2023"\nos_id = "amzn"\nos_version_id = "2023"\nfips_build',
                                  'os = "Debian 13"\nos_id = "debian"\nos_version_id = "13"\nfips_build')
        evidence = replaced(IMAGE, 'os_id = "amzn"\nos_version_id = "2023"', 'os_id = "debian"\nos_version_id = "13"')
        verdict = release(debian, evidence)
        self.assertIn("unlisted-os", kinds(verdict.reasons))

    def test_a_stale_or_future_recheck_refuses_the_release(self) -> None:
        self.assertIn("stale-recheck", kinds(release(as_of=date(2027, 3, 7)).reasons))
        self.assertNotIn("stale-recheck", kinds(release(as_of=date(2027, 3, 6)).reasons))
        self.assertIn("stale-recheck", kinds(release(as_of=date(2027, 2, 26)).reasons))

    def test_a_refuted_assumption_withdraws_the_claim(self) -> None:
        refuted = replaced(
            MANIFEST,
            'status = "assumed"',
            'status = "refuted"\nanswered_by = "atsec"\nanswered_on = 2027-01-20\nreference = "atsec letter"',
        )
        self.assertIn("assumption-refuted", kinds(release(refuted).reasons))

    def test_an_advisory_that_affects_the_module_refuses_it(self) -> None:
        affected = replaced(MANIFEST, f'module = "fixed"\nfix_commit = "{FIX}"', 'module = "affected"')
        self.assertIn("advisory", kinds(release(affected).reasons))

    def test_the_affected_certified_version_is_never_claimed(self) -> None:
        downgraded = replaced(MANIFEST, f'source_commit = "{SOURCE}"\nsource_branch', f'source_commit = "{CERTIFIED}"\nsource_branch')
        downgraded = replaced(downgraded, 'version_string = "AWS-LC FIPS 4.2.0"\nlinkage', 'version_string = "AWS-LC FIPS 4.0.0"\nlinkage')
        downgraded = replaced(downgraded, f'module = "fixed"\nfix_commit = "{FIX}"', 'module = "affected"')
        evidence = IMAGE.replace('reported_version = "AWS-LC FIPS 4.2.0"', 'reported_version = "AWS-LC FIPS 4.0.0"')
        verdict = release(downgraded, evidence)
        self.assertFalse(verdict.claimable)
        self.assertEqual(kinds(verdict.reasons), {"advisory"})

    def test_a_build_without_the_fips_module_is_refused(self) -> None:
        text = replaced(MANIFEST, 'platform = "linux/amd64"\nos = "Amazon Linux 2023"\nos_id = "amzn"\nos_version_id = "2023"\nfips_build = true\naccelerator = "none"',
                        'platform = "linux/amd64"\nos = "Amazon Linux 2023"\nos_id = "amzn"\nos_version_id = "2023"\nfips_build = false\naccelerator = "none"')
        self.assertIn("no-fips-build", kinds(release(text).reasons))

    def test_missing_image_evidence_is_an_incomplete_identity(self) -> None:
        self.assertIn("image-evidence", kinds(release(evidence=None).reasons))

    def test_incomplete_or_contradicting_image_evidence_refuses_the_release(self) -> None:
        cases = {
            "no digest": replaced(IMAGE, f'digest = "{DIGEST}"\n', ""),
            "a malformed digest": replaced(IMAGE, f'digest = "{DIGEST}"', 'digest = "latest"'),
            "a short revision": replaced(IMAGE, f'revision = "{REVISION}"', 'revision = "0123"'),
            "another platform": replaced(IMAGE, 'platform = "linux/amd64"', 'platform = "linux/arm64"'),
            "another operating system": replaced(IMAGE, 'os_id = "amzn"', 'os_id = "debian"'),
            "another crate": replaced(IMAGE, 'crate_version = "0.14.4"', 'crate_version = "0.14.3"'),
            "another checksum": replaced(IMAGE, f'crate_checksum = "{CHECKSUM}"', f'crate_checksum = "{"c" * 64}"'),
            "no module table": replaced(
                IMAGE,
                f'[module]\ncrate_version = "0.14.4"\ncrate_checksum = "{CHECKSUM}"\n'
                'build_settings = { AWS_LC_FIPS_SYS_USE_SYSTEM = "0" }\n',
                "",
            ),
            "no build settings": replaced(IMAGE, 'build_settings = { AWS_LC_FIPS_SYS_USE_SYSTEM = "0" }\n', ""),
            "build settings that are not text": replaced(
                IMAGE, 'build_settings = { AWS_LC_FIPS_SYS_USE_SYSTEM = "0" }', "build_settings = { AWS_LC_FIPS_SYS_USE_SYSTEM = 0 }"
            ),
            "a dynamic symbol": IMAGE.replace('version_symbol = "T"', 'version_symbol = "U"', 1),
            "an executable outside approved mode": IMAGE.replace("approved_mode = true", "approved_mode = false", 1),
            "another reported version": IMAGE.replace('reported_version = "AWS-LC FIPS 4.2.0"', 'reported_version = "AWS-LC FIPS 4.1.0"', 1),
            "no executable": IMAGE[: IMAGE.index("[[executable]]")],
            "an executable without its path": IMAGE.replace('path = "/usr/local/bin/nervix-cli"\n', ""),
            "an unknown field": IMAGE + 'colour = "blue"\n',
            "a build date after the release": replaced(IMAGE, "built_on = 2027-02-28", "built_on = 2027-03-02"),
            "a CUDA record on a CPU image": IMAGE + '\n[accelerator]\nkind = "cuda"\ncuda = "13.2.2"\ncudnn = "9.25.1"\nonnxruntime = "1.30.0"\n',
            "an approval that is text": IMAGE.replace("approved_mode = true", 'approved_mode = "yes"', 1),
            "a build date that is text": replaced(IMAGE, "built_on = 2027-02-28", 'built_on = "2027-02-28"'),
            "an empty digest": replaced(IMAGE, f'digest = "{DIGEST}"', 'digest = ""'),
            "executables that are not tables": IMAGE[: IMAGE.index("[[executable]]")].replace(
                "built_on = 2027-02-28", 'built_on = 2027-02-28\nexecutable = ["nervix-server"]'
            ),
            "a module record that is not a table": replaced(
                IMAGE,
                f'[module]\ncrate_version = "0.14.4"\ncrate_checksum = "{CHECKSUM}"\n'
                'build_settings = { AWS_LC_FIPS_SYS_USE_SYSTEM = "0" }\n',
                "",
            ).replace('built_on = 2027-02-28', 'built_on = 2027-02-28\nmodule = "aws-lc-fips-sys"'),
        }
        for case, evidence in cases.items():
            with self.subTest(case):
                verdict = release(evidence=evidence)
                self.assertFalse(verdict.claimable)
                self.assertIn("image-evidence", kinds(verdict.reasons))

    def test_the_image_must_be_built_with_the_approved_crate_settings(self) -> None:
        setting = 'build_settings = { AWS_LC_FIPS_SYS_USE_SYSTEM = "0" }'
        cases = {
            "a system module": replaced(IMAGE, setting, 'build_settings = { AWS_LC_FIPS_SYS_USE_SYSTEM = "1" }'),
            "automatic system detection": replaced(IMAGE, setting, "build_settings = {}"),
            "a size-optimized module": replaced(
                IMAGE, setting, 'build_settings = { AWS_LC_FIPS_SYS_USE_SYSTEM = "0", AWS_LC_FIPS_SYS_SMALL = "1" }'
            ),
            "a target-specific forbidden setting": replaced(
                IMAGE,
                setting,
                'build_settings = { AWS_LC_FIPS_SYS_USE_SYSTEM = "0", AWS_LC_FIPS_SYS_NO_ASM_x86_64_unknown_linux_gnu = "1" }',
            ),
        }
        for case, evidence in cases.items():
            with self.subTest(case):
                verdict = release(evidence=evidence)
                self.assertFalse(verdict.claimable)
                self.assertEqual(kinds(verdict.reasons), {"build-settings"})
        allowed = replaced(IMAGE, setting, 'build_settings = { AWS_LC_FIPS_SYS_USE_SYSTEM = "0", AWS_LC_FIPS_SYS_C_STD = "11" }')
        self.assertTrue(release(evidence=allowed).claimable)

    def test_evidence_for_another_target_is_refused(self) -> None:
        verdict = release(target="cpu-linux-arm64")
        self.assertIn("image-evidence", kinds(verdict.reasons))

    def test_the_cuda_image_names_its_runtime_libraries(self) -> None:
        self.assertTrue(release(evidence=CUDA_IMAGE, target="cuda-linux-amd64").claimable)
        without = CUDA_IMAGE[: CUDA_IMAGE.index("[accelerator]")]
        self.assertIn("image-evidence", kinds(release(evidence=without, target="cuda-linux-amd64").reasons))
        partial = replaced(CUDA_IMAGE, 'cudnn = "9.25.1"\n', "")
        self.assertIn("image-evidence", kinds(release(evidence=partial, target="cuda-linux-amd64").reasons))
        other = replaced(CUDA_IMAGE, 'kind = "cuda"', 'kind = "rocm"')
        self.assertIn("image-evidence", kinds(release(evidence=other, target="cuda-linux-amd64").reasons))

    def test_an_unknown_target_is_an_error(self) -> None:
        with self.assertRaises(FipsError):
            release(target="gpu-linux-riscv64")


class DeploymentTests(unittest.TestCase):
    def test_a_listed_machine_without_a_hypervisor_is_tested(self) -> None:
        verdict = deployment()
        self.assertEqual(verdict.deployment_class, "tested", verdict.reasons)
        self.assertEqual(verdict.certificate, 5596)
        self.assertIsNone(verdict.caveat)
        self.assertEqual([assumption.id for assumption in verdict.assumptions], ["crate-build"])
        self.assertTrue(verdict.obligations)

    def test_amazon_linux_on_another_machine_is_ported_with_the_caveat(self) -> None:
        record = replaced(HOST, 'platform = "c6i.metal"', 'platform = "m7i.2xlarge"')
        record = replaced(record, 'hypervisor = "none"', 'hypervisor = "amazon"')
        verdict = deployment(record=record)
        self.assertEqual(verdict.deployment_class, "ported", verdict.reasons)
        self.assertIn("7.9.2", verdict.basis)
        self.assertIn("makes no statement", verdict.caveat or "")

    def test_a_hypervisor_on_a_listed_machine_type_makes_a_port(self) -> None:
        verdict = deployment(record=replaced(HOST, 'hypervisor = "none"', 'hypervisor = "kvm"'))
        self.assertEqual(verdict.deployment_class, "ported")

    def test_a_listed_machine_of_the_other_architecture_is_not_the_tested_environment(self) -> None:
        arm_image = replaced(IMAGE, 'target = "cpu-linux-amd64"', 'target = "cpu-linux-arm64"')
        arm_image = replaced(arm_image, 'platform = "linux/amd64"', 'platform = "linux/arm64"')
        record = replaced(HOST, 'architecture = "x86_64"', 'architecture = "aarch64"')
        record = replaced(record, 'platform = "c6i.metal"', 'platform = "r8g.metal-24xl"')
        self.assertEqual(deployment(evidence=arm_image, record=record).deployment_class, "tested")
        graviton_elsewhere = replaced(record, 'platform = "r8g.metal-24xl"', 'platform = "c6i.metal"')
        self.assertEqual(deployment(evidence=arm_image, record=graviton_elsewhere).deployment_class, "ported")

    def test_another_host_operating_system_has_no_claim_without_confirmation(self) -> None:
        ubuntu = replaced(HOST, 'os_id = "amzn"\nos_version_id = "2023"', 'os_id = "ubuntu"\nos_version_id = "24.04"')
        verdict = deployment(record=ubuntu)
        self.assertEqual(verdict.deployment_class, "none")
        self.assertIn("host-os-unconfirmed", kinds(verdict.reasons))

    def test_a_recorded_confirmation_ports_the_host_operating_systems_it_names(self) -> None:
        ubuntu = replaced(HOST, 'os_id = "amzn"\nos_version_id = "2023"', 'os_id = "ubuntu"\nos_version_id = "24.04"')
        verdict = deployment(MANIFEST + CONFIRMATION, record=ubuntu)
        self.assertEqual(verdict.deployment_class, "ported-with-confirmation", verdict.reasons)
        self.assertIsNotNone(verdict.confirmation)
        other = replaced(ubuntu, 'os_version_id = "24.04"', 'os_version_id = "22.04"')
        self.assertEqual(deployment(MANIFEST + CONFIRMATION, record=other).deployment_class, "none")

    def test_missing_or_contradicting_host_evidence_has_no_claim(self) -> None:
        cases = {
            "no hypervisor": (replaced(HOST, 'hypervisor = "none"\n', ""), "host-evidence"),
            "no operating system": (replaced(HOST, 'os_id = "amzn"\n', ""), "host-evidence"),
            "another image": (replaced(HOST, f'image_digest = "{DIGEST}"', f'image_digest = "sha256:{"b" * 64}"'), "host-evidence"),
            "a record after the date": (replaced(HOST, "recorded_on = 2027-02-28", "recorded_on = 2027-03-02"), "host-evidence"),
            "an unknown field": (HOST + 'rack = "b4"\n', "host-evidence"),
            "tracing tools": (replaced(HOST, "tracing_tools_absent = true", "tracing_tools_absent = false"), "tracing-tools"),
            "the other architecture": (replaced(HOST, 'architecture = "x86_64"', 'architecture = "aarch64"'), "architecture"),
        }
        for case, (record, kind) in cases.items():
            with self.subTest(case):
                verdict = deployment(record=record)
                self.assertEqual(verdict.deployment_class, "none")
                self.assertIn(kind, kinds(verdict.reasons))

    def test_no_host_evidence_has_no_claim(self) -> None:
        verdict = deployment(record=None)
        self.assertEqual(verdict.deployment_class, "none")
        self.assertIn("host-evidence", kinds(verdict.reasons))

    def test_a_cuda_host_records_its_driver_which_does_not_change_the_class(self) -> None:
        cuda_host = HOST + 'nvidia_driver = "580.95.05"\n'
        self.assertEqual(deployment(evidence=CUDA_IMAGE, record=cuda_host).deployment_class, "tested")
        verdict = deployment(evidence=CUDA_IMAGE, record=HOST)
        self.assertEqual(verdict.deployment_class, "none")
        self.assertIn("host-evidence", kinds(verdict.reasons))

    def test_a_refused_release_refuses_every_deployment_of_it(self) -> None:
        verdict = deployment(evidence=None, target="cpu-linux-amd64")
        self.assertEqual(verdict.deployment_class, "none")
        self.assertIn("image-evidence", kinds(verdict.reasons))
        self.assertIsNone(verdict.certificate)
        with self.assertRaises(FipsError):
            deployment(evidence=None)


class RepositoryCheckTests(unittest.TestCase):
    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory()
        self.root = Path(self.directory.name)
        (self.root / "Cargo.lock").write_text(CARGO_LOCK, encoding="utf-8")
        (self.root / "Dockerfile").write_text(DOCKERFILE, encoding="utf-8")
        write_boundary(self.root)
        self.cargo_home = self.root / "cargo-home"

    def tearDown(self) -> None:
        self.directory.cleanup()

    def problems(self, text: str = MANIFEST) -> tuple[list[str], list[str]]:
        return fips_module.check_repository(manifest(text), self.root, self.cargo_home)

    def crate_source(self, commit: str) -> None:
        crate = self.cargo_home / "registry" / "src" / "index.crates.io-0000" / "aws-lc-fips-sys-0.14.4"
        crate.mkdir(parents=True)
        (crate / "Cargo.toml").write_text(
            f'[package]\nname = "aws-lc-fips-sys"\nversion = "0.14.4"\n\n[package.metadata.aws-lc-fips-sys]\ncommit-hash = "{commit}"\n',
            encoding="utf-8",
        )

    def test_an_agreeing_repository_has_no_problem(self) -> None:
        problems, notes = self.problems()
        self.assertEqual(problems, [])
        self.assertTrue(any("not downloaded" in note for note in notes))

    def test_the_downloaded_crate_must_bundle_the_pinned_commit(self) -> None:
        self.crate_source(SOURCE)
        problems, notes = self.problems()
        self.assertEqual(problems, [])
        self.assertTrue(any(SOURCE in note for note in notes))

    def test_a_crate_bundling_another_commit_is_a_problem(self) -> None:
        self.crate_source(CERTIFIED)
        problems, _ = self.problems()
        self.assertTrue(any(CERTIFIED in problem for problem in problems), problems)

    def test_the_lock_must_select_the_pinned_version_and_checksum(self) -> None:
        cases = {
            "version": CARGO_LOCK.replace('version = "0.14.4"', 'version = "0.14.5"'),
            "checksum": CARGO_LOCK.replace(CHECKSUM, "d" * 64),
            "absence": CARGO_LOCK.replace('name = "aws-lc-fips-sys"', 'name = "aws-lc-fips-sys-old"'),
            "two versions": CARGO_LOCK + CARGO_LOCK[CARGO_LOCK.index("[[package]]"):CARGO_LOCK.index("[[package]]", CARGO_LOCK.index("[[package]]") + 1)].replace("0.14.4", "0.13.17"),
        }
        for case, lock in cases.items():
            with self.subTest(case):
                (self.root / "Cargo.lock").write_text(lock, encoding="utf-8")
                problems, _ = self.problems()
                self.assertTrue(problems, case)

    def test_the_symbol_prefix_follows_the_crate_version(self) -> None:
        problems, _ = self.problems(replaced(MANIFEST, 'symbol_prefix = "aws_lc_fips_0_14_4_"', 'symbol_prefix = "aws_lc_fips_0_14_3_"'))
        self.assertTrue(any("prefix" in problem for problem in problems), problems)

    def test_an_unreadable_lock_or_crate_manifest_is_a_problem(self) -> None:
        self.crate_source(SOURCE)
        crate = next((self.cargo_home / "registry" / "src").glob("*/aws-lc-fips-sys-0.14.4/Cargo.toml"))
        crate.write_text("[package", encoding="utf-8")
        (self.root / "Cargo.lock").unlink()
        problems, _ = self.problems()
        self.assertTrue(any("Cargo.lock cannot be read" in problem for problem in problems), problems)
        self.assertTrue(any("cannot be read" in problem and "aws-lc-fips-sys-0.14.4" in problem for problem in problems), problems)

    def test_the_boundary_verifies_the_version_the_manifest_pins(self) -> None:
        write_boundary(self.root, BOUNDARY.replace("4.2.0", "4.3.0"))
        problems, _ = self.problems()
        self.assertTrue(any("'AWS-LC FIPS 4.3.0'" in problem and "'AWS-LC FIPS 4.2.0'" in problem for problem in problems), problems)
        write_boundary(self.root, BOUNDARY + BOUNDARY)
        problems, _ = self.problems()
        self.assertTrue(any("declares FIPS_MODULE_VERSION 2 times" in problem for problem in problems), problems)
        (self.root / fips_module.BOUNDARY_SOURCE).unlink()
        problems, _ = self.problems()
        self.assertTrue(any("provider.rs cannot be read" in problem for problem in problems), problems)

    def test_each_target_names_an_existing_dockerfile_stage(self) -> None:
        problems, _ = self.problems(MANIFEST.replace('stage = "cuda"', 'stage = "gpu"'))
        self.assertTrue(any("gpu" in problem for problem in problems), problems)
        (self.root / "Dockerfile").unlink()
        problems, _ = self.problems()
        self.assertTrue(any("Dockerfile" in problem for problem in problems), problems)


FIPS_MODULE = LinkedModule("aws-lc-fips-sys", "0.14.4")
ORDINARY_MODULE = LinkedModule("aws-lc-sys", "0.47.0")


def nm_lines(*entries: tuple[str, str]) -> str:
    """`nm -P` lines for the named symbols and their types."""

    return "".join(f"{name} {kind} 0000000000001000 0000000000000010\n" for name, kind in entries)


# A FIPS server's symbols: the FIPS module's prefixed functions, librdkafka's, the module's
# unprefixed integrity entry point and libc references.
FIPS_SYMBOLS = nm_lines(
    ("aws_lc_fips_0_14_4_awslc_version_string", "T"),
    ("aws_lc_fips_0_14_4_SHA256_Init", "T"),
    ("aws_lc_fips_0_14_4_SSL_CTX_new", "T"),
    ("BORINGSSL_integrity_test", "T"),
    ("rd_kafka_new", "T"),
    ("main", "T"),
    ("memcpy", "U"),
)
FORMATTER_SYMBOLS = nm_lines(("main", "T"), ("memcpy", "U"))
DYNAMIC = """
Dynamic section at offset 0x2a8d40 contains 3 entries:
  Tag        Type                         Name/Value
 0x0000000000000001 (NEEDED)             Shared library: [libc.so.6]
 0x0000000000000001 (NEEDED)             Shared library: [libm.so.6]
 0x000000000000000c (INIT)               0x5000
"""


class ExecutableInspectionTests(unittest.TestCase):
    def inspect(self, symbols: str = FIPS_SYMBOLS, dynamic: str = DYNAMIC, expected: LinkedModule = FIPS_MODULE,
                require: bool = True) -> fips_module.ExecutableInspection:
        return fips_module.inspect_executable("/usr/local/bin/nervix-server", symbols, dynamic, expected, require)

    def test_a_fips_executable_links_the_fips_module_alone(self) -> None:
        inspection = self.inspect()
        self.assertEqual(inspection.problems, ())
        self.assertEqual(inspection.modules, (FIPS_MODULE,))
        self.assertEqual(inspection.version_symbol, "T")
        self.assertEqual(inspection.needed, ("libc.so.6", "libm.so.6"))

    def test_a_second_module_beside_the_fips_one_is_refused(self) -> None:
        # Before the Kafka fork's `fips`: librdkafka linked the ordinary module beside aws-lc-rs's FIPS one.
        mixed = FIPS_SYMBOLS + nm_lines(("aws_lc_0_47_0_SSL_CTX_new", "T"))
        inspection = self.inspect(mixed)
        self.assertEqual(inspection.modules, (FIPS_MODULE, ORDINARY_MODULE))
        self.assertEqual(
            inspection.problems,
            (
                "/usr/local/bin/nervix-server links 2 AWS-LC modules, aws-lc-fips-sys 0.14.4, aws-lc-sys 0.47.0; its "
                "build links one, aws-lc-fips-sys 0.14.4",
            ),
        )

    def test_the_wrong_module_or_version_is_refused(self) -> None:
        ordinary = FIPS_SYMBOLS.replace("aws_lc_fips_0_14_4_", "aws_lc_0_47_0_")
        problems = self.inspect(ordinary).problems
        self.assertIn("links aws-lc-sys 0.47.0, but its build links aws-lc-fips-sys 0.14.4", problems[0])
        older = FIPS_SYMBOLS.replace("aws_lc_fips_0_14_4_", "aws_lc_fips_0_13_17_")
        self.assertIn("links aws-lc-fips-sys 0.13.17", self.inspect(older).problems[0])
        # The ordinary build's own executables pass against the ordinary module, whose version function
        # they need not link.
        self.assertEqual(self.inspect(ordinary, expected=ORDINARY_MODULE).problems, ())
        without_version = "".join(line for line in ordinary.splitlines(keepends=True) if "awslc_version_string" not in line)
        self.assertEqual(self.inspect(without_version, expected=ORDINARY_MODULE).problems, ())

    def test_the_version_symbol_must_be_linked_into_the_executable(self) -> None:
        undefined = FIPS_SYMBOLS.replace("awslc_version_string T", "awslc_version_string U")
        self.assertIn("awslc_version_string is U, not a statically linked text symbol (T)", self.inspect(undefined).problems[0])
        absent = "".join(line for line in FIPS_SYMBOLS.splitlines(keepends=True) if "awslc_version_string" not in line)
        self.assertIn("awslc_version_string is absent", self.inspect(absent).problems[0])

    def test_undefined_references_link_no_module(self) -> None:
        referenced = FIPS_SYMBOLS + nm_lines(("aws_lc_0_47_0_SSL_new", "U"), ("aws_lc_0_47_0_EVP_MD_CTX_new", "w"))
        self.assertEqual(self.inspect(referenced).problems, ())

    def test_another_openssl_library_linked_or_loaded_is_refused(self) -> None:
        foreign = FIPS_SYMBOLS + nm_lines(("EVP_EncryptInit_ex", "T"), ("RAND_bytes", "T"))
        self.assertIn("defines EVP_EncryptInit_ex, RAND_bytes outside AWS-LC's prefix", self.inspect(foreign).problems[0])
        # AWS-LC's own libssl keeps the OpenSSL names, and AWS-LC's internal helpers are local symbols.
        own = FIPS_SYMBOLS + nm_lines(("SSL_CTX_new", "T"), ("SSL_new", "T"), ("SHA256_Init", "t"))
        self.assertEqual(self.inspect(own).problems, ())
        loaded = DYNAMIC.replace("[libm.so.6]", "[libcrypto.so.3]")
        self.assertIn("loads libcrypto.so.3, a cryptography library beside its module", self.inspect(dynamic=loaded).problems[0])

    def test_an_executable_without_cryptography_passes_unless_the_module_is_required(self) -> None:
        self.assertEqual(self.inspect(FORMATTER_SYMBOLS, require=False).problems, ())
        self.assertEqual(self.inspect(FORMATTER_SYMBOLS, require=False).modules, ())
        self.assertIn("links no AWS-LC module, but its build links aws-lc-fips-sys 0.14.4 into it",
                      self.inspect(FORMATTER_SYMBOLS).problems[0])

    def test_each_build_names_its_one_module(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "Cargo.lock").write_text(CARGO_LOCK, encoding="utf-8")
            self.assertEqual(fips_module.build_module("fips", manifest(), root), FIPS_MODULE)
            self.assertEqual(fips_module.build_module("ordinary", manifest(), root), ORDINARY_MODULE)
            self.assertEqual(ORDINARY_MODULE.prefix, "aws_lc_0_47_0_")
            self.assertEqual(FIPS_MODULE.prefix, "aws_lc_fips_0_14_4_")
            two = CARGO_LOCK + CARGO_LOCK[CARGO_LOCK.index('[[package]]\nname = "aws-lc-sys"'):].replace("0.47.0", "0.48.0")
            (root / "Cargo.lock").write_text(two, encoding="utf-8")
            with self.assertRaisesRegex(FipsError, "selects 2 versions of aws-lc-sys"):
                fips_module.build_module("ordinary", manifest(), root)


class BuildRecordTests(unittest.TestCase):
    """The FIPS build records the crate and the settings its build script read, for the image evidence."""

    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory()
        self.root = Path(self.directory.name)
        (self.root / "Cargo.lock").write_text(CARGO_LOCK, encoding="utf-8")
        self.target = self.root / "target"

    def tearDown(self) -> None:
        self.directory.cleanup()

    def build_output(self, relative: str, names: tuple[str, ...]) -> None:
        output = self.target / relative
        output.parent.mkdir(parents=True)
        reported = "".join(f"cargo:rerun-if-env-changed={name}\n" for name in names)
        output.write_text(f"cargo:rustc-link-lib=static=aws_lc_fips_0_14_4_crypto\n{reported}", encoding="utf-8")

    def test_the_record_holds_the_crate_and_each_reported_setting_the_build_set(self) -> None:
        # One payload's build in Cargo's build directory layout, the CLI's in the layout before it.
        self.build_output("x86_64-unknown-linux-gnu/release/build/aws-lc-fips-sys/0a1b/run/stdout",
                          ("AWS_LC_FIPS_SYS_USE_SYSTEM", "AWS_LC_FIPS_SYS_NO_ASM"))
        self.build_output("release/build/aws-lc-fips-sys-0a1b/output", ("AWS_LC_FIPS_SYS_NO_ASM_x86_64_unknown_linux_gnu",))
        environment = {
            "AWS_LC_FIPS_SYS_USE_SYSTEM": "0",
            "AWS_LC_FIPS_SYS_NO_ASM_x86_64_unknown_linux_gnu": "1",
            "AWS_LC_FIPS_SYS_UNREAD": "1",
        }
        record = tomllib.loads(fips_module.build_record(manifest(), self.root, self.target, environment))
        self.assertEqual(
            record,
            {
                "module": {
                    "crate_version": "0.14.4",
                    "crate_checksum": CHECKSUM,
                    "build_settings": {
                        "AWS_LC_FIPS_SYS_NO_ASM_x86_64_unknown_linux_gnu": "1",
                        "AWS_LC_FIPS_SYS_USE_SYSTEM": "0",
                    },
                }
            },
        )
        # The release check reads that table and refuses the setting that changes the module.
        reasons = fips_module._setting_problems(manifest().module, record["module"]["build_settings"])
        self.assertTrue(any("NO_ASM_x86_64_unknown_linux_gnu" in reason for reason in reasons), reasons)

    def test_no_build_of_the_crate_or_a_disagreeing_lock_refuses_the_record(self) -> None:
        with self.assertRaisesRegex(FipsError, "holds no build of aws-lc-fips-sys"):
            fips_module.build_record(manifest(), self.root, self.target, {})
        self.build_output("release/build/aws-lc-fips-sys/0a1b/run/stdout", ("AWS_LC_FIPS_SYS_USE_SYSTEM",))
        (self.root / "Cargo.lock").write_text(CARGO_LOCK.replace(CHECKSUM, "d" * 64), encoding="utf-8")
        with self.assertRaisesRegex(FipsError, "checksum"):
            fips_module.build_record(manifest(), self.root, self.target, {})

    def test_the_command_writes_the_record_with_the_settings_its_environment_set(self) -> None:
        (self.root / "tests").mkdir()
        (self.root / fips_module.MANIFEST).write_text(MANIFEST, encoding="utf-8")
        self.build_output("release/build/aws-lc-fips-sys/0a1b/run/stdout", ("AWS_LC_FIPS_SYS_USE_SYSTEM",))
        output = self.root / "build.toml"
        arguments = ["--root", str(self.root), "build-record", "--target-dir", str(self.target), "--output", str(output)]
        with mock.patch.dict(os.environ, {"AWS_LC_FIPS_SYS_USE_SYSTEM": "0"}):
            self.assertEqual(fips_module.main(arguments), 0)
        record = tomllib.loads(output.read_text(encoding="utf-8"))
        self.assertEqual(record["module"]["build_settings"], {"AWS_LC_FIPS_SYS_USE_SYSTEM": "0"})


PAYLOAD = "/usr/local/bin/nervix-server.bundle/x86_2d64/nervix-server"
APPROVED = {"mode": "fips", "version": "AWS-LC FIPS 4.2.0", "approved_mode": True}
OS_RELEASE = 'NAME="Amazon Linux"\nVERSION="2023"\nID="amzn"\nVERSION_ID="2023"\n'
BUILD_RECORD = f"""
[module]
crate_version = "0.14.4"
crate_checksum = "{CHECKSUM}"

[module.build_settings]
AWS_LC_FIPS_SYS_USE_SYSTEM = "0"
"""


def facts(executables: tuple[fips_module.ExecutableFacts, ...] | None = None, record: str = BUILD_RECORD,
          packages: dict[str, str] | None = None, libraries: tuple[str, ...] = ()) -> fips_module.ImageFacts:
    """A built FIPS image as Docker and its files describe it: its payload and CLI link the module."""

    def executable(path: str, symbols: str, report: dict[str, object] | None,
                   required: bool = True) -> fips_module.ExecutableFacts:
        inspection = fips_module.inspect_executable(path, symbols, DYNAMIC, FIPS_MODULE, required)
        return fips_module.ExecutableFacts(inspection, report, True)

    default = (
        executable("/usr/local/bin/nervix-server", FORMATTER_SYMBOLS, None, required=False),
        executable(PAYLOAD, FIPS_SYMBOLS, APPROVED),
        executable("/usr/local/bin/nervix-cli", FIPS_SYMBOLS, APPROVED),
        executable("/usr/local/bin/nervix-plexus-format", FORMATTER_SYMBOLS, None, required=False),
    )
    metadata = {
        "Id": DIGEST,
        "Os": "linux",
        "Architecture": "amd64",
        "Created": "2027-02-28T12:00:00.123Z",
        "Config": {"Labels": {"org.opencontainers.image.revision": REVISION}},
    }
    return fips_module.ImageFacts("nervix:fips", metadata, OS_RELEASE, record,
                                  executables if executables is not None else default, packages or {}, libraries)


class ImageEvidenceTests(unittest.TestCase):
    def test_a_fips_image_records_complete_evidence(self) -> None:
        text = fips_module.image_evidence(manifest(), "cpu-linux-amd64", facts())
        record = tomllib.loads(text)
        self.assertEqual(record["digest"], DIGEST)
        self.assertEqual(record["platform"], "linux/amd64")
        self.assertEqual(record["revision"], REVISION)
        self.assertEqual(record["built_on"], date(2027, 2, 28))
        self.assertEqual(record["module"]["build_settings"], {"AWS_LC_FIPS_SYS_USE_SYSTEM": "0"})
        self.assertEqual(
            record["executable"],
            [
                {"path": PAYLOAD, "version_symbol": "T", "approved_mode": True, "reported_version": "AWS-LC FIPS 4.2.0"},
                {"path": "/usr/local/bin/nervix-cli", "version_symbol": "T", "approved_mode": True,
                 "reported_version": "AWS-LC FIPS 4.2.0"},
            ],
        )
        # The release check finds the image identified completely; only the certificate's reasons remain.
        verdict = fips_module.judge_release(manifest(), "cpu-linux-amd64", AS_OF, record)
        self.assertNotIn("image-evidence", kinds(verdict.reasons))

    def test_the_cuda_image_records_its_runtime_libraries(self) -> None:
        packages = {"cuda-cudart-13-2": "13.2.86", "libcudnn9-cuda-13": "9.25.1.1", "bash": "5.2.15"}
        libraries = ("libonnxruntime.so", "libonnxruntime.so.1.30.0", "libonnxruntime_providers_cuda.so")
        text = fips_module.image_evidence(manifest(), "cuda-linux-amd64", facts(packages=packages, libraries=libraries))
        self.assertEqual(tomllib.loads(text)["accelerator"],
                         {"kind": "cuda", "cuda": "13.2.86", "cudnn": "9.25.1.1", "onnxruntime": "1.30.0"})
        with self.assertRaisesRegex(FipsError, "0 versions of libcudnn9-cuda-"):
            fips_module.image_evidence(manifest(), "cuda-linux-amd64",
                                       facts(packages={"cuda-cudart-13-2": "13.2.86"}, libraries=libraries))

    def test_an_image_that_links_more_or_less_than_its_module_records_nothing(self) -> None:
        mixed = FIPS_SYMBOLS + nm_lines(("aws_lc_0_47_0_SSL_CTX_new", "T"))
        inspection = fips_module.inspect_executable(PAYLOAD, mixed, DYNAMIC, FIPS_MODULE, True)
        with self.assertRaisesRegex(FipsError, "do not link the FIPS module alone: .*links 2 AWS-LC modules"):
            fips_module.image_evidence(manifest(), "cpu-linux-amd64",
                                       facts((fips_module.ExecutableFacts(inspection, APPROVED, True),)))
        cli = fips_module.inspect_executable("/usr/local/bin/nervix-cli", FORMATTER_SYMBOLS, DYNAMIC, FIPS_MODULE, False)
        with self.assertRaisesRegex(FipsError, "nervix-cli link no AWS-LC module"):
            fips_module.image_evidence(manifest(), "cpu-linux-amd64",
                                       facts((fips_module.ExecutableFacts(cli, None, True),)))

    def test_a_module_that_fails_its_own_check_makes_the_evidence_incomplete(self) -> None:
        refused = {"mode": "fips", "version": "AWS-LC FIPS 4.2.0", "approved_mode": False}
        inspection = fips_module.inspect_executable(PAYLOAD, FIPS_SYMBOLS, DYNAMIC, FIPS_MODULE, True)
        with self.assertRaisesRegex(FipsError, "did not start in approved mode"):
            fips_module.image_evidence(manifest(), "cpu-linux-amd64",
                                       facts((fips_module.ExecutableFacts(inspection, refused, False),)))

    def test_only_a_fips_target_and_a_complete_build_record_make_evidence(self) -> None:
        ordinary = MANIFEST.replace("fips_build = true", "fips_build = false")
        with self.assertRaisesRegex(FipsError, "no FIPS build"):
            fips_module.image_evidence(manifest(ordinary), "cpu-linux-amd64", facts())
        with self.assertRaisesRegex(FipsError, "holds no \\[module\\] table"):
            fips_module.image_evidence(manifest(), "cpu-linux-amd64", facts(record='[module]\ncrate_version = "0.14.4"\n'))
        self.assertIsNone(fips_module._last_json("not json\n"))
        self.assertEqual(fips_module._last_json('debug\n{"approved_mode": true}\n'), {"approved_mode": True})


APPROVED_REPORT = '{"mode":"fips","version":"AWS-LC FIPS 4.2.0","approved_mode":true}'
REFUSED_REPORT = '{"mode":"fips","version":"AWS-LC FIPS 4.2.0","approved_mode":false}'


class ImageCommandTests(unittest.TestCase):
    """The image commands read a built image through docker, nm and readelf: stand-ins here serve
    a fixture image whose server bundle holds two payloads."""

    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory()
        self.root = Path(self.directory.name)
        (self.root / "Cargo.lock").write_text(CARGO_LOCK, encoding="utf-8")
        (self.root / "tests").mkdir()
        (self.root / fips_module.MANIFEST).write_text(MANIFEST, encoding="utf-8")
        self.image = self.root / "image"
        files = {
            "usr/local/bin/nervix-server": b"loader",
            "usr/local/bin/nervix-server.bundle/x86_2d64/nervix-server": b"module payload",
            "usr/local/bin/nervix-server.bundle/x86_2d64_2dv3/nervix-server": b"module payload",
            "usr/local/bin/nervix-cli": b"module cli",
            "usr/local/bin/nervix-plexus-format": b"formatter",
        }
        for path, content in files.items():
            self.file(path, fips_module.ELF_MAGIC + content)
        # Amazon Linux's /etc/os-release is a symbolic link to the file it names.
        self.file("usr/lib/os-release", OS_RELEASE.encode())
        (self.image / "etc").mkdir()
        (self.image / "etc/os-release").symlink_to("../usr/lib/os-release")
        self.file("usr/share/nervix/fips/build.toml", BUILD_RECORD.encode())
        self.nm = self.script("nm", f"""if grep -q mixed "$2"; then cat <<'EOF'
{FIPS_SYMBOLS}{nm_lines(("aws_lc_0_47_0_SSL_CTX_new", "T"))}EOF
elif grep -q module "$2"; then cat <<'EOF'
{FIPS_SYMBOLS}EOF
else cat <<'EOF'
{FORMATTER_SYMBOLS}EOF
fi
""")
        self.readelf = self.script("readelf", f"cat <<'EOF'\n{DYNAMIC}EOF\n")
        self.docker = self.docker_serving(APPROVED_REPORT, 0)

    def tearDown(self) -> None:
        self.directory.cleanup()

    def file(self, path: str, content: bytes) -> None:
        target = self.image / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(content)

    def script(self, name: str, body: str) -> str:
        path = self.root / name
        path.write_text(f"#!/bin/sh\n{body}", encoding="utf-8")
        path.chmod(0o755)
        return str(path)

    def docker_serving(self, report: str, status: int) -> str:
        """A stand-in for docker: the fixture image's metadata and files, and each executable's
        `crypto-module` report with the given exit status."""

        metadata = json.dumps([{
            "Id": DIGEST,
            "Os": "linux",
            "Architecture": "amd64",
            "Created": "2027-02-28T12:00:00.123Z",
            "Config": {"Labels": {"org.opencontainers.image.revision": REVISION}},
        }])
        return self.script("docker", f"""case "$1" in
image) cat <<'EOF'
{metadata}
EOF
;;
create) echo container-1 ;;
cp)
    # docker cp keeps a symbolic link unless --follow-link asks for the file it names.
    if [ "$2" = --follow-link ]; then cp -RL "{self.image}${{3#container-1:}}" "$4"
    else cp -RP "{self.image}${{2#container-1:}}" "$3"; fi
    ;;
rm) ;;
run)
    shift
    while [ "$1" != "--entrypoint" ]; do shift; done
    case "$2" in
    rpm) printf 'cuda-cudart-13-2 13.2.86\nlibcudnn9-cuda-13 9.25.1.1\nbash 5.2.15\n' ;;
    ls) printf 'libonnxruntime.so\nlibonnxruntime.so.1.30.0\nlibonnxruntime_providers_cuda.so\n' ;;
    *) printf '%s\n' '{report}'; exit {status} ;;
    esac
    ;;
esac
""")

    def run_main(self, *arguments: str) -> tuple[int, str, str]:
        stdout, stderr = io.StringIO(), io.StringIO()
        tools = ["--docker", self.docker, "--nm", self.nm, "--readelf", self.readelf]
        with redirect_stdout(stdout), redirect_stderr(stderr):
            status = fips_module.main(["--root", str(self.root), *arguments, *tools])
        return status, stdout.getvalue(), stderr.getvalue()

    def test_the_evidence_of_a_cpu_image_names_every_payload_and_the_cli(self) -> None:
        output = self.root / "image.toml"
        status, _, err = self.run_main("evidence", "--image", "nervix:fips", "--target", "cpu-linux-amd64",
                                       "--output", str(output))
        self.assertEqual(status, 0, err)
        record = tomllib.loads(output.read_text(encoding="utf-8"))
        self.assertEqual((record["digest"], record["revision"], record["platform"]), (DIGEST, REVISION, "linux/amd64"))
        self.assertEqual((record["os_id"], record["os_version_id"]), ("amzn", "2023"))
        self.assertEqual(
            [executable["path"] for executable in record["executable"]],
            [
                "/usr/local/bin/nervix-cli",
                "/usr/local/bin/nervix-server.bundle/x86_2d64/nervix-server",
                "/usr/local/bin/nervix-server.bundle/x86_2d64_2dv3/nervix-server",
            ],
        )
        self.assertTrue(all(executable["approved_mode"] for executable in record["executable"]))
        self.assertNotIn("accelerator", record)

    def test_the_evidence_of_the_cuda_image_reads_its_runtime_libraries(self) -> None:
        status, out, err = self.run_main("evidence", "--image", "nervix:cuda-fips", "--target", "cuda-linux-amd64")
        self.assertEqual(status, 0, err)
        self.assertEqual(tomllib.loads(out)["accelerator"],
                         {"kind": "cuda", "cuda": "13.2.86", "cudnn": "9.25.1.1", "onnxruntime": "1.30.0"})

    def test_an_executable_that_refuses_its_module_leaves_no_evidence(self) -> None:
        self.docker = self.docker_serving(REFUSED_REPORT, 1)
        status, out, err = self.run_main("evidence", "--image", "nervix:fips", "--target", "cpu-linux-amd64")
        self.assertEqual(status, 2)
        self.assertEqual(out, "")
        self.assertIn("did not start in approved mode", err)

    def test_an_image_is_inspected_executable_by_executable(self) -> None:
        status, out, err = self.run_main("inspect", "--build", "fips", "--image", "nervix:fips", "--json")
        self.assertEqual(status, 0, err)
        records = {record["path"]: record for record in json.loads(out)}
        self.assertEqual(records["/usr/local/bin/nervix-server"]["modules"], [])
        self.assertEqual(records["/usr/local/bin/nervix-plexus-format"]["modules"], [])
        self.assertEqual(records["/usr/local/bin/nervix-cli"]["modules"], ["aws-lc-fips-sys 0.14.4"])
        self.assertEqual(len(records), 5)

    def test_a_mixed_payload_in_an_image_fails_its_inspection(self) -> None:
        self.file("usr/local/bin/nervix-server.bundle/x86_2d64_2dv3/nervix-server",
                  fips_module.ELF_MAGIC + b"mixed payload")
        status, _, err = self.run_main("inspect", "--build", "fips", "--image", "nervix:fips")
        self.assertEqual(status, 1)
        self.assertIn("x86_2d64_2dv3/nervix-server links 2 AWS-LC modules", err)
        status, _, err = self.run_main("evidence", "--image", "nervix:fips", "--target", "cpu-linux-amd64")
        self.assertEqual(status, 2)
        self.assertIn("do not link the FIPS module alone", err)

    def test_an_image_inspection_names_no_paths(self) -> None:
        status, _, err = self.run_main("inspect", "--build", "fips", "--image", "nervix:fips", "/usr/local/bin")
        self.assertEqual(status, 2)
        self.assertIn("name no paths", err)
        status, _, err = self.run_main("inspect", "--build", "fips")
        self.assertEqual(status, 2)
        self.assertIn("name the executables to inspect", err)


class InspectCommandTests(unittest.TestCase):
    """The command runs the named nm and readelf on each ELF file the paths name."""

    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory()
        self.root = Path(self.directory.name)
        (self.root / "Cargo.lock").write_text(CARGO_LOCK, encoding="utf-8")
        (self.root / "tests").mkdir()
        (self.root / fips_module.MANIFEST).write_text(MANIFEST, encoding="utf-8")
        self.bundle = self.root / "nervix-server.bundle"
        self.bundle.mkdir()
        for payload in ("x86-64", "x86-64-v3"):
            (self.bundle / payload).write_bytes(fips_module.ELF_MAGIC + b"payload")
        (self.bundle / "manifest.json").write_text("{}", encoding="utf-8")

    def tearDown(self) -> None:
        self.directory.cleanup()

    def tool(self, name: str, output: str) -> str:
        """A stand-in for nm or readelf that prints the given output for every file."""

        path = self.root / name
        path.write_text(f"#!/bin/sh\ncat <<'EOF'\n{output}EOF\n", encoding="utf-8")
        path.chmod(0o755)
        return str(path)

    def run_inspect(self, symbols: str, *paths: Path) -> tuple[int, str, str]:
        stdout, stderr = io.StringIO(), io.StringIO()
        arguments = ["--root", str(self.root), "inspect", "--build", "fips", "--require-module",
                     "--nm", self.tool("nm", symbols), "--readelf", self.tool("readelf", DYNAMIC)]
        with redirect_stdout(stdout), redirect_stderr(stderr):
            status = fips_module.main([*arguments, *(str(path) for path in paths)])
        return status, stdout.getvalue(), stderr.getvalue()

    def test_every_payload_of_a_bundle_is_inspected(self) -> None:
        status, out, err = self.run_inspect(FIPS_SYMBOLS, self.bundle)
        self.assertEqual(status, 0, err)
        self.assertIn("x86-64: aws-lc-fips-sys 0.14.4, awslc_version_string T", out)
        self.assertIn("x86-64-v3: aws-lc-fips-sys 0.14.4, awslc_version_string T", out)
        self.assertNotIn("manifest.json", out)

    def test_a_mixed_payload_fails_the_command(self) -> None:
        status, _, err = self.run_inspect(FIPS_SYMBOLS + nm_lines(("aws_lc_0_47_0_SSL_CTX_new", "T")), self.bundle)
        self.assertEqual(status, 1)
        self.assertIn("fips module inspection problem:", err)
        self.assertIn("links 2 AWS-LC modules", err)

    def test_a_path_that_is_no_elf_file_is_an_error(self) -> None:
        status, _, err = self.run_inspect(FIPS_SYMBOLS, self.bundle / "manifest.json")
        self.assertEqual(status, 2)
        self.assertIn("is not an ELF file", err)


class CommandTests(unittest.TestCase):
    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory()
        self.root = Path(self.directory.name)
        (self.root / "Cargo.lock").write_text(CARGO_LOCK, encoding="utf-8")
        (self.root / "Dockerfile").write_text(DOCKERFILE, encoding="utf-8")
        write_boundary(self.root)
        (self.root / "tests").mkdir()
        (self.root / fips_module.MANIFEST).write_text(MANIFEST, encoding="utf-8")
        (self.root / "image.toml").write_text(IMAGE, encoding="utf-8")
        (self.root / "host.toml").write_text(HOST, encoding="utf-8")

    def tearDown(self) -> None:
        self.directory.cleanup()

    def run_main(self, *arguments: str) -> tuple[int, str, str]:
        stdout, stderr = io.StringIO(), io.StringIO()
        with redirect_stdout(stdout), redirect_stderr(stderr):
            status = fips_module.main(["--root", str(self.root), *arguments])
        return status, stdout.getvalue(), stderr.getvalue()

    def test_check_passes_on_an_agreeing_repository(self) -> None:
        status, out, _ = self.run_main("check")
        self.assertEqual(status, 0, out)
        self.assertIn("aws-lc-fips-sys 0.14.4", out)

    def test_check_fails_on_a_disagreeing_repository(self) -> None:
        (self.root / "Cargo.lock").write_text(CARGO_LOCK.replace(CHECKSUM, "d" * 64), encoding="utf-8")
        status, _, err = self.run_main("check")
        self.assertEqual(status, 1)
        self.assertIn("checksum", err)

    def test_release_reports_each_target_and_fails_unless_all_may_claim(self) -> None:
        status, out, _ = self.run_main("release", "--as-of", "2027-03-01", "--image", str(self.root / "image.toml"))
        self.assertEqual(status, 1)
        self.assertIn("cpu-linux-amd64", out)
        self.assertRegex(out, r"cpu-linux-arm64[^\n]*no validated-module claim")
        status, out, _ = self.run_main(
            "release", "--as-of", "2027-03-01", "--target", "cpu-linux-amd64", "--image", str(self.root / "image.toml")
        )
        self.assertEqual(status, 0, out)
        self.assertIn("#5596", out)
        self.assertIn("crate-build", out)

    def test_release_writes_json(self) -> None:
        status, out, _ = self.run_main("release", "--as-of", "2027-03-01", "--target", "cpu-linux-amd64", "--json")
        self.assertEqual(status, 1)
        record = json.loads(out)
        self.assertEqual(record["as_of"], "2027-03-01")
        self.assertFalse(record["targets"][0]["claim"])
        self.assertIn("image-evidence", {reason["kind"] for reason in record["targets"][0]["reasons"]})

    def test_deployment_reports_the_class(self) -> None:
        status, out, _ = self.run_main(
            "deployment", "--as-of", "2027-03-01", "--image", str(self.root / "image.toml"), "--host", str(self.root / "host.toml")
        )
        self.assertEqual(status, 0, out)
        self.assertIn("tested", out)
        status, out, _ = self.run_main(
            "deployment", "--as-of", "2027-03-01", "--image", str(self.root / "image.toml"),
            "--host", str(self.root / "host.toml"), "--json",
        )
        self.assertEqual(json.loads(out)["class"], "tested")

    def test_deployment_without_a_claim_fails(self) -> None:
        (self.root / "host.toml").write_text(HOST.replace("tracing_tools_absent = true", "tracing_tools_absent = false"), encoding="utf-8")
        status, out, _ = self.run_main(
            "deployment", "--as-of", "2027-03-01", "--image", str(self.root / "image.toml"), "--host", str(self.root / "host.toml")
        )
        self.assertEqual(status, 1)
        self.assertIn("no validated-module claim", out)

    def test_errors_exit_with_status_two(self) -> None:
        (self.root / "anonymous.toml").write_text(IMAGE.replace('target = "cpu-linux-amd64"\n', ""), encoding="utf-8")
        cases = [
            ("release", "--as-of", "yesterday"),
            ("release", "--as-of", "2027-03-01", "--image", str(self.root / "missing.toml")),
            ("release", "--as-of", "2027-03-01", "--target", "nothing"),
            ("release", "--as-of", "2027-03-01", "--image", str(self.root / "anonymous.toml")),
            ("release", "--as-of", "2027-03-01", "--image", str(self.root / "image.toml"), "--image", str(self.root / "image.toml")),
            ("deployment", "--as-of", "2027-03-01", "--image", str(self.root / "anonymous.toml"), "--host", str(self.root / "host.toml")),
        ]
        for arguments in cases:
            with self.subTest(arguments):
                status, _, err = self.run_main(*arguments)
                self.assertEqual(status, 2)
                self.assertIn("fips module error", err)
        (self.root / fips_module.MANIFEST).write_text("[module", encoding="utf-8")
        status, _, _ = self.run_main("check")
        self.assertEqual(status, 2)


class WiringTests(unittest.TestCase):
    """The check runs wherever the repository's other validators run, and its coverage is kept."""

    def test_validate_and_ci_run_the_manifest_check(self) -> None:
        justfile = (ROOT / "justfile").read_text(encoding="utf-8")
        recipe = re.search(r"^validate-fips-module:\n((?:    .*\n)+)", justfile, re.M)
        self.assertIsNotNone(recipe)
        self.assertIn("python3 -m scripts.fips_module check", recipe.group(1))  # type: ignore[union-attr]
        for name in ("validate-targets", "validate-ci-shard-1-checks"):
            line = re.search(rf"^{name}:([^\n]*)$", justfile, re.M)
            self.assertIsNotNone(line, name)
            self.assertIn(" validate-fips-module", line.group(1), name)  # type: ignore[union-attr]

    def test_ci_keeps_the_tooling_coverage(self) -> None:
        workflow = (ROOT / ".github/workflows/check.yaml").read_text(encoding="utf-8")
        self.assertIn("run: just coverage-fips-module", workflow)
        self.assertIn("target/fips-module-coverage/python.lcov", workflow)
        reports = (ROOT / "docs/src/coverage-reports.md").read_text(encoding="utf-8")
        self.assertIn("| `coverage-fips-module` |", reports)


if __name__ == "__main__":
    unittest.main()
