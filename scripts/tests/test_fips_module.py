"""Exercise the FIPS module manifest, its repository check and the claims it decides.

Every fixture below is a manifest, image or host record the release check reads. The positive
manifest describes a future the repository has not reached: a certificate that lists the pinned
source, Amazon Linux 2023 images built with the FIPS module and a fresh recheck. Each negative
fixture changes one fact of it and must lose the claim for the reason it names.
"""

from __future__ import annotations

import io
import json
import re
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from datetime import date
from pathlib import Path

from scripts import fips_module
from scripts.fips_module import FipsError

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

    def test_each_target_names_an_existing_dockerfile_stage(self) -> None:
        problems, _ = self.problems(MANIFEST.replace('stage = "cuda"', 'stage = "gpu"'))
        self.assertTrue(any("gpu" in problem for problem in problems), problems)
        (self.root / "Dockerfile").unlink()
        problems, _ = self.problems()
        self.assertTrue(any("Dockerfile" in problem for problem in problems), problems)


class CommandTests(unittest.TestCase):
    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory()
        self.root = Path(self.directory.name)
        (self.root / "Cargo.lock").write_text(CARGO_LOCK, encoding="utf-8")
        (self.root / "Dockerfile").write_text(DOCKERFILE, encoding="utf-8")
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
