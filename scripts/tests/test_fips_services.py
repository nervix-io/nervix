"""Exercise the service gate with distinct CPU and GPU candidate evidence."""

from __future__ import annotations

import io
import json
import tomllib
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory

from scripts import fips_module, fips_services
from scripts.tests.test_fips_module import CUDA_IMAGE, IMAGE, MANIFEST, REVISION, ROOT

TARGETS = ("cpu-linux-amd64", "cpu-linux-arm64", "cuda-linux-amd64")
DIGESTS = {target: "sha256:" + character * 64 for target, character in zip(TARGETS, "abc", strict=True)}
AS_OF = "2027-03-01"
BACKEND = "aws-lc-fips-sys 0.14.4"
SERVER = "/usr/local/bin/nervix-server"
CLI = "/usr/local/bin/nervix-cli"
FORMATTER = "/usr/local/bin/nervix-plexus-format"
LIBRARY = "/usr/local/lib/libonnxruntime.so.1"
CUDA_PROVIDER = "/usr/local/lib/libonnxruntime_providers_cuda.so"
OBJECT_HASH = "d" * 64
ATTACHMENTS = (
    "cargo-metadata.json", "readelf.txt", "readelf-engine.txt", "maps.txt", "login-operation.txt", "storage-refusal.txt",
)

INVENTORY = """
[[operation]]
id = "login"
outcome = "approved"
owner = "Password authentication"
sources = ["Cargo.lock"]
scope = "Password login in the packaged server."
reason = "Password verification is a security operation."
service = "Key derivation with PBKDF"
parameters = ["prf", "salt_bits"]

[[operation]]
id = "external-key"
outcome = "refused"
owner = "Storage key input"
sources = ["Cargo.lock"]
scope = "A key provider that implements no approved service."
reason = "Decline it before reading keys."

[[operation]]
id = "checksum"
outcome = "non-security"
owner = "Object storage"
sources = ["Cargo.lock"]
scope = "Checksum for an archive entry."
reason = "It detects corruption and never authenticates the archive."

[[operation]]
id = "unused-native"
outcome = "unreachable"
owner = "Driver"
sources = ["Cargo.lock"]
scope = "An unused installed engine service."
reason = "There is no route from this configuration to the service."

[[operation]]
id = "connector-tls"
outcome = "customer-managed"
owner = "Customer connector deployment"
sources = ["Cargo.lock"]
scope = "The customer's TLS settings for a database connector."
reason = "The customer's choice of driver configuration and peer determines the handshake."
"""

LOGIN_OBSERVATION = """
[[operation]]
id = "login"
outcome = "approved"
service = "Key derivation with PBKDF"
indicator = "approved"
evidence = "artifacts/login-operation.txt#password-verification"
parameters = { prf = "HMAC-SHA512", salt_bits = 128 }
"""

OPERATIONS = LOGIN_OBSERVATION + """
[[operation]]
id = "external-key"
outcome = "refused"
evidence = "artifacts/storage-refusal.txt#refused-before-open"
refusal = "StorageKeyError::ProviderUnavailable"
before_effect = true

[[operation]]
id = "checksum"
outcome = "non-security"
evidence = "source-review.txt#archive"

[[operation]]
id = "unused-native"
outcome = "unreachable"
evidence = "source-review.txt#engine"
"""


def image_record(target: str) -> str:
    if target == "cuda-linux-amd64":
        text = CUDA_IMAGE
    else:
        text = IMAGE.replace('target = "cpu-linux-amd64"', f'target = "{target}"')
    text = text.replace('digest = "sha256:' + "a" * 64 + '"', f'digest = "{DIGESTS[target]}"')
    if target == "cpu-linux-arm64":
        text = text.replace("linux/amd64", "linux/arm64").replace("x86_2d64", "aarch64")
    return text


def identity(target: str) -> str:
    return f'target = "{target}"\nrevision = "{REVISION}"\ndigest = "{DIGESTS[target]}"\n'


def executable_reports(target: str) -> dict[str, str]:
    graph = identity(target)
    native = identity(target)
    runtime = identity(target)
    payload = SERVER + ".bundle/" + ("aarch64" if target == "cpu-linux-arm64" else "x86_2d64") + "/nervix-server"
    for path in (SERVER, payload, CLI, FORMATTER):
        has_module = path in (payload, CLI)
        packages = ["nervix-test-package 1.0.0"]
        if has_module:
            packages.append(BACKEND)
        links = [LIBRARY] if path == payload else []
        backends = [BACKEND] if has_module else []
        graph += f"""
[[executable]]
path = "{path}"
packages = {json.dumps(packages)}
features = []
evidence = "artifacts/cargo-metadata.json"
"""
        native += f"""
[[object]]
path = "{path}"
sha256 = "{OBJECT_HASH}"
kind = "rust-executable"
links = {json.dumps(links)}
security_backends = {json.dumps(backends)}
evidence = "artifacts/readelf.txt"
"""
        runtime += f"""
[[run]]
executable = "{path}"
configuration = "production"
evidence = "artifacts/maps.txt"
"""
        mapped_objects = [path, *links]
        if path == payload and target == "cuda-linux-amd64":
            mapped_objects.append(CUDA_PROVIDER)
        for mapped in mapped_objects:
            runtime += f"""
[[run.object]]
path = "{mapped}"
sha256 = "{OBJECT_HASH}"
"""
    native += f"""
[[object]]
path = "{LIBRARY}"
sha256 = "{OBJECT_HASH}"
kind = "library"
links = []
security_backends = []
evidence = "artifacts/readelf-engine.txt"
"""
    if target == "cuda-linux-amd64":
        native += f"""
[[object]]
path = "{CUDA_PROVIDER}"
sha256 = "{OBJECT_HASH}"
kind = "library"
links = []
security_backends = []
evidence = "artifacts/readelf-engine.txt"
"""
    return {"cargo": graph, "linkage": native, "loads": runtime}


class ServiceReleaseTests(unittest.TestCase):
    def setUp(self) -> None:
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        (self.root / "tests").mkdir()
        (self.root / "Cargo.lock").touch()
        (self.root / "tests/fips-module.toml").write_text(MANIFEST, encoding="utf-8")
        self.inventory = self.root / fips_services.INVENTORY
        self.inventory.write_text(INVENTORY, encoding="utf-8")
        self.evidence = self.root / "evidence"
        for target in TARGETS:
            candidate = self.candidate(target)
            candidate.mkdir(parents=True)
            reports = executable_reports(target)
            reports["image"] = image_record(target)
            reports["source"] = "Reviewed sources for every reported operation.\n"
            reports["operations"] = identity(target) + OPERATIONS
            for name, text in reports.items():
                (candidate / fips_services.REPORTS[name]).write_text(text, encoding="utf-8")
            attachments = candidate / "artifacts"
            attachments.mkdir()
            for filename in ATTACHMENTS:
                (attachments / filename).write_text(f"Fixture artifact {target}/{filename}\n", encoding="utf-8")
            self.review(target)

    def candidate(self, target: str = TARGETS[0]) -> Path:
        return self.evidence / target

    def review(self, target: str = TARGETS[0]) -> None:
        candidate = self.candidate(target)
        digests = fips_services.evidence_hashes(candidate, self.inventory)
        report = identity(target) + f"""
reviewer = "Fixture release reviewer"
review = "https://example.com/review/{target}"
reviewed_on = 2027-02-28
expires_on = 2027-03-03

[[backend]]
name = "{BACKEND}"
operations = ["login"]
evidence = "artifacts/readelf.txt#crypto-symbols"

[sha256]
"""
        for name, fingerprint in digests.items():
            report += f'{name} = "{fingerprint}"\n'
        report += "\n[artifacts]\n"
        for filename in ATTACHMENTS:
            path = "artifacts/" + filename
            report += f'"{path}" = "{fips_services._digest(candidate / path)}"\n'
        (candidate / "review.toml").write_text(report, encoding="utf-8")

    def modify_report(
        self, report: str, before: str, after: str, *, target: str = TARGETS[0], reviewed: bool = True,
    ) -> None:
        path = self.candidate(target) / fips_services.REPORTS.get(report, report)
        text = path.read_text(encoding="utf-8")
        self.assertIn(before, text)
        path.write_text(text.replace(before, after, 1), encoding="utf-8")
        if reviewed:
            self.review(target)

    def run_release(self, *extra: str) -> tuple[int, dict[str, list[str]], str]:
        arguments = [
            "--root", str(self.root), "release", "--as-of", AS_OF, "--revision", REVISION,
            "--evidence", str(self.evidence), "--json",
        ]
        for target in TARGETS:
            arguments.extend(("--image", f"{target}={DIGESTS[target]}"))
        output, errors = io.StringIO(), io.StringIO()
        with redirect_stdout(output), redirect_stderr(errors):
            status = fips_services.main(arguments + list(extra))
        text = output.getvalue()
        return status, json.loads(text) if text else {}, errors.getvalue()

    def assert_refusal(self, expected: str, target: str = TARGETS[0]) -> None:
        status, problems, errors = self.run_release()
        self.assertEqual(status, 1, errors)
        self.assertIn(expected, "\n".join(problems[target]))
        for unaffected in set(TARGETS) - {target}:
            self.assertEqual(problems[unaffected], [])

    def test_all_exact_candidates_qualify_without_customer_connector_observations(self) -> None:
        self.assertEqual(self.run_release(), (0, {target: [] for target in TARGETS}, ""))

    def test_missing_nervix_sign_in_evidence_refuses_only_the_affected_image(self) -> None:
        target = TARGETS[1]
        self.modify_report("operations", LOGIN_OBSERVATION, "", target=target)
        self.assert_refusal("login: no evidence for the required approved outcome", target)

    def test_customer_connector_backend_still_needs_a_shipped_library_review(self) -> None:
        target = TARGETS[2]
        self.modify_report(
            "linkage", f'security_backends = ["{BACKEND}"]',
            f'security_backends = ["{BACKEND}", "connector-backend"]', target=target,
        )
        self.assert_refusal("connector-backend: unaccounted native security backend", target)
        self.modify_report(
            "review.toml", "[sha256]",
            '[[backend]]\nname = "connector-backend"\noperations = ["connector-tls"]\n'
            'evidence = "artifacts/readelf.txt#connector-linkage"\n\n[sha256]',
            target=target, reviewed=False,
        )
        self.assertEqual(self.run_release(), (0, {target: [] for target in TARGETS}, ""))

    def test_customer_connector_use_cannot_be_reported_as_an_approved_service(self) -> None:
        connector_observation = LOGIN_OBSERVATION.replace('id = "login"', 'id = "connector-tls"')
        self.modify_report("operations", LOGIN_OBSERVATION, LOGIN_OBSERVATION + connector_observation)
        self.assert_refusal("connector-tls: customer connector use belongs in the source review")

    def test_pending_login_qualification_refuses_every_candidate_with_passing_observations(self) -> None:
        reason = "Written evidence of coverage for application sign-in is pending."
        self.inventory.write_text(
            INVENTORY.replace('id = "login"\n', f'id = "login"\nqualification_blocker = "{reason}"\n'),
            encoding="utf-8",
        )
        for target in TARGETS:
            self.review(target)
        status, problems, errors = self.run_release()
        self.assertEqual(status, 1, errors)
        self.assertEqual(
            problems, {target: [f"login: qualification pending. {reason}"] for target in TARGETS}
        )

    def test_an_operation_resting_on_a_named_assumption_qualifies_every_candidate(self) -> None:
        self.inventory.write_text(
            INVENTORY.replace('id = "login"\n', 'id = "login"\nassumptions = ["crate-build"]\n'), encoding="utf-8",
        )
        for target in TARGETS:
            self.review(target)
        status, problems, errors = self.run_release()
        self.assertEqual(status, 0, errors)
        self.assertEqual(problems, {target: [] for target in TARGETS})

    def test_the_check_refuses_an_operation_resting_on_an_undeclared_assumption(self) -> None:
        self.inventory.write_text(
            INVENTORY.replace('id = "login"\n', 'id = "login"\nassumptions = ["nothing"]\n'), encoding="utf-8",
        )
        errors = io.StringIO()
        with redirect_stderr(errors):
            status = fips_services.main(["--root", str(self.root), "check"])
        self.assertEqual(status, 2)
        self.assertIn("login: rests on assumption 'nothing', which the module manifest does not declare", errors.getvalue())

    def test_the_review_recipe_prints_the_exact_candidate_fingerprints(self) -> None:
        output = io.StringIO()
        with redirect_stdout(output):
            status = fips_services.main(["--root", str(self.root), "hashes", str(self.candidate())])
        self.assertEqual(status, 0)
        self.assertEqual(
            tomllib.loads(output.getvalue())["sha256"],
            fips_services.evidence_hashes(self.candidate(), self.inventory),
        )

    def test_missing_variant_refuses_promotion(self) -> None:
        (self.candidate(TARGETS[1]) / "image.toml").unlink()
        self.assert_refusal("image.toml", TARGETS[1])

    def test_unaccounted_operation_refuses_even_with_a_current_review(self) -> None:
        self.modify_report("operations", 'id = "checksum"', 'id = "unsigned-credential-provider"')
        self.assert_refusal("unsigned-credential-provider: unaccounted security operation")
        self.assert_refusal("checksum: no evidence")

    def test_changed_source_or_build_input_invalidates_the_review(self) -> None:
        self.modify_report("source", "Reviewed sources", "Changed sources", reviewed=False)
        self.modify_report("cargo", "features = []", 'features = ["unqualified-auth"]', reviewed=False)
        self.assert_refusal("source evidence changed")
        self.assert_refusal("cargo evidence changed")

    def test_wrong_or_unapproved_module_is_refused(self) -> None:
        self.modify_report("cargo", BACKEND, "aws-lc-sys 0.47.0")
        self.assert_refusal("build graph does not select exactly")
        self.modify_report("image", "approved_mode = true", "approved_mode = false")
        self.assert_refusal("did not start in approved mode")

    def test_unaccounted_native_backend_refuses_only_the_affected_variant(self) -> None:
        self.modify_report(
            "linkage", "security_backends = []", 'security_backends = ["libcrypto.so.3"]', target=TARGETS[2],
        )
        self.assert_refusal("libcrypto.so.3: unaccounted native security backend", TARGETS[2])

    def test_changed_library_and_uninspected_dynamic_load_are_refused(self) -> None:
        self.modify_report("loads", LIBRARY, "/tmp/unqualified-engine.so")
        self.modify_report("loads", OBJECT_HASH, "e" * 64)
        self.assert_refusal("loaded object has no native evidence")
        self.assert_refusal("loaded bytes differ")
        self.assert_refusal("runtime evidence is missing linked dependency")

    def test_cuda_candidate_must_exercise_its_packaged_provider(self) -> None:
        self.modify_report("loads", CUDA_PROVIDER, "/other/libonnxruntime_providers_cuda.so", target=TARGETS[2])
        self.assert_refusal("no runtime observation of the packaged CUDA execution provider", TARGETS[2])

    def test_unqualified_backend_cannot_be_approved_by_the_review(self) -> None:
        self.modify_report("linkage", "security_backends = []", 'security_backends = ["another-provider"]')
        self.modify_report(
            "review.toml", "[sha256]",
            '[[backend]]\nname = "another-provider"\noperations = ["login"]\nevidence = "artifacts/readelf.txt"\n\n[sha256]',
            reviewed=False,
        )
        self.assert_refusal("another-provider: an approved operation must use the selected AWS-LC module")

    def test_unobserved_payload_refuses_release(self) -> None:
        self.modify_report("loads", f'executable = "{FORMATTER}"', f'executable = "{CLI}"')
        self.assert_refusal(f"{FORMATTER}: no runtime load evidence")

    def test_an_extra_packaged_executable_has_to_be_traced_and_exercised(self) -> None:
        self.modify_report("linkage", 'kind = "library"', 'kind = "native-executable"')
        self.assert_refusal(f"{LIBRARY}: no runtime load evidence")

    def test_unapproved_indicator_or_refusal_with_effect_fails(self) -> None:
        self.modify_report("operations", 'indicator = "approved"', 'indicator = "unapproved"')
        self.modify_report("operations", "before_effect = true", "before_effect = false")
        self.assert_refusal("module indicated an unapproved operation")
        self.assert_refusal("refusal happened after a security effect")

    def test_an_unavailable_indicator_requires_a_reviewed_reason(self) -> None:
        self.modify_report("operations", 'indicator = "approved"', 'indicator = "unavailable"')
        self.assert_refusal("the module service indicator is required")

    def test_malformed_parameters_and_unjustified_exception_refuse_release(self) -> None:
        self.modify_report("operations", 'prf = "HMAC-SHA512", salt_bits = 128', 'prf = " ", other = 128')
        self.modify_report("operations", 'outcome = "non-security"', 'outcome = "unreachable"')
        self.assert_refusal("prf needs an observed value")
        self.assert_refusal("lacks salt_bits")
        self.assert_refusal("checksum: expected non-security, observed unreachable")

    def test_stale_and_mismatched_review_cannot_qualify(self) -> None:
        self.modify_report("review.toml", "expires_on = 2027-03-03", "expires_on = 2027-02-28", reviewed=False)
        self.modify_report("review.toml", DIGESTS[TARGETS[0]], DIGESTS[TARGETS[1]], reviewed=False)
        self.assert_refusal("is outside the review dates")
        self.assert_refusal("digest")

    def test_image_identity_must_match_the_independently_selected_revision(self) -> None:
        self.modify_report("image", REVISION, "f" * 40, target=TARGETS[1])
        self.assert_refusal("revision 'ffffffff", TARGETS[1])

    def test_underlying_evidence_must_exist_and_match_its_review(self) -> None:
        (self.candidate() / "artifacts/login-operation.txt").unlink()
        (self.candidate() / "artifacts/readelf.txt").write_text("Different ELF.", encoding="utf-8")
        self.assert_refusal("artifacts/login-operation.txt: the reviewed attachment could not be read")
        self.assert_refusal("artifacts/readelf.txt: the reviewed attachment has changed")

    def test_manifest_checks_real_inventory_and_rejects_unjustified_rows(self) -> None:
        inventory = fips_services.parse_inventory((ROOT / fips_services.INVENTORY).read_text(encoding="utf-8"))
        fips_services.check_sources(inventory, ROOT)
        with self.assertRaisesRegex(fips_services.FipsError, "lacks reason"):
            fips_services.parse_inventory(INVENTORY.replace('reason = "Decline it before reading keys."\n', ""))

    def test_an_operation_rests_only_on_an_assumption_every_claim_names(self) -> None:
        manifest = fips_module.parse_manifest(MANIFEST)
        resting = fips_services.parse_inventory(
            INVENTORY.replace('id = "login"\n', 'id = "login"\nassumptions = ["crate-build"]\n')
        )
        fips_services.check_assumptions(resting, manifest)
        self.assertEqual(resting["login"].assumptions, ("crate-build",))
        unnamed = fips_module.parse_manifest(MANIFEST.replace('assumptions = ["crate-build"]', "assumptions = []"))
        with self.assertRaisesRegex(fips_services.FipsError, "login: rests on assumption 'crate-build', which the module's claims do not name"):
            fips_services.check_assumptions(resting, unnamed)
        with self.assertRaisesRegex(fips_services.FipsError, "assumptions is empty"):
            fips_services.parse_inventory(INVENTORY.replace('id = "login"\n', 'id = "login"\nassumptions = []\n'))

    def test_real_password_sign_in_rests_on_the_password_verifier_assumption_without_a_blocker(self) -> None:
        inventory = fips_services.parse_inventory((ROOT / fips_services.INVENTORY).read_text(encoding="utf-8"))
        manifest = fips_module.parse_manifest((ROOT / fips_module.MANIFEST).read_text(encoding="utf-8"))
        fips_services.check_assumptions(inventory, manifest)
        sign_in = inventory["password-login"]
        self.assertIsNone(sign_in.qualification_blocker)
        self.assertEqual(sign_in.assumptions, ("password-verifier",))
        self.assertEqual(manifest.assumption("password-verifier").status, "assumed")
        self.assertIn("password-verifier", manifest.module.assumptions)
        self.assertEqual(inventory["password-unsupported-profile"].outcome, "refused")

    def test_real_inventory_discloses_customer_connector_uses_and_requires_licensing_tls(self) -> None:
        inventory = fips_services.parse_inventory((ROOT / fips_services.INVENTORY).read_text(encoding="utf-8"))
        customer_operations = (
            "configured-connector-tls", "database-password-mechanisms", "kafka-native-credentials",
            "nats-nonce-signing", "snowflake-keypair-jwt-signing", "rabbitmq-pkcs12",
            "cloud-request-signing", "iceberg-parquet-encryption",
            "kafka-native-curl-cryptography", "storage-metadata-aws-kms",
        )
        for operation in customer_operations:
            with self.subTest(operation=operation):
                self.assertIn(operation, inventory)
                self.assertEqual(inventory[operation].outcome, "customer-managed")
        self.assertEqual(inventory["licensing-client-tls"].outcome, "approved")
        self.assertEqual(inventory["unsupported-tls-mode"].outcome, "refused")


if __name__ == "__main__":
    unittest.main()
