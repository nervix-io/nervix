"""Qualify the server-image deployment gate and its public observation oracles."""

from __future__ import annotations

import base64
import copy
import json
from pathlib import Path
import re
import subprocess
import tempfile
import unittest
from unittest import mock

from scripts import operator_deployment as deployment
from scripts.tests.test_release_evidence import workflow_job

ROOT = Path(__file__).resolve().parents[2]
REVISION = "0123456789abcdef0123456789abcdef01234567"
IMAGE = "ghcr.io/nervix-io/nervix@sha256:" + "a" * 64
SERVER_TAG = "ghcr.io/nervix-io/nervix:build"
OPERATOR_IMAGE = "ghcr.io/nervix-io/nervix-k8s-operator@sha256:" + "b" * 64
OPERATOR_SOURCE = "c" * 40
OPERATOR_TAG = f"ghcr.io/nervix-io/nervix-k8s-operator:main-{OPERATOR_SOURCE}"
OPERATOR_LATEST = "ghcr.io/nervix-io/nervix-k8s-operator:latest"
SERVER_LATEST = "ghcr.io/nervix-io/nervix:al2023-latest"
EARLIER_IMAGE = "ghcr.io/nervix-io/nervix@sha256:" + "e" * 64
BUILD = "20261215120000-49200000000-1"
RUN_MANIFEST = "ghcr.io/nervix-io/nervix:20261215120000-al2023"
PASSWORD = "nervix-development-password"
# What nervix-0 wrote on December 13, when the published operator still passed the removed option.
REFUSAL_LOG = (
    "error: unexpected argument '--http-listen-addr' found\n\n"
    "  tip: a similar argument exists: '--endpoint-https-listen-addr'\n\n"
    "Usage: nervix-server --endpoint-https-listen-addr <ENDPOINT_HTTPS_LISTEN_ADDR> --allow-bootstrap\n\n"
    "For more information, try '--help'.\n"
)


def policy_description(revision: int = 7) -> str:
    return f"runtime-state-replica-count committed=2 revision={revision}\n" + "\n".join(
        f"node=node-{i} runtime-state-replica-count running=2 revision={revision}" for i in range(1, 4)
    ) + "\n"


def server_pod(name: str, state: dict, last_state: dict | None = None, deleting: bool = False,
               init: dict | None = None) -> dict:
    metadata = {"name": name}
    if deleting:
        metadata["deletionTimestamp"] = "2026-12-13T05:50:00Z"
    status = {"containerStatuses": [{"name": "nervix", "state": state, "lastState": last_state or {}}]}
    if init is not None:
        status["initContainerStatuses"] = [{"name": "prepare", "state": init, "lastState": {}}]
    return {"metadata": metadata, "status": status}


def deployment_records(operators: tuple[str, str] = (OPERATOR_IMAGE, OPERATOR_IMAGE), task: str = "") -> dict:
    records = {}
    for (architecture, digit), operator in zip((("amd64", "1"), ("arm64", "2")), operators):
        records[architecture] = {
            "result": "passed", "architecture": architecture,
            "server": "ghcr.io/nervix-io/nervix@sha256:" + digit * 64,
            "server_requested": f"ghcr.io/nervix-io/nervix:{BUILD}-al2023-{architecture}",
            "operator": operator,
            "operator_requested": (
                f"ghcr.io/nervix-io/nervix-k8s-operator:cu-{task}-{architecture}" if task else OPERATOR_TAG
            ),
            "operator_source_revision": OPERATOR_SOURCE,
        }
    return records


class FakeRegistry:
    """Tags of one registry: re-tagging one image keeps its digest, combining images makes a new one."""

    def __init__(self, tags: dict[str, str], refused: tuple[str, ...] = ()):
        self.tags = dict(tags)
        self.refused = refused
        self.calls: list[tuple[str, ...]] = []

    def create(self, tag: str, *sources: str) -> None:
        self.calls.append(("create", tag, *sources))
        if tag in self.refused:
            raise RuntimeError(f"denied: {tag}")
        self.tags[tag] = sources[0].partition("@")[2] if len(sources) == 1 else "sha256:" + "f" * 64

    def digest(self, reference: str) -> str:
        self.calls.append(("digest", reference))
        return reference.partition("@")[2] or self.tags[reference]


class ObservationTests(unittest.TestCase):
    def test_replica_policy_requires_one_commit_and_every_node_at_its_revision(self) -> None:
        for revision in (0, 7):
            with self.subTest(revision=revision):
                self.assertEqual(deployment.replica_policy_revision(policy_description(revision), 2), revision)
        description = policy_description()
        changes = [
            description.replace("committed=2", "committed=0"),
            description.replace("node=node-3 runtime-state-replica-count running=2 revision=7\n", ""),
            description.replace("node=node-3", "node=node-4"),
            description.replace("node=node-3 runtime-state-replica-count running=2", "node=node-3 runtime-state-replica-count running=0"),
            description.replace("node=node-3 runtime-state-replica-count running=2 revision=7", "node=node-3 runtime-state-replica-count running=2 revision=6"),
            description + "runtime-state-replica-count committed=2 revision=7\n",
            description + "node=node-3 runtime-state-replica-count running=2 revision=7\n",
            description + "node=node-4 runtime-state-replica-count running=2 revision=7\n",
            "node=node-1 cluster parameters running=not installed\n",
            "error: DESCRIBE CLUSTER failed\n",
        ]
        for changed in changes:
            with self.subTest(description=changed):
                self.assertIsNone(deployment.replica_policy_revision(changed, 2))

    def test_image_identity_requires_the_tested_revision_and_native_architecture(self) -> None:
        image = {
            "Architecture": "amd64", "RepoDigests": ["ghcr.io/nervix-io/nervix@sha256:" + "c" * 64, IMAGE],
            "Config": {"Labels": {"org.opencontainers.image.revision": REVISION}},
        }
        pull_output = "Digest: " + IMAGE.partition("@")[2] + "\n"
        self.assertEqual(deployment.server_identity([image], REVISION, "amd64", SERVER_TAG, pull_output), IMAGE)
        for revision, architecture in (("b" * 40, "amd64"), (REVISION, "arm64")):
            with self.subTest(revision=revision, architecture=architecture):
                with self.assertRaises(ValueError):
                    deployment.server_identity([image], revision, architecture, SERVER_TAG, pull_output)
        image["RepoDigests"] = []
        with self.assertRaisesRegex(ValueError, "digest"):
            deployment.server_identity([image], REVISION, "amd64", SERVER_TAG, pull_output)

    def test_every_operator_image_must_be_built_from_its_checked_out_source(self) -> None:
        # On December 13 the chart and example came from operator main at aa16e4d while the image
        # deployed beside them was built from b0bc1af, and nothing compared the two revisions.
        source = "aa16e4d0e7c85e83c9fcf57314dbd3ade009362f"
        published = "b0bc1af61c8a5b5e8f6dbf8d2c0ee5b5d6a8f6e1"
        image = {"RepoDigests": [OPERATOR_IMAGE], "Config": {"Labels": {deployment.REVISION_LABEL: published}}}
        pull_output = "Digest: " + OPERATOR_IMAGE.partition("@")[2] + "\n"
        for tag in (OPERATOR_TAG, "ghcr.io/nervix-io/nervix-k8s-operator:cu-example-amd64"):
            with self.subTest(tag=tag):
                with self.assertRaisesRegex(ValueError, rf"{re.escape(tag)} is built from {published}.*{source}"):
                    deployment.operator_identity([image], source, tag, pull_output)
        image["Config"]["Labels"] = None
        with self.assertRaisesRegex(ValueError, "is built from an unlabelled source"):
            deployment.operator_identity([image], source, OPERATOR_TAG, pull_output)
        image["Config"]["Labels"] = {deployment.REVISION_LABEL: source}
        self.assertEqual(deployment.operator_identity([image], source, OPERATOR_TAG, pull_output), OPERATOR_IMAGE)

    def test_a_refused_command_line_is_found_in_the_current_or_previous_container(self) -> None:
        refused = {"terminated": {"exitCode": 2, "reason": "Error"}}
        failed = {"terminated": {"exitCode": 1, "reason": "Error"}}
        running = {"running": {"startedAt": "2026-12-13T05:50:00Z"}}
        restarting = {"waiting": {"reason": "CrashLoopBackOff"}}
        pods = {"items": [
            server_pod("nervix-0", restarting, refused),
            server_pod("nervix-1", refused),
            server_pod("nervix-2", running, failed),
            # A pod Kubernetes is deleting, as the check does to the bootstrap pod, is never judged.
            server_pod("nervix-3", refused, deleting=True),
            server_pod("nervix-4", {"waiting": {"reason": "PodInitializing"}}, init=refused),
        ]}
        self.assertEqual(deployment.rejected_command_lines(pods), [
            {"pod": "nervix-0", "container": "nervix", "previous": True},
            {"pod": "nervix-1", "container": "nervix", "previous": False},
            {"pod": "nervix-4", "container": "prepare", "previous": False},
        ])
        for pods in ({"items": []}, {"items": [server_pod("nervix-0", running, failed)]},
                     {"items": [{"metadata": {"name": "nervix-0"}, "status": {}}]}):
            with self.subTest(pods=pods):
                self.assertEqual(deployment.rejected_command_lines(pods), [])

    def test_the_refusal_report_names_the_option_and_both_image_revisions(self) -> None:
        identity = {"server": IMAGE, "server_revision": REVISION,
                    "operator": OPERATOR_IMAGE, "operator_revision": OPERATOR_SOURCE}
        report = deployment.refusal_report("nervix-0", "nervix", REFUSAL_LOG, identity)
        for expected in ("nervix in pod/nervix-0 exited with status 2",
                         "error: unexpected argument '--http-listen-addr' found",
                         "tip: a similar argument exists: '--endpoint-https-listen-addr'",
                         f"{IMAGE} is built from {REVISION}", f"{OPERATOR_IMAGE} is built from {OPERATOR_SOURCE}"):
            self.assertIn(expected, report)
        self.assertNotIn("Usage:", report)
        # A refusal in another form still reaches the report through the end of its log.
        report = deployment.refusal_report("nervix-1", "nervix", "starting\nunrecognized option\n", identity)
        self.assertIn("unrecognized option", report)

    def test_the_pull_selects_its_registry_digest_among_cached_references(self) -> None:
        metadata = {"RepoDigests": ["ghcr.io/nervix-io/nervix@sha256:" + "c" * 64, IMAGE]}
        pull_output = "Digest: " + IMAGE.partition("@")[2] + "\n"
        for requested in (SERVER_TAG, IMAGE):
            self.assertEqual(deployment.image_reference(metadata, requested, pull_output), IMAGE)
        reference = "registry.example:5443/nervix@sha256:" + "a" * 64
        self.assertEqual(deployment.image_reference({"RepoDigests": [reference]},
                                                   "registry.example:5443/nervix:build", pull_output), reference)
        for output in ("pull incomplete", pull_output * 2, "Digest: sha256:" + "b" * 64 + "\n"):
            with self.subTest(output=output), self.assertRaisesRegex(ValueError, "digest"):
                deployment.image_reference(metadata, SERVER_TAG, output)
        with self.assertRaisesRegex(ValueError, "requested image digest"):
            deployment.image_reference(metadata, "ghcr.io/nervix-io/nervix@sha256:" + "b" * 64, pull_output)

    def test_the_shipped_example_keeps_every_field_except_the_tested_image(self) -> None:
        manifest = {"kind": "List", "items": [
            {"kind": "Namespace", "metadata": {"name": "nervix"}},
            {"kind": "Secret", "stringData": {"password": PASSWORD}},
            {"kind": "NervixCluster", "spec": {
                "image": "ghcr.io/nervix-io/nervix:al2023-latest", "replicas": 3,
                "initialClusterParameters": {"runtimeStateReplicaCount": 2},
                "nodeTags": {"pool": "general", "zone": "local"},
                "nodes": [{"name": "node-2", "tags": {"pool": "analytics", "role": "data jobs"}}],
                "storage": "20Gi", "resources": {"memoryLimit": "3Gi"},
                "localAccess": {"enabled": True, "bootstrapGrpcNodePort": 31390},
            }},
        ]}
        expected = copy.deepcopy(manifest)
        expected["apiVersion"] = "v1"
        expected["items"][2]["spec"]["image"] = IMAGE
        documents = "\n".join(json.dumps(item) for item in manifest["items"])
        self.assertEqual(deployment.with_server_image(documents, IMAGE), expected)
        for items in ([], manifest["items"] * 2):
            with self.subTest(items=items):
                with self.assertRaisesRegex(ValueError, "exactly one NervixCluster"):
                    deployment.with_server_image("\n".join(json.dumps(item) for item in items), IMAGE)

    def test_expected_tags_follow_the_shipped_example_and_preserve_other_common_tags(self) -> None:
        cluster = {"kind": "NervixCluster", "spec": {
            "replicas": 3, "initialClusterParameters": {"runtimeStateReplicaCount": 2},
            "nodeTags": {"pool": "general", "zone": "local"},
            "nodes": [{"name": "node-2", "tags": {"pool": "analytics", "role": "data jobs"}}],
        }}
        manifest = deployment.with_server_image(json.dumps(cluster), IMAGE)
        self.assertEqual(deployment.example_node_tags(manifest), {
            "node-1": {"pool": "general", "zone": "local"},
            "node-2": {"pool": "analytics", "role": "data jobs", "zone": "local"},
            "node-3": {"pool": "general", "zone": "local"},
        })
        cluster["spec"]["nodes"] = []
        manifest = deployment.with_server_image(json.dumps(cluster), IMAGE)
        with self.assertRaisesRegex(ValueError, "override"):
            deployment.example_node_tags(manifest)

    def test_the_check_signs_in_with_the_password_of_the_secret_the_example_names(self) -> None:
        secret = {"kind": "Secret", "metadata": {"name": "nervix-initial-password"},
                  "stringData": {"password": PASSWORD}}
        other = {"kind": "Secret", "metadata": {"name": "registry"}, "stringData": {"password": "other"}}
        cluster = {"kind": "NervixCluster", "spec": {
            "replicas": 3, "initialClusterParameters": {"runtimeStateReplicaCount": 2},
            "initialUserPasswordSecretRef": {"name": "nervix-initial-password", "key": "password"},
        }}
        documents = [other, secret, cluster]
        manifest = deployment.with_server_image("\n".join(json.dumps(item) for item in documents), IMAGE)
        self.assertEqual(deployment.example_password(manifest), PASSWORD)
        for items, message in (
            ([other, cluster], "exactly one Secret"),
            ([secret, secret, cluster], "exactly one Secret"),
            ([{**secret, "stringData": {"other": PASSWORD}}, cluster], "named key"),
            ([secret, {**cluster, "spec": {**cluster["spec"], "initialUserPasswordSecretRef": None}}], "name its"),
        ):
            with self.subTest(message=message, items=len(items)):
                manifest = deployment.with_server_image("\n".join(json.dumps(item) for item in items), IMAGE)
                with self.assertRaisesRegex(ValueError, message):
                    deployment.example_password(manifest)

    def test_node_tags_require_exact_committed_values_on_every_live_node(self) -> None:
        expected = {
            "node-1": {"pool": "general"},
            "node-2": {"pool": "analytics", "role": "data jobs"},
            "node-3": {"pool": "general"},
        }
        nodes = [
            {"name": node, "live": True, "record": {"tags": tags.copy()}}
            for node, tags in expected.items()
        ]
        self.assertTrue(deployment.node_tags_match(json.dumps({"nodes": nodes[::-1]}), expected))
        changes = [
            lambda rows: rows.pop(),
            lambda rows: rows.append(copy.deepcopy(rows[0])),
            lambda rows: rows[1].update(live=False),
            lambda rows: rows[1].update(name="node-4"),
            lambda rows: rows[1].update(record=None),
            lambda rows: rows[1]["record"]["tags"].pop("role"),
            lambda rows: rows[1]["record"]["tags"].update(pool="general"),
            lambda rows: rows[2]["record"]["tags"].update(role="data jobs"),
        ]
        for change in changes:
            changed = copy.deepcopy(nodes)
            change(changed)
            self.assertFalse(deployment.node_tags_match(json.dumps({"nodes": changed}), expected), changed)
        self.assertFalse(deployment.node_tags_match("command failed", expected))

    def test_the_shipped_example_must_request_two_state_replicas(self) -> None:
        for parameters in ({}, {"runtimeStateReplicaCount": 0}, {"runtimeStateReplicaCount": True}, {"runtimeStateReplicaCount": "2"}):
            manifest = {"kind": "NervixCluster", "spec": {"initialClusterParameters": parameters}}
            with self.subTest(parameters=parameters), self.assertRaisesRegex(ValueError, "runtimeStateReplicaCount: 2"):
                deployment.with_server_image(json.dumps(manifest), IMAGE)

    def test_all_three_pods_must_be_ready_on_the_exact_image(self) -> None:
        pods = {"items": [{
            "metadata": {"name": f"nervix-{i}"},
            "spec": {"containers": [{"name": "nervix", "image": IMAGE}]},
            "status": {"conditions": [{"type": "Ready", "status": "True"}],
                       "containerStatuses": [{"name": "nervix", "ready": True, "imageID": IMAGE}]},
        } for i in range(3)]}
        self.assertTrue(deployment.pods_ready(pods, IMAGE))
        changes = [
            lambda p: p["items"].pop(),
            lambda p: p["items"][1]["spec"]["containers"][0].update(image="different"),
            lambda p: p["items"][1]["status"]["conditions"][0].update(status="False"),
            lambda p: p["items"][1]["status"]["containerStatuses"][0].update(ready=False),
            lambda p: p["items"][1]["status"]["containerStatuses"][0].update(imageID=""),
        ]
        for change in changes:
            changed = copy.deepcopy(pods)
            change(changed)
            self.assertFalse(deployment.pods_ready(changed, IMAGE))

    def test_cluster_status_requires_a_leader_and_three_voters(self) -> None:
        status = "[raft]\nraft.current_leader: node-1\nraft.membership:\n"
        status += "\n".join(f"- node-{i} [voter] endpoint-{i}" for i in range(1, 4))
        status += "\n[interconnect]\n"
        self.assertTrue(deployment.cluster_ready(status))
        self.assertFalse(deployment.cluster_ready(status.replace("node-1\n", "(none)\n")))
        self.assertFalse(deployment.cluster_ready(status.replace("node-3 [voter]", "node-3 [learner]")))
        self.assertFalse(deployment.cluster_ready("command failed"))

    def test_failure_keeps_diagnostics_and_deletes_only_the_owned_profile(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            check = deployment.DeploymentCheck(IMAGE, REVISION, "amd64", OPERATOR_TAG, Path(directory), Path(directory) / "report")
            with mock.patch.object(check, "deploy", side_effect=RuntimeError("rollout failed")), \
                 mock.patch.object(check, "diagnostics") as diagnostics, \
                 mock.patch.object(check, "cleanup") as cleanup:
                with self.assertRaisesRegex(RuntimeError, "rollout failed"):
                    check.execute()
            diagnostics.assert_called_once()
            cleanup.assert_called_once()
            self.assertEqual(json.loads((check.output / "result.json").read_text())["result"], "failed")


class WorkflowTests(unittest.TestCase):
    def test_publication_requires_the_operator_check_for_every_built_architecture(self) -> None:
        workflow = (ROOT / ".github/workflows/docker-build.yaml").read_text()
        build = workflow_job(workflow, "build-arch")
        check = workflow_job(workflow, "operator-deployment")
        publish = workflow_job(workflow, "publish-manifest")
        built = re.findall(r"^\s+arch: (\S+)$", build, re.M)
        tested = re.findall(r"^\s+- arch: (\S+)$", check, re.M)
        self.assertEqual(sorted(built), sorted(tested))
        self.assertIn("needs: [meta, build-arch, operator-deployment]", publish)
        self.assertIn("needs: [meta, build-arch]", check)
        self.assertIn("ghcr.io/nervix-io/nervix:${{ needs.meta.outputs.build_id }}-al2023-${{ matrix.arch }}", check)
        self.assertIn("just operator-deployment-check", check)
        version = re.search(r"^\s+minikube-version: (\S+)$", check, re.M)
        self.assertIsNotNone(version)
        self.assertRegex(version[1], r"^\d+\.\d+\.\d+$")
        self.assertNotIn("continue-on-error", check)
        self.assertIn("if: always()", check)
        self.assertIn("actions/upload-artifact@", check)

    def test_one_operator_revision_is_selected_per_run_and_deployed_from_its_own_image(self) -> None:
        workflow = (ROOT / ".github/workflows/docker-build.yaml").read_text()
        meta = workflow_job(workflow, "meta")
        check = workflow_job(workflow, "operator-deployment")
        # Both architectures deploy the revision chosen once, before the builds: the task's operator
        # branch when one exists, otherwise operator main.
        self.assertIn("operator_revision: ${{ steps.operator.outputs.revision }}", meta)
        self.assertIn("operator_task: ${{ steps.operator.outputs.task }}", meta)
        self.assertIn("git ls-remote --exit-code --heads", meta)
        self.assertIn("ref=refs/heads/main", meta)
        self.assertIn("nervix-io/nervix-k8s-operator", check)
        self.assertIn("ref: ${{ needs.meta.outputs.operator_revision }}", check)
        self.assertNotIn("ls-remote", check)
        self.assertIn('ghcr.io/nervix-io/nervix-k8s-operator:main-${NERVIX_OPERATOR_SOURCE_REVISION}"', check)
        self.assertIn('ghcr.io/nervix-io/nervix-k8s-operator:cu-${NERVIX_OPERATOR_TASK}-${NERVIX_OPERATOR_ARCHITECTURE}"', check)
        # No run deploys or publishes a moving operator name it has not verified.
        self.assertNotIn("nervix-k8s-operator:latest", workflow)

    def test_the_published_pair_moves_once_per_run_and_one_run_at_a_time(self) -> None:
        workflow = (ROOT / ".github/workflows/docker-build.yaml").read_text()
        publish = workflow_job(workflow, "publish-manifest")
        concurrency = re.search(r"^    concurrency:\n      group: (\S+)\n      cancel-in-progress: (\S+)$", publish, re.M)
        self.assertIsNotNone(concurrency)
        self.assertEqual(concurrency.groups(), ("nervix-published-image-pair", "false"))
        self.assertIn("pattern: operator-deployment-*", publish)
        self.assertIn("just operator-pair-publish", publish)
        for output in ("build_id", "timestamp", "operator_revision", "operator_task"):
            self.assertIn(f"${{{{ needs.meta.outputs.{output} }}}}", publish)
        # The script moves both names, so no tag is written by the workflow itself.
        self.assertNotIn("imagetools", publish)
        justfile = (ROOT / "justfile").read_text()
        for recipe, command in (("operator-deployment-check", "scripts.operator_deployment check"),
                                ("operator-pair-publish", "scripts.operator_deployment publish")):
            with self.subTest(recipe=recipe):
                definition = re.search(rf"^{recipe} .*:\n    python3 -m (.+)$", justfile, re.M)
                self.assertIsNotNone(definition)
                self.assertTrue(definition[1].startswith(command), definition[1])


class ControllerTests(unittest.TestCase):
    def test_endpoint_check_refuses_the_response_from_another_service(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            check = deployment.DeploymentCheck(SERVER_TAG, REVISION, "amd64", OPERATOR_TAG, root, root / "report")
            response = subprocess.CompletedProcess([], 0, "200", "")
            with mock.patch.object(check, "kubectl", return_value=response):
                with self.assertRaisesRegex(ValueError, "pod/nervix-0 returned unexpected HTTP endpoint status"):
                    check.check_endpoint_listeners()

    def test_public_tag_observation_uses_show_nodes_and_keeps_the_result(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            check = deployment.DeploymentCheck(IMAGE, REVISION, "amd64", OPERATOR_TAG, Path(directory), Path(directory))
            expected = {"node-1": {"pool": "general"}}
            document = {"nodes": [{"name": "node-1", "live": True, "record": {"tags": expected["node-1"]}}]}
            output = json.dumps(document)
            with mock.patch.object(check, "command", side_effect=[
                subprocess.CompletedProcess([], 1, output, "remote command failed"),
                subprocess.CompletedProcess([], 0, output, ""),
            ]) as command:
                self.assertFalse(check.public_node_tags(IMAGE, "http://nervix:31390", PASSWORD, "before-restart", expected))
                self.assertTrue(check.public_node_tags(IMAGE, "http://nervix:31390", PASSWORD, "after-restart", expected))
            self.assertEqual(command.call_args.args[-4:], ("--password", PASSWORD, "--command", "SHOW NODES FORMAT JSON;"))
            self.assertEqual((check.output / "node-tags-after-restart.json").read_text(), output)

    def test_policy_observations_pin_the_first_complete_revision_and_keep_failures(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            check = deployment.DeploymentCheck(IMAGE, REVISION, "amd64", OPERATOR_TAG, Path(directory), Path(directory))
            results = [
                subprocess.CompletedProcess([], 1, policy_description(), "request failed"),
                subprocess.CompletedProcess([], 0, "not installed", ""),
                subprocess.CompletedProcess([], 0, policy_description(), ""),
                subprocess.CompletedProcess([], 0, policy_description(8), ""),
                subprocess.CompletedProcess([], 0, policy_description(), ""),
            ]
            with mock.patch.object(check, "command", side_effect=results):
                self.assertFalse(check.public_policy(IMAGE, "http://node", PASSWORD, "before"))
                self.assertIsNone(check.policy_revision)
                self.assertFalse(check.public_policy(IMAGE, "http://node", PASSWORD, "before"))
                self.assertTrue(check.public_policy(IMAGE, "http://node", PASSWORD, "before"))
                self.assertEqual(check.policy_revision, 7)
                self.assertFalse(check.public_policy(IMAGE, "http://node", PASSWORD, "after"))
                self.assertEqual((check.output / "replica-policy-after.txt").read_text(), policy_description(8))
                self.assertTrue(check.public_policy(IMAGE, "http://node", PASSWORD, "after"))
                self.assertEqual(check.policy_revision, 7)

    def test_bootstrap_replacement_requires_a_new_pod_and_the_same_volume_claim(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            check = deployment.DeploymentCheck(IMAGE, REVISION, "amd64", OPERATOR_TAG, Path(directory), Path(directory))
            pods = {"items": [{
                "metadata": {"name": f"nervix-{i}", "uid": f"new-{i}"},
                "spec": {"containers": [{"image": IMAGE}]},
                "status": {"conditions": [{"type": "Ready", "status": "True"}],
                           "containerStatuses": [{"ready": True, "imageID": IMAGE}]},
            } for i in range(3)]}
            for uid, claim, expected in (("before", "claim", True), ("new-0", "claim", False),
                                         ("before", "different", False)):
                with self.subTest(uid=uid, claim=claim):
                    results = [subprocess.CompletedProcess([], 0, json.dumps(pods), ""),
                               subprocess.CompletedProcess([], 0, json.dumps({"metadata": {"uid": claim}}), "")]
                    with mock.patch.object(check, "kubectl", side_effect=results):
                        self.assertEqual(check.bootstrap_restarted(IMAGE, uid, "claim"), expected)

    def test_the_controller_deploys_the_resolved_image_and_observes_public_membership(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            check = deployment.DeploymentCheck(SERVER_TAG, REVISION, "amd64", OPERATOR_TAG, Path(directory), Path(directory) / "report")
            calls = []
            replaced = False
            # The earlier image's cluster runs until its deployment is deleted, and each phase renews
            # node-2's certificate once.
            earlier = True
            renewed = False
            # The tested image's refused renewal: the refused credentials, then their correction.
            refused = False
            corrected = False
            common_tags = {"pool": "general", "zone": "local"}
            second_node_tags = {"pool": "analytics", "role": "data jobs"}
            expected_tags = {
                "node-1": common_tags,
                "node-2": common_tags | second_node_tags,
                "node-3": common_tags,
            }

            def command(*args, **_kwargs):
                nonlocal replaced, earlier, renewed, refused, corrected
                calls.append(args)
                output = ""
                if args[:2] == ("docker", "pull"):
                    selected = {SERVER_TAG: IMAGE, SERVER_LATEST: EARLIER_IMAGE}.get(args[2], OPERATOR_IMAGE)
                    output = "Digest: " + selected.partition("@")[2] + "\n"
                elif args[:3] == ("docker", "image", "inspect") and args[3] == SERVER_LATEST:
                    output = json.dumps([{"RepoDigests": [EARLIER_IMAGE], "Architecture": "amd64",
                                          "Config": {"Labels": {}}}])
                elif args[:3] == ("docker", "image", "inspect"):
                    metadata = {"RepoDigests": [IMAGE], "Architecture": "amd64",
                                "Config": {"Labels": {deployment.REVISION_LABEL: REVISION}}}
                    if args[3] != SERVER_TAG:
                        metadata["RepoDigests"] = [
                            "ghcr.io/nervix-io/nervix-k8s-operator@sha256:" + "c" * 64,
                            "ghcr.io/nervix-io/nervix-k8s-operator@sha256:" + "d" * 64,
                            OPERATOR_IMAGE,
                        ]
                        metadata["Config"]["Labels"] = {deployment.REVISION_LABEL: OPERATOR_SOURCE}
                    output = json.dumps([metadata])
                elif args[0] == "git":
                    output = OPERATOR_SOURCE
                elif "--dry-run=client" in args:
                    output = json.dumps({"kind": "Secret", "metadata": {"name": "nervix-initial-password"},
                                         "stringData": {"password": PASSWORD}}) + "\n"
                    output += json.dumps({"kind": "NervixCluster", "spec": {
                        "image": "server:current", "replicas": 3, "initialClusterParameters": {"runtimeStateReplicaCount": 2},
                        "initialUserPasswordSecretRef": {"name": "nervix-initial-password", "key": "password"},
                        "nodeTags": common_tags, "nodes": [{"name": "node-2", "tags": second_node_tags}],
                    }})
                elif args[0] == "openssl":
                    if "-ext" in args:
                        output = ("X509v3 Subject Alternative Name: \n"
                                  "    DNS:nervix-1.nervix-headless.nervix.svc.cluster.local, "
                                  "URI:nervix://cluster/nervix/node/node-2\n")
                    if "-out" in args:
                        Path(args[args.index("-out") + 1]).write_bytes(b"generated")
                elif deployment.AUTHORITY_SECRET in args:
                    encoded = base64.b64encode(b"authority").decode()
                    output = json.dumps({"data": {"tls.crt": encoded, "tls.key": encoded}})
                elif "nervixcluster/nervix" in args:
                    pending = refused and not corrected
                    output = json.dumps({"status": {"initializationPhase": "initialized", "conditions": [
                        {"type": deployment.CREDENTIALS_CONDITION, "status": "False" if pending else "True",
                         "reason": deployment.NOT_ADOPTED if pending else "Current"}]}})
                elif deployment.CREDENTIALS_SECRET in args and "patch" in args:
                    if "--patch-file" in args:
                        patch = json.loads(Path(args[args.index("--patch-file") + 1]).read_text())
                        self.assertEqual([operation["path"] for operation in patch],
                                         ["/data/node-2.crt", "/data/node-2.key"])
                        refused = True
                    elif refused:
                        corrected = True
                    else:
                        renewed = True
                elif deployment.CREDENTIALS_SECRET in args:
                    certificate = b"corrected" if corrected else b"renewed" if renewed else b"issued"
                    output = json.dumps({"data": {"node-2.crt": base64.b64encode(certificate).decode()}})
                elif "delete" in args and any(str(arg).endswith("earlier-deployment.json") for arg in args):
                    self.assertIn("--wait=false", args)
                    earlier = False
                    renewed = False
                elif "delete" in args and "pods" in args and "--force" in args:
                    self.assertTrue(earlier is False, "only the discarded earlier cluster's pods are forced away")
                elif args[-3:] == ("get", "namespace", "nervix"):
                    return subprocess.CompletedProcess(
                        args, 0 if earlier else 1, "",
                        "" if earlier else 'Error from server (NotFound): namespaces "nervix" not found')
                elif "logs" in args and "pod/nervix-1" in args:
                    applied = ("INFO node file reload applied node_id=node-2 "
                               "changed=interconnect credentials\n")
                    if renewed and not earlier:
                        output += applied
                    if refused:
                        output += ("WARN node file reload refused; the node keeps every file it had "
                                   "node_id=node-2 refused=interconnect credentials: invalid\n")
                    if corrected:
                        output += applied
                elif "logs" in args and "deployment/nervix-k8s-operator" in args:
                    output = "INFO reconciled NervixCluster\n"
                    if refused:
                        for count in (1, 2):
                            output += (f"INFO {deployment.OPERATOR_SIGNALLED} node=node-2 pod=nervix-1 "
                                       f"certificate_sha256=ab signals={count}\n")
                elif "exec" in args and args[-1] == "/proc/1/status":
                    output = "Name:\tnervix-server\nSigCgt:\t0000000180004002\n"
                elif "pods" in args and args[-1] == "json":
                    output = json.dumps({"items": [{
                        "metadata": {"name": f"nervix-{i}", "uid": f"{'after' if replaced else 'before'}-{i}"},
                        "spec": {"containers": [{"image": EARLIER_IMAGE if earlier else IMAGE}]},
                        "status": {"conditions": [{"type": "Ready", "status": "True"}],
                                   "containerStatuses": [{"ready": True, "imageID": IMAGE}]},
                    } for i in range(3)]})
                elif "get" in args and "pod/nervix-0" in args:
                    output = json.dumps({"metadata": {"uid": "before-0"}})
                elif "pvc/data-nervix-0" in args:
                    output = json.dumps({"metadata": {"uid": "claim"}})
                elif "delete" in args and "pod/nervix-0" in args:
                    replaced = True
                elif args[-1] == "ip":
                    output = "192.168.49.2\n"
                elif args[-1] == "http://127.0.0.1:8080/operator-endpoint-probe":
                    output = "404"
                elif args[:2] == ("docker", "run"):
                    if args[-1] == "DESCRIBE CLUSTER;":
                        output = policy_description()
                    elif args[-1] == "SHOW NODES FORMAT JSON;":
                        output = json.dumps({"nodes": [
                            {"name": node, "live": True, "record": {"tags": tags}}
                            for node, tags in expected_tags.items()
                        ]})
                    else:
                        output = "[raft]\nraft.current_leader: node-1\n"
                        output += "\n".join(f"- node-{i} [voter] endpoint-{i}" for i in range(1, 4))
                        output += "\n[interconnect]\n"
                return subprocess.CompletedProcess(args, 0, output, "")

            waits = []

            def observed(description, observation, _timeout):
                waits.append((description, check.watching))
                self.assertTrue(observation(), description)

            with mock.patch.object(check, "command", side_effect=command), \
                 mock.patch.object(check, "wait", side_effect=observed):
                check.execute()
            self.assertEqual(json.loads((check.output / "result.json").read_text())["result"], "passed")
            self.assertEqual(json.loads((check.output / "deployment.json").read_text())["items"][1]["spec"]["image"], IMAGE)
            identity = json.loads((check.output / "images.json").read_text())
            self.assertEqual(identity["operator_source_revision"], OPERATOR_SOURCE)
            self.assertEqual(identity["server"], IMAGE)
            self.assertEqual(identity["server_requested"], SERVER_TAG)
            self.assertEqual(identity["operator"], OPERATOR_IMAGE)
            self.assertEqual(identity["operator_requested"], OPERATOR_TAG)
            self.assertEqual(check.identity, {"server": IMAGE, "server_revision": REVISION,
                                              "operator": OPERATOR_IMAGE, "operator_revision": OPERATOR_SOURCE})
            self.assertEqual([args[2] for args in calls if args[:2] == ("docker", "pull")],
                             [SERVER_TAG, OPERATOR_TAG, SERVER_LATEST])
            # Every wait after a cluster is applied also watches its pods for a refused command line,
            # including the StatefulSet's rollout, where the joining nodes start.
            descriptions = [description for description, _watching in waits]
            self.assertEqual(waits[:2], [("earlier image: operator initialization", True),
                                         ("earlier image: the StatefulSet rollout", True)])
            tested = descriptions.index("operator initialization")
            self.assertEqual(descriptions[tested + 1], "the StatefulSet rollout")
            # The earlier cluster's deletion is the one wait without that watch: its pods are going.
            deletion = "earlier image: the cluster's namespace and volumes are deleted"
            self.assertIn((deletion, False), waits)
            self.assertTrue(all(watching for description, watching in waits if description != deletion))
            # The earlier image does not catch SIGHUP, so its renewal waits for no reload line; the
            # tested image's renewal waits for the reload the operator's signal starts.
            self.assertIn("earlier: every node presents the certificate the operator wrote for it", descriptions[:tested])
            self.assertFalse(any("SIGHUP" in description for description in descriptions[:tested]))
            tested_renewal = descriptions.index("tested: node-2 applies its renewed credentials on the operator's SIGHUP")
            self.assertEqual(descriptions[tested_renewal:], [
                "tested: node-2 applies its renewed credentials on the operator's SIGHUP",
                "tested: every node presents the certificate the operator wrote for it",
                "tested: public three-voter cluster status after the renewal",
                "refused: node-2 refuses a certificate without the client-auth purpose",
                "refused: the operator reports node-2 as NotAdopted",
                "refused: the operator signals node-2 again",
                "refused: node-2 applies the credentials issued once the refused ones are removed",
                "refused: every node presents the certificate the operator wrote for it",
                "refused: public three-voter cluster status after the correction",
            ])
            self.assertEqual(json.loads((check.output / "earlier-image.json").read_text()),
                             {"image": EARLIER_IMAGE, "catches_sighup": False})
            patches = [args for args in calls if "patch" in args]
            self.assertEqual(len(patches), 4)
            refused_patch, = [args for args in patches if "--patch-file" in args]
            self.assertEqual(patches[2], refused_patch)
            self.assertTrue(all(json.loads(args[-1]) == json.loads(deployment.renewal_patch("node-2"))
                                for args in patches if args is not refused_patch))
            # No private key reaches a command line: the refused credentials travel in a file.
            self.assertFalse(any("BEGIN" in str(arg) or "generated" in str(arg) for args in calls for arg in args))
            rollout = [args for args in calls if "rollout" in args]
            self.assertTrue(rollout and all("--timeout=10s" in args for args in rollout))
            self.assertEqual(json.loads((check.output / "endpoint-listeners.json").read_text()), {
                f"pod/nervix-{i}": {"http_8080": 404, "https_8443_tcp": "connected"}
                for i in range(3)
            })
            for i in range(3):
                pod = f"pod/nervix-{i}"
                commands_in_pod = [args for args in calls if "exec" in args and pod in args]
                expected_in_pod = ["/proc/1/status"] if i == 1 else []
                self.assertEqual([args[-1] for args in commands_in_pod], expected_in_pod + [
                    "http://127.0.0.1:8080/operator-endpoint-probe",
                    "exec 3<>/dev/tcp/127.0.0.1/8443",
                ])
            commands = [args for args in calls if args[:2] == ("docker", "run")]
            self.assertEqual([args[-1] for args in commands], [
                "SHOW CLUSTER STATUS;", "SHOW CLUSTER STATUS;",
                "SHOW CLUSTER STATUS;", "DESCRIBE CLUSTER;", "SHOW NODES FORMAT JSON;",
                "SHOW CLUSTER STATUS;", "DESCRIBE CLUSTER;", "SHOW NODES FORMAT JSON;",
                "SHOW CLUSTER STATUS;", "SHOW CLUSTER STATUS;",
            ])
            for cli in commands[:2]:
                self.assertIn(EARLIER_IMAGE, cli)
            for cli in commands:
                self.assertIn(EARLIER_IMAGE if cli in commands[:2] else IMAGE, cli)
                self.assertIn("/usr/local/bin/nervix-cli", cli)
                self.assertIn("http://192.168.49.2:31390", cli)
                self.assertEqual(cli[cli.index("--password") + 1], PASSWORD)
            self.assertTrue(replaced)
            policy = json.loads((check.output / "replica-policy.json").read_text())
            self.assertEqual(policy, {"replica_count": 2, "revision": 7,
                                      "bootstrap_pod_uid": "before-0", "volume_claim_uid": "claim"})
            self.assertEqual(json.loads((check.output / "expected-node-tags.json").read_text()), expected_tags)
            self.assertEqual(calls[-1], ("minikube", "delete", "-p", check.profile))
            helm, = [args for args in calls if args[0] == "helm"]
            self.assertIn("image.tag=latest@sha256:" + "b" * 64, helm)
            start, = [args for args in calls if args[:2] == ("minikube", "start")]
            self.assertIn("--keep-context", start)
            self.assertTrue(all(check.profile in args for args in calls if args[0] == "kubectl"))

    def test_cleanup_and_diagnostic_failures_cannot_leave_a_passing_result(self) -> None:
        for owner in ("diagnostics", "cleanup"):
            with self.subTest(owner=owner), tempfile.TemporaryDirectory() as directory:
                check = deployment.DeploymentCheck(IMAGE, REVISION, "amd64", OPERATOR_TAG, Path(directory), Path(directory) / "report")
                with mock.patch.object(check, "deploy"), mock.patch.object(check, "diagnostics"), \
                     mock.patch.object(check, "cleanup"), \
                     mock.patch.object(check, owner, side_effect=RuntimeError("collection failed")):
                    with self.assertRaisesRegex(RuntimeError, "collection failed"):
                        check.execute()
                self.assertEqual(json.loads((check.output / "result.json").read_text())["result"], "failed")

    def test_subprocess_failures_and_timeouts_retain_their_output(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            check = deployment.DeploymentCheck(IMAGE, REVISION, "amd64", OPERATOR_TAG, Path(directory), Path(directory))
            failure = subprocess.CompletedProcess(["helm"], 1, "observed output", "rollout failed")
            with mock.patch("subprocess.run", return_value=failure):
                with self.assertRaises(subprocess.CalledProcessError):
                    check.command("helm", "install")
                self.assertEqual(check.command("helm", "status", required=False).returncode, 1)
            with mock.patch("subprocess.run", side_effect=subprocess.TimeoutExpired("helm", 2, "partial output")):
                with self.assertRaises(subprocess.TimeoutExpired):
                    check.command("helm", "install", timeout=2)
            log = (check.output / "commands.log").read_text()
            self.assertIn("observed output", log)
            self.assertIn("rollout failed", log)
            self.assertIn("partial output", log)

    def test_pending_observations_end_at_the_harness_bound(self) -> None:
        check = deployment.DeploymentCheck(IMAGE, REVISION, "amd64", OPERATOR_TAG, Path("."), Path("target/report"))
        # Before the cluster is applied there are no pods to read.
        with mock.patch("time.monotonic", side_effect=[0, 1, 2]), mock.patch("time.sleep"), \
             mock.patch.object(check, "kubectl") as kubectl:
            with self.assertRaisesRegex(TimeoutError, "initialization did not complete"):
                check.wait("initialization", lambda: False, 2)
        kubectl.assert_not_called()

    def test_a_refused_command_line_ends_the_wait_with_the_option_and_both_revisions(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            check = deployment.DeploymentCheck(SERVER_TAG, REVISION, "amd64", OPERATOR_TAG, Path(directory), Path(directory))
            check.identity = {"server": IMAGE, "server_revision": REVISION,
                              "operator": OPERATOR_IMAGE, "operator_revision": OPERATOR_SOURCE}
            check.watching = True
            restarting = server_pod("nervix-0", {"waiting": {"reason": "CrashLoopBackOff"}},
                                    {"terminated": {"exitCode": 2, "reason": "Error"}})
            calls = []

            def kubectl(*args, **_kwargs):
                calls.append(args)
                if args[-1] == "json":
                    return subprocess.CompletedProcess(args, 0, json.dumps({"items": [restarting]}), "")
                return subprocess.CompletedProcess(args, 0, REFUSAL_LOG, "")

            with mock.patch.object(check, "kubectl", side_effect=kubectl), mock.patch("time.sleep") as sleep:
                with self.assertRaises(deployment.CommandLineRefused) as refused:
                    check.wait("operator initialization", lambda: False, 300)
            # The first observation ends the wait: no five-minute timeout and no second poll.
            sleep.assert_not_called()
            message = str(refused.exception)
            for expected in ("nervix in pod/nervix-0 exited with status 2",
                             "error: unexpected argument '--http-listen-addr' found",
                             f"{IMAGE} is built from {REVISION}", f"{OPERATOR_IMAGE} is built from {OPERATOR_SOURCE}"):
                self.assertIn(expected, message)
            self.assertIn(("-n", "nervix", "logs", "pod/nervix-0", "-c", "nervix", "--tail=200", "--previous"), calls)
            self.assertEqual((check.output / "command-line-refusal.log").read_text(), REFUSAL_LOG)
            # A container that has not restarted yet keeps its refusal in its current log.
            restarting = server_pod("nervix-1", {"terminated": {"exitCode": 2, "reason": "Error"}})
            calls.clear()
            with mock.patch.object(check, "kubectl", side_effect=kubectl), mock.patch("time.sleep"):
                with self.assertRaisesRegex(deployment.CommandLineRefused, "nervix in pod/nervix-1"):
                    check.wait("the StatefulSet rollout", lambda: False, 330)
            self.assertEqual(calls[-1], ("-n", "nervix", "logs", "pod/nervix-1", "-c", "nervix", "--tail=200"))

    def test_pods_that_start_keep_the_wait_going_until_its_observation_holds(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            check = deployment.DeploymentCheck(SERVER_TAG, REVISION, "amd64", OPERATOR_TAG, Path(directory), Path(directory))
            check.watching = True
            starting = {"items": [server_pod("nervix-0", {"running": {}}, {"terminated": {"exitCode": 1}})]}
            observations = iter([False, True])
            listing = subprocess.CompletedProcess([], 0, json.dumps(starting), "")
            with mock.patch.object(check, "kubectl", return_value=listing) as kubectl, \
                 mock.patch("time.sleep") as sleep:
                check.wait("operator initialization", lambda: next(observations), 300)
            kubectl.assert_called_once_with("-n", "nervix", "get", "pods", "-o", "json", required=False)
            sleep.assert_called_once_with(2)
            # A listing the API server could not answer is read again on the next poll.
            observations = iter([False, True])
            unavailable = subprocess.CompletedProcess([], 1, "", "the server is currently unable to handle the request")
            with mock.patch.object(check, "kubectl", return_value=unavailable), mock.patch("time.sleep"):
                check.wait("operator initialization", lambda: next(observations), 300)

    def test_a_refused_operator_image_still_leaves_its_identity_evidence(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            check = deployment.DeploymentCheck(SERVER_TAG, REVISION, "amd64", OPERATOR_TAG, Path(directory),
                                               Path(directory) / "report")
            check.output.mkdir()
            stale = "b0bc1af61c8a5b5e8f6dbf8d2c0ee5b5d6a8f6e1"

            def command(*args, **_kwargs):
                if args[:2] == ("docker", "pull"):
                    selected = IMAGE if args[2] == SERVER_TAG else OPERATOR_IMAGE
                    return subprocess.CompletedProcess(args, 0, "Digest: " + selected.partition("@")[2] + "\n", "")
                if args[:3] == ("docker", "image", "inspect"):
                    server = args[3] == SERVER_TAG
                    return subprocess.CompletedProcess(args, 0, json.dumps([{
                        "RepoDigests": [IMAGE if server else OPERATOR_IMAGE], "Architecture": "amd64",
                        "Config": {"Labels": {deployment.REVISION_LABEL: REVISION if server else stale}},
                    }]), "")
                return subprocess.CompletedProcess(args, 0, OPERATOR_SOURCE, "")

            with mock.patch.object(check, "command", side_effect=command):
                with self.assertRaisesRegex(ValueError, f"is built from {stale}.*run the check again"):
                    check.deploy()
            identity = json.loads((check.output / "images.json").read_text())
            self.assertEqual(identity["operator_requested"], OPERATOR_TAG)
            self.assertEqual(identity["operator_source_revision"], OPERATOR_SOURCE)
            self.assertEqual(identity["operator_metadata"][0]["Config"]["Labels"][deployment.REVISION_LABEL], stale)
            self.assertNotIn("operator", identity)
            # Nothing was started for a refused image.
            self.assertFalse(check.started)

    def test_the_command_line_selects_the_check_and_its_operator_image(self) -> None:
        arguments = ["operator_deployment", "check", "--image", SERVER_TAG, "--revision", REVISION,
                     "--architecture", "arm64", "--operator-image", OPERATOR_TAG,
                     "--operator-source", "target/operator-source", "--output", "target/operator-deployment"]
        with mock.patch("sys.argv", arguments), mock.patch.object(deployment, "DeploymentCheck") as check, \
             mock.patch("signal.signal") as handler:
            deployment.main()
        check.assert_called_once_with(SERVER_TAG, REVISION, "arm64", OPERATOR_TAG, Path("target/operator-source"),
                                      Path("target/operator-deployment"))
        check.return_value.execute.assert_called_once_with()
        signal_number, interrupted = handler.call_args.args
        with self.assertRaisesRegex(InterruptedError, f"signal {signal_number}"):
            interrupted(signal_number, None)

    def test_the_operator_image_is_awaited_until_its_build_publishes_it(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            check = deployment.DeploymentCheck(SERVER_TAG, REVISION, "amd64", OPERATOR_TAG, Path(directory), Path(directory))
            missing = subprocess.CompletedProcess([], 1, "", f"Error response from daemon: manifest unknown: {OPERATOR_TAG}")
            published = subprocess.CompletedProcess([], 0, "Digest: " + OPERATOR_IMAGE.partition("@")[2] + "\n", "")
            with mock.patch.object(check, "command", side_effect=[missing, published]) as command, \
                 mock.patch("time.monotonic", side_effect=[0, 30]), mock.patch("time.sleep") as sleep:
                self.assertIs(check.pull(OPERATOR_TAG, 600), published)
            sleep.assert_called_once_with(30)
            self.assertEqual(command.call_args.args, ("docker", "pull", OPERATOR_TAG))
            with mock.patch.object(check, "command", return_value=missing), \
                 mock.patch("time.monotonic", side_effect=[0, 300, 600]), mock.patch("time.sleep"):
                with self.assertRaisesRegex(RuntimeError, rf"{re.escape(OPERATOR_TAG)} could not be pulled and was not published within 600s"
                                                          r"(.|\n)*manifest unknown"):
                    check.pull(OPERATOR_TAG, 600)
            # The server image this run built is pulled once.
            with mock.patch.object(check, "command", return_value=missing), mock.patch("time.sleep") as sleep:
                with self.assertRaisesRegex(RuntimeError, rf"{re.escape(SERVER_TAG)} could not be pulled:\n"):
                    check.pull(SERVER_TAG)
            sleep.assert_not_called()


class PublicationTests(unittest.TestCase):
    def test_both_architectures_must_have_verified_one_image_of_the_selected_operator_revision(self) -> None:
        servers = ["ghcr.io/nervix-io/nervix@sha256:" + "1" * 64, "ghcr.io/nervix-io/nervix@sha256:" + "2" * 64]
        self.assertEqual(deployment.publication(deployment_records(), BUILD, "al2023", OPERATOR_SOURCE, ""),
                         {"servers": servers, "operator": OPERATOR_IMAGE})
        # A run on a task's operator branch verified an unmerged operator: it publishes no pair.
        self.assertEqual(
            deployment.publication(deployment_records(task="example"), BUILD, "al2023", OPERATOR_SOURCE, "example"),
            {"servers": servers, "operator": None},
        )
        other = "ghcr.io/nervix-io/nervix-k8s-operator@sha256:" + "e" * 64
        changes = [
            (lambda records: records["arm64"].update(result="failed"), "arm64 deployment check did not pass"),
            (lambda records: records.pop("arm64"), "arm64 deployment check did not pass"),
            (lambda records: records["amd64"].update(server_requested=f"ghcr.io/nervix-io/nervix:other-al2023-amd64"),
             "amd64 check deployed ghcr.io/nervix-io/nervix:other-al2023-amd64"),
            (lambda records: records["arm64"].update(architecture="amd64"), "arm64 check deployed"),
            (lambda records: records["arm64"].update(operator_source_revision="d" * 40), "arm64 check deployed operator"),
            (lambda records: records["arm64"].update(operator_requested=OPERATOR_LATEST), "arm64 check deployed operator"),
            (lambda records: records["arm64"].update(operator=other), "different operator images"),
        ]
        for change, message in changes:
            records = deployment_records()
            change(records)
            with self.subTest(message=message), self.assertRaisesRegex(ValueError, message):
                deployment.publication(records, BUILD, "al2023", OPERATOR_SOURCE, "")

    def test_the_operator_moves_first_and_the_server_follows_to_the_verified_pair(self) -> None:
        plan = deployment.publication(deployment_records(), BUILD, "al2023", OPERATOR_SOURCE, "")
        registry = FakeRegistry({OPERATOR_LATEST: "sha256:" + "9" * 64, SERVER_LATEST: "sha256:" + "8" * 64})
        outcome = deployment.publish_pair(registry, plan, RUN_MANIFEST, SERVER_LATEST)
        manifest = "ghcr.io/nervix-io/nervix@sha256:" + "f" * 64
        self.assertEqual([call for call in registry.calls if call[0] == "create"], [
            ("create", RUN_MANIFEST, *plan["servers"]),
            ("create", OPERATOR_LATEST, OPERATOR_IMAGE),
            ("create", SERVER_LATEST, manifest),
        ])
        self.assertEqual(registry.tags[OPERATOR_LATEST], "sha256:" + "b" * 64)
        self.assertEqual(registry.tags[SERVER_LATEST], "sha256:" + "f" * 64)
        self.assertEqual(outcome, {"manifest": manifest, "moved": [
            [OPERATOR_LATEST, "sha256:" + "9" * 64, "sha256:" + "b" * 64],
            [SERVER_LATEST, "sha256:" + "8" * 64, "sha256:" + "f" * 64],
        ]})

    def test_a_task_branch_run_publishes_only_its_own_manifest(self) -> None:
        plan = deployment.publication(deployment_records(task="example"), BUILD, "al2023", OPERATOR_SOURCE, "example")
        registry = FakeRegistry({})
        outcome = deployment.publish_pair(registry, plan, RUN_MANIFEST, SERVER_LATEST)
        self.assertEqual([call for call in registry.calls if call[0] == "create"],
                         [("create", RUN_MANIFEST, *plan["servers"])])
        self.assertEqual(outcome, {"manifest": "ghcr.io/nervix-io/nervix@sha256:" + "f" * 64, "moved": []})

    def test_a_refused_write_leaves_the_published_pair_as_it_was(self) -> None:
        plan = deployment.publication(deployment_records(), BUILD, "al2023", OPERATOR_SOURCE, "")
        before = {OPERATOR_LATEST: "sha256:" + "9" * 64, SERVER_LATEST: "sha256:" + "8" * 64}
        for refused in (OPERATOR_LATEST, SERVER_LATEST):
            registry = FakeRegistry(before, refused=(refused,))
            with self.subTest(refused=refused), self.assertRaisesRegex(RuntimeError, f"denied: {refused}"):
                deployment.publish_pair(registry, plan, RUN_MANIFEST, SERVER_LATEST)
            self.assertEqual({tag: registry.tags[tag] for tag in before}, before)
        # When the server's name cannot move, the operator's name returns to where it was.
        self.assertEqual(registry.calls[-1], ("create", OPERATOR_LATEST, "ghcr.io/nervix-io/nervix-k8s-operator@" + "sha256:" + "9" * 64))

    def test_a_name_that_lands_on_another_image_is_moved_back(self) -> None:
        plan = deployment.publication(deployment_records(), BUILD, "al2023", OPERATOR_SOURCE, "")
        before = {OPERATOR_LATEST: "sha256:" + "9" * 64, SERVER_LATEST: "sha256:" + "8" * 64}

        class Rewriting(FakeRegistry):
            def create(self, tag: str, *sources: str) -> None:
                super().create(tag, *sources)
                if tag == SERVER_LATEST and sources[0].endswith("f" * 64):
                    self.tags[tag] = "sha256:" + "7" * 64

        registry = Rewriting(before)
        with self.assertRaisesRegex(RuntimeError, f"{SERVER_LATEST} is sha256:7+, not the published sha256:f+"):
            deployment.publish_pair(registry, plan, RUN_MANIFEST, SERVER_LATEST)
        self.assertEqual({tag: registry.tags[tag] for tag in before}, before)

    def test_registry_operations_retry_before_they_fail(self) -> None:
        registry = deployment.Registry(attempts=3, pause=10)
        failure = subprocess.CompletedProcess([], 1, "", "unexpected status 502")
        manifest = subprocess.CompletedProcess([], 0, json.dumps({"digest": "sha256:" + "f" * 64}), "")
        with mock.patch("subprocess.run", side_effect=[failure, failure, manifest]) as run, \
             mock.patch("time.sleep") as sleep:
            self.assertEqual(registry.digest(SERVER_LATEST), "sha256:" + "f" * 64)
        self.assertEqual(run.call_args.args[0],
                         ["docker", "buildx", "imagetools", "inspect", SERVER_LATEST, "--format", "{{json .Manifest}}"])
        self.assertEqual(sleep.call_args_list, [mock.call(10), mock.call(10)])
        with mock.patch("subprocess.run", return_value=failure) as run, mock.patch("time.sleep"):
            with self.assertRaisesRegex(RuntimeError, "failed 3 times: unexpected status 502"):
                registry.create(SERVER_LATEST, RUN_MANIFEST)
        self.assertEqual(run.call_count, 3)
        self.assertEqual(run.call_args.args[0],
                         ["docker", "buildx", "imagetools", "create", "-t", SERVER_LATEST, RUN_MANIFEST])
        # A registry call that hangs counts as a failed attempt.
        hung = subprocess.TimeoutExpired(["docker"], 300)
        with mock.patch("subprocess.run", side_effect=[hung, manifest]), mock.patch("time.sleep") as sleep:
            self.assertEqual(registry.digest(SERVER_LATEST), "sha256:" + "f" * 64)
        sleep.assert_called_once_with(10)

    def test_the_publish_command_reads_both_records_and_reports_the_pair(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for architecture, record in deployment_records().items():
                folder = root / f"operator-deployment-{architecture}"
                folder.mkdir()
                result = record.pop("result")
                (folder / "images.json").write_text(json.dumps(record))
                (folder / "result.json").write_text(json.dumps({"result": result}))
            registry = FakeRegistry({OPERATOR_LATEST: "sha256:" + "9" * 64, SERVER_LATEST: "sha256:" + "8" * 64})
            summary = root / "summary.md"
            arguments = ["operator_deployment", "publish", "--records", str(root), "--build-id", BUILD,
                         "--timestamp", "20261215120000", "--image", "al2023",
                         "--operator-revision", OPERATOR_SOURCE, "--operator-task", "", "--summary", str(summary)]
            with mock.patch("sys.argv", arguments), mock.patch.object(deployment, "Registry", return_value=registry):
                deployment.main()
            self.assertEqual(registry.tags[OPERATOR_LATEST], "sha256:" + "b" * 64)
            report = summary.read_text()
            for expected in (OPERATOR_LATEST, SERVER_LATEST, "sha256:" + "9" * 64, "sha256:" + "b" * 64,
                             OPERATOR_SOURCE, RUN_MANIFEST):
                self.assertIn(expected, report)
            # A task branch's run says why neither name moved.
            for architecture in ("amd64", "arm64"):
                images = root / f"operator-deployment-{architecture}" / "images.json"
                record = json.loads(images.read_text())
                record["operator_requested"] = f"ghcr.io/nervix-io/nervix-k8s-operator:cu-example-{architecture}"
                images.write_text(json.dumps(record))
            arguments[arguments.index("--operator-task") + 1] = "example"
            with mock.patch("sys.argv", arguments), mock.patch.object(deployment, "Registry", return_value=FakeRegistry({})):
                deployment.main()
            self.assertIn("unmerged operator branch of task `example`", summary.read_text())
            # A check that left no records, such as one cancelled before its upload, publishes nothing.
            for leftover in (root / "operator-deployment-arm64").iterdir():
                leftover.unlink()
            registry = FakeRegistry({})
            with mock.patch("sys.argv", arguments), mock.patch.object(deployment, "Registry", return_value=registry):
                with self.assertRaisesRegex(ValueError, "the arm64 deployment check did not pass"):
                    deployment.main()
            self.assertEqual(registry.calls, [])


class RenewalTests(unittest.TestCase):
    """The oracles of the renewals the check makes on the earlier and the tested image."""

    @staticmethod
    def pods(*entries: tuple[str, str, int]) -> dict:
        return {"items": [{"metadata": {"name": name, "uid": uid},
                           "status": {"containerStatuses": [{"restartCount": restarts}]}}
                          for name, uid, restarts in entries]}

    def test_a_pod_keeps_its_incarnation_only_with_its_uid_and_restart_count(self) -> None:
        before = deployment.pod_incarnations(self.pods(("nervix-0", "a", 0), ("nervix-1", "b", 1)))
        self.assertEqual(before, {"nervix-0": {"uid": "a", "restarts": 0},
                                  "nervix-1": {"uid": "b", "restarts": 1}})
        self.assertEqual(before, deployment.pod_incarnations(self.pods(("nervix-0", "a", 0), ("nervix-1", "b", 1))))
        restarted = deployment.pod_incarnations(self.pods(("nervix-0", "a", 0), ("nervix-1", "b", 2)))
        replaced = deployment.pod_incarnations(self.pods(("nervix-0", "a", 0), ("nervix-1", "c", 1)))
        self.assertNotEqual(before, restarted)
        self.assertNotEqual(before, replaced)
        self.assertEqual(deployment.pod_incarnations({"items": [{"metadata": {"name": "nervix-2", "uid": "d"},
                                                                 "status": {}}]}),
                         {"nervix-2": {"uid": "d", "restarts": 0}})

    def test_the_renewal_removes_only_the_certificate_and_key_of_its_node(self) -> None:
        self.assertEqual(json.loads(deployment.renewal_patch("node-2")),
                         [{"op": "remove", "path": "/data/node-2.crt"},
                          {"op": "remove", "path": "/data/node-2.key"}])

    def test_only_an_applied_reload_that_changed_the_interconnect_credentials_counts(self) -> None:
        applied = ("2026-12-18T07:00:00Z  INFO nervix_server::application::node_file_reload: node file reload "
                   "applied node_id=node-2 changed=interconnect credentials")
        log = "\n".join([
            "INFO file reload signal received; reloading the node's files signal=SIGHUP",
            "WARN node file reload refused; the node keeps every file it had node_id=node-2 refused=storage keys: x",
            "INFO node file reload applied node_id=node-2 changed=client session certificate",
            "INFO node file reload found no change node_id=node-2",
            applied,
        ])
        self.assertEqual(deployment.reload_applied_lines(log), [applied])
        self.assertEqual(deployment.reload_applied_lines(log.replace(applied, "")), [])

    def test_credentials_are_current_only_when_the_condition_holds_and_no_signal_waits(self) -> None:
        def cluster(status: str | None, reloads: list[dict] | None = None) -> dict:
            conditions = [{"type": "NodeTagsValid", "status": "True"}]
            if status is not None:
                conditions.append({"type": "InterconnectCredentialsCurrent", "status": status})
            result: dict = {"status": {"conditions": conditions}}
            if reloads is not None:
                result["status"]["credentialReloads"] = reloads
            return result

        self.assertTrue(deployment.credentials_current(cluster("True")))
        self.assertTrue(deployment.credentials_current(cluster("True", [])))
        self.assertFalse(deployment.credentials_current(cluster("True", [{"node": "node-2"}])))
        self.assertFalse(deployment.credentials_current(cluster("False")))
        self.assertFalse(deployment.credentials_current(cluster("Unknown")))
        self.assertFalse(deployment.credentials_current(cluster(None)))
        self.assertFalse(deployment.credentials_current({}))

    def test_the_sighup_handler_is_read_from_bit_zero_of_the_caught_signals(self) -> None:
        status = "Name:\tnervix-server\nSigBlk:\t0000000000000000\nSigCgt:\t{mask}\n"
        self.assertTrue(deployment.catches_sighup(status.format(mask="0000000180004003")))
        self.assertFalse(deployment.catches_sighup(status.format(mask="0000000180004002")))
        self.assertIsNone(deployment.catches_sighup(status.format(mask="not-hex")))
        self.assertIsNone(deployment.catches_sighup("Name:\tnervix-server\n"))

    def test_only_an_interconnect_refusal_counts_as_the_refused_reload(self) -> None:
        refused = ("WARN node file reload refused; the node keeps every file it had node_id=node-2 "
                   "refused=interconnect credentials: the credentials are invalid")
        log = "\n".join([
            "WARN node file reload refused; the node keeps every file it had node_id=node-2 refused=storage keys: x",
            "INFO node file reload applied node_id=node-2 changed=interconnect credentials",
            refused,
        ])
        self.assertEqual(deployment.refused_reload_lines(log), [refused])
        self.assertEqual(deployment.refused_reload_lines(log.replace(refused, "")), [])

    def test_not_adopted_requires_the_false_condition_with_its_reason(self) -> None:
        def cluster(status: str, reason: str) -> dict:
            return {"status": {"conditions": [{"type": "InterconnectCredentialsCurrent", "status": status,
                                               "reason": reason}]}}

        self.assertTrue(deployment.credentials_not_adopted(cluster("False", "NotAdopted")))
        self.assertFalse(deployment.credentials_not_adopted(cluster("False", "AwaitingAdoption")))
        self.assertFalse(deployment.credentials_not_adopted(cluster("True", "Current")))
        self.assertFalse(deployment.credentials_not_adopted({}))

    def test_signals_are_counted_for_the_named_pod_only(self) -> None:
        line = ("INFO sent SIGHUP so that the node loads its renewed interconnect credentials node=node-2 "
                "pod={pod} certificate_sha256=ab signals={count}")
        log = "\n".join([line.format(pod="nervix-1", count=1), line.format(pod="nervix-2", count=1),
                         line.format(pod="nervix-1", count=2), "INFO reconciled NervixCluster"])
        self.assertEqual(deployment.signals_sent(log, "nervix-1"), 2)
        self.assertEqual(deployment.signals_sent(log, "nervix-0"), 0)

    def test_only_a_not_found_answer_means_the_namespace_is_gone(self) -> None:
        self.assertTrue(deployment.namespace_deleted(1, 'Error from server (NotFound): namespaces "nervix" not found'))
        self.assertFalse(deployment.namespace_deleted(1, "Unable to connect to the server: net/http: TLS handshake timeout"))
        self.assertFalse(deployment.namespace_deleted(0, ""))

    def test_signals_are_counted_in_the_operators_coloured_log(self) -> None:
        # The operator's own tracing output, as a pod log returns it.
        line = ("\x1b[2m2026-12-19T05:51:16.605722Z\x1b[0m \x1b[32m INFO\x1b[0m nervix_k8s_operator::credential_reload: "
                "sent SIGHUP so that the node loads its renewed interconnect credentials "
                "\x1b[3mnode\x1b[0m\x1b[2m=\x1b[0mnode-2 \x1b[3mpod\x1b[0m\x1b[2m=\x1b[0mnervix-1 "
                "\x1b[3msignals\x1b[0m\x1b[2m=\x1b[0m2")
        self.assertEqual(deployment.signals_sent(line, "nervix-1"), 1)
        self.assertTrue(deployment.signalled_pod(line, "nervix-1"))
        self.assertFalse(deployment.signalled_pod(line, "nervix-2"))

    def test_subject_alternative_names_become_one_extension_value(self) -> None:
        output = ("X509v3 Subject Alternative Name: \n"
                  "    DNS:nervix-1.nervix-headless.nervix.svc.cluster.local, URI:nervix://cluster/nervix/node/node-2\n")
        self.assertEqual(deployment.subject_alt_names(output),
                         "DNS:nervix-1.nervix-headless.nervix.svc.cluster.local,URI:nervix://cluster/nervix/node/node-2")
        with self.assertRaises(ValueError):
            deployment.subject_alt_names("No extensions in certificate\n")

    def test_the_replacement_patch_carries_both_files_encoded(self) -> None:
        patch = json.loads(deployment.replacement_patch("node-2", b"certificate", b"key"))
        self.assertEqual(patch, [
            {"op": "replace", "path": "/data/node-2.crt", "value": base64.b64encode(b"certificate").decode()},
            {"op": "replace", "path": "/data/node-2.key", "value": base64.b64encode(b"key").decode()},
        ])

    def test_only_a_signal_the_operator_sent_to_the_renewed_pod_counts(self) -> None:
        line = ("INFO nervix_k8s_operator::credential_reload: sent SIGHUP so that the node loads its renewed "
                "interconnect credentials node=node-2 pod={pod} certificate_sha256=ab signals=1")
        self.assertTrue(deployment.signalled_pod(line.format(pod="nervix-1"), "nervix-1"))
        self.assertFalse(deployment.signalled_pod(line.format(pod="nervix-2"), "nervix-1"))
        self.assertFalse(deployment.signalled_pod("INFO reconciled NervixCluster", "nervix-1"))


if __name__ == "__main__":
    unittest.main()
