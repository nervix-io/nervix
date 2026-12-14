"""Qualify the server-image deployment gate and its public observation oracles."""

from __future__ import annotations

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
PASSWORD = "nervix-development-password"


def policy_description(revision: int = 7) -> str:
    return f"runtime-state-replica-count committed=2 revision={revision}\n" + "\n".join(
        f"node=node-{i} runtime-state-replica-count running=2 revision={revision}" for i in range(1, 4)
    ) + "\n"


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

    def test_paired_operator_image_must_match_its_checked_out_source(self) -> None:
        tag = "ghcr.io/nervix-io/nervix-k8s-operator:cu-example-amd64"
        image = {
            "RepoDigests": [OPERATOR_IMAGE],
            "Config": {"Labels": {"org.opencontainers.image.revision": REVISION}},
        }
        pull_output = "Digest: " + OPERATOR_IMAGE.partition("@")[2] + "\n"
        self.assertEqual(deployment.operator_identity([image], REVISION, tag, pull_output, True), OPERATOR_IMAGE)
        with self.assertRaisesRegex(ValueError, "checked-out source revision"):
            deployment.operator_identity([image], "b" * 40, tag, pull_output, True)
        image["Config"]["Labels"] = {}
        self.assertEqual(deployment.operator_identity([image], REVISION, tag, pull_output, False), OPERATOR_IMAGE)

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
            check = deployment.DeploymentCheck(IMAGE, REVISION, "amd64", Path(directory), Path(directory) / "report")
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
        self.assertIn("nervix-io/nervix-k8s-operator", check)
        self.assertIn("ref: ${{ steps.operator-source.outputs.ref }}", check)
        self.assertIn("ref=main", check)
        self.assertIn("git ls-remote --exit-code --heads", check)
        self.assertIn("NERVIX_OPERATOR_IMAGE", check)
        self.assertIn("just operator-deployment-check", check)
        version = re.search(r"^\s+minikube-version: (\S+)$", check, re.M)
        self.assertIsNotNone(version)
        self.assertRegex(version[1], r"^\d+\.\d+\.\d+$")
        self.assertNotIn("continue-on-error", check)
        self.assertIn("if: always()", check)
        self.assertIn("actions/upload-artifact@", check)


class ControllerTests(unittest.TestCase):
    def test_endpoint_check_refuses_the_response_from_another_service(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            check = deployment.DeploymentCheck(SERVER_TAG, REVISION, "amd64", root, root / "report")
            response = subprocess.CompletedProcess([], 0, "200", "")
            with mock.patch.object(check, "kubectl", return_value=response):
                with self.assertRaisesRegex(ValueError, "pod/nervix-0 returned unexpected HTTP endpoint status"):
                    check.check_endpoint_listeners()

    def test_public_tag_observation_uses_show_nodes_and_keeps_the_result(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            check = deployment.DeploymentCheck(IMAGE, REVISION, "amd64", Path(directory), Path(directory))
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
            check = deployment.DeploymentCheck(IMAGE, REVISION, "amd64", Path(directory), Path(directory))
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
            check = deployment.DeploymentCheck(IMAGE, REVISION, "amd64", Path(directory), Path(directory))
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
            check = deployment.DeploymentCheck(SERVER_TAG, REVISION, "amd64", Path(directory), Path(directory) / "report")
            calls = []
            replaced = False
            common_tags = {"pool": "general", "zone": "local"}
            second_node_tags = {"pool": "analytics", "role": "data jobs"}
            expected_tags = {
                "node-1": common_tags,
                "node-2": common_tags | second_node_tags,
                "node-3": common_tags,
            }

            def command(*args, **_kwargs):
                nonlocal replaced
                calls.append(args)
                output = ""
                if args[:2] == ("docker", "pull"):
                    selected = IMAGE if args[2] == SERVER_TAG else OPERATOR_IMAGE
                    output = "Digest: " + selected.partition("@")[2] + "\n"
                elif args[:3] == ("docker", "image", "inspect"):
                    metadata = {"RepoDigests": [IMAGE], "Architecture": "amd64",
                                "Config": {"Labels": {"org.opencontainers.image.revision": REVISION}}}
                    if args[3] != SERVER_TAG:
                        metadata["RepoDigests"] = [
                            "ghcr.io/nervix-io/nervix-k8s-operator@sha256:" + "c" * 64,
                            "ghcr.io/nervix-io/nervix-k8s-operator@sha256:" + "d" * 64,
                            OPERATOR_IMAGE,
                        ]
                    output = json.dumps([metadata])
                elif args[0] == "git":
                    output = "c" * 40
                elif "--dry-run=client" in args:
                    output = json.dumps({"kind": "Secret", "metadata": {"name": "nervix-initial-password"},
                                         "stringData": {"password": PASSWORD}}) + "\n"
                    output += json.dumps({"kind": "NervixCluster", "spec": {
                        "image": "server:current", "replicas": 3, "initialClusterParameters": {"runtimeStateReplicaCount": 2},
                        "initialUserPasswordSecretRef": {"name": "nervix-initial-password", "key": "password"},
                        "nodeTags": common_tags, "nodes": [{"name": "node-2", "tags": second_node_tags}],
                    }})
                elif "nervixcluster/nervix" in args:
                    output = json.dumps({"status": {"initializationPhase": "initialized"}})
                elif "pods" in args and args[-1] == "json":
                    output = json.dumps({"items": [{
                        "metadata": {"name": f"nervix-{i}", "uid": f"{'after' if replaced else 'before'}-{i}"},
                        "spec": {"containers": [{"image": IMAGE}]},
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

            def observed(description, observation, _timeout):
                self.assertTrue(observation(), description)

            with mock.patch.object(check, "command", side_effect=command), \
                 mock.patch.object(check, "wait", side_effect=observed):
                check.execute()
            self.assertEqual(json.loads((check.output / "result.json").read_text())["result"], "passed")
            self.assertEqual(json.loads((check.output / "deployment.json").read_text())["items"][1]["spec"]["image"], IMAGE)
            identity = json.loads((check.output / "images.json").read_text())
            self.assertEqual(identity["operator_source_revision"], "c" * 40)
            self.assertEqual(identity["server"], IMAGE)
            self.assertEqual(identity["operator"], OPERATOR_IMAGE)
            self.assertEqual(json.loads((check.output / "endpoint-listeners.json").read_text()), {
                f"pod/nervix-{i}": {"http_8080": 404, "https_8443_tcp": "connected"}
                for i in range(3)
            })
            for i in range(3):
                pod = f"pod/nervix-{i}"
                commands_in_pod = [args for args in calls if "exec" in args and pod in args]
                self.assertEqual([args[-1] for args in commands_in_pod], [
                    "http://127.0.0.1:8080/operator-endpoint-probe",
                    "exec 3<>/dev/tcp/127.0.0.1/8443",
                ])
            commands = [args for args in calls if args[:2] == ("docker", "run")]
            self.assertEqual([args[-1] for args in commands], [
                "SHOW CLUSTER STATUS;", "DESCRIBE CLUSTER;", "SHOW NODES FORMAT JSON;",
                "SHOW CLUSTER STATUS;", "DESCRIBE CLUSTER;", "SHOW NODES FORMAT JSON;",
            ])
            for cli in commands:
                self.assertIn(IMAGE, cli)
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
                check = deployment.DeploymentCheck(IMAGE, REVISION, "amd64", Path(directory), Path(directory) / "report")
                with mock.patch.object(check, "deploy"), mock.patch.object(check, "diagnostics"), \
                     mock.patch.object(check, "cleanup"), \
                     mock.patch.object(check, owner, side_effect=RuntimeError("collection failed")):
                    with self.assertRaisesRegex(RuntimeError, "collection failed"):
                        check.execute()
                self.assertEqual(json.loads((check.output / "result.json").read_text())["result"], "failed")

    def test_subprocess_failures_and_timeouts_retain_their_output(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            check = deployment.DeploymentCheck(IMAGE, REVISION, "amd64", Path(directory), Path(directory))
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
        check = deployment.DeploymentCheck(IMAGE, REVISION, "amd64", Path("."), Path("target/report"))
        with mock.patch("time.monotonic", side_effect=[0, 1, 2]), mock.patch("time.sleep"):
            with self.assertRaisesRegex(TimeoutError, "initialization did not complete"):
                check.wait("initialization", lambda: False, 2)


if __name__ == "__main__":
    unittest.main()
