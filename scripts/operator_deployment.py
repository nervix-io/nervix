"""Deploy the shipped Kubernetes operator against the server image being qualified.

The operator's main-branch chart and example remain the deployment owners. This check replaces
only the example's server image, records both resolved images, observes initialization, three
ready pods and public Raft membership, and checks the requested replica policy and node tags
across a bootstrap pod replacement on its persistent volume. It collects diagnostics before
deleting its own profile.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import shlex
import signal
import subprocess
import time
import uuid


def image_reference(metadata: dict, requested: str, pull_output: str) -> str:
    # Cached tags can leave several registry digests on one image. The pull identifies which
    # digest the requested reference selected; its position in RepoDigests has no meaning.
    digests = re.findall(r"^Digest: (sha256:[0-9a-f]{64})$", pull_output, re.M)
    if len(digests) != 1:
        raise ValueError("image pull must report exactly one registry digest")
    repository, marker, specified = requested.partition("@")
    if marker and specified != digests[0]:
        raise ValueError("pulled registry digest does not match the requested image digest")
    if ":" in repository.rsplit("/", 1)[-1]:
        repository = repository.rsplit(":", 1)[0]
    reference = f"{repository}@{digests[0]}"
    if reference not in metadata["RepoDigests"]:
        raise ValueError("pulled registry digest is missing from the inspected image")
    return reference


def server_identity(images: list[dict], revision: str, architecture: str, requested: str, pull_output: str) -> str:
    image, = images
    actual = image["Config"]["Labels"].get("org.opencontainers.image.revision")
    if actual != revision or image["Architecture"] != architecture:
        raise ValueError(f"server image is {actual}/{image['Architecture']}, expected {revision}/{architecture}")
    return image_reference(image, requested, pull_output)


def operator_identity(images: list[dict], revision: str, requested: str, pull_output: str,
                      paired: bool) -> str:
    image, = images
    if paired and image.get("Config", {}).get("Labels", {}).get("org.opencontainers.image.revision") != revision:
        raise ValueError("paired operator image does not match the checked-out source revision")
    return image_reference(image, requested, pull_output)


def with_server_image(documents: str, image: str) -> dict:
    # kubectl's client dry run prints each resource as its own JSON document. Construct a List
    # only after consuming that complete stream; every original resource and field stays intact.
    decoder = json.JSONDecoder()
    items = []
    remaining = documents.lstrip()
    while remaining:
        item, end = decoder.raw_decode(remaining)
        items.append(item)
        remaining = remaining[end:].lstrip()
    clusters = [item for item in items if item["kind"] == "NervixCluster"]
    if len(clusters) != 1:
        raise ValueError("the shipped example must contain exactly one NervixCluster")
    replica_count = clusters[0]["spec"].get("initialClusterParameters", {}).get("runtimeStateReplicaCount")
    if type(replica_count) is not int or replica_count != 2:
        raise ValueError("the shipped three-node example must request initialClusterParameters.runtimeStateReplicaCount: 2")
    clusters[0]["spec"]["image"] = image
    return {"apiVersion": "v1", "kind": "List", "items": items}


def example_password(manifest: dict) -> str:
    # The example's Secret is the one statement of the initial password. The check signs in with
    # the value the operator hands to the bootstrap node, never a second copy of it.
    spec = next(item["spec"] for item in manifest["items"] if item["kind"] == "NervixCluster")
    reference = spec.get("initialUserPasswordSecretRef")
    if not isinstance(reference, dict):
        raise ValueError("the shipped example must name its initial password Secret")
    secrets = [
        item for item in manifest["items"]
        if item["kind"] == "Secret" and item.get("metadata", {}).get("name") == reference.get("name")
    ]
    if len(secrets) != 1:
        raise ValueError("the shipped example must contain exactly one Secret its cluster names")
    password = secrets[0].get("stringData", {}).get(reference.get("key"))
    if not isinstance(password, str) or not password:
        raise ValueError("the shipped example's Secret must hold the initial password under its named key")
    return password


def example_node_tags(manifest: dict) -> dict[str, dict[str, str]]:
    spec = next(item["spec"] for item in manifest["items"] if item["kind"] == "NervixCluster")
    common = spec.get("nodeTags", {})
    overrides = {node["name"]: node["tags"] for node in spec.get("nodes", [])}
    expected = {}
    has_override = False
    for number in range(1, spec["replicas"] + 1):
        name = f"node-{number}"
        tags = overrides.get(name, {})
        if any(key in common and common[key] != value for key, value in tags.items()):
            has_override = True
        expected[name] = common | tags
    if not has_override:
        raise ValueError("the shipped example must override a shared node tag on a deployed node")
    return expected


def node_tags_match(output: str, expected: dict[str, dict[str, str]]) -> bool:
    try:
        nodes = json.loads(output)["nodes"]
        observed = {}
        for node in nodes:
            name = node["name"]
            if name in observed or node["live"] is not True:
                return False
            observed[name] = node["record"]["tags"]
    except (json.JSONDecodeError, KeyError, TypeError):
        return False
    return observed == expected


def pods_ready(pods: dict, image: str) -> bool:
    items = pods["items"]
    if len(items) != 3 or {pod["metadata"]["name"] for pod in items} != {"nervix-0", "nervix-1", "nervix-2"}:
        return False
    for pod in items:
        containers = pod["spec"]["containers"]
        statuses = pod.get("status", {}).get("containerStatuses", [])
        conditions = pod.get("status", {}).get("conditions", [])
        if len(containers) != 1 or containers[0]["image"] != image:
            return False
        if len(statuses) != 1 or not statuses[0].get("ready") or not statuses[0].get("imageID"):
            return False
        if not any(condition["type"] == "Ready" and condition["status"] == "True" for condition in conditions):
            return False
    return True


def cluster_ready(status: str) -> bool:
    raft = re.search(r"\[raft\]\n(.*?)\n\[interconnect\]", status, re.S)
    if raft is None:
        return False
    text = raft.group(1)
    leader = re.search(r"^raft.current_leader: (\S+)$", text, re.M)
    voters = re.findall(r"^- (\S+) \[voter\] \S+$", text, re.M)
    return leader is not None and len(set(voters)) == 3 and leader.group(1) in voters


def replica_policy_revision(description: str, replica_count: int) -> int | None:
    committed = re.findall(r"^runtime-state-replica-count committed=([0-9]+) revision=([0-9]+)$", description, re.M)
    if len(committed) != 1 or int(committed[0][0]) != replica_count:
        return None
    revision = int(committed[0][1])
    running = list(re.finditer(
        r"^node=(?P<node>\S+) runtime-state-replica-count running=(?P<value>[0-9]+) revision=(?P<revision>[0-9]+)$",
        description, re.M,
    ))
    if len(running) != 3 or {entry["node"] for entry in running} != {"node-1", "node-2", "node-3"}:
        return None
    for entry in running:
        if int(entry["value"]) != replica_count or int(entry["revision"]) != revision:
            return None
    return revision


class DeploymentCheck:
    def __init__(self, image: str, revision: str, architecture: str, source: Path, output: Path):
        self.image = image
        self.revision = revision
        self.architecture = architecture
        self.source = source.resolve()
        self.output = output.resolve()
        self.profile = f"nervix-operator-{uuid.uuid4().hex[:12]}"
        self.started = False
        self.cli_container = f"{self.profile}-cli"
        self.policy_revision: int | None = None

    def command(self, *args: str, timeout: int = 120, required: bool = True) -> subprocess.CompletedProcess:
        print(shlex.join(args), flush=True)
        with (self.output / "commands.log").open("a") as log:
            log.write(f"\n$ {shlex.join(args)}\n")
            try:
                result = subprocess.run(args, capture_output=True, text=True, timeout=timeout)
            except subprocess.TimeoutExpired as error:
                log.write(f"timed out after {timeout}s\n{error.stdout!r}\n{error.stderr!r}\n")
                raise
            log.write(result.stdout)
            log.write(result.stderr)
            log.write(f"\nexit: {result.returncode}\n")
        if required:
            result.check_returncode()
        return result

    def kubectl(self, *args: str, **kwargs) -> subprocess.CompletedProcess:
        return self.command("kubectl", "--context", self.profile, "--request-timeout=30s", *args, **kwargs)

    def save(self, name: str, value: object) -> None:
        (self.output / name).write_text(json.dumps(value, indent=2) + "\n")

    def wait(self, description: str, observation, timeout: int) -> None:
        deadline = time.monotonic() + timeout
        while True:
            if observation():
                return
            if time.monotonic() >= deadline:
                raise TimeoutError(f"{description} did not complete within {timeout}s; see {self.output}")
            time.sleep(2)

    def initialized(self) -> bool:
        cluster = json.loads(self.kubectl("-n", "nervix", "get", "nervixcluster/nervix", "-o", "json").stdout)
        self.save("cluster.json", cluster)
        return cluster.get("status", {}).get("initializationPhase") == "initialized"

    def ready(self, image: str) -> bool:
        pods = json.loads(self.kubectl("-n", "nervix", "get", "pods", "-o", "json").stdout)
        self.save("pods.json", pods)
        return pods_ready(pods, image)

    def public_status(self, image: str, endpoint: str, password: str) -> bool:
        status = self.command(
            "docker", "run", "--rm", "--name", self.cli_container, "--network", "host",
            "--entrypoint", "/usr/local/bin/nervix-cli", image, "--server", endpoint,
            "--password", password, "--command", "SHOW CLUSTER STATUS;", timeout=45, required=False,
        )
        (self.output / "cluster-status.txt").write_text(status.stdout + status.stderr)
        return status.returncode == 0 and cluster_ready(status.stdout)

    def check_endpoint_listeners(self) -> None:
        # This deployment creates a cluster with no graph or VHOST. HTTP can answer an unbound
        # request. The HTTPS listener accepts TCP, and needs a VHOST before it can present TLS.
        observations = {}
        for ordinal in range(3):
            pod = f"pod/nervix-{ordinal}"
            http = self.kubectl(
                "-n", "nervix", "exec", pod, "--", "curl", "--max-time", "5",
                "--noproxy", "*", "--silent", "--show-error", "--output", "/dev/null",
                "--write-out", "%{http_code}", "http://127.0.0.1:8080/operator-endpoint-probe",
                timeout=15,
            )
            if http.stdout.strip() not in {"404", "503"}:
                raise ValueError(f"{pod} returned unexpected HTTP endpoint status {http.stdout!r}")
            self.kubectl("-n", "nervix", "exec", pod, "--", "bash", "-c",
                         "exec 3<>/dev/tcp/127.0.0.1/8443", timeout=15)
            observations[pod] = {"http_8080": int(http.stdout), "https_8443_tcp": "connected"}
        self.save("endpoint-listeners.json", observations)

    def public_policy(self, image: str, endpoint: str, password: str, phase: str) -> bool:
        description = self.command(
            "docker", "run", "--rm", "--name", self.cli_container, "--network", "host",
            "--entrypoint", "/usr/local/bin/nervix-cli", image, "--server", endpoint,
            "--password", password, "--command", "DESCRIBE CLUSTER;", timeout=45, required=False,
        )
        (self.output / f"replica-policy-{phase}.txt").write_text(description.stdout + description.stderr)
        if description.returncode != 0:
            return False
        revision = replica_policy_revision(description.stdout, 2)
        if revision is None:
            return False
        if self.policy_revision is None:
            self.policy_revision = revision
        return revision == self.policy_revision

    def public_node_tags(self, image: str, endpoint: str, password: str, phase: str,
                         expected: dict[str, dict[str, str]]) -> bool:
        inspection = self.command(
            "docker", "run", "--rm", "--name", self.cli_container, "--network", "host",
            "--entrypoint", "/usr/local/bin/nervix-cli", image, "--server", endpoint,
            "--password", password, "--command", "SHOW NODES FORMAT JSON;", timeout=45, required=False,
        )
        (self.output / f"node-tags-{phase}.json").write_text(inspection.stdout)
        return inspection.returncode == 0 and node_tags_match(inspection.stdout, expected)

    def bootstrap_restarted(self, image: str, previous_uid: str, claim_uid: str) -> bool:
        pods = json.loads(self.kubectl("-n", "nervix", "get", "pods", "-o", "json").stdout)
        claim = json.loads(self.kubectl("-n", "nervix", "get", "pvc/data-nervix-0", "-o", "json").stdout)
        self.save("pods-after-restart.json", pods)
        self.save("volume-claim-after-restart.json", claim)
        if not pods_ready(pods, image) or claim["metadata"]["uid"] != claim_uid:
            return False
        bootstrap = next(pod for pod in pods["items"] if pod["metadata"]["name"] == "nervix-0")
        uid = bootstrap["metadata"]["uid"]
        return bool(uid) and uid != previous_uid

    def deploy(self) -> None:
        server_pull = self.command("docker", "pull", self.image, timeout=600)
        server = json.loads(self.command("docker", "image", "inspect", self.image).stdout)
        image = server_identity(server, self.revision, self.architecture, self.image, server_pull.stdout)
        paired_operator = os.environ.get("NERVIX_OPERATOR_IMAGE")
        operator = paired_operator or "ghcr.io/nervix-io/nervix-k8s-operator:latest"
        operator_pull = self.command("docker", "pull", operator, timeout=600)
        operator_metadata = json.loads(self.command("docker", "image", "inspect", operator).stdout)
        source_revision = self.command("git", "-C", str(self.source), "rev-parse", "HEAD").stdout.strip()
        operator_digest = operator_identity(operator_metadata, source_revision, operator,
                                            operator_pull.stdout, bool(paired_operator))
        repository, digest = operator_digest.split("@")
        self.save("images.json", {
            "server": image, "server_revision": self.revision, "architecture": self.architecture,
            "operator": operator_digest, "operator_source_revision": source_revision,
            "server_metadata": server, "operator_metadata": operator_metadata,
        })
        # The profile has a random name and is owned from the first start attempt, including a
        # partially failed start. Every Kubernetes command explicitly names this context.
        self.started = True
        self.command("minikube", "start", "-p", self.profile, "--driver=docker",
                     "--keep-context", "--kubernetes-version=v1.34.0", "--cpus=4", "--memory=10240", timeout=600)
        self.command("helm", "upgrade", "--install", "nervix-k8s-operator",
                     str(self.source / "charts/nervix-k8s-operator"), "--kube-context", self.profile,
                     "--namespace", "nervix-system", "--create-namespace", "--wait", "--timeout", "180s",
                     "--set-string", f"image.repository={repository}",
                     "--set-string", f"image.tag=latest@{digest}", timeout=210)
        example = self.kubectl("create", "--dry-run=client", "--validate=false", "-f",
                               str(self.source / "examples/nervix-cluster.yaml"), "-o", "json")
        manifest = with_server_image(example.stdout, image)
        expected_tags = example_node_tags(manifest)
        password = example_password(manifest)
        self.save("deployment.json", manifest)
        self.save("expected-node-tags.json", expected_tags)
        self.kubectl("apply", "-f", str(self.output / "deployment.json"))
        self.wait("operator initialization", self.initialized, 300)
        self.kubectl("-n", "nervix", "rollout", "status", "statefulset/nervix", "--timeout=300s", timeout=330)
        self.wait("three ready pods on the tested image", lambda: self.ready(image), 120)
        address = self.command("minikube", "-p", self.profile, "ip").stdout.strip()
        endpoint = f"http://{address}:31390"
        self.wait("public three-voter cluster status", lambda: self.public_status(image, endpoint, password), 120)
        self.check_endpoint_listeners()
        self.wait("replica count 2 committed and running on every node",
                  lambda: self.public_policy(image, endpoint, password, "before-restart"), 120)
        self.wait("every live node has the example's committed tags",
                  lambda: self.public_node_tags(image, endpoint, password, "before-restart", expected_tags), 120)

        pod = json.loads(self.kubectl("-n", "nervix", "get", "pod/nervix-0", "-o", "json").stdout)
        claim = json.loads(self.kubectl("-n", "nervix", "get", "pvc/data-nervix-0", "-o", "json").stdout)
        self.save("bootstrap-pod-before-restart.json", pod)
        self.save("volume-claim-before-restart.json", claim)
        uid = pod["metadata"]["uid"]
        claim_uid = claim["metadata"]["uid"]
        self.save("replica-policy.json", {"replica_count": 2, "revision": self.policy_revision,
                                         "bootstrap_pod_uid": uid, "volume_claim_uid": claim_uid})
        self.kubectl("-n", "nervix", "delete", "pod/nervix-0", "--wait=true", "--timeout=180s", timeout=210)
        self.wait("bootstrap pod replaced on its volume with all three pods ready",
                  lambda: self.bootstrap_restarted(image, uid, claim_uid), 300)
        self.wait("public three-voter cluster status after bootstrap restart",
                  lambda: self.public_status(image, endpoint, password), 120)
        self.wait("every node keeps the replica policy and its committed revision after bootstrap restart",
                  lambda: self.public_policy(image, endpoint, password, "after-restart"), 120)
        self.wait("every live node has the example's committed tags after bootstrap restart",
                  lambda: self.public_node_tags(image, endpoint, password, "after-restart", expected_tags), 120)

    def diagnostics(self) -> None:
        if not self.started:
            return
        for namespace in ("nervix", "nervix-system"):
            result = self.kubectl("-n", namespace, "get", "pods,svc,statefulsets,pvc,nervixclusters,events",
                                  "-o", "yaml", required=False)
            (self.output / f"{namespace}-state.yaml").write_text(result.stdout + result.stderr)
            pods = self.kubectl("-n", namespace, "get", "pods", "-o", "name", required=False)
            for pod in pods.stdout.splitlines():
                for previous in (False, True):
                    args = ["-n", namespace, "logs", pod, "--all-containers=true", "--tail=1000"]
                    if previous:
                        args.append("--previous")
                    logs = self.kubectl(*args, required=False)
                    suffix = "-previous" if previous else ""
                    name = pod.replace("/", "-")
                    (self.output / f"{namespace}-{name}{suffix}.log").write_text(logs.stdout + logs.stderr)

    def cleanup(self) -> None:
        self.command("docker", "rm", "-f", self.cli_container, required=False)
        if self.started:
            self.command("minikube", "delete", "-p", self.profile, timeout=180)

    def execute(self) -> None:
        self.output.mkdir(parents=True, exist_ok=False)
        result = {"result": "failed", "profile": self.profile, "revision": self.revision}
        try:
            self.deploy()
            result["result"] = "passed"
        finally:
            try:
                self.diagnostics()
            except BaseException:
                result["result"] = "failed"
                raise
            finally:
                try:
                    self.cleanup()
                except BaseException:
                    result["result"] = "failed"
                    raise
                finally:
                    self.save("result.json", result)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", required=True)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--architecture", required=True, choices=("amd64", "arm64"))
    parser.add_argument("--operator-source", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()

    def interrupted(signum, _frame):
        raise InterruptedError(f"deployment check received signal {signum}")

    signal.signal(signal.SIGTERM, interrupted)
    DeploymentCheck(args.image, args.revision, args.architecture, args.operator_source, args.output).execute()


if __name__ == "__main__":
    main()
