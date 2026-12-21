"""Deploy the Kubernetes operator against the server image being qualified, and publish the pair.

`check` installs the chart and example of the operator revision a run selected, with the operator
image built from that same revision, and replaces only the example's server image. It records both
resolved images and their revisions, observes initialization, three ready pods and public Raft
membership, and checks the requested replica policy and node tags across a bootstrap pod
replacement on its persistent volume. A container whose command line Nervix refuses ends the check
at once, with the refused option. It collects diagnostics before deleting its own profile.

Before the tested image, it renews one node's interconnect certificate on the server image the
example ships, the most recently verified one, and then again on the tested image: each renewal must
reach the running node through the operator, with no pod replaced or restarted. A node of an image
that reads its files only on SIGHUP must apply the renewal when the operator signals it, and one of
an earlier image that does not catch SIGHUP must never be signalled. On the tested image it then gives
the node a certificate the node refuses, requires the operator to report it and signal it again, and
corrects it.
`publish` reads one run's records from both architectures and moves the server's `al2023-latest`
and the operator's `latest` together to the pair both checks deployed. A run deployed with a task's
unmerged operator branch publishes only its own manifest.
"""

from __future__ import annotations

import argparse
import base64
import json
from pathlib import Path
import re
import shlex
import signal
import subprocess
import tempfile
import time
import uuid

SERVER_REPOSITORY = "ghcr.io/nervix-io/nervix"
OPERATOR_REPOSITORY = "ghcr.io/nervix-io/nervix-k8s-operator"
OPERATOR_LATEST = f"{OPERATOR_REPOSITORY}:latest"
ARCHITECTURES = ("amd64", "arm64")
REVISION_LABEL = "org.opencontainers.image.revision"
# Clap ends the server with status 2 when it refuses its command line, and nothing else does: any
# other startup failure ends it with 1. The same command line is refused again on every restart.
COMMAND_LINE_REFUSED = 2
# The operator's Docker Build publishes a revision's image six to nine minutes after its push. A run
# selects that revision before its own builds start, so the image is normally there long before.
OPERATOR_PUBLICATION_WAIT = 600
# The server image the shipped example names: the most recently verified one, which `publish` moves.
EARLIER_SERVER_IMAGE = f"{SERVER_REPOSITORY}:al2023-latest"
# The renewal renews the certificate of the node the pod with ordinal 1 runs.
RENEWED_POD = "nervix-1"
RENEWED_NODE = "node-2"
CREDENTIALS_SECRET = "secret/nervix-interconnect-tls"
CREDENTIALS_CONDITION = "InterconnectCredentialsCurrent"
RELOAD_SIGNALLED = "file reload signal received"
RELOAD_APPLIED = "node file reload applied"
CHANGED_INTERCONNECT = "changed=interconnect credentials"
OPERATOR_SIGNALLED = "sent SIGHUP so that the node loads its renewed interconnect credentials"
# The kubelet projects a changed Secret into each pod on its own schedule, a minute or two on
# minikube, before the operator may signal the node.
RENEWAL_ADOPTION_WAIT = 420
AUTHORITY_SECRET = "secret/nervix-interconnect-ca"
RELOAD_REFUSED = "node file reload refused"
REFUSED_INTERCONNECT = "refused=interconnect credentials"
NOT_ADOPTED = "NotAdopted"
# The operator signals a node that did not adopt its certificate again a minute after the last
# signal; the wait allows for projection, that minute and the reconcile after it.
RESIGNAL_WAIT = 300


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


def operator_identity(images: list[dict], revision: str, requested: str, pull_output: str) -> str:
    # The chart and example come from the checked-out revision, so the program beside them must too.
    image, = images
    actual = ((image.get("Config") or {}).get("Labels") or {}).get(REVISION_LABEL)
    if actual != revision:
        built = f"built from {actual}" if actual else "built from an unlabelled source"
        raise ValueError(f"operator image {requested} is {built}, but the chart and example come from "
                         f"{revision}. Deploy only an image built from the checked-out revision: run the "
                         "check again once the operator's Docker Build has published it")
    return image_reference(image, requested, pull_output)


def rejected_command_lines(pods: dict) -> list[dict]:
    """Containers that ended because Nervix refused the command line the operator generated."""
    rejected = []
    for pod in pods.get("items", []):
        metadata = pod.get("metadata", {})
        # The check deletes the bootstrap pod on purpose; a pod being deleted is never judged.
        if metadata.get("deletionTimestamp"):
            continue
        status = pod.get("status", {})
        for container in (status.get("initContainerStatuses") or []) + (status.get("containerStatuses") or []):
            for previous, state in ((False, container.get("state")), (True, container.get("lastState"))):
                if ((state or {}).get("terminated") or {}).get("exitCode") == COMMAND_LINE_REFUSED:
                    rejected.append({"pod": metadata["name"], "container": container["name"], "previous": previous})
                    break
    return rejected


def refusal_report(pod: str, container: str, log: str, identity: dict[str, str]) -> str:
    # Clap states the refused argument on an `error:` line and a near match on a `tip:` line.
    lines = [line.strip() for line in log.splitlines() if line.strip().startswith(("error:", "tip:"))]
    return "\n".join([
        f"{container} in pod/{pod} exited with status {COMMAND_LINE_REFUSED}: Nervix refused the command line "
        "the operator generated.",
        *(f"  {line}" for line in lines or log.strip().splitlines()[-20:]),
        f"Server image {identity['server']} is built from {identity['server_revision']}.",
        f"Operator image {identity['operator']} is built from {identity['operator_revision']}, "
        "the revision of the chart and example.",
        "The operator's generated startup command changes in the same delivery as the server's options; "
        "a task branch of the same name in nervix-io/nervix-k8s-operator pairs the two.",
    ])


class CommandLineRefused(RuntimeError):
    """A deployed container ended because Nervix refused its command line."""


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


def pod_incarnations(pods: dict) -> dict[str, dict]:
    """Each pod's UID and how often its containers restarted."""
    incarnations = {}
    for pod in pods["items"]:
        statuses = pod.get("status", {}).get("containerStatuses", [])
        restarts = sum(status.get("restartCount", 0) for status in statuses)
        incarnations[pod["metadata"]["name"]] = {"uid": pod["metadata"]["uid"], "restarts": restarts}
    return incarnations


def renewal_patch(node: str) -> str:
    """The JSON patch that removes a node's certificate and key, so the operator issues new ones."""
    return json.dumps([{"op": "remove", "path": f"/data/{node}.crt"},
                       {"op": "remove", "path": f"/data/{node}.key"}])


def reload_applied_lines(log: str) -> list[str]:
    """The log lines of the reloads that applied renewed interconnect credentials."""
    return [line for line in log.splitlines() if RELOAD_APPLIED in line and CHANGED_INTERCONNECT in line]


def credentials_current(cluster: dict) -> bool:
    """Whether the operator reports every running node presenting its intended certificate, with no
    signal still waiting for adoption."""
    status = cluster.get("status") or {}
    if status.get("credentialReloads"):
        return False
    conditions = status.get("conditions") or []
    return any(condition.get("type") == CREDENTIALS_CONDITION and condition.get("status") == "True"
               for condition in conditions)


def catches_sighup(process_status: str) -> bool | None:
    """Whether the process whose /proc status this is catches SIGHUP, or None if it does not say."""
    for line in process_status.splitlines():
        if not line.startswith("SigCgt:"):
            continue
        try:
            mask = int(line.split(":", 1)[1].strip(), 16)
        except ValueError:
            return None
        return bool(mask & 1)
    return None


def refused_reload_lines(log: str) -> list[str]:
    """The log lines of the reloads the node refused over its interconnect credentials."""
    return [line for line in log.splitlines() if RELOAD_REFUSED in line and REFUSED_INTERCONNECT in line]


def credentials_not_adopted(cluster: dict) -> bool:
    """Whether the operator reports a node that did not adopt its certificate a minute after a signal."""
    conditions = (cluster.get("status") or {}).get("conditions") or []
    return any(condition.get("type") == CREDENTIALS_CONDITION and condition.get("status") == "False"
               and condition.get("reason") == NOT_ADOPTED for condition in conditions)


# The operator's log colours its fields with ANSI escape sequences, which a plain match would miss.
ANSI_ESCAPE = re.compile(r"\x1b\[[0-9;]*m")


def plain_lines(log: str) -> list[str]:
    """The lines of a log with its ANSI colouring removed."""
    return ANSI_ESCAPE.sub("", log).splitlines()


def signals_sent(operator_log: str, pod: str) -> int:
    """How many SIGHUPs the operator's log records for `pod`."""
    return sum(1 for line in plain_lines(operator_log) if OPERATOR_SIGNALLED in line and f"pod={pod}" in line)


def subject_alt_names(extension: str) -> str:
    """The subject alternative names of `openssl x509 -ext subjectAltName` output, as one
    `-addext` value."""
    lines = [line.strip() for line in extension.splitlines() if line.strip()]
    if len(lines) != 2 or not lines[0].startswith("X509v3 Subject Alternative Name"):
        raise ValueError(f"unexpected subjectAltName output: {extension!r}")
    return ",".join(name.strip() for name in lines[1].split(","))


def replacement_patch(node: str, certificate: bytes, private_key: bytes) -> str:
    """The JSON patch that replaces a node's certificate and key; it is passed in a private file,
    never on a command line."""
    return json.dumps([
        {"op": "replace", "path": f"/data/{node}.crt", "value": base64.b64encode(certificate).decode()},
        {"op": "replace", "path": f"/data/{node}.key", "value": base64.b64encode(private_key).decode()},
    ])


def namespace_deleted(returncode: int, stderr: str) -> bool:
    """Whether `kubectl get namespace` reported the namespace gone, not merely failed."""
    return returncode != 0 and "NotFound" in stderr


def signalled_pod(operator_log: str, pod: str) -> bool:
    """Whether the operator's log records a SIGHUP it sent to `pod`."""
    return any(OPERATOR_SIGNALLED in line and f"pod={pod}" in line for line in plain_lines(operator_log))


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
    def __init__(self, image: str, revision: str, architecture: str, operator_image: str, source: Path,
                 output: Path):
        self.image = image
        self.revision = revision
        self.architecture = architecture
        self.operator_image = operator_image
        self.source = source.resolve()
        self.output = output.resolve()
        self.profile = f"nervix-operator-{uuid.uuid4().hex[:12]}"
        self.started = False
        # Set once the cluster is applied: from then on every wait also reads its pods.
        self.watching = False
        self.identity: dict[str, str] = {}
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

    def pull(self, image: str, published_within: int = 0) -> subprocess.CompletedProcess:
        # The operator's Docker Build may still be publishing the image of a revision merged just
        # before this run started; the server image this run built is pulled once.
        deadline = time.monotonic() + published_within
        while True:
            pulled = self.command("docker", "pull", image, timeout=600, required=False)
            if pulled.returncode == 0:
                return pulled
            if time.monotonic() >= deadline:
                waited = f" and was not published within {published_within}s" if published_within else ""
                raise RuntimeError(f"{image} could not be pulled{waited}:\n{pulled.stdout}{pulled.stderr}")
            time.sleep(30)

    def wait(self, description: str, observation, timeout: int) -> None:
        deadline = time.monotonic() + timeout
        while True:
            if observation():
                return
            if self.watching:
                self.refuse_rejected_command_line()
            if time.monotonic() >= deadline:
                raise TimeoutError(f"{description} did not complete within {timeout}s; see {self.output}")
            time.sleep(2)

    def refuse_rejected_command_line(self) -> None:
        # A refused command line is refused again on every restart, so the first one ends the check.
        # A listing the API server could not answer is read again on the next poll.
        listing = self.kubectl("-n", "nervix", "get", "pods", "-o", "json", required=False)
        if listing.returncode != 0:
            return
        rejected = rejected_command_lines(json.loads(listing.stdout))
        if not rejected:
            return
        first = rejected[0]
        arguments = ["-n", "nervix", "logs", f"pod/{first['pod']}", "-c", first["container"], "--tail=200"]
        if first["previous"]:
            arguments.append("--previous")
        logs = self.kubectl(*arguments, required=False)
        log = logs.stdout + logs.stderr
        (self.output / "command-line-refusal.log").write_text(log)
        raise CommandLineRefused(refusal_report(first["pod"], first["container"], log, self.identity))

    def initialized(self) -> bool:
        cluster = json.loads(self.kubectl("-n", "nervix", "get", "nervixcluster/nervix", "-o", "json").stdout)
        self.save("cluster.json", cluster)
        return cluster.get("status", {}).get("initializationPhase") == "initialized"

    def rolled_out(self) -> bool:
        # Short status reads keep the joining nodes' starts under the refused-command-line watch.
        return self.kubectl("-n", "nervix", "rollout", "status", "statefulset/nervix", "--timeout=10s",
                            timeout=40, required=False).returncode == 0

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

    def node_certificate(self) -> str | None:
        secret = json.loads(self.kubectl("-n", "nervix", "get", CREDENTIALS_SECRET, "-o", "json").stdout)
        # Only the public certificate is read; no private key leaves the cluster or reaches a file.
        return (secret.get("data") or {}).get(f"{RENEWED_NODE}.crt")

    def renewal_finished(self, phase: str) -> bool:
        cluster = json.loads(self.kubectl("-n", "nervix", "get", "nervixcluster/nervix", "-o", "json").stdout)
        self.save(f"{phase}-cluster-after-renewal.json", cluster.get("status") or {})
        return credentials_current(cluster)

    def renew(self, phase: str, image: str, endpoint: str, password: str, signalled: bool) -> None:
        """Renews one node's certificate and requires the running node to present it, with no pod
        replaced or restarted: through the operator's SIGHUP when `signalled`, otherwise through the
        node's own reading of its files, and then without any SIGHUP."""
        pods = json.loads(self.kubectl("-n", "nervix", "get", "pods", "-o", "json").stdout)
        before = pod_incarnations(pods)
        previous = self.node_certificate()
        self.save(f"{phase}-renewal-before.json", {"pods": before, "certificate": previous})
        self.kubectl("-n", "nervix", "patch", CREDENTIALS_SECRET, "--type=json", "-p", renewal_patch(RENEWED_NODE))
        self.wait(f"{phase}: the operator issues {RENEWED_NODE} a renewed certificate",
                  lambda: self.node_certificate() not in (None, previous), 120)
        if signalled:
            def applied() -> bool:
                log = self.kubectl("-n", "nervix", "logs", f"pod/{RENEWED_POD}", "-c", "nervix").stdout
                lines = reload_applied_lines(log)
                self.save(f"{phase}-reload-applied.json", lines)
                return bool(lines)
            self.wait(f"{phase}: {RENEWED_NODE} applies its renewed credentials on the operator's SIGHUP",
                      applied, RENEWAL_ADOPTION_WAIT)
        self.wait(f"{phase}: every node presents the certificate the operator wrote for it",
                  lambda: self.renewal_finished(phase), RENEWAL_ADOPTION_WAIT)
        after = pod_incarnations(json.loads(self.kubectl("-n", "nervix", "get", "pods", "-o", "json").stdout))
        self.save(f"{phase}-renewal-after.json", {"pods": after, "certificate": self.node_certificate()})
        if after != before:
            raise RuntimeError(f"{phase}: a renewal replaced or restarted a pod: {before} became {after}")
        if not signalled:
            log = self.kubectl("-n", "nervix", "logs", f"pod/{RENEWED_POD}", "-c", "nervix").stdout
            operator = self.kubectl("-n", "nervix-system", "logs", "deployment/nervix-k8s-operator",
                                    "--tail=-1").stdout
            (self.output / f"{phase}-operator.log").write_text(operator)
            if RELOAD_SIGNALLED in log or signalled_pod(operator, RENEWED_POD):
                raise RuntimeError(f"{phase}: the operator signalled a server that does not catch SIGHUP")
        self.wait(f"{phase}: public three-voter cluster status after the renewal",
                  lambda: self.public_status(image, endpoint, password), 120)

    def operator_log(self) -> str:
        return self.kubectl("-n", "nervix-system", "logs", "deployment/nervix-k8s-operator", "--tail=-1").stdout

    def node_log(self) -> str:
        return self.kubectl("-n", "nervix", "logs", f"pod/{RENEWED_POD}", "-c", "nervix").stdout

    def mint_refused_credentials(self, private: Path) -> None:
        """Writes into `private` a patch that gives node-2 a certificate the cluster's authority
        signs for it, with its exact names and a long validity, but only the server-auth purpose:
        the operator's own checks keep it, and the node refuses it for its client role. The
        authority's key and the new key stay in `private`, which the caller deletes."""
        authority = json.loads(self.kubectl("-n", "nervix", "get", AUTHORITY_SECRET, "-o", "json").stdout)["data"]
        (private / "ca.crt").write_bytes(base64.b64decode(authority["tls.crt"]))
        (private / "ca.key").write_bytes(base64.b64decode(authority["tls.key"]))
        current = self.node_certificate()
        if current is None:
            raise RuntimeError(f"the credentials Secret holds no certificate of {RENEWED_NODE}")
        (private / "current.crt").write_bytes(base64.b64decode(current))
        names = subject_alt_names(self.command(
            "openssl", "x509", "-noout", "-ext", "subjectAltName", "-in", str(private / "current.crt")).stdout)
        self.command("openssl", "genpkey", "-algorithm", "EC", "-pkeyopt", "ec_paramgen_curve:P-256",
                     "-out", str(private / "node.key"))
        self.command("openssl", "req", "-new", "-key", str(private / "node.key"), "-subj", "/CN=refused-renewal",
                     "-addext", f"subjectAltName={names}", "-addext", "extendedKeyUsage=serverAuth",
                     "-out", str(private / "node.csr"))
        self.command("openssl", "x509", "-req", "-in", str(private / "node.csr"), "-CA", str(private / "ca.crt"),
                     "-CAkey", str(private / "ca.key"), "-CAcreateserial", "-days", "60",
                     "-copy_extensions", "copyall", "-out", str(private / "node.crt"))
        patch = replacement_patch(RENEWED_NODE, (private / "node.crt").read_bytes(),
                                  (private / "node.key").read_bytes())
        (private / "patch.json").write_text(patch)

    def refused_renewal(self, image: str, endpoint: str, password: str) -> None:
        """Gives node-2 credentials it refuses and the operator keeps, requires the node to refuse
        every signal and the operator to report it and signal it again, then removes them so the
        operator issues credentials the node applies, with no pod replaced or restarted."""
        before = pod_incarnations(json.loads(self.kubectl("-n", "nervix", "get", "pods", "-o", "json").stdout))
        signals_before = signals_sent(self.operator_log(), RENEWED_POD)
        log = self.node_log()
        refused_before = len(refused_reload_lines(log))
        applied_before = len(reload_applied_lines(log))
        with tempfile.TemporaryDirectory(prefix="refused-renewal-") as private:
            self.mint_refused_credentials(Path(private))
            self.kubectl("-n", "nervix", "patch", CREDENTIALS_SECRET, "--type=json",
                         "--patch-file", str(Path(private) / "patch.json"))

        def refused() -> bool:
            lines = refused_reload_lines(self.node_log())
            self.save("refused-reload-refusals.json", lines)
            return len(lines) > refused_before

        def not_adopted() -> bool:
            cluster = json.loads(self.kubectl("-n", "nervix", "get", "nervixcluster/nervix", "-o", "json").stdout)
            self.save("refused-cluster-not-adopted.json", cluster.get("status") or {})
            return credentials_not_adopted(cluster)

        def signalled_again() -> bool:
            operator = self.operator_log()
            (self.output / "refused-operator.log").write_text(operator)
            return signals_sent(operator, RENEWED_POD) >= signals_before + 2

        self.wait(f"refused: {RENEWED_NODE} refuses a certificate without the client-auth purpose",
                  refused, RENEWAL_ADOPTION_WAIT)
        self.wait(f"refused: the operator reports {RENEWED_NODE} as {NOT_ADOPTED}", not_adopted, RESIGNAL_WAIT)
        self.wait(f"refused: the operator signals {RENEWED_NODE} again", signalled_again, RESIGNAL_WAIT)
        self.kubectl("-n", "nervix", "patch", CREDENTIALS_SECRET, "--type=json", "-p", renewal_patch(RENEWED_NODE))

        def applied() -> bool:
            lines = reload_applied_lines(self.node_log())
            self.save("refused-reload-applied.json", lines)
            return len(lines) > applied_before

        self.wait(f"refused: {RENEWED_NODE} applies the credentials issued once the refused ones are removed",
                  applied, RENEWAL_ADOPTION_WAIT)
        self.wait("refused: every node presents the certificate the operator wrote for it",
                  lambda: self.renewal_finished("refused"), RENEWAL_ADOPTION_WAIT)
        after = pod_incarnations(json.loads(self.kubectl("-n", "nervix", "get", "pods", "-o", "json").stdout))
        if after != before:
            raise RuntimeError(f"refused: a refused reload replaced or restarted a pod: {before} became {after}")
        self.wait("refused: public three-voter cluster status after the correction",
                  lambda: self.public_status(image, endpoint, password), 120)

    def earlier_namespace_deleted(self) -> bool:
        found = self.kubectl("get", "namespace", "nervix", required=False)
        return namespace_deleted(found.returncode, found.stderr)

    def earlier_image_renewal(self, example: str, endpoint: str, password: str) -> None:
        """Deploys the example on the server image it ships, renews a node there, and removes the
        cluster with every volume, so the tested image starts on a fresh one."""
        pulled = self.pull(EARLIER_SERVER_IMAGE)
        metadata = json.loads(self.command("docker", "image", "inspect", EARLIER_SERVER_IMAGE).stdout)
        earlier, = metadata
        image = image_reference(earlier, EARLIER_SERVER_IMAGE, pulled.stdout)
        manifest = with_server_image(example, image)
        self.save("earlier-deployment.json", manifest)
        self.kubectl("apply", "-f", str(self.output / "earlier-deployment.json"))
        self.watching = True
        self.wait("earlier image: operator initialization", self.initialized, 300)
        self.wait("earlier image: the StatefulSet rollout", self.rolled_out, 330)
        self.wait("earlier image: three ready pods", lambda: self.ready(image), 120)
        self.wait("earlier image: public three-voter cluster status",
                  lambda: self.public_status(image, endpoint, password), 120)
        status = self.kubectl("-n", "nervix", "exec", f"pod/{RENEWED_POD}", "-c", "nervix", "--",
                              "cat", "/proc/1/status").stdout
        handler = catches_sighup(status)
        self.save("earlier-image.json", {"image": image, "catches_sighup": handler})
        if handler is None:
            raise RuntimeError("the earlier image's server process does not say which signals it catches")
        self.renew("earlier", image, endpoint, password, signalled=handler)
        self.watching = False
        # Each kubectl request is bounded at 30 s, and a namespace takes longer to empty, so the
        # check deletes without waiting in kubectl and waits for the namespace to be gone itself.
        self.kubectl("delete", "-f", str(self.output / "earlier-deployment.json"), "--wait=false")
        # The pods would stop gracefully for up to their 720 s termination grace, with every peer
        # stopping at once; this cluster is discarded, so its pods are removed at once instead.
        self.kubectl("-n", "nervix", "delete", "pods", "--all", "--grace-period=0", "--force", "--wait=false",
                     required=False)
        self.wait("earlier image: the cluster's namespace and volumes are deleted",
                  self.earlier_namespace_deleted, 600)

    def deploy(self) -> None:
        server_pull = self.pull(self.image)
        server = json.loads(self.command("docker", "image", "inspect", self.image).stdout)
        image = server_identity(server, self.revision, self.architecture, self.image, server_pull.stdout)
        operator_pull = self.pull(self.operator_image, OPERATOR_PUBLICATION_WAIT)
        operator_metadata = json.loads(self.command("docker", "image", "inspect", self.operator_image).stdout)
        source_revision = self.command("git", "-C", str(self.source), "rev-parse", "HEAD").stdout.strip()
        # Kept before the operator image is judged, so a refused image leaves its evidence too.
        record = {
            "server": image, "server_requested": self.image, "server_revision": self.revision,
            "architecture": self.architecture, "operator_requested": self.operator_image,
            "operator_source_revision": source_revision,
            "server_metadata": server, "operator_metadata": operator_metadata,
        }
        self.save("images.json", record)
        operator = operator_identity(operator_metadata, source_revision, self.operator_image, operator_pull.stdout)
        repository, digest = operator.split("@")
        self.identity = {"server": image, "server_revision": self.revision,
                         "operator": operator, "operator_revision": source_revision}
        self.save("images.json", record | {"operator": operator})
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
        address = self.command("minikube", "-p", self.profile, "ip").stdout.strip()
        endpoint = f"http://{address}:31390"
        self.earlier_image_renewal(example.stdout, endpoint, example_password(with_server_image(example.stdout, image)))
        manifest = with_server_image(example.stdout, image)
        expected_tags = example_node_tags(manifest)
        password = example_password(manifest)
        self.save("deployment.json", manifest)
        self.save("expected-node-tags.json", expected_tags)
        self.kubectl("apply", "-f", str(self.output / "deployment.json"))
        self.watching = True
        self.wait("operator initialization", self.initialized, 300)
        self.wait("the StatefulSet rollout", self.rolled_out, 330)
        self.wait("three ready pods on the tested image", lambda: self.ready(image), 120)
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
        self.renew("tested", image, endpoint, password, signalled=True)
        self.refused_renewal(image, endpoint, password)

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


def load_records(directory: Path) -> dict[str, dict]:
    """Each architecture's images.json with its result, as the check's artifact retained them."""
    records = {}
    for architecture in ARCHITECTURES:
        folder = directory / f"operator-deployment-{architecture}"
        if (folder / "images.json").exists() and (folder / "result.json").exists():
            record = json.loads((folder / "images.json").read_text())
            record["result"] = json.loads((folder / "result.json").read_text()).get("result")
            records[architecture] = record
    return records


def publication(records: dict[str, dict], build_id: str, image: str, operator_revision: str,
                operator_task: str) -> dict:
    """What one run may publish: its servers, and the operator only when both checks deployed one
    image of the selected operator main revision."""
    servers, operators = [], set()
    for architecture in ARCHITECTURES:
        record = records.get(architecture)
        if record is None or record.get("result") != "passed":
            raise ValueError(f"the {architecture} deployment check did not pass")
        server = f"{SERVER_REPOSITORY}:{build_id}-{image}-{architecture}"
        if record["server_requested"] != server or record["architecture"] != architecture:
            raise ValueError(f"the {architecture} check deployed {record['server_requested']} on "
                             f"{record['architecture']}, not {server}")
        operator = (f"{OPERATOR_REPOSITORY}:cu-{operator_task}-{architecture}" if operator_task
                    else f"{OPERATOR_REPOSITORY}:main-{operator_revision}")
        if record["operator_requested"] != operator or record["operator_source_revision"] != operator_revision:
            raise ValueError(f"the {architecture} check deployed operator {record['operator_requested']} from "
                             f"{record['operator_source_revision']}, not {operator} from {operator_revision}")
        servers.append(record["server"])
        operators.add(record["operator"])
    if operator_task:
        return {"servers": servers, "operator": None}
    if len(operators) != 1:
        raise ValueError("the architecture checks deployed different operator images: " + ", ".join(sorted(operators)))
    return {"servers": servers, "operator": operators.pop()}


class Registry:
    """The `docker buildx imagetools` calls of a publication, each retried before it fails."""

    def __init__(self, attempts: int = 3, pause: int = 15):
        self.attempts = attempts
        self.pause = pause

    def run(self, *args: str) -> str:
        attempt = 0
        while True:
            attempt += 1
            print(shlex.join(args), flush=True)
            try:
                result = subprocess.run(list(args), capture_output=True, text=True, timeout=300)
            except subprocess.TimeoutExpired as error:
                result = subprocess.CompletedProcess(args, 1, "", f"timed out after {error.timeout}s")
            if result.returncode == 0:
                return result.stdout
            print(result.stdout + result.stderr, flush=True)
            if attempt >= self.attempts:
                raise RuntimeError(f"{shlex.join(args)} failed {attempt} times: {result.stderr.strip()}")
            time.sleep(self.pause)

    def create(self, tag: str, *sources: str) -> None:
        # One source keeps its exact manifest and digest; several are combined into a new index.
        self.run("docker", "buildx", "imagetools", "create", "-t", tag, *sources)

    def digest(self, reference: str) -> str:
        return json.loads(self.run("docker", "buildx", "imagetools", "inspect", reference,
                                   "--format", "{{json .Manifest}}"))["digest"]


def publish_pair(registry: Registry, plan: dict, manifest_tag: str, latest_tag: str) -> dict:
    registry.create(manifest_tag, *plan["servers"])
    manifest = f"{SERVER_REPOSITORY}@{registry.digest(manifest_tag)}"
    if plan["operator"] is None:
        return {"manifest": manifest, "moved": []}
    # Both names move to the verified pair or neither does. The operator moves first: its write
    # needs the package's grant to this repository, so a refused write leaves the pair as it was.
    targets = [(OPERATOR_LATEST, plan["operator"]), (latest_tag, manifest)]
    before = {tag: registry.digest(tag) for tag, _image in targets}
    moved = []
    try:
        for tag, image in targets:
            registry.create(tag, image)
            moved.append(tag)
            landed, published = registry.digest(tag), image.partition("@")[2]
            if landed != published:
                raise RuntimeError(f"{tag} is {landed}, not the published {published}")
    except BaseException:
        for tag in reversed(moved):
            registry.create(tag, f"{tag.rsplit(':', 1)[0]}@{before[tag]}")
        raise
    return {"manifest": manifest,
            "moved": [[tag, before[tag], image.partition("@")[2]] for tag, image in targets]}


def publication_summary(outcome: dict, manifest_tag: str, operator_revision: str, operator_task: str) -> str:
    lines = ["### Image publication", "", f"This run's manifest: `{manifest_tag}` = `{outcome['manifest']}`", ""]
    if operator_task:
        lines.append(f"This run deployed the unmerged operator branch of task `{operator_task}`, so "
                     "`al2023-latest` and the operator's `latest` did not move.")
    else:
        lines += [
            f"Both architecture checks deployed this server with operator revision `{operator_revision}`. "
            "The two names moved together, the operator first.", "",
            "| Name | Before | After |", "| --- | --- | --- |",
            *(f"| `{tag}` | `{before}` | `{after}` |" for tag, before, after in outcome["moved"]),
        ]
    return "\n".join(lines) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    check = commands.add_parser("check", help="deploy one server image through one operator revision")
    check.add_argument("--image", required=True)
    check.add_argument("--revision", required=True)
    check.add_argument("--architecture", required=True, choices=ARCHITECTURES)
    check.add_argument("--operator-image", required=True)
    check.add_argument("--operator-source", required=True, type=Path)
    check.add_argument("--output", required=True, type=Path)
    publish = commands.add_parser("publish", help="move al2023-latest and the operator's latest to one verified pair")
    publish.add_argument("--records", required=True, type=Path)
    publish.add_argument("--build-id", required=True)
    publish.add_argument("--timestamp", required=True)
    publish.add_argument("--image", required=True)
    publish.add_argument("--operator-revision", required=True)
    publish.add_argument("--operator-task", default="")
    publish.add_argument("--summary", default="")
    args = parser.parse_args()

    if args.action == "publish":
        plan = publication(load_records(args.records), args.build_id, args.image, args.operator_revision,
                           args.operator_task)
        manifest_tag = f"{SERVER_REPOSITORY}:{args.timestamp}-{args.image}"
        outcome = publish_pair(Registry(), plan, manifest_tag, f"{SERVER_REPOSITORY}:{args.image}-latest")
        summary = publication_summary(outcome, manifest_tag, args.operator_revision, args.operator_task)
        print(summary, flush=True)
        if args.summary:
            with open(args.summary, "a") as stream:
                stream.write(summary)
        return

    def interrupted(signum, _frame):
        raise InterruptedError(f"deployment check received signal {signum}")

    signal.signal(signal.SIGTERM, interrupted)
    DeploymentCheck(args.image, args.revision, args.architecture, args.operator_image, args.operator_source,
                    args.output).execute()


if __name__ == "__main__":
    main()
