"""Run the one-node and three-node Kafka OIDC sign-in scenarios with high descriptors."""

import json
import os
import subprocess
import sys
from pathlib import Path


def main() -> int:
    if sys.platform != "linux":
        print("High-descriptor Kafka sign-in check runs on Linux.")
        return 0

    import resource

    repo_root = Path(__file__).resolve().parent.parent
    # Build tools also open sockets, so reserve high descriptors only for the test run.
    build = subprocess.run(
        [
            "cargo",
            "test",
            "--locked",
            "--package",
            "nervix-scenarios",
            "--test",
            "scenarios",
            "--no-run",
            "--message-format=json",
        ],
        cwd=repo_root,
        stdout=subprocess.PIPE,
        text=True,
        check=True,
    )
    executables = []
    for line in build.stdout.splitlines():
        message = json.loads(line)
        is_scenario_binary = (
            message.get("reason") == "compiler-artifact"
            and message.get("target", {}).get("name") == "scenarios"
        )
        if is_scenario_binary and message.get("executable"):
            executables.append(message["executable"])
    if len(executables) != 1:
        raise RuntimeError(f"Expected one scenario executable, found {len(executables)}")

    required_limit = 2048
    soft_limit, hard_limit = resource.getrlimit(resource.RLIMIT_NOFILE)
    if hard_limit < required_limit:
        raise RuntimeError(f"Open-file limit {hard_limit} is below {required_limit}")
    if soft_limit < required_limit:
        resource.setrlimit(resource.RLIMIT_NOFILE, (required_limit, hard_limit))

    held_descriptors = [os.open(os.devnull, os.O_RDONLY) for _ in range(1100)]
    try:
        print(f"Holding descriptors through {max(held_descriptors)}", flush=True)
        return subprocess.run(
            [
                "just",
                "test-scenarios-binary",
                executables[0],
                "--input",
                str(repo_root / "tests/features/runtime/kafka_authentication.feature"),
                "--retry",
                "0",
                "--tags",
                "@kafka_oauthbearer_sign_in",
            ],
            cwd=repo_root,
            pass_fds=held_descriptors,
            check=False,
        ).returncode
    finally:
        for descriptor in held_descriptors:
            os.close(descriptor)


if __name__ == "__main__":
    sys.exit(main())
