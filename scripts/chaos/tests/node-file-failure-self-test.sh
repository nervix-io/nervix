#!/usr/bin/env bash
set -euo pipefail

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
evidence="$(mktemp -d)"
trap 'rm -rf "${evidence}"' EXIT

expect_rejection() {
    local reason="$1"
    shift
    if "$@" >"${evidence}/rejection.txt" 2>&1; then
        printf 'expected rejection: %s\n' "${reason}" >&2
        exit 1
    fi
    grep -Fq -- "${reason}" "${evidence}/rejection.txt"
}

grep -Fq 'node-file-failure' <<<"$("${chaos_dir}/chaos.sh" list)"
expect_rejection 'node-file-failure requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario node-file-failure --image fixture --nodes 1

# Check the mounts and verify the servers can restart with the same environment.
CHAOS_RUN_ID=fixture CHAOS_PROBE_IMAGE=probe-image docker compose \
    -f "${chaos_dir}/compose.node-file-failure.yaml" config --no-consistency --format json \
    >"${evidence}/compose.json"
jq -e '
    . as $deployment | .services["volume-holder"] as $holder
    | $holder.network_mode == "none" and ($holder.volumes | length) == 9
    and $holder.healthcheck.test == ["CMD", "test", "-e", "/tmp/prepared"]
    and all(range(1; 4); . as $number
        | $deployment.services["nervix-\($number)"] as $node
        | $node.depends_on["volume-holder"].condition == "service_healthy"
        and $node.environment.NERVIX_NODE_TEMP_DIRECTORY == "/var/lib/nervix-staging"
        and ($node.environment | has("NERVIX_RESOURCE_MAX_ARCHIVE_BYTES") | not)
        and ($node.environment | has("NERVIX_RESOURCE_MAX_EXTRACTED_BYTES") | not)
        and any($holder.volumes[]; .source == "node-\($number)-data" and .target == "/node-data/node-\($number)")
        and all(["resources", "staging"][]; . as $kind
            | "node-\($number)-\($kind)" as $volume
            | (if $kind == "resources" then "/var/lib/nervix/db/resources"
               else "/var/lib/nervix-staging" end) as $mount
            | (if $kind == "resources" then "32m" else "256m" end) as $size
            | any($node.volumes[]; .source == $volume and .target == $mount)
            and any($holder.volumes[]; .source == $volume and .target == ("/held/" + $volume))
            and $deployment.volumes[$volume].driver_opts
                == {type: "tmpfs", device: "tmpfs", o: "size=\($size),uid=10001,gid=10001,mode=0750"}
            and $deployment.volumes[$volume].labels["io.nervix.chaos.run"] == "fixture"))
' "${evidence}/compose.json" >/dev/null

printf '%s\n' '[{"Id":"node","State":{"StartedAt":"initial","Running":true}}]' >"${evidence}/before.json"
printf '%s\n' '[{"Id":"node","State":{"StartedAt":"initial","Running":false,"ExitCode":1,"OOMKilled":false}}]' \
    >"${evidence}/ended.json"
die='{"Type":"container","Action":"die","Actor":{"ID":"node","Attributes":{"exitCode":"1"}}}'
printf '%s\n' "${die}" >"${evidence}/exit-events.ndjson"
printf '%s\n' 'node-owned file failed: write of resource archive: No space left on device (os error 28)' \
    >"${evidence}/node.log"
verifier="${chaos_dir}/verify-node-file-failure.sh"
"${verifier}" upload "${evidence}"
"${verifier}" replica "${evidence}"
expect_rejection 'full-device write of the staged artifact' "${verifier}" restore "${evidence}"
printf '%s\n' 'node-owned file failed: open of staged artifact: No space left on device (os error 28)' \
    >"${evidence}/node.log"
expect_rejection 'full-device write of the staged artifact' "${verifier}" restore "${evidence}"
printf '%s\n' 'node-owned file failed: write of staged artifact: No space left on device (os error 28)' \
    >"${evidence}/node.log"
"${verifier}" restore "${evidence}"

printf '%s\n' '{"Type":"container","Action":"kill","Actor":{"ID":"node"}}' "${die}" \
    >"${evidence}/exit-events.ndjson"
expect_rejection 'one spontaneous exit with status 1' "${verifier}" restore "${evidence}"
printf '%s\n' '[{"Id":"node","State":{"StartedAt":"replacement","Running":false,"ExitCode":1,"OOMKilled":false}}]' \
    >"${evidence}/ended.json"
expect_rejection 'original node process did not exit on its own with status 1' "${verifier}" restore "${evidence}"

printf 'node-file-failure self-test passed\n'
