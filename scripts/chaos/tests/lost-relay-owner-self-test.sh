#!/usr/bin/env bash
set -euo pipefail

# Self-test of the lost-relay-owner scenario: its option checks, its burst generator, the graph it
# installs, its placement/failover predicates, and its strict verdict over synthetic ledgers. Every
# check runs without Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'lost-relay-owner self-test failed: %s\n' "$*" >&2
    exit 1
}

expect_setup_rejection() {
    local case_name="$1"
    local expected="$2"
    shift 2
    local status=0
    "$@" >"${tmp_dir}/setup-rejection.out" 2>&1 || status=$?
    [[ "${status}" -eq 2 ]] || fail "${case_name} returned ${status}, expected setup error 2"
    grep -Fq -- "${expected}" "${tmp_dir}/setup-rejection.out" \
        || fail "${case_name} did not explain the rejected option: $(cat "${tmp_dir}/setup-rejection.out")"
}

# --- Options -------------------------------------------------------------------------------------

grep -Fq 'lost-relay-owner' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits lost-relay-owner'
expect_setup_rejection 'lost-relay-owner needs three nodes' 'lost-relay-owner requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario lost-relay-owner --image fixture --nodes 1
expect_setup_rejection 'lost-relay-owner kills one fixed node' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario lost-relay-owner --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'lost-relay-owner names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario lost-relay-owner --image fixture \
    --expect-failure missing-records,lost-records

# --- The scenario's own functions ----------------------------------------------------------------

script_dir="${chaos_dir}"
artifact_dir="${tmp_dir}/artifacts"
run_id=run
scenario=lost-relay-owner
mkdir -p "${artifact_dir}/results"
# shellcheck source=../lost-relay-owner-scenario.sh
source "${chaos_dir}/lost-relay-owner-scenario.sh"
case_dir="${artifact_dir}/lost-relay-owner"
mkdir -p "${case_dir}"
epoch_ms() { printf '1000\n'; }

# --- The burst -----------------------------------------------------------------------------------

lost_relay_owner_fixture "${case_dir}/accepted.ndjson"
jq -e -s --argjson branches "${lost_relay_owner_branches}" --argjson per_branch "${lost_relay_owner_per_branch}" '
    length == $branches * $per_branch
    and (map(.event_id) | unique | length == $branches * $per_branch)
    and (map(.branch_name) | .[0:$branches] == .[$branches:2 * $branches] and (.[0:$branches] | unique | length == $branches))
    and all(group_by(.branch_name)[]; map(.sequence) == [range($per_branch)])
' "${case_dir}/accepted.ndjson" >/dev/null \
    || fail 'the burst does not send interleaved orders to every branch'
((lost_relay_owner_total == lost_relay_owner_branches * lost_relay_owner_per_branch)) \
    || fail 'the run waits for another number of orders than the burst sends'

# --- The graph -----------------------------------------------------------------------------------

graph="${chaos_dir}/fixtures/lost-relay-owner.plexus"
grep -Fq "TOPIC '${lost_relay_owner_input_topic}'" "${graph}" || fail 'the graph reads another topic than the burst fills'
grep -Fq "TOPIC '${lost_relay_owner_output_topic}'" "${graph}" || fail 'the graph writes another topic than the verdict reads'
grep -Fq 'MODE NO ACK' "${graph}" || fail 'the source of the orders would send them again'
grep -Fq 'CREATE RELAY lost_between' "${graph}" || fail 'the graph lacks lost_between'
grep -Fq 'CAPACITY 1;' "${graph}" || fail 'lost_between must keep capacity 1 so the upstream relay fills behind lost_second'
while IFS= read -r part; do
    grep -Eq "^CREATE (KAFKA TOPIC INGESTOR|JUNCTION|RELAY) ${part}( |\$)" "${graph}" \
        || fail "the graph has no sender part ${part}"
done < <(jq -r '.[]' <<<"${lost_relay_owner_sender_part_names}")
while IFS= read -r part; do
    grep -Eq "^CREATE (JUNCTION|RELAY) ${part}( |\$)" "${graph}" \
        || fail "the graph has no killed-node part ${part}"
done < <(jq -r '.[]' <<<"${lost_relay_owner_killed_part_names}")

# --- Placement and failover predicates -----------------------------------------------------------

stand_in_sender=node-1
stand_in_killed=node-3
cli_command() {
    printf 'raft.current_leader: node-2\n'
    printf -- '- domain=chaos_lost_owner kind=ingestor name=lost_orders owner=%s replicas=node-2\n' "${stand_in_sender}"
    printf -- '- domain=chaos_lost_owner kind=junction name=lost_first owner=%s replicas=node-2\n' "${stand_in_sender}"
    printf -- '- domain=chaos_lost_owner kind=junction name=lost_second owner=%s replicas=node-2\n' "${stand_in_sender}"
    printf -- '- domain=chaos_lost_owner kind=relay name=lost_incoming owner=%s replicas=node-2\n' "${stand_in_sender}"
    printf -- '- domain=chaos_lost_owner kind=relay name=lost_between owner=%s replicas=node-2\n' "${stand_in_sender}"
    printf -- '- domain=chaos_lost_owner kind=junction name=lost_bystander owner=%s replicas=node-2\n' "${stand_in_killed}"
    printf -- '- domain=chaos_lost_owner kind=relay name=lost_outgoing owner=%s replicas=node-2\n' "${stand_in_killed}"
    printf -- '- domain=chaos_lost_owner kind=relay name=lost_side owner=%s replicas=node-2\n' "${stand_in_killed}"
}

lost_relay_owner_placed "${tmp_dir}/parts" || fail 'placed parts did not count as placed'
! lost_relay_owner_replaced "${tmp_dir}/parts" || fail 'unreplaced node-3 counted as replaced'
stand_in_killed=node-2
! lost_relay_owner_placed "${tmp_dir}/parts" || fail 'moved parts still counted as on node-3'
lost_relay_owner_replaced "${tmp_dir}/parts" || fail 'moved parts did not count as replaced'

# --- The verdict ---------------------------------------------------------------------------------

expect_verdict() {
    local case_name="$1"
    local output="$2"
    local filter="$3"
    lost_relay_owner_judge "${case_dir}" "${case_dir}/accepted.ndjson" "${output}" \
        || fail "${case_name}: the evidence could not be judged"
    jq -e "${filter}" "${artifact_dir}/results/symptoms.json" >/dev/null \
        || fail "${case_name}: unexpected verdict $(jq -c . "${artifact_dir}/results/symptoms.json")"
}

jq -sc 'group_by(.branch_name)[][]' "${case_dir}/accepted.ndjson" >"${tmp_dir}/exact.ndjson"
expect_verdict 'every order once' "${tmp_dir}/exact.ndjson" \
    '.scenario == "lost-relay-owner" and .verdict == "pass" and .symptoms == []'

jq -c 'select(.sequence != 0)' "${tmp_dir}/exact.ndjson" >"${tmp_dir}/lost.ndjson"
expect_verdict 'the first order of every branch lost' "${tmp_dir}/lost.ndjson" \
    ".verdict == \"fail\" and .symptoms == [{name: \"missing-records\", sources: [{source: \"orders\", count: ${lost_relay_owner_branches}}]}]"

{ cat "${tmp_dir}/exact.ndjson"; head -n 2 "${tmp_dir}/exact.ndjson"; } >"${tmp_dir}/repeated.ndjson"
expect_verdict 'orders that came twice' "${tmp_dir}/repeated.ndjson" \
    '.verdict == "fail" and .symptoms == [{name: "duplicate-records", sources: [{source: "orders", count: 2}]}]'

jq -c 'if .event_id == "run-lost-owner-0-0" then .content = "changed" else . end' "${tmp_dir}/exact.ndjson" \
    >"${tmp_dir}/changed.ndjson"
expect_verdict 'a changed order' "${tmp_dir}/changed.ndjson" \
    '.verdict == "fail" and .symptoms == [{name: "changed-records", sources: [{source: "orders", count: 1}]}]'

{ cat "${tmp_dir}/exact.ndjson"
    printf '{"event_id":"stray","branch_name":"customer-0","sequence":9999,"content":"stray"}\n'
} >"${tmp_dir}/stray.ndjson"
expect_verdict 'an order the source never sent' "${tmp_dir}/stray.ndjson" \
    '.verdict == "fail" and .symptoms == [{name: "unexpected-records", count: 1}]'

: >"${tmp_dir}/nothing.ndjson"
expect_verdict 'an empty output' "${tmp_dir}/nothing.ndjson" \
    ".verdict == \"fail\" and .symptoms == [{name: \"missing-records\", sources: [{source: \"orders\", count: ${lost_relay_owner_total}}]}]"

printf 'lost-relay-owner self-test passed\n'
