#!/usr/bin/env bash
set -euo pipefail

# Self-test of the bound-group-stop scenario: its option checks, its deployment overlay, its record
# generator, node-role assignment, placement status checks, move-outcome parsing, and strict verdict
# over synthetic ledgers. Every check runs without a container or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'bound-group-stop self-test failed: %s\n' "$*" >&2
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

grep -Fq 'bound-group-stop' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits bound-group-stop'
expect_setup_rejection 'bound-group-stop takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario bound-group-stop --image fixture --fault owner-crash
expect_setup_rejection 'one node has no other to move its units to' 'bound-group-stop requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario bound-group-stop --image fixture --nodes 1
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'bound-group-stop names no symptom change-unfinished' \
    "${chaos_dir}/run-baseline.sh" --scenario bound-group-stop --image fixture \
    --expect-failure stop-outcome,change-unfinished

# --- The deployment ------------------------------------------------------------------------------

env -i PATH="${PATH}" HOME="${HOME:-/tmp}" \
    NERVIX_IMAGE=fixture-image CHAOS_CLUSTER_ID=chaos-self-test CHAOS_RUN_ID=self-test CHAOS_PASSWORD=password \
    CHAOS_TLS_DIR="${tmp_dir}" CHAOS_KAFKA_IMAGE=kafka CHAOS_KCAT_IMAGE=kcat CHAOS_PROBE_IMAGE=probe-image \
    CHAOS_PYTHON_IMAGE=python CHAOS_POSTGRES_IMAGE=postgres CHAOS_BINDING_IMAGE=binding \
    CHAOS_SUBNET=10.213.7.0/24 CHAOS_DYNAMIC_RANGE=10.213.7.128/25 CHAOS_NODE_1_ADDRESS=10.213.7.11 \
    CHAOS_NODE_2_ADDRESS=10.213.7.12 CHAOS_NODE_3_ADDRESS=10.213.7.13 CHAOS_NODE_COUNT=3 \
    CHAOS_SCRIPT_DIR="${chaos_dir}" CHAOS_TRAFFIC_DIR="${tmp_dir}" CHAOS_LOAD_FILE="${tmp_dir}/load" \
    CHAOS_LOAD_INTERVAL_MS=1000 CHAOS_STATE_LOAD_FILE="${tmp_dir}/load" CHAOS_STATE_LOAD_INTERVAL_MS=1000 \
    CHAOS_PACED_LOAD_FILE="${tmp_dir}/load" CHAOS_PACED_LOAD_INTERVAL_MS=250 \
    CHAOS_LIFE_LOAD_FILE="${tmp_dir}/load" CHAOS_LIFE_LOAD_INTERVAL_MS=500 \
    CHAOS_SUBSCRIBED_LOAD_FILE="${tmp_dir}/load" CHAOS_SUBSCRIBED_LOAD_INTERVAL_MS=200 \
    CHAOS_ENDPOINT_DIR="${tmp_dir}" CHAOS_ENDPOINT_INTERVAL_MS=250 CHAOS_ANSWERS_DIR="${tmp_dir}" CHAOS_RETRY_DIR="${tmp_dir}" \
    docker compose -f "${chaos_dir}/compose.yaml" -f "${chaos_dir}/compose.bound-group-stop.yaml" \
    --profile three-node config --format json >"${tmp_dir}/deployment.json" \
    || fail 'the bound-group-stop overlay does not render'
jq -e '
    .services["nervix-1"].environment.NERVIX_NODE_TAGS == "zone=zone-1"
    and .services["nervix-2"].environment.NERVIX_NODE_TAGS == "zone=zone-2"
    and .services["nervix-3"].environment.NERVIX_NODE_TAGS == "zone=zone-3"
    and ([.services | to_entries[] | select(.key | test("^nervix-[123]$")) | .value.environment.NERVIX_SHUTDOWN_TIMEOUT]
        == ["30s", "30s", "30s"])
' "${tmp_dir}/deployment.json" >/dev/null \
    || fail 'the overlay does not tag each node with its unique zone and 30s shutdown timeout'

# --- The record generator ------------------------------------------------------------------------

for step in load completion; do
    jq -nc --arg run_id run --arg step "${step}" -f "${chaos_dir}/fixtures/generate-bound-group-stop.jq" \
        >"${tmp_dir}/${step}.ndjson"
done
jq -e -s '
    (map(.event_id) | unique | length) == length and all(.value == .sequence)
    and .[0] == {event_id: "run-bound-a-1", branch_name: "a", sequence: 1, value: 1}
    and (group_by(.branch_name) | map(.[0].branch_name) == ["a", "b", "c", "d", "e", "f", "g", "h"]
        and all(map(.sequence) == [range(1; length + 1)]))
' "${tmp_dir}/load.ndjson" >/dev/null || fail 'the load does not send each branch its readings once and in order'
jq -e -s --slurpfile load "${tmp_dir}/load.ndjson" '
    (group_by(.branch_name) | length == 8 and all(length == 3))
    and (map(.sequence) | min) > ($load | map(.sequence) | max)
' "${tmp_dir}/completion.ndjson" >/dev/null \
    || fail 'the completion step does not send every branch three readings after those of the load'

# --- The verdict ---------------------------------------------------------------------------------

verdict_for() {
    local stop_json="$1"
    local totals_json="$2"
    local lost_json="$3"
    printf '%s\n' "${stop_json}" >"${tmp_dir}/stop.json"
    printf '%s\n' "${totals_json}" >"${tmp_dir}/totals.json"
    printf '%s\n' "${lost_json}" >"${tmp_dir}/lost.json"
    jq -n -L "${chaos_dir}" --slurpfile stop "${tmp_dir}/stop.json" \
        --slurpfile totals "${tmp_dir}/totals.json" --slurpfile lost "${tmp_dir}/lost.json" \
        -f "${chaos_dir}/verify-bound-group-stop.jq"
}

pass_verdict="$(verdict_for \
    '{"moves":"NowhereToMove","exit_code":0}' \
    '{"verdict":"pass","missing":0,"duplicates":0,"changed":0,"unexpected":0}' \
    '[]')"
jq -e '.verdict == "pass" and .symptoms == []' <<<"${pass_verdict}" >/dev/null \
    || fail "clean NowhereToMove verdict did not pass: ${pass_verdict}"

moved_verdict="$(verdict_for \
    '{"moves":"Moved","exit_code":0}' \
    '{"verdict":"fail","missing":1,"duplicates":0,"changed":2,"unexpected":0}' \
    '["run-bound-a-4"]')"
jq -e '
    .verdict == "fail"
    and ([.symptoms[].name] == ["stop-outcome", "window-results", "readings-lost"])
' <<<"${moved_verdict}" >/dev/null \
    || fail "Moved + lost-readings verdict did not report expected symptoms: ${moved_verdict}"

disrupted_verdict="$(verdict_for \
    '{"moves":"Disrupted","exit_code":1}' \
    '{"verdict":"pass","missing":0,"duplicates":0,"changed":0,"unexpected":0}' \
    '[]')"
jq -e '
    .verdict == "fail"
    and ([.symptoms[].name] == ["stop-outcome"])
' <<<"${disrupted_verdict}" >/dev/null \
    || fail "Disrupted verdict did not fail with stop-outcome: ${disrupted_verdict}"

printf 'bound-group-stop self-test passed\n'
