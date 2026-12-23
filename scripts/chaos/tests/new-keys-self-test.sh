#!/usr/bin/env bash
set -euo pipefail

# Self-test of the new-keys scenario: its option checks, the keys its late customers bring, how it
# reads which partitions a drain moved, the order of its steps, and its verdict on a run whose late
# customers wait. The verdict's other symptoms belong to the traded-keys self-test. Every check runs
# without Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'new-keys self-test failed: %s\n' "$*" >&2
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

grep -Fq 'new-keys' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits new-keys'
expect_setup_rejection 'new-keys needs nodes to move partitions between' 'new-keys requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario new-keys --image fixture --nodes 1
expect_setup_rejection 'new-keys takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario new-keys --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'new-keys names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario new-keys --image fixture \
    --expect-failure records-stalled,lost-records

# --- What the scenario runs with -----------------------------------------------------------------

# The scenario script sources its helpers; only its own functions are under test here.
artifact_dir="${tmp_dir}"
scenario=new-keys
run_id=run
script_dir="${chaos_dir}"
mkdir -p "${artifact_dir}/results" "${artifact_dir}/fixtures"
# shellcheck source=../new-keys-scenario.sh
source "${chaos_dir}/new-keys-scenario.sh"
[[ "${traded_keys_readings_partitions}" == 12 ]] || fail 'the readings topic has no partition for each partition'

# Every partition that only the larger count has gets new customers of both sources, none of whom the
# cluster knows from before.
for source in ack no_ack; do
    for customers in early late; do
        jq -nc --arg run_id run --arg source "${source}" --arg customers "${customers}" \
            --argjson sequence 0 --argjson partitions "${new_keys_count}" \
            -f "${chaos_dir}/fixtures/generate-traded-keys.jq" >"${tmp_dir}/${source}-${customers}.ndjson"
    done
    jq -e -s 'group_by(.placed_in) | map(length) == [range(12) | 12]' "${tmp_dir}/${source}-late.ndjson" >/dev/null \
        || fail "the late customers of the ${source} source do not lie in every partition alike"
    jq -e -s '(map(.branch_name) | unique | length) == length' "${tmp_dir}/${source}"-{early,late}.ndjson >/dev/null \
        || fail "a customer of the ${source} source is both early and late"
done

# --- What a drain moved --------------------------------------------------------------------------

# A cluster status whose partition P of the domain's relay runs on the P-th of the given nodes.
status() {
    printf '%s\n' 'raft.cordoned_nodes: (none)' \
        '- domain=chaos_traded kind=schema name=traded_key owner=- replicas=-' \
        '- domain=chaos_baseline kind=relay name=chaos_records owner=node-2 replicas=-' \
        '- domain=chaos_traded kind=ingestor name=traded_ack unit=instance:0 owner=node-1 replicas=-' \
        '- domain=chaos_traded kind=relay name=traded_pairs unit=partition:1 owner=node-1 replicas=-'
    local partition=0
    local owner
    for owner in "$@"; do
        printf -- '- domain=chaos_traded kind=relay name=traded_readings unit=partition:%s owner=node-%s replicas=-\n' \
            "${partition}" "${owner}"
        partition=$((partition + 1))
    done
}
cli_command() {
    printf '%s\n' "$1" >>"${tmp_dir}/statements.txt"
    if [[ "$1" == 'SHOW CLUSTER STATUS;' ]]; then
        cat "${tmp_dir}/status.txt"
    fi
}
# Node 2 runs partitions 0 and 3. Of the partitions that took keys over from these two, 7 and 8 run on
# node 2 as well and move with them, and 4 and 11 stay.
status 2 1 3 2 1 3 1 2 2 1 3 3 >"${tmp_dir}/status.txt"
new_keys_units "${tmp_dir}/before"
jq -e 'length == 14 and all(.[]; .domain == "chaos_traded")' "${tmp_dir}/before.json" >/dev/null \
    || fail "the units of the domain were not read: $(cat "${tmp_dir}/before.json")"
[[ "$(new_keys_former_node "${tmp_dir}/before.json")" == node-2 ]] \
    || fail 'the run drains another node than the one with most of the first partitions'
! new_keys_moved_off node-2 "${tmp_dir}/after" || fail 'a node that still runs units counted as empty'
status 1 1 3 3 1 3 1 1 3 1 3 3 >"${tmp_dir}/status.txt"
new_keys_moved_off node-2 "${tmp_dir}/after" || fail 'a node without units of the domain did not count as empty'
[[ "$(new_keys_tested_partitions "${tmp_dir}/before.json" "${tmp_dir}/after.json")" == '[4,11]' ]] \
    || fail "the run tests other partitions: $(new_keys_tested_partitions "${tmp_dir}/before.json" "${tmp_dir}/after.json")"
[[ "$(new_keys_tested_partitions "${tmp_dir}/before.json" "${tmp_dir}/before.json")" == '[]' ]] \
    || fail 'a drain that moved nothing makes a partition worth testing'

# --- The order of a run --------------------------------------------------------------------------

phase() { :; }
sleep() { :; }
epoch_ms() { printf '0\n'; }
recovery_traffic_startup() { :; }
recovery_final_boundary() { :; }
traded_keys_install() { :; }
traded_keys_negative_snapshot() { :; }
traded_keys_change_ended() { :; }
traded_keys_cli() {
    printf '%s\n' "$1" >>"${tmp_dir}/statements.txt"
}
traded_keys_produce() {
    printf 'reading %s of the %s customers under %s\n' "${traded_keys_sequence}" "$2" "$1" >>"${tmp_dir}/statements.txt"
}
# The late customers' readings arrive unless the test says otherwise.
traded_keys_settle() {
    ((traded_keys_sequence < waits_from))
}
traded_keys_verify() {
    printf '{}\n' >"$1/verdict.json"
}
new_keys_drain() {
    new_keys_node=node-2
    printf 'drain\n' >>"${tmp_dir}/statements.txt"
}
wait_for() {
    shift 2
    "$@"
}
# Runs the scenario until reading WAITS_FROM does not arrive, and prints what it did and recorded.
run_steps() {
    waits_from="$1"
    traded_keys_sequence=0
    traded_keys_broken=false
    rm -rf "${artifact_dir}/new-keys" "${tmp_dir}/statements.txt"
    run_new_keys
    cat "${tmp_dir}/statements.txt"
    jq -r '"\(.step): \(.delivered) \(.ended)"' "${artifact_dir}/new-keys/steps.ndjson"
}
[[ "$(run_steps 6)" == 'reading 0 of the early customers under 4
ALTER PARAMETRIZER by_traded_key SET PARTITIONS 12;
reading 1 of the early customers under 12
drain
reading 2 of the early customers under 12
reading 3 of the early customers under 12
reading 4 of the late customers under 12
reading 5 of the late customers under 12
UNCORDON NODE node-2;
change 1: true true
reading 2 of the early customers: true null
reading 3 of the early customers: true null
reading 4 of the late customers: true null
reading 5 of the late customers: true null' ]] || fail "the run took other steps: $(run_steps 6)"
[[ "$(run_steps 4 | tail -n 5)" == 'UNCORDON NODE node-2;
change 1: true true
reading 2 of the early customers: true null
reading 3 of the early customers: true null
reading 4 of the late customers: false null' ]] || fail "a run went on after its new customers waited: $(run_steps 4)"
[[ "$(run_steps 1 | tail -n 2)" == 'reading 1 of the early customers under 12
change 1: false true' ]] || fail "a run drained a node although its change left a reading behind: $(run_steps 1)"

# --- The verdict ---------------------------------------------------------------------------------

# The defect: the new customers of partition 4 wait for good, and those of the other partitions do not.
run_steps 4 >/dev/null
jq -c 'select(.placed_in != 4) | {partition: .placed_in, record: .}' "${tmp_dir}/ack-late.ndjson" >"${tmp_dir}/placed.ndjson"
jq -c '.record' "${tmp_dir}/placed.ndjson" >"${tmp_dir}/delivered.ndjson"
status=0
"${chaos_dir}/verify-strict-delivery.sh" --output "${tmp_dir}/delivered.ndjson" --result "${tmp_dir}/delivery.json" \
    --source "ack=${tmp_dir}/ack-late.ndjson" >"${tmp_dir}/delivery.txt" 2>&1 || status=$?
[[ "${status}" -eq 1 ]] || fail "the strict verdict could not judge the readings: $(cat "${tmp_dir}/delivery.txt")"
jq -n --arg scenario "${scenario}" --slurpfile steps "${artifact_dir}/new-keys/steps.ndjson" \
    --slurpfile delivery "${tmp_dir}/delivery.json" --slurpfile placed "${tmp_dir}/placed.ndjson" \
    --argjson pairs '[{"verdict": "pass"}]' -f "${chaos_dir}/verify-traded-keys.jq" >"${tmp_dir}/verdict.json"
jq -e '.scenario == "new-keys" and .verdict_file == "new-keys/verdict.json" and .verdict == "fail"
    and (.symptoms | map([.name, .step])) == [["records-stalled", "reading 4 of the late customers"], ["missing-records", null]]
    and (.symptoms[1].sources | map(.count)) == [12]' "${tmp_dir}/verdict.json" >/dev/null \
    || fail "new customers that wait are not named: $(cat "${tmp_dir}/verdict.json")"

printf 'new-keys self-test passed\n'
