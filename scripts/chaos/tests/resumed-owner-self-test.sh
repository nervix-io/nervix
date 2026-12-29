#!/usr/bin/env bash
set -euo pipefail

# Self-test of the resumed-owner scenario: its option checks, its burst generator, the graph it
# installs, when the paused node counts as holding every order and as replaced, and its strict verdict
# over synthetic ledgers. Every check runs without Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'resumed-owner self-test failed: %s\n' "$*" >&2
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

grep -Fq 'resumed-owner' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits resumed-owner'
expect_setup_rejection 'resumed-owner needs nodes that replace the paused one' 'resumed-owner requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario resumed-owner --image fixture --nodes 1
expect_setup_rejection 'resumed-owner pauses one fixed node' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario resumed-owner --image fixture --fault owner-pause
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'resumed-owner names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario resumed-owner --image fixture \
    --expect-failure missing-records,lost-records

# --- The scenario's own functions ----------------------------------------------------------------

# The scenario script sources its helpers; only its own functions are under test here.
script_dir="${chaos_dir}"
artifact_dir="${tmp_dir}/artifacts"
run_id=run
scenario=resumed-owner
mkdir -p "${artifact_dir}/results"
# shellcheck source=../resumed-owner-scenario.sh
source "${chaos_dir}/resumed-owner-scenario.sh"
case_dir="${artifact_dir}/resumed-owner"
mkdir -p "${case_dir}"
epoch_ms() { printf '1000\n'; }

# --- The burst -----------------------------------------------------------------------------------

resumed_owner_fixture "${case_dir}/accepted.ndjson"
jq -e -s --argjson branches "${resumed_owner_branches}" --argjson per_branch "${resumed_owner_per_branch}" '
    length == $branches * $per_branch
    and (map(.event_id) | unique | length == $branches * $per_branch)
    and (map(.branch_name) | .[0:$branches] == .[$branches:2 * $branches] and (.[0:$branches] | unique | length == $branches))
    and all(group_by(.branch_name)[]; map(.sequence) == [range($per_branch)])
    and all(.[]; .parts == 0)
' "${case_dir}/accepted.ndjson" >/dev/null \
    || fail 'the burst does not send orders without parts to every branch in turn'
((resumed_owner_total == resumed_owner_branches * resumed_owner_per_branch)) \
    || fail 'the run waits for another number of orders than the burst sends'

# --- The graph -----------------------------------------------------------------------------------

graph="${chaos_dir}/fixtures/resumed-owner.plexus"
grep -Fq "TOPIC '${resumed_owner_input_topic}'" "${graph}" || fail 'the graph reads another topic than the burst fills'
grep -Fq "TOPIC '${resumed_owner_output_topic}'" "${graph}" || fail 'the graph writes another topic than the verdict reads'
grep -Fq 'MODE NO ACK' "${graph}" || fail 'the source of the orders would send them again'
while IFS= read -r part; do
    grep -Eq "^CREATE (JUNCTION|RELAY) ${part}( |\$)" "${graph}" || fail "the graph has no junction or relay ${part}"
    grep -Eq "(JUNCTION|RELAY) ${part}(,|\$)" <<<"${resumed_owner_parts}" || fail "${part} is not placed on the paused node"
done < <(jq -r '.[]' <<<"${resumed_owner_part_names}")

# --- What the paused node runs and holds -----------------------------------------------------------

# Stands in for the packaged CLI: the schedule lines of a status in which JUNCTION runs the junction
# and RELAYS its three relays, beside a relay of the baseline domain on the paused node.
stand_in_junction=''
stand_in_relays=''
cli_command() {
    printf 'raft.current_leader: node-1\n'
    printf -- '- domain=chaos_baseline kind=relay name=chaos_records owner=node-3 replicas=node-1\n'
    printf -- '- domain=chaos_resumed kind=junction name=resumed_split owner=%s replicas=node-2\n' "${stand_in_junction}"
    local relay
    for relay in resumed_incoming resumed_shares resumed_refused; do
        printf -- '- domain=chaos_resumed kind=relay name=%s owner=%s replicas=node-2 transition=forced\n' \
            "${relay}" "${stand_in_relays}"
    done
}

stand_in_junction=node-3
stand_in_relays=node-3
resumed_owner_placed "${tmp_dir}/parts" || fail 'the junction and its relays on the paused node do not count as placed'
! resumed_owner_replaced "${tmp_dir}/parts" || fail 'a paused node that still runs everything counts as replaced'
stand_in_junction=node-1
! resumed_owner_placed "${tmp_dir}/parts" || fail 'a junction on another node counts as placed'
! resumed_owner_replaced "${tmp_dir}/parts" || fail 'a paused node that keeps the relays counts as replaced'
stand_in_relays=node-2
resumed_owner_replaced "${tmp_dir}/parts" || fail 'a paused node without any of the parts does not count as replaced'

# Stands in for the nodes' metrics: STAND_IN_REFUSED orders failed on the paused node and as many as
# STAND_IN_ELSEWHERE on another one.
stand_in_refused=0
stand_in_elsewhere=0
stand_in_released=0
capture_all_metrics() {
    mkdir -p "$1"
    local labels='domain="chaos_resumed",node_kind="junction",node="resumed_split",class="EVALUATION",operation="set"'
    printf 'nervix_message_errors_total{%s} %s\n' "${labels}" "${stand_in_refused}" >"$1/metrics-nervix-3.txt"
    printf 'nervix_message_errors_total{%s} %s\n' "${labels}" "${stand_in_elsewhere}" >"$1/metrics-nervix-1.txt"
}
topic_end_offset() {
    printf '%s\n' "${stand_in_released}"
}

stand_in_refused="${resumed_owner_total}"
resumed_owner_all_held "${tmp_dir}/held" || fail 'a node that failed every order does not count as holding them'
stand_in_released=1
! resumed_owner_all_held "${tmp_dir}/held" || fail 'orders count as held although one has left'
stand_in_released=0
stand_in_refused=$((resumed_owner_total - 1))
stand_in_elsewhere=1
! resumed_owner_all_held "${tmp_dir}/held" || fail 'an order that failed on another node counts as held by the paused one'

# --- The verdict ---------------------------------------------------------------------------------

# Judges the output FILE and requires the run's symptoms to satisfy FILTER.
expect_verdict() {
    local case_name="$1"
    local output="$2"
    local filter="$3"
    resumed_owner_judge "${case_dir}" "${case_dir}/accepted.ndjson" "${output}" \
        || fail "${case_name}: the evidence could not be judged"
    jq -e "${filter}" "${artifact_dir}/results/symptoms.json" >/dev/null \
        || fail "${case_name}: unexpected verdict $(jq -c . "${artifact_dir}/results/symptoms.json")"
}

# A node hands over a branch at a time, so the output holds the branches one after another.
jq -sc 'group_by(.branch_name)[][]' "${case_dir}/accepted.ndjson" >"${tmp_dir}/exact.ndjson"
expect_verdict 'every order once' "${tmp_dir}/exact.ndjson" \
    '.scenario == "resumed-owner" and .verdict == "pass" and .symptoms == []'
jq -e --argjson branches "${resumed_owner_branches}" '. == {branches: $branches, incomplete: []}' \
    "${case_dir}/branches.json" >/dev/null || fail 'a complete output misses orders of a branch'

jq -c 'select(.branch_name != "customer-7")' "${tmp_dir}/exact.ndjson" >"${tmp_dir}/lost.ndjson"
expect_verdict 'the loss of one branch' "${tmp_dir}/lost.ndjson" \
    '.verdict == "fail" and .symptoms == [{name: "missing-records", sources: [{source: "orders", count: 4}]}]'
jq -e '.incomplete == [{branch: "customer-7", sent: 4, missing: 4}]' "${case_dir}/branches.json" >/dev/null \
    || fail 'the lost branch is not named'

{ cat "${tmp_dir}/exact.ndjson"; head -n 3 "${tmp_dir}/exact.ndjson"; } >"${tmp_dir}/repeated.ndjson"
expect_verdict 'orders that came twice' "${tmp_dir}/repeated.ndjson" \
    '.verdict == "fail" and .symptoms == [{name: "duplicate-records", sources: [{source: "orders", count: 3}]}]'

jq -c 'if .event_id == "run-resumed-7-3" then .total = 1 else . end' "${tmp_dir}/exact.ndjson" \
    >"${tmp_dir}/changed.ndjson"
expect_verdict 'a changed order' "${tmp_dir}/changed.ndjson" \
    '.verdict == "fail" and .symptoms == [{name: "changed-records", sources: [{source: "orders", count: 1}]}]'

{ cat "${tmp_dir}/exact.ndjson"
    printf '{"event_id":"stray","branch_name":"customer-0","sequence":9999,"total":1,"parts":0,"content":"stray"}\n'
} >"${tmp_dir}/stray.ndjson"
expect_verdict 'an order the source never sent' "${tmp_dir}/stray.ndjson" \
    '.verdict == "fail" and .symptoms == [{name: "unexpected-records", count: 1}]'

: >"${tmp_dir}/nothing.ndjson"
expect_verdict 'an empty output' "${tmp_dir}/nothing.ndjson" \
    '.verdict == "fail" and .symptoms == [{name: "missing-records", sources: [{source: "orders", count: 1000}]}]'

printf 'resumed-owner self-test passed\n'
