#!/usr/bin/env bash
set -euo pipefail

# Self-test of the moved-relay-order scenario: its option checks, its wave generator, the graph it
# installs, and its strict per-branch ordering verdict over synthetic ledgers. Runs without Docker
# or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'moved-relay-order self-test failed: %s\n' "$*" >&2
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

grep -Fq 'moved-relay-order' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits moved-relay-order'
expect_setup_rejection 'moved-relay-order needs three nodes' 'moved-relay-order requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario moved-relay-order --image fixture --nodes 1
expect_setup_rejection 'moved-relay-order takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario moved-relay-order --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'moved-relay-order names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario moved-relay-order --image fixture \
    --expect-failure order-broken,lost-records

# --- Scenario functions and fixture --------------------------------------------------------------

script_dir="${chaos_dir}"
artifact_dir="${tmp_dir}/artifacts"
run_id=run
scenario=moved-relay-order
mkdir -p "${artifact_dir}/results"
# shellcheck source=../moved-relay-order-scenario.sh
source "${chaos_dir}/moved-relay-order-scenario.sh"
case_dir="${artifact_dir}/moved-relay-order"
mkdir -p "${case_dir}"
epoch_ms() { printf '1000\n'; }

moved_relay_order_wave_records 0 "${moved_relay_order_per_branch}" | jq -c '.[]' >"${case_dir}/accepted.ndjson"
jq -e -s --argjson total "${moved_relay_order_total}" --argjson branches "${moved_relay_order_branches}" \
    --argjson per_branch "${moved_relay_order_per_branch}" '
    length == $total
    and (map(.event_id) | unique | length == $total)
    and all(group_by(.branch_name)[]; length == $per_branch and (map(.sequence) == [range($per_branch)]))
' "${case_dir}/accepted.ndjson" >/dev/null \
    || fail 'wave generator did not produce complete per-branch sequences'

graph="${chaos_dir}/fixtures/moved-relay-order.plexus"
grep -Fq "TOPIC '${moved_relay_order_input_topic}'" "${graph}" || fail 'graph omits the input topic'
grep -Fq "CREATE RELAY ${moved_relay_order_relay} " "${graph}" || fail 'graph omits the relay'
grep -Fq "CAPACITY 1" "${graph}" || fail 'graph relay must have CAPACITY 1'
grep -Fq "CREATE HTTP REQUEST EMITTER ${moved_relay_order_emitter}" "${graph}" || fail 'graph omits the emitter'
grep -Fq "MAX REQUESTS 1" "${graph}" || fail 'graph HTTP client must bound in-flight requests to 1'

# --- Verdict over synthetic ledgers --------------------------------------------------------------

cp "${case_dir}/accepted.ndjson" "${case_dir}/in-order.ndjson"
moved_relay_order_judge "${case_dir}" "${case_dir}/accepted.ndjson" "${case_dir}/in-order.ndjson" true
jq -e '.verdict == "pass" and (.symptoms | length == 0)' "${case_dir}/verdict.json" >/dev/null \
    || fail "in-order ledger did not pass: $(cat "${case_dir}/verdict.json")"

# Swap sequence 0 and sequence 1 of branch k0 (an overtaking after the move).
jq -c 'if .branch_name == "k0" and .sequence == 0 then .sequence = 1 | .event_id = "run-k0-s1"
       elif .branch_name == "k0" and .sequence == 1 then .sequence = 0 | .event_id = "run-k0-s0"
       else . end' "${case_dir}/accepted.ndjson" >"${case_dir}/reordered.ndjson"
moved_relay_order_judge "${case_dir}" "${case_dir}/accepted.ndjson" "${case_dir}/reordered.ndjson" true
jq -e '.verdict == "fail"
       and ([.symptoms[].name] == ["order-broken"])
       and (.symptoms[0].branches | length == 1)
       and (.symptoms[0].branches[0].branch == "k0")
       and (.symptoms[0].branches[0].first_inversion == {after: 1, sequence: 0})' "${case_dir}/verdict.json" >/dev/null \
    || fail "reordered ledger did not report order-broken for k0: $(cat "${case_dir}/verdict.json")"

# Move waited for the reader.
moved_relay_order_judge "${case_dir}" "${case_dir}/accepted.ndjson" "${case_dir}/in-order.ndjson" false
jq -e '.verdict == "fail" and ([.symptoms[].name] == ["move-waited-for-reader"])' "${case_dir}/verdict.json" >/dev/null \
    || fail "move-waited-for-reader was not reported: $(cat "${case_dir}/verdict.json")"

printf 'moved-relay-order self-test passed\n'
