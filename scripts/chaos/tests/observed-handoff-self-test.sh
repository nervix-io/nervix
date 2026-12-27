#!/usr/bin/env bash
set -euo pipefail

# Self-test of the observed-handoff scenario: its option checks, its record generator, the
# transaction it makes, when a run exercised what it is for, and its strict verdict over synthetic
# ledgers and change records. Every check runs without Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'observed-handoff self-test failed: %s\n' "$*" >&2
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

grep -Fq 'observed-handoff' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits observed-handoff'
expect_setup_rejection 'observed-handoff moves units between nodes' 'observed-handoff requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario observed-handoff --image fixture --nodes 1
expect_setup_rejection 'observed-handoff takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario observed-handoff --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'observed-handoff names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario observed-handoff --image fixture \
    --expect-failure records-stalled,lost-records

# --- The record generator ------------------------------------------------------------------------

for burst in 0 1; do
    jq -nc --arg run_id run --argjson burst "${burst}" --argjson partitions 32 \
        -f "${chaos_dir}/fixtures/generate-observed-handoff.jq" >"${tmp_dir}/burst-${burst}.ndjson"
done
jq -e -s 'map(.partition) == [range(32)]' "${tmp_dir}/burst-0.ndjson" >/dev/null \
    || fail 'a burst does not hold one record for every partition'
jq -e -s 'all(.record.sequence == 1) and (map(.record.branch_name) | unique | length == 32)' \
    "${tmp_dir}/burst-1.ndjson" >/dev/null || fail 'a burst does not number its records or repeats a branch'
jq -c '.record' "${tmp_dir}/burst-0.ndjson" "${tmp_dir}/burst-1.ndjson" >"${tmp_dir}/accepted.ndjson"
jq -e -s 'map(.event_id) | unique | length == 64' "${tmp_dir}/accepted.ndjson" >/dev/null \
    || fail 'two records share an event id'

# --- The change ----------------------------------------------------------------------------------

# The scenario script sources its helpers; only its own functions are under test here.
artifact_dir="${tmp_dir}"
run_id=run
script_dir="${chaos_dir}"
mkdir -p "${artifact_dir}/results"
# shellcheck source=../observed-handoff-scenario.sh
source "${chaos_dir}/observed-handoff-scenario.sh"
transaction="$(observed_handoff_transaction 2)"
[[ "${transaction}" == BEGIN\;* && "${transaction}" == *COMMIT\; ]] \
    || fail 'the change is not one transaction'
grep -Fq "ALTER KAFKA CLIENT observed_source SET CONFIG { 'client.id' = 'observed-reader-2' };" <<<"${transaction}" \
    || fail 'the change does not set the client of the reader'
grep -Fq 'INSTANCES PER PARTITION' <<<"${transaction}" \
    || fail 'the change creates nothing that runs with the relay partitions'

change_record() {
    jq -nc --argjson change "$1" --arg answer "$2" --argjson committed "$3" --argjson relocations "$4" \
        --argjson observed "$5" --argjson delivered "$6" \
        '{change: $change, from: "node-2", answer: $answer, committed: $committed,
          planned_relocations: $relocations, observed_again: $observed, delivered: $delivered, elapsed_ms: 1}'
}
exercised() {
    mkdir -p "${tmp_dir}/case"
    printf '%s\n' "$@" >"${tmp_dir}/case/changes.ndjson"
    observed_handoff_exercised "${tmp_dir}/case"
}
exercised "$(change_record 1 succeeded true 64 true true)" || fail 'a change that moved every unit did not count'
exercised "$(change_record 1 failed true 64 true false)" || fail 'a committed change that failed did not count'
! exercised "$(change_record 1 succeeded true 0 true true)" || fail 'a change that moved nothing counted'
! exercised "$(change_record 1 succeeded true 64 false true)" \
    || fail 'a change after which the leader never observed the topic again counted'
! exercised "$(change_record 1 failed false 0 false true)" || fail 'a refused change counted'

# --- The verdict ---------------------------------------------------------------------------------

verdict() {
    local observed="$1"
    shift
    printf '%s\n' "$@" >"${tmp_dir}/changes.ndjson"
    local status=0
    "${chaos_dir}/verify-strict-delivery.sh" --output "${observed}" --result "${tmp_dir}/delivery.json" \
        --source "reader=${tmp_dir}/accepted.ndjson" >"${tmp_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "the strict verdict could not judge ${observed}: $(cat "${tmp_dir}/delivery.txt")"
    jq -n --slurpfile delivery "${tmp_dir}/delivery.json" --slurpfile changes "${tmp_dir}/changes.ndjson" \
        -f "${chaos_dir}/verify-observed-handoff.jq"
}
healthy="$(change_record 1 succeeded true 64 true true)"

verdict "${tmp_dir}/accepted.ndjson" "${healthy}" "$(change_record 2 succeeded true 64 true true)" \
    | jq -e '.verdict == "pass" and .symptoms == []' >/dev/null || fail 'the exact ledger did not pass'

# The defect: the committed transaction answers with a failure, and the moved reader never resumes.
head -n 32 "${tmp_dir}/accepted.ndjson" >"${tmp_dir}/stalled.ndjson"
verdict "${tmp_dir}/stalled.ndjson" "$(change_record 1 failed true 64 true false)" \
    | jq -e '.verdict == "fail"
        and (.symptoms | map([.name, .change])) == [["change-reported-failed", 1], ["records-stalled", 1],
            ["missing-records", null]]' >/dev/null \
    || fail 'a stalled reader is not named by its failed change, its stall and its missing records'

{ cat "${tmp_dir}/accepted.ndjson"; head -n 1 "${tmp_dir}/accepted.ndjson"; } >"${tmp_dir}/repeated.ndjson"
verdict "${tmp_dir}/repeated.ndjson" "${healthy}" \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name)) == ["duplicate-records"]' >/dev/null \
    || fail 'a record delivered twice is not a duplicate-records symptom'

verdict "${tmp_dir}/accepted.ndjson" "$(change_record 1 failed true 64 true true)" \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name)) == ["change-reported-failed"]' >/dev/null \
    || fail 'a committed change reported as failed is not a symptom of its own'

verdict "${tmp_dir}/accepted.ndjson" "${healthy}" "$(change_record 2 failed false 0 false true)" \
    | jq -e '.verdict == "pass"' >/dev/null || fail 'a change refused before its commit is a symptom'

printf 'observed-handoff self-test passed\n'
