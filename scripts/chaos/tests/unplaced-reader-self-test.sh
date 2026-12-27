#!/usr/bin/env bash
set -euo pipefail

# Self-test of the unplaced-reader scenario: its option checks, its fixture generator and its
# strict verdict over synthetic ledgers. Every check runs without Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'unplaced-reader self-test failed: %s\n' "$*" >&2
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

grep -Fq 'unplaced-reader' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits unplaced-reader'
expect_setup_rejection 'unplaced-reader runs on three nodes' 'unplaced-reader requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario unplaced-reader --image fixture --nodes 1
expect_setup_rejection 'unplaced-reader takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario unplaced-reader --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'unplaced-reader names no symptom bogus-symptom' \
    "${chaos_dir}/run-baseline.sh" --scenario unplaced-reader --image fixture \
    --expect-failure missing-records,bogus-symptom

# --- Generator -----------------------------------------------------------------------------------

generate() {
    jq -nc --arg run_id run --arg source "$1" --arg phase "$2" \
        --argjson offset "$3" --argjson count "$4" \
        -f "${chaos_dir}/fixtures/generate-unplaced-reader.jq"
}
generate ack warmup 0 3 >"${tmp_dir}/ack-warmup.ndjson"
generate ack paused 3 4 >"${tmp_dir}/ack-paused.ndjson"
generate no-ack warmup 0 3 >"${tmp_dir}/no-ack-warmup.ndjson"
generate no-ack paused 3 4 >"${tmp_dir}/no-ack-paused.ndjson"

cat "${tmp_dir}/ack-warmup.ndjson" "${tmp_dir}/ack-paused.ndjson" >"${tmp_dir}/ack.ndjson"
cat "${tmp_dir}/no-ack-warmup.ndjson" "${tmp_dir}/no-ack-paused.ndjson" >"${tmp_dir}/no-ack.ndjson"
jq -e -s 'length == 7 and (map(.sequence) == [0, 1, 2, 3, 4, 5, 6]) and (map(.event_id) | unique | length == 7)' \
    "${tmp_dir}/ack.ndjson" >/dev/null || fail 'ack generator sequence or ids are wrong'
jq -e -s 'length == 7 and (map(.sequence) == [0, 1, 2, 3, 4, 5, 6]) and (map(.event_id) | unique | length == 7)' \
    "${tmp_dir}/no-ack.ndjson" >/dev/null || fail 'no_ack generator sequence or ids are wrong'

# --- Verdict -------------------------------------------------------------------------------------

verdict() {
    local observed="$1"
    local delivery="${tmp_dir}/delivery.json"
    local status=0
    "${chaos_dir}/verify-strict-delivery.sh" --output "${observed}" --result "${delivery}" \
        --source "ack=${tmp_dir}/ack.ndjson" --source "no-ack=${tmp_dir}/no-ack.ndjson" \
        >"${tmp_dir}/delivery.out" 2>&1 || status=$?
    ((status <= 1)) || fail "strict delivery failed with ${status}: $(cat "${tmp_dir}/delivery.out")"
    jq -n --slurpfile delivery "${delivery}" -f "${chaos_dir}/verify-unplaced-reader.jq"
}

cat "${tmp_dir}/ack.ndjson" "${tmp_dir}/no-ack.ndjson" >"${tmp_dir}/exact.ndjson"
verdict "${tmp_dir}/exact.ndjson" | jq -e '. == {
    scenario: "unplaced-reader",
    verdict_file: "unplaced-reader/verdict.json",
    verdict: "pass",
    symptoms: []
}' >/dev/null || fail 'exact ledger did not pass'

cat "${tmp_dir}/ack-warmup.ndjson" "${tmp_dir}/no-ack-warmup.ndjson" >"${tmp_dir}/missing.ndjson"
verdict "${tmp_dir}/missing.ndjson" | jq -e '
    .verdict == "fail"
    and ([.symptoms[].name] == ["missing-records"])
' >/dev/null || fail 'missing paused records did not report missing-records'

printf 'unplaced-reader self-test passed\n'
