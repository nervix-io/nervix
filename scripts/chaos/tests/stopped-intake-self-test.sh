#!/usr/bin/env bash
set -euo pipefail

# Self-test of the stopped-intake scenario: its option checks, its fixture generator, and the verdict
# it combines from the strict delivery of its one source and the answer of its STOP, on an exact
# delivery and on one that lost every record the ingestor held when the stop arrived. The shared
# harness it uses has its own controls in correctness-harness-self-test.sh, and every other STOP answer
# in graceful-stop-self-test.sh. Every check runs without Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'stopped-intake self-test failed: %s\n' "$*" >&2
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

# Runs COMMAND..., which must exit STATUS.
expect_status() {
    local case_name="$1"
    local expected="$2"
    shift 2
    local status=0
    "$@" >"${tmp_dir}/status.out" 2>&1 || status=$?
    [[ "${status}" -eq "${expected}" ]] \
        || fail "${case_name} returned ${status}, expected ${expected}: $(cat "${tmp_dir}/status.out")"
}

# --- Options -------------------------------------------------------------------------------------

grep -Fq 'stopped-intake' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits stopped-intake'
expect_setup_rejection 'stopped-intake runs on one or three nodes' '--nodes must be 1 or 3' \
    "${chaos_dir}/run-baseline.sh" --scenario stopped-intake --image fixture --nodes 2
expect_setup_rejection 'stopped-intake takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario stopped-intake --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'stopped-intake names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario stopped-intake --image fixture --expect-failure missing-records,lost-records

# --- The fixture generator -----------------------------------------------------------------------

payload() {
    jq -nc --arg run_id run --argjson first "$1" --argjson count "$2" \
        -f "${chaos_dir}/fixtures/generate-stopped-intake.jq"
}
{ payload 0 8; payload 8 500; payload 508 8; } >"${tmp_dir}/payloads.ndjson"
jq -e -s '
    length == 3
    and (map(length) == [8, 500, 8])
    and ([.[][]] | map(.sequence) == [range(0; 516)])
    and ([.[][]] | map(.event_id) | unique | length == 516)
    and ([.[][]] | all(.branch_name == (if .sequence % 2 == 0 then "alpha" else "beta" end)))
    and ([.[][] | .content | length] | unique | length == 1)
    and ([.[][]] | all(.content | test("^[a-z0-9-]+$")))
' "${tmp_dir}/payloads.ndjson" >/dev/null \
    || fail 'the generator did not write one payload per call with distinct records whose contents cost the filter the same'

# --- The verdict ---------------------------------------------------------------------------------

jq -c '.[]' "${tmp_dir}/payloads.ndjson" >"${tmp_dir}/accepted.ndjson"
cp "${tmp_dir}/accepted.ndjson" "${tmp_dir}/output-exact.ndjson"
# What an image leaves that ends the domain under the payload in the ingestor's hands.
jq -c 'select(.sequence < 8 or .sequence >= 508)' "${tmp_dir}/accepted.ndjson" >"${tmp_dir}/output-lost.ndjson"

strict_verdict() {
    "${chaos_dir}/verify-strict-delivery.sh" --output "$1" --result "$2" \
        --source "intake=${tmp_dir}/accepted.ndjson" >/dev/null
}
strict_verdict "${tmp_dir}/output-exact.ndjson" "${tmp_dir}/strict-exact.json" \
    || fail 'the exact delivery did not pass the strict verdict'
expect_status 'the lost payload fails the strict verdict' 1 \
    strict_verdict "${tmp_dir}/output-lost.ndjson" "${tmp_dir}/strict-lost.json"

printf "stopped domain 'chaos_intake': every message in motion finished\n" >"${tmp_dir}/answer.txt"
stop_verdict() {
    "${chaos_dir}/verify-graceful-stop.sh" --delivery "$1" --stop-answer "${tmp_dir}/answer.txt" \
        --stop-exit 0 --domain chaos_intake --entity chaos_intake_source --entity chaos_intake_records \
        --entity chaos_intake_publisher --result "${tmp_dir}/stop.json"
}
expect_status 'an exact delivery behind a plain answer passes' 0 stop_verdict "${tmp_dir}/strict-exact.json"
expect_status 'a payload lost behind a plain answer fails' 1 stop_verdict "${tmp_dir}/strict-lost.json"
jq -e '[.symptoms[].name] == ["missing-records", "silent-cut"] and .symptoms[0].sources == [{source: "intake", count: 500}]' \
    "${tmp_dir}/stop.json" >/dev/null \
    || fail "the lost payload was not named: $(jq -c '.symptoms' "${tmp_dir}/stop.json")"

printf 'stopped-intake self-test passed\n'
