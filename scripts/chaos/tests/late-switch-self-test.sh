#!/usr/bin/env bash
set -euo pipefail

# Self-test of the late-switch scenario: its option checks, its record generator, its answer
# summary, its overlap check, and its verdict over synthetic ledgers. Runs without Docker or a
# product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
cleanup() {
    rm -rf "${tmp_dir}"
}
trap cleanup EXIT

fail() {
    printf 'late-switch self-test failed: %s\n' "$*" >&2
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

grep -Fq 'late-switch' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits late-switch'
expect_setup_rejection 'late-switch requires three nodes' 'requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario late-switch --image fixture --nodes 1
expect_setup_rejection 'late-switch takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario late-switch --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'late-switch names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario late-switch --image fixture \
    --expect-failure branches-forgotten,lost-records

# --- The record generator ------------------------------------------------------------------------

jq -nc --arg run_id run --argjson count 4 -f "${chaos_dir}/fixtures/generate-late-switch.jq" \
    >"${tmp_dir}/input.ndjson"
jq -e -s 'map(.sequence) == [1, 2, 3, 4]
          and map(.branch_name) == ["late-1", "late-2", "late-3", "late-4"]
          and (map(.event_id) | unique | length) == 4
          and all(.[]; (.content | type == "string") and (.event_id | startswith("run-late-")))' \
    "${tmp_dir}/input.ndjson" >/dev/null || fail 'the generator does not produce distinct customers with unique sequences'

# --- Scenario helpers ----------------------------------------------------------------------------

artifact_dir="${tmp_dir}"
run_id=run
script_dir="${chaos_dir}"
mkdir -p "${artifact_dir}/results"
# shellcheck source=../late-switch-scenario.sh
source "${chaos_dir}/late-switch-scenario.sh"

case_dir="${tmp_dir}/case"
mkdir -p "${case_dir}"
cat >"${case_dir}/posts.ndjson" <<'EOF'
{"kind":"post","sequence":1,"worker":0,"target":"nervix-2:8080","started_ms":100,"at_ms":110,"status":202}
{"kind":"post","sequence":2,"worker":1,"target":"nervix-2:8080","started_ms":995,"at_ms":1020,"status":202}
{"kind":"post","sequence":3,"worker":2,"target":"nervix-2:8080","started_ms":1030,"at_ms":1040,"status":503}
{"kind":"post","sequence":4,"worker":3,"target":"nervix-2:8080","started_ms":1050,"at_ms":1060,"status":null}
EOF
cat >"${case_dir}/changes.ndjson" <<'EOF'
{"round":1,"partitions":8,"requested_ms":990,"answered_ms":1050,"duration_ms":60,"exit_code":0,"ended":true}
EOF
late_switch_summarize_answers "${case_dir}/posts.ndjson" "${case_dir}/answers.json"
jq -e '.posts == 4 and .taken == [1, 2] and .unavailable == [3] and .unanswered == [4] and .unexpected == []' \
    "${case_dir}/answers.json" >/dev/null || fail 'answers were not summarized cleanly'
late_switch_exercised "${case_dir}" || fail 'overlapping post during change was not detected'

# --- Verdict -------------------------------------------------------------------------------------

judge() {
    local delivered="$1"
    local repeat_answers="$2"
    local changes="$3"
    jq -c '.event_id += "-again"' "${tmp_dir}/input.ndjson" >"${tmp_dir}/repeats-in.ndjson"
    cat "${tmp_dir}/input.ndjson" "${tmp_dir}/repeats-in.ndjson" >"${tmp_dir}/all-in.ndjson"
    jq -nc --arg keep repeats --slurpfile delivered "${delivered}" \
        --slurpfile accepted "${tmp_dir}/all-in.ndjson" --slurpfile first "${tmp_dir}/input.ndjson" \
        -f "${chaos_dir}/repeated-payments.jq" >"${tmp_dir}/delivered-repeats.ndjson"
    jq -nc --arg keep rest --slurpfile delivered "${delivered}" \
        --slurpfile accepted "${tmp_dir}/all-in.ndjson" --slurpfile first "${tmp_dir}/input.ndjson" \
        -f "${chaos_dir}/repeated-payments.jq" >"${tmp_dir}/delivered-rest.ndjson"
    local status=0
    "${chaos_dir}/verify-strict-delivery.sh" --output "${tmp_dir}/delivered-rest.ndjson" \
        --result "${tmp_dir}/delivery.json" --source "http=${tmp_dir}/input.ndjson" \
        >"${tmp_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "strict delivery failed to judge: $(cat "${tmp_dir}/delivery.txt")"
    jq -n --argjson taken '[1,2,3,4]' '{taken: $taken, not_found: [], unavailable: [], unanswered: [], unexpected: []}' \
        >"${tmp_dir}/first-answers.json"
    printf '%s\n' "${repeat_answers}" >"${tmp_dir}/repeat-answers.json"
    printf '%s\n' "${changes}" >"${tmp_dir}/changes.ndjson"
    jq -n --slurpfile repeats "${tmp_dir}/delivered-repeats.ndjson" \
        --slurpfile delivery "${tmp_dir}/delivery.json" \
        --slurpfile answers "${tmp_dir}/first-answers.json" \
        --slurpfile repeat_answers "${tmp_dir}/repeat-answers.json" \
        --slurpfile changes "${tmp_dir}/changes.ndjson" \
        -f "${chaos_dir}/verify-late-switch.jq"
}

ok_answers='{"taken":[1,2,3,4],"not_found":[],"unavailable":[],"unanswered":[],"unexpected":[]}'
ok_change='{"round":1,"partitions":8,"requested_ms":0,"answered_ms":10,"duration_ms":10,"exit_code":0,"ended":true}'

judge "${tmp_dir}/input.ndjson" "${ok_answers}" "${ok_change}" \
    | jq -e '.scenario == "late-switch" and .verdict == "pass" and .symptoms == []' >/dev/null \
    || fail 'clean delivery did not pass'

{ cat "${tmp_dir}/input.ndjson"; head -n 1 "${tmp_dir}/input.ndjson" | jq -c '.event_id += "-again"'; } \
    >"${tmp_dir}/forgotten.ndjson"
judge "${tmp_dir}/forgotten.ndjson" "${ok_answers}" "${ok_change}" \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name)) == ["branches-forgotten"] and .symptoms[0].count == 1 and .symptoms[0].branches == ["late-1"]' >/dev/null \
    || fail 'a repeated payment that passed did not report branches-forgotten'

judge "${tmp_dir}/input.ndjson" "${ok_answers}" '{"round":1,"partitions":8,"requested_ms":0,"answered_ms":10,"duration_ms":10,"exit_code":0,"ended":false}' \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name)) == ["change-not-ended"]' >/dev/null \
    || fail 'an unended partition-count change did not report change-not-ended'

printf 'late-switch self-test passed\n'
