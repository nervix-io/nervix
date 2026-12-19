#!/usr/bin/env bash
set -euo pipefail

# Self-test of the returning-branch scenario: its option checks, its record generator, the results it
# expects from the accepted records, and its strict verdict over synthetic ledgers. Every check runs
# without Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'returning-branch self-test failed: %s\n' "$*" >&2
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

grep -Fq 'returning-branch' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits returning-branch'
expect_setup_rejection 'returning-branch takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario returning-branch --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'returning-branch names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario returning-branch --image fixture \
    --expect-failure returning-row-lost,lost-records

# --- The record generator ------------------------------------------------------------------------

generate() {
    jq -nc --arg run_id run --arg step "$1" -f "${chaos_dir}/fixtures/generate-returning-branch.jq"
}
for step in acme beta gamma touch return completion; do
    generate "${step}" >"${tmp_dir}/${step}.ndjson"
done
jq -e -s 'map([.branch_name, .kind, .lifetime, .sequence, .value]) == [["acme", "reading", 1, 1, 1]]' \
    "${tmp_dir}/acme.ndjson" >/dev/null || fail 'the acme step does not start acme'
jq -e -s 'map([.branch_name, .kind, .lifetime, .sequence, .value]) == [["beta", "reading", 1, 1, 10]]' \
    "${tmp_dir}/beta.ndjson" >/dev/null || fail 'the beta step does not start beta after acme'
jq -e -s 'map([.branch_name, .kind]) == [["gamma", "reading"]]' "${tmp_dir}/gamma.ndjson" >/dev/null \
    || fail 'the gamma step does not bring a third branch'
jq -e -s 'map([.branch_name, .kind]) == [["beta", "touch"]]' "${tmp_dir}/touch.ndjson" >/dev/null \
    || fail 'the touch step does not keep beta active without a reading'
jq -e -s 'map([.branch_name, .kind, .lifetime, .sequence]) == [["acme", "reading", 2, 2]]
    and .[0].event_id == "run-returning-acme-2"' "${tmp_dir}/return.ndjson" >/dev/null \
    || fail 'the return step does not bring acme back in its second lifetime'
jq -e -s 'map(select(.branch_name == "acme") | .lifetime) == [2, 2, 2]
    and map(select(.branch_name == "beta") | .lifetime) == [1, 1]' \
    "${tmp_dir}/completion.ndjson" >/dev/null || fail 'the completion step does not continue both lifetimes'
cat "${tmp_dir}"/{acme,beta,gamma,touch,return,completion}.ndjson >"${tmp_dir}/accepted.ndjson"
jq -e -s 'map(.event_id) | unique | length == 10' "${tmp_dir}/accepted.ndjson" >/dev/null \
    || fail 'two records share an event id'

# --- The expected results ------------------------------------------------------------------------

jq -sc -f "${chaos_dir}/returning-branch-expected.jq" "${tmp_dir}/accepted.ndjson" >"${tmp_dir}/expected.ndjson"
jq -e -s '
    . == [
        {event_id: "run-returning-acme-4", branch_name: "acme", sequence: 4,
         content: "run-returning-acme-2", samples: 3, total: 9},
        {event_id: "run-returning-beta-4", branch_name: "beta", sequence: 4,
         content: "run-returning-beta-1", samples: 3, total: 60}]
' "${tmp_dir}/expected.ndjson" >/dev/null \
    || fail 'the expected results are not each lifetime three readings at a time, the touch and the ended windows left out'

# --- The verdict ---------------------------------------------------------------------------------

verdict() {
    local observed="$1"
    local status=0
    "${chaos_dir}/verify-ledger.sh" "${tmp_dir}/expected.ndjson" "${observed}" "${tmp_dir}/ledger.json" \
        >"${tmp_dir}/ledger.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "verify-ledger could not judge ${observed}: $(cat "${tmp_dir}/ledger.txt")"
    jq -sc --arg event_id run-returning-acme-2 \
        '{event_id: $event_id, kept: any(.[]; .content == $event_id)}' "${observed}" \
        >"${tmp_dir}/returning.json"
    jq -n --slurpfile totals "${tmp_dir}/ledger.json" --slurpfile returning "${tmp_dir}/returning.json" \
        -f "${chaos_dir}/verify-returning-branch.jq"
}

cp "${tmp_dir}/expected.ndjson" "${tmp_dir}/exact.ndjson"
verdict "${tmp_dir}/exact.ndjson" | jq -e '.verdict == "pass" and .symptoms == []' >/dev/null \
    || fail 'the exact ledger did not pass'

# A node that overwrote acme's saved reading continues acme's present branch from an empty window,
# so acme's first result holds its next three readings instead.
jq -c 'if .branch_name == "acme" then .event_id = "run-returning-acme-5" | .sequence = 5
    | .content = "run-returning-acme-3" | .total = 12 else . end' "${tmp_dir}/expected.ndjson" \
    >"${tmp_dir}/lost.ndjson"
verdict "${tmp_dir}/lost.ndjson" \
    | jq -e '.verdict == "fail"
        and .symptoms == [{name: "window-results"},
            {name: "returning-row-lost", event_id: "run-returning-acme-2"}]' >/dev/null \
    || fail 'a lost returning reading is not named by window-results and returning-row-lost'

{ cat "${tmp_dir}/expected.ndjson"; head -1 "${tmp_dir}/expected.ndjson"; } >"${tmp_dir}/duplicate.ndjson"
verdict "${tmp_dir}/duplicate.ndjson" \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name) == ["window-results"])' >/dev/null \
    || fail 'a result produced twice is not a window-results symptom'

jq -c 'if .branch_name == "beta" then .total += 1 else . end' "${tmp_dir}/expected.ndjson" \
    >"${tmp_dir}/changed.ndjson"
verdict "${tmp_dir}/changed.ndjson" \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name) == ["window-results"])' >/dev/null \
    || fail 'a result whose total differs from its readings is not a window-results symptom'

printf 'returning-branch self-test passed\n'
