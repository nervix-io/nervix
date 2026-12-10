#!/usr/bin/env bash
set -euo pipefail

# Self-test of the window-terminal scenario: its option checks, its burst generator, the results it
# expects from the accepted readings, and its strict verdict over synthetic ledgers and
# negative-outcome comparisons. Every check runs without Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'window-terminal self-test failed: %s\n' "$*" >&2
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

grep -Fq 'window-terminal' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits window-terminal'
expect_setup_rejection 'window-terminal runs on three nodes' 'window-terminal requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario window-terminal --image fixture --nodes 1
expect_setup_rejection 'window-terminal takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario window-terminal --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'window-terminal names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario window-terminal --image fixture \
    --expect-failure window-results,lost-records

# --- The burst generator -------------------------------------------------------------------------

generate() {
    jq -nc --arg run_id run --arg source "$1" --argjson first "$2" --argjson count "$3" \
        -f "${chaos_dir}/fixtures/generate-window-terminal.jq"
}
generate ack 0 4 >"${tmp_dir}/ack-0.ndjson"
generate ack 4 3 >"${tmp_dir}/ack-1.ndjson"
generate no_ack 0 4 >"${tmp_dir}/no_ack-0.ndjson"
jq -e -s '
    length == 8
    and (map(.branch_name) == ["ack-a", "ack-b", "ack-a", "ack-b", "ack-a", "ack-b", "ack-a", "ack-b"])
    and (map(.sequence) == [0, 0, 1, 1, 2, 2, 3, 3])
    and (map(select(.branch_name == "ack-a")) | .[0:3] | map(.value) | add == 0)
    and (map(.value) | .[6:] == [4, 4])
' "${tmp_dir}/ack-0.ndjson" >/dev/null \
    || fail 'the first acknowledged burst does not alternate its branches or open with a zero-sum window'
jq -e -s 'map(.sequence) == [4, 4, 5, 5, 6, 6] and all(.value == .sequence + 1)' \
    "${tmp_dir}/ack-1.ndjson" >/dev/null || fail 'a later burst does not continue the sequences'
jq -e -s 'all(.value == .sequence + 1) and all(.branch_name | startswith("no_ack-"))' \
    "${tmp_dir}/no_ack-0.ndjson" >/dev/null \
    || fail 'the source without acknowledgements holds a zero-sum window'
jq -e -s 'map(.event_id) | unique | length == 22' \
    <(cat "${tmp_dir}/ack-0.ndjson" "${tmp_dir}/ack-1.ndjson" "${tmp_dir}/no_ack-0.ndjson") >/dev/null \
    || fail 'two readings share an event id'

# --- The expected results ------------------------------------------------------------------------

jq -sc -f "${chaos_dir}/window-terminal-expected.jq" "${tmp_dir}/ack-0.ndjson" "${tmp_dir}/ack-1.ndjson" \
    >"${tmp_dir}/expected.ndjson"
jq -e -s '
    length == 4
    and (map(select(.branch_name == "ack-a")) == [
        {event_id: "run-terminal-ack-a-2", branch_name: "ack-a", sequence: 2,
         content: "run-terminal-ack-a-0", samples: 3, total: 0},
        {event_id: "run-terminal-ack-a-5", branch_name: "ack-a", sequence: 5,
         content: "run-terminal-ack-a-3", samples: 3, total: 15}])
' "${tmp_dir}/expected.ndjson" >/dev/null \
    || fail 'the expected results are not each branch three readings at a time, the incomplete window left out'

# --- The verdict ---------------------------------------------------------------------------------

clean_outcomes='{"negative_acknowledgements":0,"emitter_failures":0}'
verdict() {
    local observed="$1"
    local outcomes="$2"
    local status=0
    "${chaos_dir}/verify-ledger.sh" "${tmp_dir}/expected.ndjson" "${observed}" "${tmp_dir}/ledger.json" \
        >"${tmp_dir}/ledger.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "verify-ledger could not judge ${observed}: $(cat "${tmp_dir}/ledger.txt")"
    printf '%s\n' "${outcomes}" >"${tmp_dir}/outcomes.json"
    jq -n --slurpfile totals "${tmp_dir}/ledger.json" \
        --slurpfile outcomes "${tmp_dir}/outcomes.json" \
        -f "${chaos_dir}/verify-window-terminal.jq"
}

cp "${tmp_dir}/expected.ndjson" "${tmp_dir}/exact.ndjson"
verdict "${tmp_dir}/exact.ndjson" "${clean_outcomes}" | jq -e '.verdict == "pass" and .symptoms == []' \
    >/dev/null || fail 'the exact ledger without negative outcomes did not pass'

{ cat "${tmp_dir}/expected.ndjson"; head -1 "${tmp_dir}/expected.ndjson"; } >"${tmp_dir}/duplicate.ndjson"
verdict "${tmp_dir}/duplicate.ndjson" "${clean_outcomes}" \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name) == ["window-results"])' >/dev/null \
    || fail 'a result counted twice is not a window-results symptom'

jq -c 'if .event_id == "run-terminal-ack-b-5" then .total += 1 else . end' "${tmp_dir}/expected.ndjson" \
    >"${tmp_dir}/changed.ndjson"
verdict "${tmp_dir}/changed.ndjson" "${clean_outcomes}" \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name) == ["window-results"])' >/dev/null \
    || fail 'a result whose total differs from its readings is not a window-results symptom'

verdict "${tmp_dir}/exact.ndjson" '{"negative_acknowledgements":2,"emitter_failures":1}' \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name) == ["negative-acknowledgements", "emitter-failures"])' \
    >/dev/null || fail 'negative outcomes before the restart are not symptoms'

printf 'window-terminal self-test passed\n'
