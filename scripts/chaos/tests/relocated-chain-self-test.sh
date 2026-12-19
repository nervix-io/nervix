#!/usr/bin/env bash
set -euo pipefail

# Self-test of the relocated-chain scenario: its option checks, its burst generator, the results it
# expects from the accepted readings, the readings it names as lost, and its strict verdict over
# synthetic ledgers and negative-outcome comparisons. Every check runs without Docker or a product
# image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'relocated-chain self-test failed: %s\n' "$*" >&2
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

grep -Fq 'relocated-chain' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits relocated-chain'
expect_setup_rejection 'relocated-chain runs on three nodes' 'relocated-chain requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario relocated-chain --image fixture --nodes 1
expect_setup_rejection 'relocated-chain takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario relocated-chain --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'relocated-chain names no symptom window-results' \
    "${chaos_dir}/run-baseline.sh" --scenario relocated-chain --image fixture \
    --expect-failure chain-readings-lost,window-results

# --- The burst generator -------------------------------------------------------------------------

generate() {
    jq -nc --arg run_id run --arg source "$1" --argjson first "$2" --argjson count "$3" \
        --argjson branches '["a", "b"]' \
        -f "${chaos_dir}/fixtures/generate-relocated-chain.jq"
}
generate ack 0 4 >"${tmp_dir}/ack.ndjson"
generate no_ack 0 4 >"${tmp_dir}/no_ack-0.ndjson"
generate no_ack 4 4 >"${tmp_dir}/no_ack-1.ndjson"
jq -e -s '
    map(.branch_name) == ["ack-a", "ack-b", "ack-a", "ack-b", "ack-a", "ack-b", "ack-a", "ack-b"]
    and map(.sequence) == [0, 0, 1, 1, 2, 2, 3, 3]
    and all(.value == .sequence + 1)
' "${tmp_dir}/ack.ndjson" >/dev/null || fail 'a burst does not alternate its branches in sequence order'
jq -e -s 'map(.sequence) == [4, 4, 5, 5, 6, 6, 7, 7]' "${tmp_dir}/no_ack-1.ndjson" >/dev/null \
    || fail 'a later burst does not continue the sequences'
cat "${tmp_dir}/ack.ndjson" "${tmp_dir}/no_ack-0.ndjson" "${tmp_dir}/no_ack-1.ndjson" \
    >"${tmp_dir}/accepted.ndjson"
jq -e -s 'map(.event_id) | unique | length == 24' "${tmp_dir}/accepted.ndjson" >/dev/null \
    || fail 'two readings share an event id'

# --- The expected results ------------------------------------------------------------------------

# The results a window produces when it counts exactly the readings of STDIN.
results() {
    jq -sc -f "${chaos_dir}/relocated-chain-expected.jq"
}
results <"${tmp_dir}/accepted.ndjson" >"${tmp_dir}/expected.ndjson"
jq -e -s '
    length == 6
    and (map(select(.branch_name == "ack-a")) == [
        {event_id: "run-chain-ack-a-2", branch_name: "ack-a", sequence: 2,
         content: "run-chain-ack-a-0", samples: 3, total: 6,
         readings: ["run-chain-ack-a-0", "run-chain-ack-a-1", "run-chain-ack-a-2"]}])
    and (map(select(.branch_name == "no_ack-b") | .total) == [6, 15])
' "${tmp_dir}/expected.ndjson" >/dev/null \
    || fail 'the expected results are not each branch three readings at a time, the incomplete window left out'

# --- The verdict ---------------------------------------------------------------------------------

clean_outcomes='{"negative_acknowledgements":0,"emitter_failures":0}'
: >"${tmp_dir}/refused.ndjson"
# The ledger and the lost readings of one window's OBSERVED results, as LABEL.
judge_window() {
    local label="$1"
    local observed="$2"
    local status=0
    "${chaos_dir}/verify-ledger.sh" "${tmp_dir}/expected.ndjson" "${observed}" "${tmp_dir}/${label}-ledger.json" \
        >"${tmp_dir}/ledger.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "verify-ledger could not judge ${observed}: $(cat "${tmp_dir}/ledger.txt")"
    jq -nc --slurpfile accepted "${tmp_dir}/accepted.ndjson" --slurpfile totals "${observed}" \
        -f "${chaos_dir}/relocated-chain-lost.jq" >"${tmp_dir}/${label}-lost.json"
}
# The verdict over the CHAIN window's results, the DIRECT window's and the negative OUTCOMES.
verdict() {
    judge_window chain "$1"
    judge_window direct "$2"
    printf '%s\n' "$3" >"${tmp_dir}/outcomes.json"
    jq -n --slurpfile chain "${tmp_dir}/chain-ledger.json" --slurpfile direct "${tmp_dir}/direct-ledger.json" \
        --slurpfile chain_lost "${tmp_dir}/chain-lost.json" --slurpfile direct_lost "${tmp_dir}/direct-lost.json" \
        --slurpfile refused "${tmp_dir}/refused.ndjson" --slurpfile outcomes "${tmp_dir}/outcomes.json" -f "${chaos_dir}/verify-relocated-chain.jq"
}
exact="${tmp_dir}/expected.ndjson"

verdict "${exact}" "${exact}" "${clean_outcomes}" | jq -e '.verdict == "pass" and .symptoms == []' >/dev/null \
    || fail 'exact ledgers without negative outcomes did not pass'

# The moved window starts without two readings its former owner took in late.
jq -c 'select(.event_id != "run-chain-no_ack-a-3" and .event_id != "run-chain-no_ack-a-4")' \
    "${tmp_dir}/accepted.ndjson" | results >"${tmp_dir}/lossy.ndjson"
verdict "${tmp_dir}/lossy.ndjson" "${exact}" "${clean_outcomes}" | jq -e '
    .verdict == "fail"
    and (.symptoms | map(.name) == ["chain-readings-lost", "chain-results"])
    and .symptoms[0].count == 2
    and .symptoms[0].readings == ["run-chain-no_ack-a-3", "run-chain-no_ack-a-4"]
' >/dev/null || fail 'readings the chain window passed over are not named as lost'
verdict "${exact}" "${tmp_dir}/lossy.ndjson" "${clean_outcomes}" \
    | jq -e '.symptoms | map(.name) == ["direct-readings-lost", "direct-results"]' >/dev/null \
    || fail 'readings the direct window passed over are not named as lost'

# A branch whose last readings no result counted yet may still hold them in its open window.
jq -c 'select(.event_id != "run-chain-no_ack-a-5")' "${exact}" >"${tmp_dir}/short.ndjson"
verdict "${tmp_dir}/short.ndjson" "${exact}" "${clean_outcomes}" \
    | jq -e '.symptoms | map(.name) == ["chain-results"]' >/dev/null \
    || fail 'a missing last result names its readings as lost'

{ cat "${exact}"; head -1 "${exact}"; } >"${tmp_dir}/duplicate.ndjson"
verdict "${tmp_dir}/duplicate.ndjson" "${exact}" "${clean_outcomes}" \
    | jq -e '.symptoms | map(.name) == ["chain-results"]' >/dev/null \
    || fail 'a result produced twice is not a chain-results symptom'

: >"${tmp_dir}/none.ndjson"
verdict "${exact}" "${tmp_dir}/none.ndjson" "${clean_outcomes}" \
    | jq -e '.symptoms | map(.name) == ["direct-results"]' >/dev/null \
    || fail 'a window without any result is not a direct-results symptom'

verdict "${exact}" "${exact}" '{"negative_acknowledgements":2,"emitter_failures":1}' \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name) == ["negative-acknowledgements", "emitter-failures"])' \
    >/dev/null || fail 'negative outcomes are not symptoms'

printf '%s\n' '{"step":"relocate-0-direct","nodes":"WINDOW PROCESSOR direct_window"}' >"${tmp_dir}/refused.ndjson"
verdict "${exact}" "${exact}" "${clean_outcomes}" | jq -e '
    .verdict == "fail"
    and .symptoms == [{name: "moves-refused", count: 1, moves: ["relocate-0-direct"]}]
' >/dev/null || fail 'a refused move is not a symptom'

printf 'relocated-chain self-test passed\n'
