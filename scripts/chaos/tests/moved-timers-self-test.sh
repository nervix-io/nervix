#!/usr/bin/env bash
set -euo pipefail

# Self-test of the moved-timers scenario: its option checks, its load generator against the graph it
# feeds, the results it expects from the accepted readings, its count of the windows that fell due
# during a move, and its strict verdict over synthetic ledgers. Every check runs without Docker or a
# product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'moved-timers self-test failed: %s\n' "$*" >&2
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

grep -Fq 'moved-timers' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits moved-timers'
expect_setup_rejection 'moved-timers runs on three nodes' 'moved-timers requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario moved-timers --image fixture --nodes 1
expect_setup_rejection 'moved-timers takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario moved-timers --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'moved-timers names no symptom readings-lost' \
    "${chaos_dir}/run-baseline.sh" --scenario moved-timers --image fixture \
    --expect-failure duplicate-records,readings-lost

# --- The load ------------------------------------------------------------------------------------

generate() {
    jq -nc --arg run_id run --argjson round "$1" --argjson payloads "$2" \
        -f "${chaos_dir}/fixtures/generate-moved-timers.jq"
}
generate 0 3 >"${tmp_dir}/round-0.ndjson"
generate 1 3 >"${tmp_dir}/round-1.ndjson"
jq -e -s '
    length == 3
    and all(.[]; map(.branch_name) | unique | length == 1)
    and (map(.[0].branch_name) == ["timer-0", "timer-1", "timer-2"])
    and all(.[]; map(.sequence) == [0, 1, 2])
' "${tmp_dir}/round-0.ndjson" >/dev/null || fail 'a payload is not three readings of a branch of its own'
jq -e -s '
    (map(.[0].branch_name) == ["timer-0", "timer-1", "timer-2"])
    and all(.[]; map(.sequence) == [3, 4, 5] and map(.value) == [4, 5, 6])
' "${tmp_dir}/round-1.ndjson" >/dev/null || fail 'a later round does not continue the branches of the first'
cat "${tmp_dir}/round-0.ndjson" "${tmp_dir}/round-1.ndjson" | jq -c '.[]' >"${tmp_dir}/accepted.ndjson"
jq -e -s 'length == 18 and (map(.event_id) | unique | length == 18)' "${tmp_dir}/accepted.ndjson" >/dev/null \
    || fail 'two readings share an event id'

# The scenario counts with the width its graph declares, and its rounds fit the parametrizer, so no
# branch is evicted with an open window. In a subshell, so that nothing it defines meets the checks
# around it.
(
    # shellcheck disable=SC2034
    script_dir="${chaos_dir}"
    # shellcheck disable=SC2034
    artifact_dir="${tmp_dir}/run"
    # shellcheck source=../moved-timers-scenario.sh
    source "${chaos_dir}/moved-timers-scenario.sh"
    graph="${chaos_dir}/fixtures/moved-timers.plexus"
    grep -Fxq "  WIDTH $((moved_timers_width_ms / 1000))s DURATION" "${graph}" \
        || fail "the graph does not declare the width of ${moved_timers_width_ms} ms the scenario counts with"
    limit="$(sed -En 's/^CREATE PARAMETRIZER .* MAX BRANCHES ([0-9]+) .*/\1/p' "${graph}")"
    [[ -n "${limit}" ]] && ((moved_timers_payloads <= limit)) \
        || fail "a round of ${moved_timers_payloads} branches does not fit the graph's limit of '${limit}'"
    ((moved_timers_flowing < moved_timers_payloads)) || fail 'a move would wait for results no round has'
) || exit 1

# --- The expected results ------------------------------------------------------------------------

jq -sc -f "${chaos_dir}/window-readings-expected.jq" "${tmp_dir}/accepted.ndjson" >"${tmp_dir}/expected.ndjson"
jq -e -s '
    length == 6
    and (map(select(.branch_name == "timer-1")) | map(.total) == [6, 15])
    and (map(select(.event_id == "run-timer-1-5")) == [
        {event_id: "run-timer-1-5", branch_name: "timer-1", sequence: 5, content: "run-timer-1-3",
         samples: 3, total: 15, readings: ["run-timer-1-3", "run-timer-1-4", "run-timer-1-5"]}])
' "${tmp_dir}/expected.ndjson" >/dev/null || fail 'the expected results are not one for each branch and round'

# --- What fell due during a move -----------------------------------------------------------------

printf '%s\n' 1000 2000 3000 >"${tmp_dir}/arrivals.txt"
printf '%s\n' \
    '{"round":0,"node":"node-2","refused":false,"started_ms":4500,"ended_ms":6000}' \
    '{"round":1,"node":"node-3","refused":false,"started_ms":6001,"ended_ms":9000}' >"${tmp_dir}/moves.ndjson"
jq -nc --slurpfile arrivals "${tmp_dir}/arrivals.txt" --slurpfile moves "${tmp_dir}/moves.ndjson" \
    --argjson width_ms 3000 -f "${chaos_dir}/moved-timers-due.jq" \
    | jq -e '. == [{round: 0, node: "node-2", refused: false, duration_ms: 1500, due: 2},
                   {round: 1, node: "node-3", refused: false, duration_ms: 2999, due: 0}]' >/dev/null \
    || fail 'the windows that fell due during a move are not those whose width ended in it'

# --- The verdict ---------------------------------------------------------------------------------

# The verdict over the OBSERVED results and the MOVES of a run.
verdict() {
    local observed="$1"
    local moves="$2"
    local status=0
    "${chaos_dir}/verify-strict-delivery.sh" --output "${observed}" --result "${tmp_dir}/delivery.json" \
        --source "results=${tmp_dir}/expected.ndjson" >"${tmp_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "the strict verdict could not judge ${observed}: $(cat "${tmp_dir}/delivery.txt")"
    jq -n --slurpfile delivery "${tmp_dir}/delivery.json" --slurpfile moves "${moves}" \
        -f "${chaos_dir}/verify-moved-timers.jq"
}
exact="${tmp_dir}/expected.ndjson"
made="${tmp_dir}/moves.ndjson"

verdict "${exact}" "${made}" | jq -e '. == {scenario: "moved-timers", verdict_file: "moved-timers/verdict.json",
    verdict: "pass", symptoms: []}' >/dev/null || fail 'an exact ledger did not pass'

# Both servers of the window send what fell due during the move.
{ cat "${exact}"; sed -n 2,3p "${exact}"; } >"${tmp_dir}/repeated.ndjson"
verdict "${tmp_dir}/repeated.ndjson" "${made}" | jq -e '
    .verdict == "fail"
    and .symptoms == [{name: "duplicate-records", sources: [{source: "results", count: 2}]}]
' >/dev/null || fail 'results that left twice are not duplicate-records'

# Neither of them sends it.
sed 2d "${exact}" >"${tmp_dir}/missing.ndjson"
verdict "${tmp_dir}/missing.ndjson" "${made}" \
    | jq -e '.symptoms == [{name: "missing-records", sources: [{source: "results", count: 1}]}]' >/dev/null \
    || fail 'a result that never left is not a missing-records symptom'

# The moved window counts the readings of the round before again.
jq -c 'if .event_id == "run-timer-1-5" then .samples = 6 | .total = 21 else . end' "${exact}" \
    >"${tmp_dir}/changed.ndjson"
verdict "${tmp_dir}/changed.ndjson" "${made}" \
    | jq -e '.symptoms == [{name: "changed-records", sources: [{source: "results", count: 1}]}]' >/dev/null \
    || fail 'a result of other readings is not a changed-records symptom'

# The moved window starts without the last reading of a branch.
jq -c 'if .event_id == "run-timer-1-5" then .event_id = "run-timer-1-4" else . end' "${exact}" \
    >"${tmp_dir}/partial.ndjson"
verdict "${tmp_dir}/partial.ndjson" "${made}" \
    | jq -e '.symptoms | map(.name) == ["missing-records", "unexpected-records"]' >/dev/null \
    || fail 'a result of only some readings is neither missing nor unexpected'

printf '%s\n' '{"round":4,"node":"node-2","refused":true,"started_ms":1,"ended_ms":2}' >"${tmp_dir}/refused.ndjson"
verdict "${exact}" "${tmp_dir}/refused.ndjson" \
    | jq -e '.verdict == "fail" and .symptoms == [{name: "moves-refused", count: 1, rounds: [4]}]' >/dev/null \
    || fail 'a refused move is not a symptom'

printf 'moved-timers self-test passed\n'
