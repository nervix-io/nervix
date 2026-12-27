#!/usr/bin/env bash
set -euo pipefail

# Self-test of the stopped-timers scenario: its option checks, its load generator against the graph
# it feeds, its node assignment, its STOP launch-time calculation, the results it expects from
# accepted readings, its count of windows that fell due during round STOPs, and its strict verdict
# over synthetic ledgers. Every check runs without Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'stopped-timers self-test failed: %s\n' "$*" >&2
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

grep -Fq 'stopped-timers' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits stopped-timers'
expect_setup_rejection 'stopped-timers runs on three nodes' 'stopped-timers requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario stopped-timers --image fixture --nodes 1
expect_setup_rejection 'stopped-timers takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario stopped-timers --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'stopped-timers names no symptom readings-lost' \
    "${chaos_dir}/run-baseline.sh" --scenario stopped-timers --image fixture \
    --expect-failure missing-records,readings-lost

# --- The load ------------------------------------------------------------------------------------

generate() {
    jq -nc --arg run_id run --argjson round "$1" --argjson payloads "$2" \
        -f "${chaos_dir}/fixtures/generate-stopped-timers.jq"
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

# --- Scenario functions and graph invariants -----------------------------------------------------

(
    artifact_dir="${tmp_dir}/run"
    # shellcheck disable=SC2034
    run_id=run
    # shellcheck disable=SC2034
    script_dir="${chaos_dir}"
    # shellcheck disable=SC2034
    scenario=stopped-timers
    mkdir -p "${artifact_dir}/results" "${artifact_dir}/public"
    # shellcheck source=../stopped-timers-scenario.sh
    source "${chaos_dir}/stopped-timers-scenario.sh"

    graph="${chaos_dir}/fixtures/stopped-timers.plexus"
    grep -Fxq "  WIDTH $((stopped_timers_width_ms / 1000))s DURATION" "${graph}" \
        || fail "the graph does not declare the width of ${stopped_timers_width_ms} ms the scenario counts with"
    limit="$(sed -En 's/^CREATE PARAMETRIZER .* MAX BRANCHES ([0-9]+) .*/\1/p' "${graph}")"
    [[ -n "${limit}" ]] && ((stopped_timers_payloads <= limit)) \
        || fail "a round of ${stopped_timers_payloads} branches does not fit the graph's limit of '${limit}'"

    case_dir="${artifact_dir}/stopped-timers"
    mkdir -p "${case_dir}"
    cli_command() { printf 'raft.current_leader: %s\n' "${leader}"; }
    chosen() {
        leader="$1"
        stopped_timers_choose_nodes "${case_dir}" || return 1
        jq -c '[.leader, .window_node, .quorum_node]' "${case_dir}/nodes.json"
    }
    [[ "$(chosen node-2)" == '["node-2","node-1","node-3"]' ]] \
        || fail 'node-2 leads without distinct window and quorum nodes'
    [[ "$(chosen node-3)" == '["node-3","node-1","node-2"]' ]] \
        || fail 'node-3 leads without distinct window and quorum nodes'
    ! (chosen none) >/dev/null 2>&1 || fail 'a cluster without a leader got its nodes'

    # Target STOP launch time: broker_ms + width_ms + ingest_lead_ms - baseline_stop_ms + gap_before_answer_ms + offset_ms.
    target="$(stopped_timers_target_stop_ms 10000 1000 0)"
    expected_gap=$((1000 * stopped_timers_gap_percent / 100))
    [[ "${target}" -eq $((10000 + stopped_timers_width_ms + stopped_timers_ingest_lead_ms - 1000 + expected_gap)) ]] \
        || fail "unexpected target STOP time: ${target}"
    shifted="$(stopped_timers_target_stop_ms 10000 1000 90)"
    [[ "${shifted}" -eq $((target + 90)) ]] || fail "offset did not shift target STOP time by 90 ms"

    # A clean STOP answer has no cut clause; a STOP answer with a cut clause must not count as finished.
    printf 'STOP waits since 2026-12-25T00:00:00Z under id '\''abc'\''\nstopped domain '\''%s'\'': every message in motion finished\n' \
        "${stopped_timers_domain}" >"${tmp_dir}/clean-answer.txt"
    stopped_timers_answer_finished "${tmp_dir}/clean-answer.txt" \
        || fail 'clean STOP answer was not recognized as finished'
    printf 'STOP waits since 2026-12-25T00:00:00Z under id '\''abc'\''\nstopped domain '\''%s'\'': every message in motion finished; cut because it cannot be saved yet: node-2: junction '\''timer_buffer'\'': batches a node holds that cannot move on (1)\n' \
        "${stopped_timers_domain}" >"${tmp_dir}/cut-answer.txt"
    ! stopped_timers_answer_finished "${tmp_dir}/cut-answer.txt" \
        || fail 'STOP answer with a cut clause was falsely recognized as finished'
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

# --- What fell due during round STOPs ------------------------------------------------------------

printf '%s\n' 1000 2000 3000 >"${tmp_dir}/arrivals.txt"
printf '%s\n' \
    '{"statement":1,"round":null,"kind":"STOP","requested_ms":8000,"answered_ms":9500,"exit_code":0,"finished":true}' \
    '{"statement":2,"round":null,"kind":"START","requested_ms":9500,"answered_ms":9600,"exit_code":0,"finished":false}' \
    '{"statement":3,"round":0,"kind":"STOP","requested_ms":8500,"answered_ms":10500,"exit_code":0,"finished":true}' \
    '{"statement":4,"round":0,"kind":"START","requested_ms":10500,"answered_ms":10600,"exit_code":0,"finished":false}' \
    '{"statement":5,"round":1,"kind":"STOP","requested_ms":12000,"answered_ms":13000,"exit_code":0,"finished":false}' \
    >"${tmp_dir}/statements.ndjson"
jq -nc --slurpfile arrivals "${tmp_dir}/arrivals.txt" --slurpfile statements "${tmp_dir}/statements.ndjson" \
    --argjson width_ms 8000 -f "${chaos_dir}/stopped-timers-due.jq" \
    | jq -e '. == [{round: 0, statement: 3, exit_code: 0, finished: true, duration_ms: 2000, due: 2},
                   {round: 1, statement: 5, exit_code: 0, finished: false, duration_ms: 1000, due: 0}]' >/dev/null \
    || fail 'the windows that fell due during round STOPs are not counted correctly'

# --- The verdict ---------------------------------------------------------------------------------

verdict() {
    local observed="$1"
    local statements="$2"
    local status=0
    "${chaos_dir}/verify-strict-delivery.sh" --output "${observed}" --result "${tmp_dir}/delivery.json" \
        --source "results=${tmp_dir}/expected.ndjson" >"${tmp_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "the strict verdict could not judge ${observed}: $(cat "${tmp_dir}/delivery.txt")"
    jq -n --slurpfile delivery "${tmp_dir}/delivery.json" --slurpfile statements "${statements}" \
        -f "${chaos_dir}/verify-stopped-timers.jq"
}
exact="${tmp_dir}/expected.ndjson"
clean_statements="${tmp_dir}/clean-statements.ndjson"
printf '%s\n' \
    '{"statement":1,"round":null,"kind":"STOP","exit_code":0,"finished":true}' \
    '{"statement":2,"round":null,"kind":"START","exit_code":0,"finished":false}' \
    '{"statement":3,"round":0,"kind":"STOP","exit_code":0,"finished":true}' \
    '{"statement":4,"round":0,"kind":"START","exit_code":0,"finished":false}' >"${clean_statements}"

verdict "${exact}" "${clean_statements}" | jq -e '. == {scenario: "stopped-timers", verdict_file: "stopped-timers/verdict.json",
    verdict: "pass", symptoms: []}' >/dev/null || fail 'an exact ledger with clean STOPs did not pass'

# The defect: a STOP cuts a result that fell due before teardown, and START never delivers it.
sed 2d "${exact}" >"${tmp_dir}/missing.ndjson"
printf '%s\n' \
    '{"statement":3,"round":0,"kind":"STOP","exit_code":0,"finished":false}' \
    '{"statement":4,"round":0,"kind":"START","exit_code":0,"finished":false}' >"${tmp_dir}/cut-statements.ndjson"
verdict "${tmp_dir}/missing.ndjson" "${tmp_dir}/cut-statements.ndjson" | jq -e '
    .verdict == "fail"
    and .symptoms == [{name: "stop-reported-cut", statement: 3},
                      {name: "missing-records", sources: [{source: "results", count: 1}]}]
' >/dev/null || fail 'a cut and lost result is not reported as stop-reported-cut and missing-records'

# Duplicate delivery after START.
{ cat "${exact}"; sed -n 2p "${exact}"; } >"${tmp_dir}/repeated.ndjson"
verdict "${tmp_dir}/repeated.ndjson" "${clean_statements}" | jq -e '
    .verdict == "fail"
    and .symptoms == [{name: "duplicate-records", sources: [{source: "results", count: 1}]}]
' >/dev/null || fail 'a result that left twice is not duplicate-records'

# Refused STOP or START.
printf '%s\n' \
    '{"statement":3,"round":0,"kind":"STOP","exit_code":1,"finished":false}' \
    '{"statement":4,"round":0,"kind":"START","exit_code":1,"finished":false}' >"${tmp_dir}/refused-statements.ndjson"
verdict "${exact}" "${tmp_dir}/refused-statements.ndjson" | jq -e '
    .verdict == "fail"
    and .symptoms == [{name: "statement-refused", statement: 3}, {name: "statement-refused", statement: 4}]
' >/dev/null || fail 'refused statements are not reported as statement-refused'

printf 'stopped-timers self-test passed\n'
