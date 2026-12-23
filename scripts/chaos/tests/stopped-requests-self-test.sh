#!/usr/bin/env bash
set -euo pipefail

# Self-test of the stopped-requests scenario: its option checks, its record generator, how it reads a
# STOP's answer, when it holds the domain to be serving, its summary of the endpoint's answers, when
# a run exercised what it is for, and its verdict over synthetic ledgers. The client's posts mode has
# its own checks in paused-endpoint-self-test.sh. Every check runs without Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'stopped-requests self-test failed: %s\n' "$*" >&2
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

grep -Fq 'stopped-requests' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits stopped-requests'
expect_setup_rejection 'stopped-requests runs on one or three nodes' '--nodes must be 1 or 3' \
    "${chaos_dir}/run-baseline.sh" --scenario stopped-requests --image fixture --nodes 2
# One node passes the topology rule, so the next rule, the fault's, is the one that refuses.
expect_setup_rejection 'stopped-requests runs on one node and takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario stopped-requests --image fixture --nodes 1 --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'stopped-requests names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario stopped-requests --image fixture \
    --expect-failure failed-answers,lost-records

# --- The record generator ------------------------------------------------------------------------

jq -nc --arg run_id run --argjson count 6 -f "${chaos_dir}/fixtures/generate-stopped-requests.jq" \
    >"${tmp_dir}/records.ndjson"
jq -e -s 'map(.sequence) == [range(1; 7)]
          and map(.branch_name) == ["beta", "alpha", "beta", "alpha", "beta", "alpha"]
          and (map(.event_id) | unique | length) == 6
          and all(.[]; (.content | type == "string") and (.event_id | startswith("run-requests-")))' \
    "${tmp_dir}/records.ndjson" >/dev/null || fail 'the generator does not number its records on two branches'

# --- The scenario's own functions ----------------------------------------------------------------

# The scenario script sources its helpers; only its own functions are under test here.
artifact_dir="${tmp_dir}"
run_id=run
script_dir="${chaos_dir}"
node_hosts=(nervix-1 nervix-2 nervix-3)
mkdir -p "${artifact_dir}/results"
# shellcheck source=../stopped-requests-scenario.sh
source "${chaos_dir}/stopped-requests-scenario.sh"
case_dir="${tmp_dir}/stopped-requests"
mkdir -p "${case_dir}"

[[ "$(stopped_requests_targets)" == 'nervix-1:8080,nervix-2:8080,nervix-3:8080' ]] \
    || fail 'the client is not told to post to every node'

# A STOP is recorded with its times, its exit status and whether it reported that everything in
# motion finished; one that lists what it cut did not, and one that failed keeps its status. The time
# the domain began to stop is the one its answer names, to the millisecond.
epoch_ms() {
    local nanoseconds
    nanoseconds="$(date +%s%N)"
    printf '%d\n' "$((nanoseconds / 1000000))"
}
stopped_requests_cli() {
    cat "${tmp_dir}/cli.txt"
    return "$(<"${tmp_dir}/cli.exit")"
}
: >"${case_dir}/statements.ndjson"
waiting() {
    printf "STOP waits since %s under id 'stop-1': CANCEL 'stop-1' calls it off, ENFORCE 'stop-1' forces it through\n" "$1"
}
{
    waiting 2023-11-14T22:13:20.083696249+00:00
    printf "stopped domain 'chaos_requests': every message in motion finished\n"
} >"${tmp_dir}/cli.txt"
printf '0' >"${tmp_dir}/cli.exit"
stopped_requests_statement "${case_dir}" 1 STOP >/dev/null
{
    waiting 2023-11-14T22:13:21+00:00
    printf "stopped domain 'chaos_requests'; cut: node-1: ingestor 'source': steps and batches in hand (1)\n"
} >"${tmp_dir}/cli.txt"
stopped_requests_statement "${case_dir}" 2 STOP >/dev/null
stopped_requests_timed "${case_dir}" || fail 'a STOP whose answer names the time it began counted as untimed'
printf 'Error: the domain is stopping\n' >"${tmp_dir}/cli.txt"
printf '1' >"${tmp_dir}/cli.exit"
stopped_requests_statement "${case_dir}" 3 START >/dev/null
stopped_requests_statement "${case_dir}" 4 STOP >/dev/null
stopped_requests_timed "${case_dir}" || fail 'a STOP that failed owes no time of a stop'
jq -e -s 'map({statement, kind, stopping_ms, exit_code, finished}) == [
            {statement: 1, kind: "STOP", stopping_ms: 1700000000083, exit_code: 0, finished: true},
            {statement: 2, kind: "STOP", stopping_ms: 1700000001000, exit_code: 0, finished: false},
            {statement: 3, kind: "START", stopping_ms: null, exit_code: 1, finished: false},
            {statement: 4, kind: "STOP", stopping_ms: null, exit_code: 1, finished: false}]
          and all(.[]; .requested_ms <= .answered_ms and .duration_ms == .answered_ms - .requested_ms)' \
    "${case_dir}/statements.ndjson" >/dev/null || fail "a statement's answer is not read: $(cat "${case_dir}/statements.ndjson")"
printf "stopped domain 'chaos_requests': every message in motion finished\n" >"${tmp_dir}/cli.txt"
printf '0' >"${tmp_dir}/cli.exit"
stopped_requests_statement "${case_dir}" 5 STOP >/dev/null
! stopped_requests_timed "${case_dir}" || fail 'a STOP whose answer names no time of its beginning counted as timed'

# A request answered with an outcome object has that object's bytes as its body, and one without has
# an empty body unless BODY_BYTES says otherwise.
request() {
    jq -nc --argjson sequence "$1" --arg target "$2" --argjson started "$3" --argjson ended "$4" \
        --argjson status "$5" --argjson outcome "$6" --argjson body_bytes "${7:-0}" \
        '{kind: "post", sequence: $sequence, worker: 0, target: $target, started_ms: $started,
          at_ms: $ended, status: $status, retry_after: null,
          body_bytes: (if $outcome == null then $body_bytes else ($outcome | tojson | length) end),
          outcome: $outcome}'
}
completed='{"outcome":"completed"}'
failed='{"outcome":"processing_failed","cause":"rejected"}'
suspended='{"outcome":"not_admitted","cause":"suspended"}'
interrupted='{"outcome":"outcome_unknown","cause":"interrupted"}'

# The domain serves once every node completed a request posted since its start.
stopped_requests_read_ledger() {
    :
}
{
    request 1 nervix-1:8080 100 900 200 "${completed}"
    request 2 nervix-2:8080 1000 1900 200 "${completed}"
    request 3 nervix-3:8080 1000 1900 200 "${completed}"
    request 4 nervix-1:8080 1000 1100 404 null
} >"${case_dir}/requests.ndjson"
! stopped_requests_serving 1000 || fail 'a node that completed nothing since the start counted as serving'
stopped_requests_serving 100 || fail 'three nodes that each completed a request do not count as serving'
request 5 nervix-1:8080 1200 2100 200 "${completed}" >>"${case_dir}/requests.ndjson"
stopped_requests_serving 1000 || fail 'a node that completed a request after a refusal does not count as serving'

# A STOP follows a request that has just completed: neither one that completed longer ago nor one
# that was just refused counts, and the wait for one ends with its bound.
now_ms="$(epoch_ms)"
{
    request 1 nervix-1:8080 100 "$((now_ms - stopped_requests_completion_age_ms - 1000))" 200 "${completed}"
    request 2 nervix-2:8080 100 "$((now_ms + 60000))" 503 "${suspended}"
} >"${case_dir}/requests.ndjson"
! stopped_requests_just_completed || fail 'a request that completed long ago counted as just completed'
overall_deadline=$((SECONDS + 600))
(
    stopped_requests_serving_bound=1
    ! stopped_requests_await_completion
) || fail 'the wait for a completed request ended without one'
request 3 nervix-1:8080 100 "$((now_ms + 60000))" 200 "${completed}" >>"${case_dir}/requests.ndjson"
stopped_requests_just_completed || fail 'a request that has just completed is not seen'
stopped_requests_await_completion || fail 'the wait for a completed request did not end with one'

# --- The answers and whether the run exercised the stop -------------------------------------------

# A STOP that succeeded began to stop its domain 100 ms after it was requested.
statement() {
    jq -nc --argjson number "$1" --arg kind "$2" --argjson requested "$3" --argjson answered "$4" \
        --argjson exit_code "$5" --argjson finished "$6" \
        '{statement: $number, kind: $kind, requested_ms: $requested,
          stopping_ms: (if $kind == "STOP" and $exit_code == 0 then $requested + 100 else null end),
          answered_ms: $answered, duration_ms: ($answered - $requested), exit_code: $exit_code,
          finished: $finished}'
}
{
    request 1 nervix-1:8080 100 900 200 "${completed}"
    request 2 nervix-2:8080 1000 1900 200 "${completed}"
    request 3 nervix-3:8080 1000 1900 400 "${failed}"
    request 4 nervix-1:8080 1400 1900 503 "${interrupted}"
    request 5 nervix-1:8080 1490 1510 503 "${suspended}"
    request 6 nervix-2:8080 1950 1960 404 null
    request 7 nervix-3:8080 1950 1960 503 "${failed}"
    request 8 nervix-1:8080 1950 1960 null null
    request 9 nervix-1:8080 1950 1960 500 null
    request 10 nervix-1:8080 1950 1960 503 null
    request 11 nervix-1:8080 1300 1450 200 "${completed}"
    request 12 nervix-1:8080 1950 1960 503 null 4
    printf '{"kind":"posts_finished","worker":0,"posted":12}\n'
} >"${case_dir}/requests.ndjson"
# The domain begins to stop at 1500. Request 11 ended after the STOP was requested and before that, so
# the stop did not meet it. No ingestor served the route of request 10, whose 503 has no body, and
# the body of request 12 says nothing the endpoint could have said.
statement 1 STOP 1400 1920 0 true >"${case_dir}/statements.ndjson"
statement 2 START 1930 1940 0 false >>"${case_dir}/statements.ndjson"
stopped_requests_answers "${case_dir}"
jq -e '.requests == 12 and .completed == [1, 2, 11] and .refused == [5, 6, 10] and .failed == [3, 7]
       and .unknown == [4] and .unanswered == [8]
       and (.unexpected | map({sequence, status})) == [{sequence: 9, status: 500}, {sequence: 12, status: 503}]
       and .by_answer == {completed: 3, refused: 3, failed: 2, unknown: 1, unanswered: 1, unexpected: 2}
       and .stops == 1
       and .in_hand_at_stop == [{statement: 1, requests: 3, targets: 3,
                                 answered: {completed: 1, failed: 1, unknown: 1}}]
       and .stops_without_requests == []' \
    "${case_dir}/answers.json" >/dev/null || fail "the answers are not summarized: $(cat "${case_dir}/answers.json")"
stopped_requests_exercised "${case_dir}" || fail 'a run whose STOP met requests in hand did not count'
# Only refused requests span the second STOP, so it met nothing in hand.
statement 3 STOP 1855 1970 0 true >>"${case_dir}/statements.ndjson"
{
    request 5 nervix-1:8080 1490 1510 503 "${suspended}"
    request 2 nervix-2:8080 1000 1900 200 "${completed}"
    request 6 nervix-2:8080 1950 1960 404 null
} >"${case_dir}/requests.ndjson"
stopped_requests_answers "${case_dir}"
jq -e '.stops_without_requests == [3]' "${case_dir}/answers.json" >/dev/null \
    || fail 'a STOP that met no request in hand is not named'
! stopped_requests_exercised "${case_dir}" || fail 'a run with a STOP that met no request in hand counted'
# A STOP that failed is judged by its own symptom, not as a run that exercised nothing.
statement 1 STOP 1400 1920 1 false >"${case_dir}/statements.ndjson"
stopped_requests_answers "${case_dir}"
stopped_requests_exercised "${case_dir}" || fail 'a STOP that failed hid its symptom behind an injection failure'
: >"${case_dir}/statements.ndjson"
stopped_requests_answers "${case_dir}"
! stopped_requests_exercised "${case_dir}" || fail 'a run without a STOP counted'

# --- The verdict ---------------------------------------------------------------------------------

# Judges what OBSERVED holds of the completed requests' records, after the answers ANSWERS and the
# statements STATEMENTS, as the scenario does.
verdict() {
    local observed="$1"
    local answers="$2"
    local statements="$3"
    jq -nc --argjson answers "${answers}" '
        ($answers.completed | map({key: tostring, value: true}) | from_entries) as $completed
        | inputs | select($completed[.sequence | tostring] == true)' "${tmp_dir}/records.ndjson" >"${tmp_dir}/accepted.ndjson"
    printf '%s\n' "${answers}" >"${tmp_dir}/answers.json"
    printf '%s\n' "${statements}" >"${tmp_dir}/statements.ndjson"
    local status=0
    "${chaos_dir}/verify-strict-delivery.sh" --output "${observed}" --result "${tmp_dir}/delivery.json" \
        --source "requests=${tmp_dir}/accepted.ndjson" >"${tmp_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "the strict verdict could not judge ${observed}: $(cat "${tmp_dir}/delivery.txt")"
    jq -n --slurpfile delivery "${tmp_dir}/delivery.json" --slurpfile answers "${tmp_dir}/answers.json" \
        --slurpfile statements "${tmp_dir}/statements.ndjson" -f "${chaos_dir}/verify-stopped-requests.jq"
}
answers() {
    jq -nc --argjson completed "$1" --argjson failed "$2" --argjson unknown "$3" --argjson unanswered "$4" \
        --argjson unexpected "$5" \
        '{completed: $completed, failed: $failed, unknown: $unknown, unanswered: $unanswered,
          unexpected: $unexpected}'
}
stopped="$(statement 1 STOP 0 10 0 true; statement 2 START 20 30 0 false)"
all_completed="$(answers '[1,2,3,4,5,6]' '[]' '[]' '[]' '[]')"

verdict "${tmp_dir}/records.ndjson" "${all_completed}" "${stopped}" \
    | jq -e '.scenario == "stopped-requests" and .verdict == "pass" and .symptoms == []' >/dev/null \
    || fail 'every request completed and delivered exactly once did not pass'

# The defect: the stop ended the domain while two requests were being decoded, so their senders heard
# that processing failed and their records never arrived.
grep -v '"sequence":2,' "${tmp_dir}/records.ndjson" | grep -v '"sequence":3,' >"${tmp_dir}/cut.ndjson"
verdict "${tmp_dir}/cut.ndjson" "$(answers '[1,4,5,6]' '[2,3]' '[]' '[]' '[]')" "${stopped}" \
    | jq -e '.verdict == "fail"
        and .symptoms == [{name: "failed-answers", count: 2, sequences: [2, 3]}]' >/dev/null \
    || fail 'requests told that processing failed are not a symptom of their own'

verdict "${tmp_dir}/records.ndjson" "$(answers '[1,2,3,5,6]' '[4]' '[]' '[]' '[]')" "${stopped}" \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name)) == ["failed-answers", "unexpected-records"]' >/dev/null \
    || fail 'a record that arrived although its sender heard it failed is not unexpected'

grep -v '"sequence":4,' "${tmp_dir}/records.ndjson" | grep -v '"sequence":5,' | grep -v '"sequence":6,' \
    >"${tmp_dir}/uncertain.ndjson"
verdict "${tmp_dir}/uncertain.ndjson" \
    "$(answers '[1,2,3]' '[]' '[4]' '[5]' '[{"sequence":6,"status":500}]')" "${stopped}" \
    | jq -e '.verdict == "fail"
        and (.symptoms | map(.name)) == ["unknown-answers", "unanswered-requests", "unexpected-answers"]
        and .symptoms[2].statuses == [500]' >/dev/null \
    || fail 'an unknown outcome, a missing answer and an answer of another kind are not symptoms'

verdict "${tmp_dir}/cut.ndjson" "${all_completed}" "${stopped}" \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name)) == ["missing-records"]' >/dev/null \
    || fail 'a completed request whose record never arrived is not a missing record'

{ cat "${tmp_dir}/records.ndjson"; head -n 1 "${tmp_dir}/records.ndjson"; } >"${tmp_dir}/repeated.ndjson"
verdict "${tmp_dir}/repeated.ndjson" "${all_completed}" "${stopped}" \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name)) == ["duplicate-records"]' >/dev/null \
    || fail 'a record delivered twice is not a duplicate-records symptom'

verdict "${tmp_dir}/records.ndjson" "${all_completed}" \
    "$(statement 1 STOP 0 10 0 false; statement 2 START 20 30 1 false; statement 3 STOP 40 50 1 false)" \
    | jq -e '.verdict == "fail" and .symptoms == [
        {name: "statement-refused", statement: 2}, {name: "statement-refused", statement: 3},
        {name: "stop-reported-cut", statement: 1}]' >/dev/null \
    || fail 'a STOP that reported a cut and statements that failed are not symptoms'

printf 'stopped-requests self-test passed\n'
