#!/usr/bin/env bash
set -euo pipefail

# Self-test of the stopped-confirmations scenario: its option checks, its record generator, which
# node gets which part, when it takes a round's records to rest in the emitter, how it reads a
# statement and the source's position, when a round ends the run, and its strict verdict over
# synthetic evidence. Every check runs without Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'stopped-confirmations self-test failed: %s\n' "$*" >&2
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

grep -Fq 'stopped-confirmations' <<<"$("${chaos_dir}/chaos.sh" list)" \
    || fail 'scenario list omits stopped-confirmations'
expect_setup_rejection 'stopped-confirmations runs on three nodes' 'stopped-confirmations requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario stopped-confirmations --image fixture --nodes 1
expect_setup_rejection 'stopped-confirmations takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario stopped-confirmations --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'stopped-confirmations names no symptom silent-cut' \
    "${chaos_dir}/run-baseline.sh" --scenario stopped-confirmations --image fixture \
    --expect-failure unconfirmed-positions,silent-cut

# --- The record generator ------------------------------------------------------------------------

generate() {
    jq -nc --arg run_id run --argjson first "$1" --argjson count "$2" \
        -f "${chaos_dir}/fixtures/generate-stopped-confirmations.jq"
}
generate 0 3 >"${tmp_dir}/accepted.ndjson"
generate 3 3 >>"${tmp_dir}/accepted.ndjson"
jq -e -s 'map(.sequence) == [range(0; 6)] and (map(.event_id) | unique | length) == 6
          and all(.[]; (.content | type == "string") and (.event_id | startswith("run-confirm-")))' \
    "${tmp_dir}/accepted.ndjson" >/dev/null || fail 'the bursts of two rounds do not run on from each other'

# --- The scenario's own functions ----------------------------------------------------------------

# The scenario script sources its helpers; only its own functions are under test here.
artifact_dir="${tmp_dir}"
# shellcheck disable=SC2034
run_id=run
# shellcheck disable=SC2034
script_dir="${chaos_dir}"
# shellcheck disable=SC2034
scenario=stopped-confirmations
mkdir -p "${artifact_dir}/results" "${artifact_dir}/public"
# shellcheck source=../stopped-confirmations-scenario.sh
source "${chaos_dir}/stopped-confirmations-scenario.sh"
case_dir="${tmp_dir}/stopped-confirmations"
mkdir -p "${case_dir}"
phase() { :; }
epoch_ms() {
    local nanoseconds
    nanoseconds="$(date +%s%N)"
    printf '%d\n' "$((nanoseconds / 1000000))"
}

# The leader runs nothing of the domain, and the emitter's node is another one than the source's.
cli_command() { printf 'raft.current_leader: %s\n' "${leader}"; }
chosen() {
    leader="$1"
    stopped_confirmations_choose_nodes "${case_dir}" || return 1
    jq -c '[.leader, .source_node, .emitter_node]' "${case_dir}/nodes.json"
}
[[ "$(chosen node-2)" == '["node-2","node-1","node-3"]' ]] || fail 'node-2 leads and does not keep a node of its own'
[[ "$(chosen node-3)" == '["node-3","node-1","node-2"]' ]] || fail 'node-3 leads and does not keep a node of its own'
! (chosen none) >/dev/null 2>&1 || fail 'a cluster without a leader got its nodes'
leader=node-1
stopped_confirmations_choose_nodes "${case_dir}"

# Records rest once the source's own node has sent on everything its topic holds and the emitter's own
# node holds as many as the source still waits for. What another node counts proves nothing.
capture_metrics() {
    cp "${tmp_dir}/scrape-$1.txt" "${artifact_dir}/public/metrics-$1.txt"
}
sent_series() {
    printf 'nervix_messages_total{direction="sent",domain="chaos_confirm",instance="0",partition="-",peer="chaos_confirm_records",peer_kind="RELAY",relay="chaos_confirm_records",target="chaos_confirm_source",target_kind="INGESTOR"} %s\n' "$1"
    printf 'nervix_messages_total{direction="received",domain="chaos_confirm",instance="0",partition="-",peer="-",peer_kind="-",relay="-",target="chaos_confirm_source",target_kind="INGESTOR"} 900\n'
}
buffered_series() {
    printf 'nervix_emitter_work_messages{domain="chaos_confirm",emitter="chaos_confirm_publisher",instance="0",state="buffered"} %s\n' "$1"
    printf 'nervix_emitter_work_messages{domain="chaos_confirm",emitter="chaos_confirm_publisher",instance="0",state="in_flight"} 900\n'
}
at_rest() {
    stopped_confirmations_at_rest "${case_dir}" 1
}
printf '{"at_ms":1,"end":24,"committed":12}\n' >"${case_dir}/round-1-before.json"
sent_series 24 >"${tmp_dir}/scrape-nervix-2.txt"
buffered_series 12 >"${tmp_dir}/scrape-nervix-3.txt"
at_rest || fail 'the records a source waits for rest in the emitter and are not seen there'
buffered_series 11 >"${tmp_dir}/scrape-nervix-3.txt"
! at_rest || fail 'a record short of the burst counts as at rest'
buffered_series 24 >"${tmp_dir}/scrape-nervix-3.txt"
! at_rest || fail 'more records than the source waits for count as at rest'
printf '# nothing here yet\n' >"${tmp_dir}/scrape-nervix-3.txt"
! at_rest || fail 'an emitter that has not started counts as holding the records'
buffered_series 12 >"${tmp_dir}/scrape-nervix-3.txt"
sent_series 23 >"${tmp_dir}/scrape-nervix-2.txt"
! at_rest || fail 'a payload the source has not sent on counts as at rest'
# A source that committed nothing waits for everything its topic holds, records it read twice included.
printf '{"at_ms":1,"end":24,"committed":null}\n' >"${case_dir}/round-1-before.json"
sent_series 36 >"${tmp_dir}/scrape-nervix-2.txt"
buffered_series 24 >"${tmp_dir}/scrape-nervix-3.txt"
at_rest || fail 'the records of a source that committed nothing are not seen at rest'
jq -e -s 'length == 6 and (map(.at_rest) == [true, false, false, false, false, true]) and .[5].waiting == 24' \
    "${case_dir}/rest.ndjson" >/dev/null || fail 'the observations of resting records are not kept'

# The position is what the topic holds and what the group committed, null while it committed nothing.
topic_end_offset() { printf '24\n'; }
burst_load_committed() { printf '%s\n' "${committed_offset}"; }
committed_offset=20
stopped_confirmations_position "${tmp_dir}/position.json"
jq -e '.end == 24 and .committed == 20' "${tmp_dir}/position.json" >/dev/null || fail 'a committed position is not read'
committed_offset=-1
stopped_confirmations_position "${tmp_dir}/position.json"
jq -e '.end == 24 and .committed == null' "${tmp_dir}/position.json" >/dev/null \
    || fail 'a group that committed nothing is not read as such'

# A statement is recorded with its times, its exit status and whether it reported that everything in
# motion finished; one that lists what it cut did not, and one that failed keeps its status and fails.
stopped_confirmations_cli() {
    cat "${tmp_dir}/cli.txt"
    return "$(<"${tmp_dir}/cli.exit")"
}
answers() {
    printf '%s\n' "$1" >"${tmp_dir}/cli.txt"
    printf '%s' "$2" >"${tmp_dir}/cli.exit"
}
: >"${case_dir}/statements.ndjson"
answers "stopped domain 'chaos_confirm': every message in motion finished" 0
stopped_confirmations_statement "${case_dir}" 2 STOP >/dev/null
[[ "${stopped_confirmations_refused}" == false ]] || fail 'an answered STOP counts as refused'
answers "stopped domain 'chaos_confirm'; cut: node-3: emitter 'chaos_confirm_publisher': waiting to be sent again (12)" 0
stopped_confirmations_statement "${case_dir}" 4 STOP >/dev/null
[[ "${stopped_confirmations_refused}" == false ]] || fail 'a STOP that cut records counts as refused'
answers 'Error: the domain is stopping' 1
stopped_confirmations_statement "${case_dir}" 5 START >/dev/null
[[ "${stopped_confirmations_refused}" == true ]] || fail 'a refused START counts as answered'
jq -e -s 'map({statement, kind, exit_code, finished}) == [
            {statement: 2, kind: "STOP", exit_code: 0, finished: true},
            {statement: 4, kind: "STOP", exit_code: 0, finished: false},
            {statement: 5, kind: "START", exit_code: 1, finished: false}]
          and all(.[]; .requested_ms <= .answered_ms and .duration_ms == .answered_ms - .requested_ms)' \
    "${case_dir}/statements.ndjson" >/dev/null || fail "a statement's answer is not read: $(cat "${case_dir}/statements.ndjson")"

# A round makes a START and a STOP. One that is refused ends the rounds, and a refused STOP leaves no
# position, because the source may still confirm. Records that do not come to rest end the run.
stopped_confirmations_produce() { :; }
stopped_confirmations_at_rest() { :; }
wait_for() {
    shift 2
    "$@"
}
round_of() {
    stopped_confirmations_refused=false
    : >"${case_dir}/statements.ndjson"
    : >"${case_dir}/positions.ndjson"
    stopped_confirmations_round "${case_dir}" "$1" >/dev/null
}
made() {
    jq -e -s --argjson made "$1" 'map([.statement, .kind]) == $made' "${case_dir}/statements.ndjson" >/dev/null
}
committed_offset=24
answers "stopped domain 'chaos_confirm': every message in motion finished" 0
round_of 0
made '[[1, "START"], [2, "STOP"]]' || fail 'the first round is not a START and a STOP'
[[ "${stopped_confirmations_refused}" == false ]] || fail 'a round whose statements were answered ends the rounds'
jq -e -s 'map({statement, end, committed}) == [{statement: 2, end: 24, committed: 24}]' \
    "${case_dir}/positions.ndjson" >/dev/null || fail 'the position after a STOP is not kept with its statement'
round_of 3
made '[[7, "START"], [8, "STOP"]]' || fail 'the statements of a later round do not run on from the earlier ones'
# The records' wait stands between the two statements, so it can have the STOP refused, or fail.
stopped_confirmations_at_rest() { answers 'Error: refused' 1; }
round_of 0
made '[[1, "START"], [2, "STOP"]]' || fail 'a refused STOP is not recorded'
[[ "${stopped_confirmations_refused}" == true ]] || fail 'a refused STOP does not end the rounds'
[[ ! -s "${case_dir}/positions.ndjson" ]] || fail 'a refused STOP left a position'
round_of 0
made '[[1, "START"]]' || fail 'a round went on after its START was refused'
[[ "${stopped_confirmations_refused}" == true ]] || fail 'a refused START does not end the rounds'
answers "starting domain 'chaos_confirm'" 0
stopped_confirmations_at_rest() { return 1; }
# A run stops at a failed step because the shell does, which it only does outside a condition.
round_of 0 2>"${tmp_dir}/unrested.txt" &
status=0
wait "$!" || status=$?
((status != 0)) || fail 'a round whose records never came to rest did not end the run'
grep -Fq 'did not come to rest' "${tmp_dir}/unrested.txt" || fail 'records that never came to rest are not named'
made '[[1, "START"]]' || fail 'a round whose records never came to rest made its STOP'

# --- The verdict ---------------------------------------------------------------------------------

delivery() {
    local status=0
    "${chaos_dir}/verify-strict-delivery.sh" --output "$1" --source "confirm=${tmp_dir}/accepted.ndjson" \
        --result "${tmp_dir}/delivery.json" >"${tmp_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "the strict delivery verdict could not be reached: $(cat "${tmp_dir}/delivery.txt")"
}
verdict() {
    jq -n --slurpfile delivery "${tmp_dir}/delivery.json" --slurpfile statements "${tmp_dir}/statements.ndjson" \
        --slurpfile positions "${tmp_dir}/positions.ndjson" -f "${chaos_dir}/verify-stopped-confirmations.jq"
}
statement() {
    jq -nc --argjson statement "$1" --arg kind "$2" --argjson exit_code "$3" --argjson finished "$4" \
        '{statement: $statement, kind: $kind, exit_code: $exit_code, finished: $finished}'
}
position() {
    jq -nc --argjson statement "$1" --argjson end "$2" --argjson committed "$3" \
        '{statement: $statement, end: $end, committed: $committed}'
}
clean_run() {
    {
        statement 1 START 0 false
        statement 2 STOP 0 true
        statement 3 START 0 false
        statement 4 STOP 0 true
    } >"${tmp_dir}/statements.ndjson"
    {
        position 2 3 3
        position 4 6 6
    } >"${tmp_dir}/positions.ndjson"
    delivery "${tmp_dir}/accepted.ndjson"
}
clean_run
verdict | jq -e '.scenario == "stopped-confirmations" and .verdict == "pass" and .symptoms == []' >/dev/null \
    || fail 'a run that delivered and confirmed everything once did not pass'

# The defect: the source confirmed nothing before the first STOP answered and read its records again.
{
    position 2 3 null
    position 4 6 5
} >"${tmp_dir}/positions.ndjson"
{ cat "${tmp_dir}/accepted.ndjson"; head -n 3 "${tmp_dir}/accepted.ndjson"; } >"${tmp_dir}/duplicated.ndjson"
delivery "${tmp_dir}/duplicated.ndjson"
verdict | jq -e '.verdict == "fail"
    and .symptoms[0] == {name: "unconfirmed-positions", count: 4, statements: [2, 4]}
    and (.symptoms | map(.name) == ["unconfirmed-positions", "duplicate-records"])' >/dev/null \
    || fail 'positions a STOP left unconfirmed and the records read again are not named'

clean_run
head -n 5 "${tmp_dir}/accepted.ndjson" >"${tmp_dir}/short.ndjson"
delivery "${tmp_dir}/short.ndjson"
verdict | jq -e '.symptoms | map(.name) == ["missing-records"]' >/dev/null || fail 'a lost record is not a symptom'

clean_run
statement 4 STOP 0 false >>"${tmp_dir}/statements.ndjson"
verdict | jq -e '.symptoms == [{name: "stop-reported-cut", statement: 4}]' >/dev/null \
    || fail 'a STOP that reported a cut is not a symptom'

# A refused START never says that everything in motion finished, and a refused STOP owes no such answer.
clean_run
{
    statement 5 START 1 false
    statement 6 STOP 1 false
} >>"${tmp_dir}/statements.ndjson"
verdict | jq -e '.symptoms == [{name: "statement-refused", statement: 5}, {name: "statement-refused", statement: 6}]' \
    >/dev/null || fail 'a refused statement is not a symptom of its own'

printf 'stopped-confirmations self-test passed\n'
