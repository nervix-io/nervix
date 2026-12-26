#!/usr/bin/env bash
set -euo pipefail

# Self-test of the stopped-retry scenario: its option checks, its record generator, which node gets
# which part, when it takes a round's record to be retrying in the emitter, how it reads a
# statement and the source's position, and its strict verdict over synthetic evidence. Every check
# runs without Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'stopped-retry self-test failed: %s\n' "$*" >&2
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

grep -Fq 'stopped-retry' <<<"$("${chaos_dir}/chaos.sh" list)" \
    || fail 'scenario list omits stopped-retry'
expect_setup_rejection 'stopped-retry runs on three nodes' 'stopped-retry requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario stopped-retry --image fixture --nodes 1
expect_setup_rejection 'stopped-retry takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario stopped-retry --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'stopped-retry names no symptom silent-cut' \
    "${chaos_dir}/run-baseline.sh" --scenario stopped-retry --image fixture \
    --expect-failure unconfirmed-stop-delivery,silent-cut

# --- The record generator ------------------------------------------------------------------------

generate() {
    jq -nc --arg run_id run --argjson first "$1" --argjson count "$2" \
        -f "${chaos_dir}/fixtures/generate-stopped-retry.jq"
}
generate 0 2 >"${tmp_dir}/accepted.ndjson"
generate 2 2 >>"${tmp_dir}/accepted.ndjson"
jq -e -s 'map(.sequence) == [range(0; 4)] and (map(.event_id) | unique | length) == 4
          and all(.[]; (.content | type == "string") and (.event_id | startswith("run-retry-")))' \
    "${tmp_dir}/accepted.ndjson" >/dev/null || fail 'the bursts of two rounds do not run on from each other'

# --- The scenario's own functions ----------------------------------------------------------------

artifact_dir="${tmp_dir}"
# shellcheck disable=SC2034
run_id=run
# shellcheck disable=SC2034
script_dir="${chaos_dir}"
# shellcheck disable=SC2034
scenario=stopped-retry
CHAOS_RETRY_DIR="${tmp_dir}/retry-state"
mkdir -p "${artifact_dir}/results" "${artifact_dir}/public" "${CHAOS_RETRY_DIR}"
# shellcheck source=../stopped-retry-scenario.sh
source "${chaos_dir}/stopped-retry-scenario.sh"
case_dir="${tmp_dir}/stopped-retry"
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
    stopped_retry_choose_nodes "${case_dir}" || return 1
    jq -c '[.leader, .source_node, .emitter_node]' "${case_dir}/nodes.json"
}
[[ "$(chosen node-2)" == '["node-2","node-1","node-3"]' ]] || fail 'node-2 leads and does not keep a node of its own'
[[ "$(chosen node-3)" == '["node-3","node-1","node-2"]' ]] || fail 'node-3 leads and does not keep a node of its own'
! (chosen none) >/dev/null 2>&1 || fail 'a cluster without a leader got its nodes'
leader=node-1
stopped_retry_choose_nodes "${case_dir}"

# Mode file and event counts.
stopped_retry_set_mode 503
[[ "$(<"${CHAOS_RETRY_DIR}/mode")" == 503 ]] || fail 'mode file was not set to 503'
[[ "$(stopped_retry_refusal_count)" -eq 0 ]] || fail 'empty events file did not report 0 refusals'
[[ "$(stopped_retry_delivered_count)" -eq 0 ]] || fail 'empty events file did not report 0 deliveries'
cat >"${CHAOS_RETRY_DIR}/events.ndjson" <<'EOF'
{"kind":"listening","port":8080,"at_ms":1}
{"kind":"refused","seq":1,"bytes":50,"at_ms":2}
{"kind":"refused","seq":2,"bytes":50,"at_ms":3}
{"kind":"delivered","count":1,"total_delivered":1,"event_ids":["run-retry-0"],"at_ms":4}
EOF
stopped_retry_destination_listening || fail 'listening event was not detected'
[[ "$(stopped_retry_refusal_count)" -eq 2 ]] || fail 'refusal count was not 2'
[[ "$(stopped_retry_delivered_count)" -eq 1 ]] || fail 'delivered count was not 1'

# Buffered and retrying check requires both refusal count and emitter buffered metric on emitter_node.
capture_metrics() {
    cp "${tmp_dir}/scrape-$1.txt" "${artifact_dir}/public/metrics-$1.txt"
}
buffered_series() {
    printf 'nervix_emitter_work_messages{domain="chaos_stop_retry",emitter="chaos_stop_retry_publisher",instance="0",state="buffered"} %s\n' "$1"
}
buffered_series 1 >"${tmp_dir}/scrape-nervix-3.txt"
stopped_retry_buffered_and_retrying "${case_dir}" 0 2 || fail 'buffered+retrying did not pass with 1 buffered and 2 refusals'
! stopped_retry_buffered_and_retrying "${case_dir}" 0 3 || fail 'buffered+retrying passed with too few refusals'
buffered_series 0 >"${tmp_dir}/scrape-nervix-3.txt"
! stopped_retry_buffered_and_retrying "${case_dir}" 0 2 || fail 'buffered+retrying passed with 0 buffered'

# Statement recording captures cut vs non-cut and refused exit codes.
stopped_retry_cli() {
    cat "${tmp_dir}/cli.txt"
    return "$(<"${tmp_dir}/cli.exit")"
}
answers() {
    printf '%s\n' "$1" >"${tmp_dir}/cli.txt"
    printf '%s' "$2" >"${tmp_dir}/cli.exit"
}
: >"${case_dir}/statements.ndjson"
stopped_retry_statement_seq=0
stopped_retry_refused=false
answers "stopped domain 'chaos_stop_retry'; cut: node-3: emitter 'chaos_stop_retry_publisher': an emitter's undelivered records (1)" 0
stopped_retry_statement "${case_dir}" STOP >/dev/null
[[ "${stopped_retry_refused}" == false ]] || fail 'an answered STOP counted as refused'
answers "stopped domain 'chaos_stop_retry': every message in motion finished" 0
stopped_retry_statement "${case_dir}" STOP >/dev/null
answers 'Error: refused' 1
stopped_retry_statement "${case_dir}" START >/dev/null
[[ "${stopped_retry_refused}" == true ]] || fail 'a refused START did not set stopped_retry_refused'
jq -e -s 'map({statement, kind, exit_code, cut}) == [
            {statement: 1, kind: "STOP", exit_code: 0, cut: true},
            {statement: 2, kind: "STOP", exit_code: 0, cut: false},
            {statement: 3, kind: "START", exit_code: 1, cut: false}]' \
    "${case_dir}/statements.ndjson" >/dev/null || fail 'statement answers were not recorded cleanly'

# --- The verdict ---------------------------------------------------------------------------------

delivery() {
    local status=0
    "${chaos_dir}/verify-strict-delivery.sh" --output "$1" --source "retry=${tmp_dir}/accepted.ndjson" \
        --result "${tmp_dir}/delivery.json" >"${tmp_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "the strict delivery verdict could not be reached: $(cat "${tmp_dir}/delivery.txt")"
}
verdict() {
    jq -n --slurpfile delivery "${tmp_dir}/delivery.json" --slurpfile statements "${tmp_dir}/statements.ndjson" \
        --slurpfile rounds "${tmp_dir}/rounds.ndjson" -f "${chaos_dir}/verify-stopped-retry.jq"
}
statement() {
    jq -nc --argjson statement "$1" --arg kind "$2" --argjson exit_code "$3" --argjson cut "$4" \
        '{statement: $statement, kind: $kind, exit_code: $exit_code, cut: $cut}'
}
round_rec() {
    jq -nc --argjson round "$1" --argjson end "$2" --argjson cut "$3" --argjson during "$4" \
        --argjson after_stop "$5" --argjson after_start "$6" \
        '{round: $round, end: $end, retry_stop_exit: 0, retry_stop_cut: $cut,
          delivered_during_stop: $during,
          after_retry_stop_committed: $after_stop, after_start_committed: $after_start}'
}
clean_run() {
    {
        statement 1 START 0 false
        statement 2 STOP 0 true
        statement 3 START 0 false
        statement 4 STOP 0 false
    } >"${tmp_dir}/statements.ndjson"
    {
        round_rec 0 2 true 0 null 2
        round_rec 1 4 true 0 2 4
    } >"${tmp_dir}/rounds.ndjson"
    delivery "${tmp_dir}/accepted.ndjson"
}
clean_run
verdict | jq -e '.scenario == "stopped-retry" and .verdict == "pass" and .symptoms == []' >/dev/null \
    || fail 'a clean run where STOP cut the held record and START delivered it once did not pass'

# The defect: STOP delivered the record during teardown without telling the source, reported nothing
# cut, and START delivered it again.
{
    round_rec 0 2 false 1 null 2
    round_rec 1 4 true 0 2 4
} >"${tmp_dir}/rounds.ndjson"
{ cat "${tmp_dir}/accepted.ndjson"; head -n 1 "${tmp_dir}/accepted.ndjson"; } >"${tmp_dir}/duplicated.ndjson"
delivery "${tmp_dir}/duplicated.ndjson"
verdict | jq -e '.verdict == "fail"
    and (.symptoms | map(.name) == ["unconfirmed-stop-delivery", "duplicate-records"])' >/dev/null \
    || fail 'the teardown delivery defect and duplicate record were not both named'

# Missing record is a symptom.
clean_run
head -n 3 "${tmp_dir}/accepted.ndjson" >"${tmp_dir}/short.ndjson"
delivery "${tmp_dir}/short.ndjson"
verdict | jq -e '.symptoms | map(.name) == ["missing-records"]' >/dev/null || fail 'a lost record is not a symptom'

# Unconfirmed position after START is a symptom.
clean_run
{
    round_rec 0 2 true 0 null 1
    round_rec 1 4 true 0 2 4
} >"${tmp_dir}/rounds.ndjson"
verdict | jq -e '.symptoms | map(.name) == ["unconfirmed-positions"]' >/dev/null || fail 'an unconfirmed post-START position is not a symptom'

# Refused statement is a symptom.
clean_run
statement 5 STOP 1 false >>"${tmp_dir}/statements.ndjson"
verdict | jq -e '.symptoms == [{name: "statement-refused", statement: 5}]' >/dev/null \
    || fail 'a refused statement is not a symptom'

printf 'stopped-retry self-test passed\n'
