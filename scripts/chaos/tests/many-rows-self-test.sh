#!/usr/bin/env bash
set -euo pipefail

# Self-test of the many-rows scenario: its option checks, its record generator and how small its rows
# are, the graph it installs and where each part runs, how it reads what each source handed on, when
# the output counts as settled, and its strict verdict over synthetic ledgers. Every check runs
# without Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'many-rows self-test failed: %s\n' "$*" >&2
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

grep -Fq 'many-rows' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits many-rows'
expect_setup_rejection 'many-rows needs a server on each side of a small one' 'many-rows requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario many-rows --image fixture --nodes 1
expect_setup_rejection 'many-rows takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario many-rows --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'many-rows names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario many-rows --image fixture \
    --expect-failure missing-records,lost-records

# --- The scenario's own functions ----------------------------------------------------------------

# The scenario script sources its helpers; only its own functions are under test here.
artifact_dir="${tmp_dir}"
script_dir="${chaos_dir}"
mkdir -p "${artifact_dir}/results" "${artifact_dir}/fixtures"
# shellcheck source=../many-rows-scenario.sh
source "${chaos_dir}/many-rows-scenario.sh"

# --- The baseline load ---------------------------------------------------------------------------

# The baseline load sends one record a second until its fixture ends, and a run whose load has stopped
# is not judged. So the fixture has to outlast the longest wait for the output, with two minutes for
# what comes before and after it.
load_records="$("${chaos_dir}/run-baseline.sh" --scenario many-rows --help \
    | sed -n '/^  --records N/,/^  --artifacts/s/.*(default: \([0-9]*\)).*/\1/p')"
((load_records >= many_rows_settle_bound + 120)) \
    || fail "the baseline load ends after ${load_records:-no} records, too early for a wait of ${many_rows_settle_bound} seconds"

# --- The bursts ----------------------------------------------------------------------------------

((many_rows_records > many_rows_describable)) \
    || fail "the small server can describe ${many_rows_describable} rows at once, so a burst of ${many_rows_records} exercises nothing"
# A row holds its four values and the offsets of three texts. All rows of a burst together stay below
# the limits on the batch itself: the size its source collects, and a sixth of the delivery memory.
last_event_id="u-$((many_rows_records - 1))"
burst_bytes=$(((${#last_event_id} + 1 + 1 + 8 + 3 * 4) * many_rows_records))
collected_bytes=$((10 * 1024 * 1024))
[[ "$(grep -c 'MAX BATCH SIZE 10MiB' "${chaos_dir}/fixtures/many-rows.plexus")" == 2 ]] \
    || fail 'the two sources do not collect the size this check expects'
((burst_bytes < collected_bytes && burst_bytes < many_rows_most_memory / 6)) \
    || fail "a burst takes ${burst_bytes} bytes, so the batch itself is too large before its description is"

# The generator is checked, and the ledgers below are judged, over a burst of two and a half payloads.
many_rows_records=2500
for source in "${many_rows_sources[@]}"; do
    many_rows_fixture "${source}"
    jq -e -s --arg source "${source:0:1}" '
        map(length) == [1000, 1000, 500]
        and (add | map(.sequence)) == [range(2500)]
        and all(add[]; .event_id == "\($source)-\(.sequence)" and .branch_name == $source and .content == "r")' \
        "${artifact_dir}/fixtures/many-rows-${source}.ndjson" >/dev/null \
        || fail "the ${source} burst does not hold its records in payloads of 1,000"
    jq -c '.[]' "${artifact_dir}/fixtures/many-rows-${source}.ndjson" >"${tmp_dir}/accepted-${source}.ndjson"
done
cat "${tmp_dir}/accepted-acked.ndjson" "${tmp_dir}/accepted-unacked.ndjson" >"${tmp_dir}/accepted.ndjson"

# --- The graph and its placement ------------------------------------------------------------------

grep -Fq 'NERVIX_NODE_MEMORY_LIMIT: 1GiB' "${chaos_dir}/compose.small-node.yaml" \
    || fail 'the deployment does not make node-3 small'
# One space between any two words, so the paths read the same however the graph is laid out.
graph_words="$(tr -s '[:space:]' ' ' <"${chaos_dir}/fixtures/many-rows.plexus")"
planned_node() {
    many_rows_plan | awk -v kind="$1" -v name="$2" '$1 == kind && $2 == name { print $3 }'
}
for path in unacked:many_rows_from_small acked:many_rows_to_small; do
    source="${path%%:*}"
    relay="${path#*:}"
    grep -Eq "INGESTOR many_rows_${source} [^;]* TO ${relay} INHERIT ALL UNPARAMETRIZED FLUSH EACH" <<<"${graph_words}" \
        || fail "the ${source} source does not collect its burst for ${relay}"
    grep -Fq "EMITTER ${relay}_writer FROM ${relay} ATTACHED" <<<"${graph_words}" \
        || fail "no emitter reads ${relay}"
    source_node="$(planned_node INGESTOR "many_rows_${source}")"
    relay_node="$(planned_node RELAY "${relay}")"
    [[ -n "${source_node}" && -n "${relay_node}" && "${source_node}" != "${relay_node}" ]] \
        || fail "the ${source} source does not send its batch to another server"
    [[ "$(planned_node EMITTER "${relay}_writer")" == "${relay_node}" ]] \
        || fail "the emitter of ${relay} does not run beside it"
done
[[ "$(planned_node INGESTOR many_rows_unacked)" == node-3 && "$(planned_node RELAY many_rows_to_small)" == node-3 ]] \
    || fail 'the small server does not hand on one batch and take the other'

case_dir="${tmp_dir}/case"
mkdir -p "${case_dir}"
# A cluster status that reports every part on its planned node, and the ingestors by their unit.
planned_status() {
    many_rows_plan | awk '{
        unit = ($1 == "INGESTOR") ? " unit=instance:0" : ""
        printf "- domain=chaos_many_rows kind=%s name=%s%s owner=%s\n", tolower($1), $2, unit, $3
    }'
}
cli_command() { printf '%s\n' "${status_answer}"; }
status_answer="$(planned_status)"
planned_graph_placed chaos_many_rows many_rows_plan "${case_dir}" || fail 'a graph on its planned nodes does not count as placed'
status_answer="$(planned_status | sed '/name=many_rows_to_small owner=/s/node-3/node-2/')"
! planned_graph_placed chaos_many_rows many_rows_plan "${case_dir}" || fail 'a relay on another node counts as placed'
status_answer="$(planned_status | grep -v 'name=many_rows_acked ')"
! planned_graph_placed chaos_many_rows many_rows_plan "${case_dir}" || fail 'a graph without one of its sources counts as placed'
unset -f cli_command

# --- What each source handed on --------------------------------------------------------------------

mkdir -p "${tmp_dir}/metrics"
sent() {
    printf 'nervix_%s_total{domain="%s",target_kind="INGESTOR",target="many_rows_%s",direction="%s",relay="r"} %s\n' "$@"
}
{
    sent messages chaos_many_rows unacked sent 260000
    sent batches chaos_many_rows unacked sent 1
    sent batches chaos_many_rows unacked received 260
    sent messages chaos_baseline unacked sent 7
} >"${tmp_dir}/metrics/metrics-nervix-3.txt"
: >"${tmp_dir}/metrics/metrics-nervix-1.txt"
handed_on="$(many_rows_handed_on "${tmp_dir}/metrics")"
jq -e '. == {acked: {records: 0, batches: 0}, unacked: {records: 260000, batches: 1}}' <<<"${handed_on}" >/dev/null \
    || fail "what the sources handed on is misread as ${handed_on}"
! many_rows_too_long "${handed_on}" || fail 'a source that handed nothing on counts as exercised'
{
    sent messages chaos_many_rows acked sent 260000
    sent batches chaos_many_rows acked sent 1
} >"${tmp_dir}/metrics/metrics-nervix-2.txt"
many_rows_too_long "$(many_rows_handed_on "${tmp_dir}/metrics")" \
    || fail 'one batch of all 260,000 records of each source does not count as exercised'
! many_rows_too_long '{"acked": {"records": 260000, "batches": 2}, "unacked": {"records": 260000, "batches": 1}}' \
    || fail 'a source whose batches a server can describe at once counts as exercised'
! many_rows_too_long '{}' || fail 'no reading at all counts as exercised'

# --- When the output has settled -------------------------------------------------------------------

topic_end_offset() { printf '%s\n' "${settled_end}"; }
epoch_ms() { printf '1000\n'; }
sleep() { :; }
# Observes the output ends given in turn, and reports whether the last observation settled it.
settled_after() {
    many_rows_settled_ends=()
    : >"${case_dir}/settle.ndjson"
    local settled_end
    local settled=1
    for settled_end in "$@"; do
        settled=0
        many_rows_settled "${case_dir}" || settled=1
    done
    return "${settled}"
}
settled_after 5000 5000 5000 || fail 'a complete output that stands still has not settled'
jq -e -s 'length == 3 and all(.[]; .output_end == 5000)' "${case_dir}/settle.ndjson" >/dev/null \
    || fail 'the observations of the output are not kept'
! settled_after 5000 5000 || fail 'two observations settle the output'
! settled_after 4999 4999 4999 || fail 'an output with a record missing has settled'
! settled_after 5000 5000 5001 || fail 'an output that still grows has settled'
unset -f topic_end_offset epoch_ms sleep

# --- The verdict ---------------------------------------------------------------------------------

# A snapshot in which the acknowledged source was told of COUNT failed records.
negative_outcomes() {
    jq -n --argjson count "$1" '
        {domain: "chaos_many_rows", metrics: [],
         ingestors: {many_rows_acked: {ack_failed: {value: $count, series: 1}},
                     many_rows_unacked: {ack_failed: {value: 0, series: 1}}},
         emitters: {many_rows_from_small_writer: {records_failed: {value: 0, series: 1}},
                    many_rows_to_small_writer: {records_failed: {value: 0, series: 1}}}}'
}
negative_outcomes 0 >"${tmp_dir}/negative-before.json"
verdict() {
    local observed="$1"
    local negative="$2"
    negative_outcomes "${negative}" >"${tmp_dir}/negative-after.json"
    local status=0
    "${chaos_dir}/verify-strict-delivery.sh" --output "${observed}" --result "${tmp_dir}/delivery.json" \
        --source "acked=${tmp_dir}/accepted-acked.ndjson" --source "unacked=${tmp_dir}/accepted-unacked.ndjson" \
        --negative-outcomes "${tmp_dir}/negative-before.json" "${tmp_dir}/negative-after.json" \
        >"${tmp_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "the strict verdict could not judge ${observed}: $(cat "${tmp_dir}/delivery.txt")"
    cat "${tmp_dir}/delivery.json"
}

verdict "${tmp_dir}/accepted.ndjson" 0 | jq -e '.verdict == "pass" and .symptoms == []' >/dev/null \
    || fail 'every record delivered exactly once did not pass'

# The defect: neither batch reaches its relay, and the acknowledged source is told that its records
# failed.
: >"${tmp_dir}/none.ndjson"
verdict "${tmp_dir}/none.ndjson" 260 \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name)) == ["missing-records", "negative-acknowledgements"]
             and .symptoms[0].sources == [{source: "acked", count: 2500}, {source: "unacked", count: 2500}]' \
        >/dev/null || fail 'two lost bursts and the failed deliveries are not named as their own symptoms'

# A part sent twice when a batch is cut is a duplicate of all its rows.
{ cat "${tmp_dir}/accepted.ndjson"; head -n 1250 "${tmp_dir}/accepted-unacked.ndjson"; } >"${tmp_dir}/repeated.ndjson"
verdict "${tmp_dir}/repeated.ndjson" 0 \
    | jq -e '.symptoms == [{name: "duplicate-records", sources: [{source: "unacked", count: 1250}]}]' >/dev/null \
    || fail 'a part delivered twice is not a duplicate-records symptom'

printf 'many-rows self-test passed\n'
