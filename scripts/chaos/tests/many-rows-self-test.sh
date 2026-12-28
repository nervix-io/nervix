#!/usr/bin/env bash
set -euo pipefail

# Self-test of the many-rows scenario: its option checks, its record generator and the size of its
# rows, the graph it installs and where each part runs, how it reads what each source handed on, when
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

# One space between any two words, so the paths read the same however the graph is laid out.
graph_words="$(tr -s '[:space:]' ' ' <"${chaos_dir}/fixtures/many-rows.plexus")"
# The most bytes a source collects into one batch.
collected_bytes() {
    local mebibytes
    mebibytes="$(grep -oE "INGESTOR many_rows_$1 [^;]* MAX BATCH SIZE [0-9]+MiB;" <<<"${graph_words}" \
        | sed -E 's/.* ([0-9]+)MiB;$/\1/')"
    printf '%s\n' "$((${mebibytes:-0} * 1024 * 1024))"
}
# A row of the acknowledged burst holds its four values and the offsets of three texts, a row of the
# longest burst one number, and a row of the last burst one list.
last_event_id="a-$((${many_rows_records[acked]} - 1))"
declare -A row_bytes=([acked]="$((${#last_event_id} + 1 + 1 + 8 + 3 * 4))" [unacked]=8
    [lists]="${many_rows_list_bytes}")
declare -A burst_bytes=()
for source in "${many_rows_sources[@]}"; do
    records="${many_rows_records[${source}]}"
    ((records > ${many_rows_at_once[${source}]})) \
        || fail "the small server can handle ${many_rows_at_once[${source}]} rows of the ${source} source at once, so a burst of ${records} exercises nothing"
    burst_bytes[${source}]=$((${row_bytes[${source}]} * records))
    ((${burst_bytes[${source}]} < $(collected_bytes "${source}"))) \
        || fail "the ${source} burst takes ${burst_bytes[${source}]} bytes, more than its source collects into one batch"
done
# The acknowledged source reads on only once the records of its last read are answered. So one read has
# to take its whole burst, and to end with the last message of it, not when a time is up.
acked_messages=$((${many_rows_records[acked]} / many_rows_payload))
grep -Eq "INGESTOR many_rows_acked [^;]* MODE ACK PARALLEL MAX ${acked_messages} BATCH TIMEOUT 1m " <<<"${graph_words}" \
    || fail "the acknowledged source does not wait for the ${acked_messages} messages of its burst in one read"
# The first two bursts have too many rows, not too many bytes: each is below the encoded/decoded
# relay operation limit of the small server. The lists are above it, and a half of them is below it.
for source in acked unacked; do
    ((${burst_bytes[${source}]} < many_rows_encoded_limit)) \
        || fail "the ${source} burst takes ${burst_bytes[${source}]} bytes, so the batch itself is too large before its rows are too many"
done
((${burst_bytes[lists]} > many_rows_decoded_limit && ${burst_bytes[lists]} / 2 < many_rows_decoded_limit)) \
    || fail "the lists take ${burst_bytes[lists]} bytes, where the small server has to take them in halves of at most ${many_rows_decoded_limit}"

# The generator is checked, and the ledgers below are judged, over short bursts of different lengths,
# whose last payload is half full.
many_rows_records=([acked]=1500 [unacked]=2500 [lists]=500)
for source in "${many_rows_sources[@]}"; do
    many_rows_fixture "${source}"
    jq -e -s --arg source "${source:0:1}" --argjson records "${many_rows_records[${source}]}" '
        map(length) == [range(0; $records; 1000) as $first | [1000, $records - $first] | min]
        and (add | map(.sequence)) == [range($records)]
        and all(add[]; .event_id == "\($source)-\(.sequence)" and .branch_name == $source and .content == "r")' \
        "${artifact_dir}/fixtures/many-rows-${source}.ndjson" >/dev/null \
        || fail "the ${source} burst does not hold its records in payloads of 1,000"
    jq -c '.[]' "${artifact_dir}/fixtures/many-rows-${source}.ndjson" >"${tmp_dir}/accepted-${source}.ndjson"
done
cat "${tmp_dir}/accepted-acked.ndjson" "${tmp_dir}/accepted-unacked.ndjson" \
    "${tmp_dir}/accepted-lists.ndjson" >"${tmp_dir}/accepted.ndjson"

# --- The graph and its placement ------------------------------------------------------------------

grep -Fq 'write_small_data_settings 3 64MiB 11MiB 11MiB 5MiB 4MiB 64KiB' "${chaos_dir}/run-baseline.sh" \
    || fail 'the deployment does not size node-3 Data to 64 MiB through node-launch.sh'
# Captured verbatim from nervix-3 after a passing many-rows run (c8693d5600d6).
cat >"${tmp_dir}/small-metrics.txt" <<'EOF'
# HELP nervix_data_limit_bytes Data: the limit on the node's total for every request without an extra.
# TYPE nervix_data_limit_bytes gauge
nervix_data_limit_bytes 67108864
# HELP nervix_data_requests_waiting Requests of one kind waiting for room in the node's total now, holding nothing.
# TYPE nervix_data_requests_waiting gauge
nervix_data_requests_waiting{kind="arriving"} 0
nervix_data_requests_waiting{kind="completion"} 0
nervix_data_requests_waiting{kind="emitting"} 0
nervix_data_requests_waiting{kind="quiesce"} 0
nervix_data_requests_waiting{kind="source"} 0
nervix_data_requests_waiting{kind="transfer"} 0
# HELP nervix_data_waits_total Requests of one kind granted room in the node's total after waiting for it.
# TYPE nervix_data_waits_total counter
nervix_data_waits_total{kind="arriving"} 9
nervix_data_waits_total{kind="completion"} 0
nervix_data_waits_total{kind="emitting"} 0
nervix_data_waits_total{kind="quiesce"} 0
nervix_data_waits_total{kind="source"} 0
nervix_data_waits_total{kind="transfer"} 0
# HELP nervix_held_memory_bytes Bytes this node's graphs hold, in motion and at rest, with every buffer that batches share counted once.
# TYPE nervix_held_memory_bytes gauge
nervix_held_memory_bytes 880
# HELP nervix_interconnect_relay_grant_refusals_total Relay grants refused, by direction and reason: inbound grants this node refused its peers, and outbound refusals its peers answered this node's deliveries with.
# TYPE nervix_interconnect_relay_grant_refusals_total counter
nervix_interconnect_relay_grant_refusals_total{direction="inbound",reason="admission_active"} 0
nervix_interconnect_relay_grant_refusals_total{direction="inbound",reason="channel_busy"} 0
nervix_interconnect_relay_grant_refusals_total{direction="inbound",reason="channel_unopened"} 0
nervix_interconnect_relay_grant_refusals_total{direction="inbound",reason="content_conflict"} 0
nervix_interconnect_relay_grant_refusals_total{direction="inbound",reason="foreign_registrar"} 0
nervix_interconnect_relay_grant_refusals_total{direction="inbound",reason="memory"} 5
nervix_interconnect_relay_grant_refusals_total{direction="inbound",reason="missing_admission"} 0
nervix_interconnect_relay_grant_refusals_total{direction="inbound",reason="out_of_order"} 0
nervix_interconnect_relay_grant_refusals_total{direction="inbound",reason="queue_item"} 0
nervix_interconnect_relay_grant_refusals_total{direction="inbound",reason="receive_bounds"} 0
nervix_interconnect_relay_grant_refusals_total{direction="inbound",reason="row_descriptions"} 3
nervix_interconnect_relay_grant_refusals_total{direction="inbound",reason="sender_epoch"} 0
nervix_interconnect_relay_grant_refusals_total{direction="inbound",reason="terminal_outcome"} 0
nervix_interconnect_relay_grant_refusals_total{direction="outbound",reason="admission_active"} 0
nervix_interconnect_relay_grant_refusals_total{direction="outbound",reason="channel_busy"} 0
nervix_interconnect_relay_grant_refusals_total{direction="outbound",reason="channel_unopened"} 0
nervix_interconnect_relay_grant_refusals_total{direction="outbound",reason="content_conflict"} 0
nervix_interconnect_relay_grant_refusals_total{direction="outbound",reason="foreign_registrar"} 0
nervix_interconnect_relay_grant_refusals_total{direction="outbound",reason="memory"} 0
nervix_interconnect_relay_grant_refusals_total{direction="outbound",reason="missing_admission"} 0
nervix_interconnect_relay_grant_refusals_total{direction="outbound",reason="out_of_order"} 0
nervix_interconnect_relay_grant_refusals_total{direction="outbound",reason="queue_item"} 0
nervix_interconnect_relay_grant_refusals_total{direction="outbound",reason="receive_bounds"} 0
nervix_interconnect_relay_grant_refusals_total{direction="outbound",reason="row_descriptions"} 0
nervix_interconnect_relay_grant_refusals_total{direction="outbound",reason="sender_epoch"} 0
nervix_interconnect_relay_grant_refusals_total{direction="outbound",reason="terminal_outcome"} 0
EOF
small_mem="$(many_rows_memory "${tmp_dir}/small-metrics.txt")"
jq -e '. == {data_limit: 67108864, held: 880, waiting: 0, waits: 9, source_waiting: 0, source_waits: 0, refused: 5}' \
    <<<"${small_mem}" >/dev/null || fail "the small server memory is misread as ${small_mem}"
many_rows_small "${small_mem}" || fail 'a server with 64 MiB Data does not count as small'
! many_rows_small '{"data_limit": 201326592}' || fail 'a server with 192 MiB Data counts as small'
! many_rows_small '{"data_limit": 0}' || fail 'a server with no Data limit counts as small'
planned_node() {
    many_rows_plan | awk -v kind="$1" -v name="$2" '$1 == kind && $2 == name { print $3 }'
}
for path in unacked:many_rows_from_small acked:many_rows_to_small lists:many_rows_lists_to_small; do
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
[[ "$(planned_node INGESTOR many_rows_unacked)" == node-3 && "$(planned_node RELAY many_rows_to_small)" == node-3 \
    && "$(planned_node RELAY many_rows_lists_to_small)" == node-3 ]] \
    || fail 'the small server does not hand on one batch and take the others'
((${many_rows_at_once[unacked]} == many_rows_followable && ${many_rows_at_once[acked]} == many_rows_describable \
    && ${many_rows_at_once[lists]} == many_rows_takeable)) \
    || fail 'the small server has to follow the rows it hands on, and to take the description of some rows and the lists of others'
# The batch the small server hands on holds numbers, and its emitter writes the records its source took.
grep -Fq "CODEC many_rows_unfold_numbers TO SCHEMA many_rows_number WITH JAQ TRANSFORMATIONS ON INGESTION '.[] | {sequence}'" <<<"${graph_words}" \
    && grep -Eq 'INGESTOR many_rows_unacked [^;]* DECODE USING many_rows_unfold_numbers ' <<<"${graph_words}" \
    || fail 'the small server collects more of its records than their numbers'
grep -Eq "EMITTER many_rows_from_small_writer [^;]* INHERIT ALL SET event_id = concat\('u-', CAST::<STRING>\(input\.sequence\)\), branch_name = 'u', content = 'r' FLUSH IMMEDIATE;" <<<"${graph_words}" \
    || fail 'the emitter of many_rows_from_small does not write the records its source took'
# A row with a list holds nothing else, and its emitter writes the record from both ends of the list.
grep -Fq "CREATE SCHEMA many_rows_list ( numbers VEC<I64> );" <<<"${graph_words}" \
    && grep -Fq "CODEC many_rows_unfold_lists TO SCHEMA many_rows_list WITH JAQ TRANSFORMATIONS ON INGESTION '.[] | {numbers: [range(.sequence; .sequence + 128)]}'" <<<"${graph_words}" \
    && grep -Eq 'INGESTOR many_rows_lists [^;]* MODE NO ACK [^;]* DECODE USING many_rows_unfold_lists ' <<<"${graph_words}" \
    || fail 'the rows with lists do not hold the 128 numbers their size is reckoned from'
grep -Eq "EMITTER many_rows_lists_to_small_writer [^;]* SET event_id = concat\('l-', CAST::<STRING>\(coalesce\(first\(input\.numbers\), 0\)\)\), branch_name = 'l', sequence = coalesce\(last\(input\.numbers\), 0\) - 127, content = 'r' FLUSH IMMEDIATE;" <<<"${graph_words}" \
    || fail 'the emitter of many_rows_lists_to_small does not write the records from both ends of their lists'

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
    sent messages chaos_many_rows unacked sent 800000
    sent batches chaos_many_rows unacked sent 1
    sent batches chaos_many_rows unacked received 800
    sent messages chaos_baseline unacked sent 7
} >"${tmp_dir}/metrics/metrics-nervix-3.txt"
: >"${tmp_dir}/metrics/metrics-nervix-1.txt"
handed_on="$(many_rows_handed_on "${tmp_dir}/metrics")"
jq -e '. == {acked: {records: 0, batches: 0}, unacked: {records: 800000, batches: 1}, lists: {records: 0, batches: 0}}' \
    <<<"${handed_on}" >/dev/null \
    || fail "what the sources handed on is misread as ${handed_on}"
! many_rows_too_long "${handed_on}" || fail 'a source that handed nothing on counts as exercised'
{
    sent messages chaos_many_rows acked sent 260000
    sent batches chaos_many_rows acked sent 1
    sent messages chaos_many_rows lists sent 16000
    sent batches chaos_many_rows lists sent 1
} >"${tmp_dir}/metrics/metrics-nervix-2.txt"
many_rows_too_long "$(many_rows_handed_on "${tmp_dir}/metrics")" \
    || fail 'one batch of all records of each source does not count as exercised'
# What the sources handed on when each did so in one batch, but SOURCE in two.
halved() {
    jq -nc --arg source "$1" '{acked: {records: 260000, batches: 1}, unacked: {records: 800000, batches: 1},
        lists: {records: 16000, batches: 1}} | .[$source].batches = 2'
}
! many_rows_too_long "$(halved acked)" \
    || fail 'a source whose batches the small server can describe at once counts as exercised'
! many_rows_too_long "$(halved unacked)" \
    || fail 'a source whose rows the small server can follow at once counts as exercised'
! many_rows_too_long "$(halved lists)" \
    || fail 'a source whose lists the small server can take at once counts as exercised'
! many_rows_too_long "$(halved acked | jq -c '.acked.batches = 1 | del(.lists)')" \
    || fail 'a missing source counts as exercised'
! many_rows_too_long '{}' || fail 'no reading at all counts as exercised'

# --- When the output has settled -------------------------------------------------------------------

topic_end_offset() { printf '%s\n' "${settled_end}"; }
capture_metrics() {
    mkdir -p "${artifact_dir}/public"
    cp "${tmp_dir}/small-metrics.txt" "${artifact_dir}/public/metrics-$1.txt"
}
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
settled_after 4500 4500 4500 || fail 'a complete output that stands still has not settled'
jq -e -s 'length == 3 and all(.[]; .output_end == 4500 and .small_node.data_limit == 67108864)' "${case_dir}/settle.ndjson" >/dev/null \
    || fail 'the observations of the output are not kept'
! settled_after 4500 4500 || fail 'two observations settle the output'
! settled_after 4499 4499 4499 || fail 'an output with a record missing has settled'
! settled_after 4500 4500 4501 || fail 'an output that still grows has settled'
unset -f topic_end_offset capture_metrics epoch_ms sleep

# --- The verdict ---------------------------------------------------------------------------------

# A snapshot in which the acknowledged source was told of COUNT failed records.
negative_outcomes() {
    jq -n --argjson count "$1" '
        {domain: "chaos_many_rows", metrics: [],
         ingestors: {many_rows_acked: {ack_failed: {value: $count, series: 1}},
                     many_rows_unacked: {ack_failed: {value: 0, series: 1}},
                     many_rows_lists: {ack_failed: {value: 0, series: 1}}},
         emitters: {many_rows_from_small_writer: {records_failed: {value: 0, series: 1}},
                    many_rows_to_small_writer: {records_failed: {value: 0, series: 1}},
                    many_rows_lists_to_small_writer: {records_failed: {value: 0, series: 1}}}}'
}
negative_outcomes 0 >"${tmp_dir}/negative-before.json"
verdict() {
    local observed="$1"
    local negative="$2"
    negative_outcomes "${negative}" >"${tmp_dir}/negative-after.json"
    local status=0
    "${chaos_dir}/verify-strict-delivery.sh" --output "${observed}" --result "${tmp_dir}/delivery.json" \
        --source "acked=${tmp_dir}/accepted-acked.ndjson" --source "unacked=${tmp_dir}/accepted-unacked.ndjson" \
        --source "lists=${tmp_dir}/accepted-lists.ndjson" \
        --negative-outcomes "${tmp_dir}/negative-before.json" "${tmp_dir}/negative-after.json" \
        >"${tmp_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "the strict verdict could not judge ${observed}: $(cat "${tmp_dir}/delivery.txt")"
    cat "${tmp_dir}/delivery.json"
}

verdict "${tmp_dir}/accepted.ndjson" 0 | jq -e '.verdict == "pass" and .symptoms == []' >/dev/null \
    || fail 'every record delivered exactly once did not pass'

# A server that cannot follow all rows of its batch at once gives the whole batch up, and so does one
# that cannot make the lists of a batch fit its receiver. Their sources cannot send the records again.
cat "${tmp_dir}/accepted-acked.ndjson" "${tmp_dir}/accepted-lists.ndjson" >"${tmp_dir}/without-unacked.ndjson"
verdict "${tmp_dir}/without-unacked.ndjson" 0 \
    | jq -e '.verdict == "fail" and .symptoms == [{name: "missing-records", sources: [{source: "unacked", count: 2500}]}]' \
        >/dev/null || fail 'the lost burst of the small server is not named as missing records of its source'
verdict "${tmp_dir}/accepted-acked.ndjson" 0 \
    | jq -e '.verdict == "fail"
             and .symptoms == [{name: "missing-records", sources: [{source: "unacked", count: 2500}, {source: "lists", count: 500}]}]' \
        >/dev/null || fail 'the lost lists are not named as missing records of their own source'

# A list that went to another row, or that lost its end, gives its record another sequence.
sed -E 's/^(\{"event_id":"l-7",.*"sequence":)7,/\18,/' "${tmp_dir}/accepted.ndjson" >"${tmp_dir}/moved-list.ndjson"
! cmp -s "${tmp_dir}/accepted.ndjson" "${tmp_dir}/moved-list.ndjson" || fail 'the ledger with a moved list is unchanged'
verdict "${tmp_dir}/moved-list.ndjson" 0 \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name)) == ["changed-records"]
             and .symptoms[0].sources == [{source: "lists", count: 1}]' \
        >/dev/null || fail 'a list of another row is not named as a changed record of its source'

# A batch whose rows cannot be described at once reaches its relay from neither source, and the
# acknowledged source is told that its records failed.
: >"${tmp_dir}/none.ndjson"
verdict "${tmp_dir}/none.ndjson" 260 \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name)) == ["missing-records", "negative-acknowledgements"]
             and .symptoms[0].sources == [{source: "acked", count: 1500}, {source: "unacked", count: 2500}, {source: "lists", count: 500}]' \
        >/dev/null || fail 'the lost bursts and the failed deliveries are not named as their own symptoms'

# A part sent twice when a batch is cut is a duplicate of all its rows.
{ cat "${tmp_dir}/accepted.ndjson"; head -n 1250 "${tmp_dir}/accepted-unacked.ndjson"; } >"${tmp_dir}/repeated.ndjson"
verdict "${tmp_dir}/repeated.ndjson" 0 \
    | jq -e '.symptoms == [{name: "duplicate-records", sources: [{source: "unacked", count: 1250}]}]' >/dev/null \
    || fail 'a part delivered twice is not a duplicate-records symptom'

printf 'many-rows self-test passed\n'
