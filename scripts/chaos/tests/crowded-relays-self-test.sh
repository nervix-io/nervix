#!/usr/bin/env bash
set -euo pipefail

# Self-test of the crowded-relays scenario: its option checks, its record generator, the graph it
# installs and where each part runs, how it reads what the small server takes in, when the output
# counts as settled, and its strict verdict over synthetic ledgers. Every check runs without Docker
# or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'crowded-relays self-test failed: %s\n' "$*" >&2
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

grep -Fq 'crowded-relays' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits crowded-relays'
expect_setup_rejection 'crowded-relays needs two nodes that send to a third' 'crowded-relays requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario crowded-relays --image fixture --nodes 1
expect_setup_rejection 'crowded-relays takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario crowded-relays --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'crowded-relays names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario crowded-relays --image fixture \
    --expect-failure missing-records,lost-records

# --- The scenario's own functions ----------------------------------------------------------------

# The scenario script sources its helpers; only its own functions are under test here.
artifact_dir="${tmp_dir}"
run_id=run
script_dir="${chaos_dir}"
mkdir -p "${artifact_dir}/results" "${artifact_dir}/fixtures"
# shellcheck source=../crowded-relays-scenario.sh
source "${chaos_dir}/crowded-relays-scenario.sh"

# --- The bursts ----------------------------------------------------------------------------------

for source in "${crowded_relays_sources[@]}"; do
    crowded_relays_fixture "${source}"
    jq -e -s --arg source "${source}" --argjson relays "${crowded_relays_relays}" \
        --argjson rounds "${crowded_relays_rounds}" '
        length == $relays * $rounds
        and all(.[]; .source == $source and .branch_name == "\($source)-\(.lane)")
        and (group_by(.lane) | map(.[0].lane)) == [range(1; $relays + 1)]
        and all(group_by(.lane)[]; map(.sequence) == [range($rounds)])
        and (.[:$relays] | map(.lane)) == [range(1; $relays + 1)]' \
        "${artifact_dir}/fixtures/crowded-relays-${source}.ndjson" >/dev/null \
        || fail "the ${source} burst does not hold its records for every relay in turn"
done
cat "${artifact_dir}/fixtures/crowded-relays-acked.ndjson" "${artifact_dir}/fixtures/crowded-relays-unacked.ndjson" \
    >"${tmp_dir}/accepted.ndjson"
[[ "$(jq -s 'map(.event_id) | unique | length' "${tmp_dir}/accepted.ndjson")" == "$(crowded_relays_records)" ]] \
    || fail 'two records of the bursts share an event id'

# --- The graph and its placement ------------------------------------------------------------------

graph="${chaos_dir}/fixtures/crowded-relays.plexus"
[[ "$(grep -c '^CREATE RELAY crowded_relay_' "${graph}")" == "${crowded_relays_relays}" ]] \
    || fail 'the graph does not hold the relays the scenario places'
# One space between any two words, so the routes read the same however the graph is laid out.
graph_words="$(tr -s '[:space:]' ' ' <"${graph}")"
for ((relay = 1; relay <= crowded_relays_relays; relay++)); do
    [[ "$(grep -o " TO crowded_relay_${relay} INHERIT ALL WHERE lane = ${relay} UNPARAMETRIZED " <<<"${graph_words}" | wc -l)" == 2 ]] \
        || fail "the two sources do not both write to relay ${relay}"
    grep -Eq "crowded_relay_${relay}(,|\$)" <(sed -n '/^CREATE KAFKA TOPIC EMITTER/,/ATTACHED/p' "${graph}") \
        || fail "the emitter does not read relay ${relay}"
done
crowded_relays_plan >"${tmp_dir}/plan.txt"
[[ "$(wc -l <"${tmp_dir}/plan.txt")" == $((crowded_relays_relays + 3)) \
    && "$(grep -c ' node-3$' "${tmp_dir}/plan.txt")" == $((crowded_relays_relays + 1)) ]] \
    || fail 'the small server does not own every relay and the emitter'
grep -Fxq 'INGESTOR crowded_acked node-1' "${tmp_dir}/plan.txt" \
    && grep -Fxq 'INGESTOR crowded_unacked node-2' "${tmp_dir}/plan.txt" \
    || fail 'the two sources do not run on the two other nodes'

# --- What the small server takes in ---------------------------------------------------------------

grep -Fq 'write_small_data_settings 3 64MiB 11MiB 11MiB 5MiB 4MiB 64KiB' "${chaos_dir}/run-baseline.sh" \
    || fail 'the deployment does not size node-3 Data to 64 MiB through node-launch.sh'
# Captured verbatim from nervix-3 after a passing crowded-relays run (c8693d5600d6).
cat >"${tmp_dir}/metrics.txt" <<'EOF'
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
nervix_data_waits_total{kind="arriving"} 41
nervix_data_waits_total{kind="completion"} 0
nervix_data_waits_total{kind="emitting"} 0
nervix_data_waits_total{kind="quiesce"} 0
nervix_data_waits_total{kind="source"} 0
nervix_data_waits_total{kind="transfer"} 0
# HELP nervix_held_memory_bytes Bytes this node's graphs hold, in motion and at rest, with every buffer that batches share counted once.
# TYPE nervix_held_memory_bytes gauge
nervix_held_memory_bytes 6160
# HELP nervix_interconnect_relay_admissions_total Relay attempts this node resolved, by how they left its unresolved set.
# TYPE nervix_interconnect_relay_admissions_total counter
nervix_interconnect_relay_admissions_total{outcome="admitted"} 48
nervix_interconnect_relay_admissions_total{outcome="cancelled"} 0
nervix_interconnect_relay_admissions_total{outcome="rejected"} 0
# HELP nervix_interconnect_relay_grant_refusals_total Relay grants refused, by direction and reason: inbound grants this node refused its peers, and outbound refusals its peers answered this node's deliveries with.
# TYPE nervix_interconnect_relay_grant_refusals_total counter
nervix_interconnect_relay_grant_refusals_total{direction="inbound",reason="admission_active"} 0
nervix_interconnect_relay_grant_refusals_total{direction="inbound",reason="channel_busy"} 0
nervix_interconnect_relay_grant_refusals_total{direction="inbound",reason="channel_unopened"} 0
nervix_interconnect_relay_grant_refusals_total{direction="inbound",reason="content_conflict"} 0
nervix_interconnect_relay_grant_refusals_total{direction="inbound",reason="foreign_registrar"} 0
nervix_interconnect_relay_grant_refusals_total{direction="inbound",reason="memory"} 0
nervix_interconnect_relay_grant_refusals_total{direction="inbound",reason="missing_admission"} 0
nervix_interconnect_relay_grant_refusals_total{direction="inbound",reason="out_of_order"} 0
nervix_interconnect_relay_grant_refusals_total{direction="inbound",reason="queue_item"} 0
nervix_interconnect_relay_grant_refusals_total{direction="inbound",reason="receive_bounds"} 0
nervix_interconnect_relay_grant_refusals_total{direction="inbound",reason="row_descriptions"} 0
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
intake="$(crowded_relays_intake "${tmp_dir}/metrics.txt")"
jq -e '. == {data_limit: 67108864, held: 6160, waiting: 0, waits: 41, refused: 0, admitted: 48}' <<<"${intake}" >/dev/null \
    || fail "what the small server takes in is misread as ${intake}"
crowded_relays_small "${intake}" || fail 'a server with 64 MiB Data does not count as small'
! crowded_relays_small '{"data_limit": 201326592}' || fail 'a server with 192 MiB Data counts as small'
! crowded_relays_small '{"data_limit": 0}' || fail 'a server that reports no Data limit counts as small'
crowded_relays_crowd_taken '{"admitted": 16, "waits": 0, "refused": 0}' "${intake}" \
    || fail 'a delivery from each source for every relay with waits is not a crowd'
! crowded_relays_crowd_taken '{"admitted": 17, "waits": 0, "refused": 0}' "${intake}" \
    || fail 'fewer deliveries than the sources and relays make count as a crowd'
! crowded_relays_crowd_taken '{"admitted": 16, "waits": 41, "refused": 0}' "${intake}" \
    || fail 'deliveries that never waited for room count as a crowd'

# --- When the output has settled -------------------------------------------------------------------

topic_end_offset() { printf '%s\n' "${settled_end}"; }
capture_metrics() {
    mkdir -p "${artifact_dir}/public"
    cp "${tmp_dir}/metrics.txt" "${artifact_dir}/public/metrics-$1.txt"
}
epoch_ms() { printf '1000\n'; }
sleep() { :; }
case_dir="${tmp_dir}/case"
mkdir -p "${case_dir}"
# Observes the output ends given in turn, and reports whether the last observation settled it.
settled_after() {
    crowded_relays_settled_ends=()
    : >"${case_dir}/settle.ndjson"
    local settled_end
    local settled=1
    for settled_end in "$@"; do
        settled=0
        crowded_relays_settled "${case_dir}" || settled=1
    done
    return "${settled}"
}
records="$(crowded_relays_records)"
settled_after "${records}" "${records}" "${records}" || fail 'a complete output that stands still has not settled'
jq -e -s --argjson records "${records}" 'length == 3 and all(.[]; .output_end == $records and .crowded_node.waits == 41)' \
    "${case_dir}/settle.ndjson" >/dev/null || fail 'the observations of the output are not kept'
! settled_after "${records}" "${records}" || fail 'two observations settle the output'
! settled_after "$((records - 1))" "$((records - 1))" "$((records - 1))" \
    || fail 'an output with a record missing has settled'
! settled_after "${records}" "${records}" "$((records + 1))" || fail 'an output that still grows has settled'
settled_after "${records}" "$((records + 1))" "$((records + 1))" "$((records + 1))" \
    || fail 'an output with a repeated record never settles, so its verdict is never reached'
unset -f topic_end_offset capture_metrics epoch_ms sleep

# --- The verdict ---------------------------------------------------------------------------------

# A snapshot in which the acknowledged source was told of COUNT failed records.
negative_outcomes() {
    jq -n --argjson count "$1" '
        {domain: "chaos_crowded", metrics: [],
         ingestors: {crowded_acked: {ack_failed: {value: $count, series: 1}},
                     crowded_unacked: {ack_failed: {value: 0, series: 1}}},
         emitters: {crowded_writer: {records_failed: {value: 0, series: 1}}}}'
}
negative_outcomes 0 >"${tmp_dir}/negative-before.json"
verdict() {
    local observed="$1"
    local negative="$2"
    negative_outcomes "${negative}" >"${tmp_dir}/negative-after.json"
    local status=0
    "${chaos_dir}/verify-strict-delivery.sh" --output "${observed}" --result "${tmp_dir}/delivery.json" \
        --source "acked=${artifact_dir}/fixtures/crowded-relays-acked.ndjson" \
        --source "unacked=${artifact_dir}/fixtures/crowded-relays-unacked.ndjson" \
        --negative-outcomes "${tmp_dir}/negative-before.json" "${tmp_dir}/negative-after.json" \
        >"${tmp_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "the strict verdict could not judge ${observed}: $(cat "${tmp_dir}/delivery.txt")"
    cat "${tmp_dir}/delivery.json"
}

verdict "${tmp_dir}/accepted.ndjson" 0 | jq -e '.verdict == "pass" and .symptoms == []' >/dev/null \
    || fail 'every record delivered exactly once did not pass'

# The defect: the small server stops taking deliveries, the source without acknowledgements never
# reads its records again, and the acknowledged one is told that its records failed.
grep -v '"source":"unacked","lane":[4-9],' "${tmp_dir}/accepted.ndjson" >"${tmp_dir}/lost.ndjson"
verdict "${tmp_dir}/lost.ndjson" 12 \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name)) == ["missing-records", "negative-acknowledgements"]' \
        >/dev/null || fail 'the lost records and the failed deliveries are not named as their own symptoms'

{ cat "${tmp_dir}/accepted.ndjson"; head -n 1 "${tmp_dir}/accepted.ndjson"; } >"${tmp_dir}/repeated.ndjson"
verdict "${tmp_dir}/repeated.ndjson" 0 \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name)) == ["duplicate-records"]' >/dev/null \
    || fail 'a record delivered twice is not a duplicate-records symptom'

printf 'crowded-relays self-test passed\n'
