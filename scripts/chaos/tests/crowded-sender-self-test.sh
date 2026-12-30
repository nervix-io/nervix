#!/usr/bin/env bash
set -euo pipefail

# Self-test of the crowded-sender scenario: its option checks, its record generator, the graph it
# installs and where each part runs, how it reads what the two small servers report about their
# deliveries, when the output counts as settled, and its strict verdict over synthetic ledgers. Every
# check runs without Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'crowded-sender self-test failed: %s\n' "$*" >&2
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

grep -Fq 'crowded-sender' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits crowded-sender'
expect_setup_rejection 'crowded-sender needs a sender, a receiver and a node for the baseline' \
    'crowded-sender requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario crowded-sender --image fixture --nodes 1
expect_setup_rejection 'crowded-sender takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario crowded-sender --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'crowded-sender names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario crowded-sender --image fixture \
    --expect-failure missing-records,lost-records

# --- The scenario's own functions ----------------------------------------------------------------

# The scenario script sources its helpers; only its own functions are under test here.
artifact_dir="${tmp_dir}"
run_id=run
script_dir="${chaos_dir}"
mkdir -p "${artifact_dir}/results" "${artifact_dir}/fixtures"
# shellcheck source=../crowded-sender-scenario.sh
source "${chaos_dir}/crowded-sender-scenario.sh"

# --- The bursts ----------------------------------------------------------------------------------

relay_records="$(crowded_sender_relay_records)"
[[ "$(jq -n "$(crowded_sender_lanes acked) + $(crowded_sender_lanes unacked)")" \
    == "$(jq -n --argjson relays "${crowded_sender_relays}" '[range(1; $relays + 1)]')" ]] \
    || fail 'the two sources do not write to every relay between them, each relay from one source'
for source in "${crowded_sender_sources[@]}"; do
    crowded_sender_fixture "${source}"
    fixture="${artifact_dir}/fixtures/crowded-sender-${source}.ndjson"
    lanes="$(crowded_sender_lanes "${source}")"
    jq -e -s --arg source "${source}" --argjson lanes "${lanes}" --argjson payloads "${crowded_sender_payloads}" \
        --argjson per_payload "${crowded_sender_payload_records}" --argjson records "${relay_records}" \
        --argjson content "${crowded_sender_content_bytes}" '
        length == ($lanes | length) * $payloads
        and all(.[]; type == "array" and length == $per_payload and (map(.lane) | unique | length) == 1)
        and (.[:($lanes | length)] | map(.[0].lane)) == $lanes
        and ([.[][]] | all(.[]; .source == $source and .branch_name == "\($source)-\(.lane)"
                               and (.content | length) == $content))
        and ([.[][]] | group_by(.lane) | map(.[0].lane)) == $lanes
        and ([.[][]] | all(group_by(.lane)[]; map(.sequence) == [range($records)]))' \
        "${fixture}" >/dev/null \
        || fail "the ${source} burst does not hold its records for each of its relays in turn"
    longest="$(awk '{ if (length($0) > longest) longest = length($0) } END { print longest }' "${fixture}")"
    ((longest < 1000000)) || fail "a message of the ${source} burst holds ${longest} bytes, more than a producer takes"
done
jq -c '.[]' "${artifact_dir}/fixtures/crowded-sender-acked.ndjson" "${artifact_dir}/fixtures/crowded-sender-unacked.ndjson" \
    >"${tmp_dir}/full-accepted.ndjson"
[[ "$(jq -r '.event_id' "${tmp_dir}/full-accepted.ndjson" | sort -u | wc -l)" == "$(crowded_sender_records)" ]] \
    || fail 'two records of the bursts share an event id'
# Every relay gets one batch: its records stay below the 10 MiB at which a route sends what it holds.
((relay_records * crowded_sender_content_bytes < 10 * 1024 * 1024)) \
    || fail 'the records of one relay reach the size at which a route sends what it holds'

# --- The graph and its placement ------------------------------------------------------------------

graph="${chaos_dir}/fixtures/crowded-sender.plexus"
[[ "$(grep -c '^CREATE RELAY sender_relay_' "${graph}")" == "${crowded_sender_relays}" ]] \
    || fail 'the graph does not hold the relays the scenario places'
# One space between any two words, so the routes read the same however the graph is laid out.
graph_words="$(tr -s '[:space:]' ' ' <"${graph}")"
for source in "${crowded_sender_sources[@]}"; do
    ingestor="$(sed -n "/^CREATE KAFKA TOPIC INGESTOR sender_${source}\$/,/;\$/p" "${graph}" | tr -s '[:space:]' ' ')"
    [[ -n "${ingestor}" ]] || fail "the graph has no ingestor for the ${source} source"
    for lane in $(jq -r '.[]' <<<"$(crowded_sender_lanes "${source}")"); do
        grep -Fq " TO sender_relay_${lane} INHERIT ALL WHERE lane = ${lane} UNPARAMETRIZED FLUSH EACH 10s MAX BATCH SIZE 10MiB" \
            <<<"${ingestor}" || fail "the ${source} source does not write relay ${lane} in one batch"
    done
done
[[ "$(grep -o ' TO sender_relay_[0-9]* INHERIT ALL ' <<<"${graph_words}" | wc -l)" == "${crowded_sender_relays}" ]] \
    || fail 'a relay is written by more than one route'
for ((relay = 1; relay <= crowded_sender_relays; relay++)); do
    grep -Eq "sender_relay_${relay}(,|\$)" <(sed -n '/^CREATE KAFKA TOPIC EMITTER/,/ATTACHED/p' "${graph}") \
        || fail "the emitter does not read relay ${relay}"
done
grep -Fq "TOPIC 'chaos_sender_unacked_input' OFFSET BY CONSUMER GROUP 'chaos_sender_unacked' START AT EARLIEST MODE NO ACK " \
    <<<"${graph_words}" || fail 'the second source is not one without acknowledgements'
# Every Kafka message holds a JSON array of records, which the sources' codec unfolds.
grep -Fq "CREATE JAQ JSON CODEC sender_record_unfold TO SCHEMA sender_record WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';" \
    <<<"${graph_words}" || fail 'no codec unfolds the arrays the sources read'
[[ "$(grep -c '^  DECODE USING sender_record_unfold$' "${graph}")" == "${#crowded_sender_sources[@]}" ]] \
    || fail 'a source does not unfold the arrays of records it reads'
crowded_sender_plan >"${tmp_dir}/plan.txt"
[[ "$(wc -l <"${tmp_dir}/plan.txt")" == $((crowded_sender_relays + 3)) \
    && "$(grep -c ' node-3$' "${tmp_dir}/plan.txt")" == $((crowded_sender_relays + 1)) ]] \
    || fail 'the small receiver does not own every relay and the emitter'
grep -Fxq 'INGESTOR sender_acked node-2' "${tmp_dir}/plan.txt" \
    && grep -Fxq 'INGESTOR sender_unacked node-2' "${tmp_dir}/plan.txt" \
    || fail 'the two sources do not both run on the small sender'
! grep -q ' node-1$' "${tmp_dir}/plan.txt" || fail 'the crowd reaches node-1, which keeps the baseline path'

# --- What the small servers report ----------------------------------------------------------------

# The memory the deployment gives the node SERVICE.
memory_of() {
    awk -v service="  $1:" '$0 == service { inside = 1; next } /^  [^ ]/ { inside = 0 }
        inside && $1 == "NERVIX_NODE_MEMORY_LIMIT:" { print $2 }' "${chaos_dir}/compose.crowded-sender.yaml"
}
[[ "$(memory_of nervix-2)" == 1GiB ]] || fail 'the deployment does not make node-2 small'
[[ "$(memory_of nervix-3)" == 1GiB ]] || fail 'the deployment does not make node-3 small'
[[ -z "$(memory_of nervix-1)" ]] || fail 'the deployment makes node-1, which keeps the baseline path, small'
cat >"${tmp_dir}/metrics.txt" <<'EOF'
# TYPE nervix_execution_memory_capacity_bytes gauge
nervix_execution_memory_capacity_bytes{class="relay"} 67108864
nervix_execution_memory_capacity_bytes{class="commands"} 268435456
nervix_execution_memory_reserved_bytes{class="relay"} 50331648
nervix_interconnect_relay_grant_refusals_total{direction="inbound",reason="memory"} 7
nervix_interconnect_relay_grant_refusals_total{direction="outbound",reason="memory"} 40
nervix_interconnect_relay_grant_refusals_total{direction="outbound",reason="channel_busy"} 3
nervix_interconnect_relay_admissions_total{outcome="admitted"} 40
EOF
deliveries="$(crowded_sender_deliveries "${tmp_dir}/metrics.txt")"
jq -e '. == {capacity: 67108864, in_use: 50331648, held: 40, refused: 7}' <<<"${deliveries}" >/dev/null \
    || fail "what a small server reports about its deliveries is misread as ${deliveries}"
crowded_sender_small "${deliveries}" || fail 'a server with 64 MiB for deliveries does not count as small'
! crowded_sender_small '{"capacity": 201326592}' || fail 'a server with 192 MiB for deliveries counts as small'
! crowded_sender_small '{"capacity": 0}' || fail 'a server that reports no memory for deliveries counts as small'
crowded_sender_oversubscribed "${deliveries}" || fail 'the burst fits in the 64 MiB of a small sender'
! crowded_sender_oversubscribed '{"capacity": 201326592}' || fail 'the burst does not fit in 192 MiB'
crowded_sender_crowd_held '{"held": 39}' "${deliveries}" || fail 'a delivery held back for want of room is not a crowd'
! crowded_sender_crowd_held '{"held": 40}' "${deliveries}" || fail 'a sender that was never held back counts as crowded'

# --- The slowed link -------------------------------------------------------------------------------

[[ "$(crowded_sender_link_ms 4000000)" == 1000 ]] || fail 'a link at 32 Mbit/s does not carry 4 MB in a second'
[[ "$(crowded_sender_link_effect)" == 'rate 32Mbit' ]] \
    || fail "the slowed link is checked for '$(crowded_sender_link_effect)', not the rate tc shows"
crowded_sender_link_paces_the_crowd || fail 'the slowed link does not crowd the receiver within the delivery bound'
# A faster link brings two batches in before a sender asks again, so the receiver turns nothing away.
! (crowded_sender_link_mbit=128 && crowded_sender_link_paces_the_crowd) \
    || fail 'a link at 128 Mbit/s counts as crowding the receiver'
# A slower link holds the burst so long that its last deliveries reach the bound a sender that stops
# asking runs into.
! (crowded_sender_link_mbit=8 && crowded_sender_link_paces_the_crowd) \
    || fail 'a link at 8 Mbit/s counts as carrying the burst within the delivery bound'
# The slowed link may outlast the settle bound, but never the run.
((crowded_sender_link_lifetime > crowded_sender_settle_bound)) \
    || fail 'the slowed link may heal on its own before the output had its bound to settle'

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
    crowded_sender_settled_ends=()
    : >"${case_dir}/settle.ndjson"
    local settled_end
    local settled=1
    for settled_end in "$@"; do
        settled=0
        crowded_sender_settled "${case_dir}" || settled=1
    done
    return "${settled}"
}
records="$(crowded_sender_records)"
settled_after "${records}" "${records}" "${records}" || fail 'a complete output that stands still has not settled'
jq -e -s --argjson records "${records}" \
    'length == 3 and all(.[]; .output_end == $records and .sender.held == 40 and .receiver.refused == 7)' \
    "${case_dir}/settle.ndjson" >/dev/null || fail 'the observations of the output are not kept'
! settled_after "${records}" "${records}" || fail 'two observations settle the output'
! settled_after "$((records - 1))" "$((records - 1))" "$((records - 1))" \
    || fail 'an output with a record missing has settled'
! settled_after "${records}" "${records}" "$((records + 1))" || fail 'an output that still grows has settled'
settled_after "${records}" "$((records + 1))" "$((records + 1))" "$((records + 1))" \
    || fail 'an output with a repeated record never settles, so its verdict is never reached'
unset -f topic_end_offset capture_metrics epoch_ms sleep

# --- The verdict ---------------------------------------------------------------------------------

# The verdict reads records, not their size, so it is judged over records with short content.
crowded_sender_content_bytes=120
for source in "${crowded_sender_sources[@]}"; do
    crowded_sender_fixture "${source}"
done
jq -c '.[]' "${artifact_dir}/fixtures/crowded-sender-acked.ndjson" >"${tmp_dir}/acked.ndjson"
jq -c '.[]' "${artifact_dir}/fixtures/crowded-sender-unacked.ndjson" >"${tmp_dir}/unacked.ndjson"
cat "${tmp_dir}/acked.ndjson" "${tmp_dir}/unacked.ndjson" >"${tmp_dir}/accepted.ndjson"

# A snapshot in which the acknowledged source was told of COUNT failed records.
negative_outcomes() {
    jq -n --argjson count "$1" '
        {domain: "chaos_sender", metrics: [],
         ingestors: {sender_acked: {ack_failed: {value: $count, series: 1}},
                     sender_unacked: {ack_failed: {value: 0, series: 1}}},
         emitters: {sender_writer: {records_failed: {value: 0, series: 1}}}}'
}
negative_outcomes 0 >"${tmp_dir}/negative-before.json"
verdict() {
    local observed="$1"
    local negative="$2"
    negative_outcomes "${negative}" >"${tmp_dir}/negative-after.json"
    local status=0
    "${chaos_dir}/verify-strict-delivery.sh" --output "${observed}" --result "${tmp_dir}/delivery.json" \
        --source "acked=${tmp_dir}/acked.ndjson" --source "unacked=${tmp_dir}/unacked.ndjson" \
        --negative-outcomes "${tmp_dir}/negative-before.json" "${tmp_dir}/negative-after.json" \
        >"${tmp_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "the strict verdict could not judge ${observed}: $(cat "${tmp_dir}/delivery.txt")"
    cat "${tmp_dir}/delivery.json"
}

verdict "${tmp_dir}/accepted.ndjson" 0 | jq -e '.verdict == "pass" and .symptoms == []' >/dev/null \
    || fail 'every record delivered exactly once did not pass'

# The defect: the small sender stops asking, its source without acknowledgements never reads its
# records again, and the acknowledged one is told that its records failed and sends them again.
grep -v '"source":"unacked","lane":1[0-3],' "${tmp_dir}/accepted.ndjson" >"${tmp_dir}/lost.ndjson"
verdict "${tmp_dir}/lost.ndjson" 700 \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name)) == ["missing-records", "negative-acknowledgements"]' \
        >/dev/null || fail 'the lost records and the failed deliveries are not named as their own symptoms'

{ cat "${tmp_dir}/accepted.ndjson"; head -n 1 "${tmp_dir}/accepted.ndjson"; } >"${tmp_dir}/repeated.ndjson"
verdict "${tmp_dir}/repeated.ndjson" 0 \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name)) == ["duplicate-records"]' >/dev/null \
    || fail 'a record delivered twice is not a duplicate-records symptom'

printf 'crowded-sender self-test passed\n'
