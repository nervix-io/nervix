#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# twice-grown-topic scenario: a Kafka topic grows twice (4 -> 8 -> 16 partitions), the second
# partition takes over each customer's branch while its short order waits in a junction, and a third
# partition begins a fresh branch whose overtaking order reaches the deduplicator and materialized
# relay first. Judged strictly on whether the second partition keeps every customer's deduplicator
# state and materialized row.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"

twice_grown_domain=chaos_grown
twice_grown_input=chaos_grown_input
twice_grown_output=chaos_grown_output
twice_grown_first_count=4
twice_grown_mid_count=8
twice_grown_next_count=16
twice_grown_customers=64
# The branch expiration scan of compose.grown-topic.yaml.
twice_grown_scan_seconds=60
twice_grown_follow_bound=90
twice_grown_settle_bound=90
twice_grown_end_bound=240
twice_grown_describe_bound=20
twice_grown_quiet_seconds=10
twice_grown_expected=0
twice_grown_unchanged_ms=0
twice_grown_broken=false

twice_grown_fail() {
    recovery_fail "$@"
}

twice_grown_cli() {
    run_cli "${twice_grown_domain}" "$@"
}

twice_grown_install() {
    local case_dir="$1"
    phase 'twice grown topic: install the graph'
    failure_category=product
    cli_command "CREATE UNPACED DOMAIN ${twice_grown_domain};" >"${case_dir}/create-domain.txt" 2>&1
    cp "${script_dir}/fixtures/grown-topic.plexus" "${artifact_dir}/fixtures/grown-topic.plexus"
    twice_grown_cli "$(<"${artifact_dir}/fixtures/grown-topic.plexus")" >"${case_dir}/configure-plexus.txt" 2>&1 \
        || twice_grown_fail product 'the twice-grown-topic graph could not be installed; see twice-grown-topic/configure-plexus.txt'
    twice_grown_cli 'START;' >"${case_dir}/start.txt" 2>&1
    twice_grown_negative_snapshot "${case_dir}" before
}

twice_grown_negative_snapshot() {
    local case_dir="$1"
    local label="$2"
    capture_all_metrics "${case_dir}/metrics-${label}" \
        || twice_grown_fail observation "could not capture the node metrics ${label}"
    "${script_dir}/negative-outcomes.sh" snapshot --domain "${twice_grown_domain}" \
        --ingestor grown_in --emitter grown_out \
        --output "${case_dir}/negative-outcomes-${label}.json" \
        "${case_dir}/metrics-${label}"/metrics-*.txt \
        || twice_grown_fail observation "could not read the negative-outcome counters ${label}"
}

twice_grown_produce() {
    local round="$1"
    local count="$2"
    local fixture="${artifact_dir}/fixtures/twice-grown-topic-${round}.ndjson"
    jq -nc --arg run_id "${run_id}" --argjson round "${round}" \
        --argjson customers "${twice_grown_customers}" --argjson partitions "${twice_grown_first_count}" \
        -f "${script_dir}/fixtures/generate-twice-grown-topic.jq" >"${fixture}"
    burst_load_produce twice-grown-topic "${twice_grown_input}" "${fixture}" placed "${count}" \
        || twice_grown_fail controller "round ${round} was not produced; see traffic/twice-grown-topic-bursts.ndjson"
}

twice_grown_delivered() {
    local case_dir="$1"
    local delivered
    delivered="$(burst_load_placed_end "${twice_grown_output}" "${twice_grown_next_count}")" || return 1
    jq -nc --argjson at_ms "$(epoch_ms)" --argjson delivered "${delivered}" \
        --argjson expected "${twice_grown_expected}" \
        '{at_ms: $at_ms, delivered: $delivered, expected: $expected}' >>"${case_dir}/settle.ndjson"
    ((delivered >= twice_grown_expected))
}

twice_grown_settle() {
    local case_dir="$1"
    local step="$2"
    local rounds="$3"
    twice_grown_expected=$((twice_grown_expected + rounds * twice_grown_customers))
    local delivered=true
    wait_for "the orders of ${step} delivered" "${twice_grown_settle_bound}" \
        twice_grown_delivered "${case_dir}" || delivered=false
    twice_grown_record_step "${case_dir}" "${step}" "${delivered}" null
}

twice_grown_record_step() {
    local case_dir="$1"
    local step="$2"
    local delivered="$3"
    local ended="$4"
    jq -nc --arg step "${step}" --argjson delivered "${delivered}" --argjson ended "${ended}" \
        --argjson at_ms "$(epoch_ms)" \
        '{step: $step, delivered: $delivered, ended: $ended, at_ms: $at_ms}' >>"${case_dir}/steps.ndjson"
    if [[ "${delivered}" == false || "${ended}" == false ]]; then
        twice_grown_broken=true
    fi
}

twice_grown_describe() {
    local file="$1"
    local compose_call_timeout="${twice_grown_describe_bound}"
    rm -f "${file}.json"
    twice_grown_cli 'DESCRIBE PARAMETRIZER by_grown_key;' "${file}.stderr" >"${file}.txt" || return 1
    jq -Rs -L "${script_dir}" 'include "parametrizer-description"; parametrizer_description' \
        "${file}.txt" >"${file}.json"
}

twice_grown_followed() {
    local file="$1"
    local prev="$2"
    local next="$3"
    local asked_ms
    asked_ms="$(epoch_ms)"
    if twice_grown_describe "${file}" && jq -e --argjson prev "${prev}" \
        --argjson next "${next}" \
        '.partitions == $next and .external_partitions == $next and .previous == $prev' \
        "${file}.json" >/dev/null; then
        return 0
    fi
    twice_grown_unchanged_ms="${asked_ms}"
    return 1
}

twice_grown_customers_placed() {
    local file="$1"
    jq -e --argjson count "${twice_grown_next_count}" --argjson taken "${twice_grown_customers}" '
        [.units[] | select(.kind == "parametrizer")]
        | length == $count and all(.held == 0 and .claiming == 0 and .waiting == 0)
          and (map(.claimed) | add) == $taken' "${file}.json" >/dev/null
}

twice_grown_first_placed() {
    twice_grown_describe "$1" && twice_grown_customers_placed "$1"
}

twice_grown_remembers_as_before() {
    local file="$1"
    jq -e --argjson count "${twice_grown_next_count}" '
        [.units[] | select(.kind == "deduplicator" or .kind == "relay")]
        | length == 2 * $count and all(.claiming == 0 and .waiting == 0 and .claimed == 0)' "${file}.json" >/dev/null
}

twice_grown_grow_and_overtake() {
    local case_dir="$1"
    phase 'twice grown topic: first growth (4 -> 8)'
    broker_admin /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker:9092 --alter \
        --topic "${twice_grown_input}" --partitions "${twice_grown_mid_count}" \
        >"${case_dir}/grow-topic-1.txt" 2>&1 \
        || twice_grown_fail setup "the broker did not grow ${twice_grown_input} to ${twice_grown_mid_count}; see twice-grown-topic/grow-topic-1.txt"
    failure_category=product
    wait_for "the ${twice_grown_mid_count} partitions of the first growth" "${twice_grown_follow_bound}" \
        twice_grown_followed "${case_dir}/grown-1" "${twice_grown_first_count}" "${twice_grown_mid_count}" \
        || twice_grown_fail product "the parametrizer never got ${twice_grown_mid_count} partitions; see twice-grown-topic/grown-1.txt"

    phase 'twice grown topic: second growth (8 -> 16)'
    broker_admin /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker:9092 --alter \
        --topic "${twice_grown_input}" --partitions "${twice_grown_next_count}" \
        >"${case_dir}/grow-topic-2.txt" 2>&1 \
        || twice_grown_fail setup "the broker did not grow ${twice_grown_input} to ${twice_grown_next_count}; see twice-grown-topic/grow-topic-2.txt"
    twice_grown_unchanged_ms="$(epoch_ms)"
    wait_for "the ${twice_grown_next_count} partitions of the second growth" "${twice_grown_follow_bound}" \
        twice_grown_followed "${case_dir}/grown-2" "${twice_grown_mid_count}" "${twice_grown_next_count}" \
        || twice_grown_fail product "the parametrizer never got ${twice_grown_next_count} partitions; see twice-grown-topic/grown-2.txt"

    phase 'twice grown topic: second partition places while third partition overtakes'
    twice_grown_produce 1 "${twice_grown_next_count}"
    wait_for 'the orders of round 1 placed in the second partition' "${twice_grown_settle_bound}" \
        twice_grown_first_placed "${case_dir}/waiting" \
        || twice_grown_fail product 'the parametrizer never placed the orders of round 1; see twice-grown-topic/waiting.txt'
    twice_grown_remembers_as_before "${case_dir}/waiting" \
        || twice_grown_fail observation 'a partition handed its memory over before round 2; see twice-grown-topic/waiting.txt'
    twice_grown_produce 2 "${twice_grown_next_count}"
    twice_grown_settle "${case_dir}" 'round 2' 1
    local elapsed_ms=$(($(epoch_ms) - twice_grown_unchanged_ms))
    jq -n --argjson elapsed_ms "${elapsed_ms}" --argjson scan_seconds "${twice_grown_scan_seconds}" \
        '{elapsed_ms: $elapsed_ms, scan_ms: ($scan_seconds * 1000)}' >"${case_dir}/window.json"
    [[ "${twice_grown_broken}" == true ]] || ((elapsed_ms < twice_grown_scan_seconds * 1000)) \
        || twice_grown_fail observation "round 2 arrived ${elapsed_ms} ms after the second growth, so a branch expiration scan may have come first"
}

twice_grown_repeat() {
    local case_dir="$1"
    phase 'twice grown topic: repeated first order and row read in the second partition'
    twice_grown_produce 3 "${twice_grown_next_count}"
    twice_grown_produce 4 "${twice_grown_next_count}"
    twice_grown_settle "${case_dir}" 'rounds 1 and 4' 2
    if [[ "${twice_grown_broken}" == false ]]; then
        phase 'twice grown topic: write row in the second partition so the transition retires'
        twice_grown_produce 5 "${twice_grown_next_count}"
        twice_grown_settle "${case_dir}" 'round 5' 1
    fi
}

twice_grown_change_ended() {
    local file="$1"
    twice_grown_describe "${file}" || return 1
    jq -e --argjson next "${twice_grown_next_count}" '.partitions == $next and .previous == null' \
        "${file}.json" >/dev/null
}

twice_grown_verify() {
    local case_dir="$1"
    phase 'twice grown topic: verdict'
    failure_category=observation
    burst_load_placed_read "${twice_grown_input}" "${twice_grown_next_count}" "${case_dir}/accepted.ndjson" \
        || twice_grown_fail observation 'the accepted orders could not be read'
    burst_load_placed_read "${twice_grown_output}" "${twice_grown_next_count}" "${case_dir}/placed.ndjson" \
        || twice_grown_fail observation 'the delivered orders could not be read'
    jq -c '.record | select(.sequence != 3)' "${case_dir}/accepted.ndjson" >"${case_dir}/expected.ndjson"
    jq -c '.record | del(.row_order)' "${case_dir}/placed.ndjson" >"${case_dir}/delivered.ndjson"
    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${case_dir}/delivered.ndjson" \
        --result "${case_dir}/delivery.json" --source "orders=${case_dir}/expected.ndjson" \
        --negative-outcomes "${case_dir}/negative-outcomes-before.json" "${case_dir}/negative-outcomes-after.json" \
        >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || twice_grown_fail observation 'the delivery ledger could not be verified'
    jq -n --slurpfile steps "${case_dir}/steps.ndjson" --slurpfile delivery "${case_dir}/delivery.json" \
        --slurpfile placed "${case_dir}/placed.ndjson" \
        -f "${script_dir}/verify-twice-grown-topic.jq" >"${case_dir}/verdict.json" \
        || twice_grown_fail observation 'could not judge the twice-grown-topic evidence'
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    local symptom
    while IFS= read -r symptom; do
        recovery_finding "${case_dir}" "${symptom}; see twice-grown-topic/verdict.json"
    done < <(jq -r '.symptoms[] | .name
        + (if .customers then " of \(.customers) customers" else "" end)
        + (if .step then " in \(.step)" else "" end)' "${case_dir}/verdict.json")
}

run_twice_grown_topic() {
    local case_dir="${artifact_dir}/twice-grown-topic"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"

    twice_grown_install "${case_dir}"
    phase 'twice grown topic: the first orders'
    twice_grown_produce 0 "${twice_grown_first_count}"
    twice_grown_settle "${case_dir}" 'round 0' 1
    [[ "${twice_grown_broken}" == false ]] \
        || twice_grown_fail product 'the first orders did not arrive; see twice-grown-topic/settle.ndjson'

    twice_grown_grow_and_overtake "${case_dir}"
    [[ "${twice_grown_broken}" == true ]] || twice_grown_repeat "${case_dir}"
    local ended=true
    wait_for 'the change of the partition count ended' "${twice_grown_end_bound}" \
        twice_grown_change_ended "${case_dir}/ended" || ended=false
    twice_grown_record_step "${case_dir}" 'the growth' null "${ended}"
    sleep "${twice_grown_quiet_seconds}"
    twice_grown_negative_snapshot "${case_dir}" after

    twice_grown_verify "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/twice-grown-topic-progress.json"
}
