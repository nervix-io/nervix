#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# second-growth scenario: a Kafka topic grows twice while every customer is active in both its
# former and its new partition after the first growth, and then sends orders to a third partition.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"

second_growth_domain=chaos_second_growth
second_growth_input=chaos_second_growth_input
second_growth_output=chaos_second_growth_output
second_growth_first_count=4
second_growth_second_count=8
second_growth_third_count=12
second_growth_customers=64
second_growth_follow_bound=90
second_growth_settle_bound=45
second_growth_end_bound=120
second_growth_describe_bound=20
second_growth_quiet_seconds=10
second_growth_expected=0
second_growth_broken=false

second_growth_fail() {
    recovery_fail "$@"
}

second_growth_cli() {
    run_cli "${second_growth_domain}" "$@"
}

second_growth_install() {
    local case_dir="$1"
    phase 'second growth: install the graph'
    failure_category=product
    cli_command "CREATE UNPACED DOMAIN ${second_growth_domain};" >"${case_dir}/create-domain.txt" 2>&1
    cp "${script_dir}/fixtures/second-growth.plexus" "${artifact_dir}/fixtures/second-growth.plexus"
    second_growth_cli "$(<"${artifact_dir}/fixtures/second-growth.plexus")" >"${case_dir}/configure-plexus.txt" 2>&1 \
        || second_growth_fail product 'the second-growth graph could not be installed; see second-growth/configure-plexus.txt'
    second_growth_cli 'START;' >"${case_dir}/start.txt" 2>&1
    second_growth_negative_snapshot "${case_dir}" before
}

second_growth_negative_snapshot() {
    local case_dir="$1"
    local label="$2"
    capture_all_metrics "${case_dir}/metrics-${label}" \
        || second_growth_fail observation "could not capture the node metrics ${label}"
    "${script_dir}/negative-outcomes.sh" snapshot --domain "${second_growth_domain}" \
        --ingestor second_in --emitter second_out \
        --output "${case_dir}/negative-outcomes-${label}.json" \
        "${case_dir}/metrics-${label}"/metrics-*.txt \
        || second_growth_fail observation "could not read the negative-outcome counters ${label}"
}

second_growth_produce() {
    local round="$1"
    local count="$2"
    local fixture="${artifact_dir}/fixtures/second-growth-${round}.ndjson"
    jq -nc --arg run_id "${run_id}" --argjson round "${round}" \
        --argjson customers "${second_growth_customers}" --argjson partitions "${second_growth_first_count}" \
        -f "${script_dir}/fixtures/generate-second-growth.jq" >"${fixture}"
    burst_load_produce second-growth "${second_growth_input}" "${fixture}" placed "${count}" \
        || second_growth_fail controller "round ${round} was not produced; see traffic/second-growth-bursts.ndjson"
}

second_growth_delivered() {
    local case_dir="$1"
    local delivered
    delivered="$(burst_load_placed_end "${second_growth_output}" "${second_growth_third_count}")" || return 1
    jq -nc --argjson at_ms "$(epoch_ms)" --argjson delivered "${delivered}" \
        --argjson expected "${second_growth_expected}" \
        '{at_ms: $at_ms, delivered: $delivered, expected: $expected}' >>"${case_dir}/settle.ndjson"
    ((delivered >= second_growth_expected))
}

second_growth_settle() {
    local case_dir="$1"
    local step="$2"
    local rounds="$3"
    second_growth_expected=$((second_growth_expected + rounds * second_growth_customers))
    local delivered=true
    wait_for "the orders of ${step} delivered" "${second_growth_settle_bound}" \
        second_growth_delivered "${case_dir}" || delivered=false
    second_growth_record_step "${case_dir}" "${step}" "${delivered}" null
}

second_growth_record_step() {
    local case_dir="$1"
    local step="$2"
    local delivered="$3"
    local ended="$4"
    jq -nc --arg step "${step}" --argjson delivered "${delivered}" --argjson ended "${ended}" \
        --argjson at_ms "$(epoch_ms)" \
        '{step: $step, delivered: $delivered, ended: $ended, at_ms: $at_ms}' >>"${case_dir}/steps.ndjson"
    if [[ "${delivered}" == false || "${ended}" == false ]]; then
        second_growth_broken=true
    fi
}

second_growth_describe() {
    local file="$1"
    local compose_call_timeout="${second_growth_describe_bound}"
    rm -f "${file}.json"
    second_growth_cli 'DESCRIBE PARAMETRIZER by_second_key;' "${file}.stderr" >"${file}.txt" || return 1
    jq -Rs -L "${script_dir}" 'include "parametrizer-description"; parametrizer_description' \
        "${file}.txt" >"${file}.json"
}

second_growth_followed() {
    local file="$1"
    local previous="$2"
    local next="$3"
    second_growth_describe "${file}" \
        && jq -e --argjson previous "${previous}" --argjson next "${next}" \
            '.partitions == $next and .external_partitions == $next and .previous == $previous' \
            "${file}.json" >/dev/null
}

second_growth_change_ended() {
    local file="$1"
    local count="$2"
    second_growth_describe "${file}" || return 1
    jq -e --argjson count "${count}" '.partitions == $count and .previous == null' \
        "${file}.json" >/dev/null
}

second_growth_grow_topic() {
    local case_dir="$1"
    local label="$2"
    local previous="$3"
    local next="$4"
    phase "second growth: grow topic to ${next} partitions"
    broker_admin /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker:9092 --alter \
        --topic "${second_growth_input}" --partitions "${next}" \
        >"${case_dir}/grow-${label}.txt" 2>&1 \
        || second_growth_fail setup "the broker did not grow ${second_growth_input} to ${next}; see second-growth/grow-${label}.txt"
    failure_category=product
    wait_for "the ${next} partitions of ${label}" "${second_growth_follow_bound}" \
        second_growth_followed "${case_dir}/grown-${label}" "${previous}" "${next}" \
        || second_growth_fail product "the parametrizer never got ${next} partitions; see second-growth/grown-${label}.txt"
}

second_growth_verify() {
    local case_dir="$1"
    phase 'second growth: verdict'
    failure_category=observation
    burst_load_placed_read "${second_growth_input}" "${second_growth_third_count}" "${case_dir}/accepted.ndjson" \
        || second_growth_fail observation 'the accepted orders could not be read'
    burst_load_placed_read "${second_growth_output}" "${second_growth_third_count}" "${case_dir}/placed.ndjson" \
        || second_growth_fail observation 'the delivered orders could not be read'
    jq -c '.record | select(.sequence != 3) | . + {content: .order_name}' "${case_dir}/accepted.ndjson" >"${case_dir}/expected.ndjson"
    jq -c '.record | del(.row_order) | . + {content: .order_name}' "${case_dir}/placed.ndjson" >"${case_dir}/delivered.ndjson"
    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${case_dir}/delivered.ndjson" \
        --result "${case_dir}/delivery.json" --source "orders=${case_dir}/expected.ndjson" \
        --negative-outcomes "${case_dir}/negative-outcomes-before.json" "${case_dir}/negative-outcomes-after.json" \
        >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || second_growth_fail observation 'the delivery ledger could not be verified'
    jq -n --slurpfile steps "${case_dir}/steps.ndjson" --slurpfile delivery "${case_dir}/delivery.json" \
        --slurpfile placed "${case_dir}/placed.ndjson" \
        -f "${script_dir}/verify-second-growth.jq" >"${case_dir}/verdict.json" \
        || second_growth_fail observation 'could not judge the second-growth evidence'
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    local symptom
    while IFS= read -r symptom; do
        recovery_finding "${case_dir}" "${symptom}; see second-growth/verdict.json"
    done < <(jq -r '.symptoms[] | .name
        + (if .customers then " of \(.customers) customers whose \(.placed_first) order came first" else "" end)
        + (if .step then " in \(.step)" else "" end)' "${case_dir}/verdict.json")
}

run_second_growth() {
    local case_dir="${artifact_dir}/second-growth"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"

    second_growth_install "${case_dir}"
    phase 'second growth: round 0 on 4 partitions'
    second_growth_produce 0 "${second_growth_first_count}"
    second_growth_settle "${case_dir}" 'round 0' 1
    [[ "${second_growth_broken}" == false ]] \
        || second_growth_fail product 'round 0 did not arrive; see second-growth/settle.ndjson'

    second_growth_grow_topic "${case_dir}" first "${second_growth_first_count}" "${second_growth_second_count}"
    phase 'second growth: split customers across two epoch-2 partitions'
    second_growth_produce 1 "${second_growth_second_count}"
    second_growth_settle "${case_dir}" 'round 1' 1
    [[ "${second_growth_broken}" == false ]] \
        || second_growth_fail product 'round 1 did not arrive; see second-growth/settle.ndjson'
    second_growth_produce 2 "${second_growth_second_count}"
    second_growth_settle "${case_dir}" 'round 2' 1
    [[ "${second_growth_broken}" == false ]] \
        || second_growth_fail product 'round 2 did not arrive; see second-growth/settle.ndjson'
    local first_ended=true
    wait_for 'first growth ended' "${second_growth_end_bound}" \
        second_growth_change_ended "${case_dir}/ended-first" "${second_growth_second_count}" || first_ended=false
    second_growth_record_step "${case_dir}" 'first growth' null "${first_ended}"

    if [[ "${second_growth_broken}" == false ]]; then
        second_growth_grow_topic "${case_dir}" second "${second_growth_second_count}" "${second_growth_third_count}"
        phase 'second growth: repeat and probe orders on third partition'
        second_growth_produce 3 "${second_growth_third_count}"
        second_growth_produce 4 "${second_growth_third_count}"
        second_growth_settle "${case_dir}" 'round 4' 1
        if [[ "${second_growth_broken}" == false ]]; then
            second_growth_produce 5 "${second_growth_third_count}"
            second_growth_settle "${case_dir}" 'round 5' 1
        fi
        local second_ended=true
        wait_for 'second growth ended' "${second_growth_end_bound}" \
            second_growth_change_ended "${case_dir}/ended-second" "${second_growth_third_count}" || second_ended=false
        second_growth_record_step "${case_dir}" 'second growth' null "${second_ended}"
    fi

    sleep "${second_growth_quiet_seconds}"
    second_growth_negative_snapshot "${case_dir}" after

    second_growth_verify "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/second-growth-progress.json"
}
