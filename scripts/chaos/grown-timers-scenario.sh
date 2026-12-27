#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# grown-timers scenario: a Kafka topic grows, each customer's pre-growth time window closes on its
# own timer in its former partition, and then half of the customers send a repeated first order and
# a follow-up order to their new partition while the other half stay quiet.
#
# The domain chaos_grown_timers installs fixtures/grown-timers.plexus. The parametrizer inherits the
# topic's partitions (4 -> 8) with TTL 60s. Each customer opens a 40-second window with round 0 in
# its former partition. After the topic grows to 8 partitions, the 40-second windows close on their
# own timer, carrying their pre-growth origin through a downstream deduplicator and materialized
# relay. Those timer rows must not confirm the customers in their former partitions: when the moving
# half arrives in partitions 4..7, its deduplicator state and materialized window total must follow
# it there (dropping round 1 and delivering round 2 with the window total), and the quiet half must
# still expire after TTL so the partition transition retires.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"

grown_timers_domain=chaos_grown_timers
grown_timers_input=chaos_grown_timers_input
grown_timers_orders=chaos_grown_timers_orders
grown_timers_totals=chaos_grown_timers_totals
grown_timers_first_count=4
grown_timers_next_count=8
grown_timers_customers=64
grown_timers_moving_customers=$((grown_timers_customers / 2))
grown_timers_follow_bound=90
grown_timers_settle_bound=120
grown_timers_totals_bound=150
grown_timers_end_bound=240
grown_timers_describe_bound=20
grown_timers_quiet_seconds=10
grown_timers_expected_orders=0
grown_timers_broken=false

grown_timers_fail() {
    recovery_fail "$@"
}

grown_timers_cli() {
    run_cli "${grown_timers_domain}" "$@"
}

grown_timers_install() {
    local case_dir="$1"
    phase 'grown timers: install the graph'
    failure_category=product
    cli_command "CREATE UNPACED DOMAIN ${grown_timers_domain};" >"${case_dir}/create-domain.txt" 2>&1
    cp "${script_dir}/fixtures/grown-timers.plexus" "${artifact_dir}/fixtures/grown-timers.plexus"
    grown_timers_cli "$(<"${artifact_dir}/fixtures/grown-timers.plexus")" >"${case_dir}/configure-plexus.txt" 2>&1 \
        || grown_timers_fail product 'the grown-timers graph could not be installed; see grown-timers/configure-plexus.txt'
    grown_timers_cli 'START;' >"${case_dir}/start.txt" 2>&1
    grown_timers_negative_snapshot "${case_dir}" before
}

grown_timers_negative_snapshot() {
    local case_dir="$1"
    local label="$2"
    capture_all_metrics "${case_dir}/metrics-${label}" \
        || grown_timers_fail observation "could not capture the node metrics ${label}"
    "${script_dir}/negative-outcomes.sh" snapshot --domain "${grown_timers_domain}" \
        --ingestor timer_in --emitter timer_orders_out \
        --output "${case_dir}/negative-outcomes-${label}.json" \
        "${case_dir}/metrics-${label}"/metrics-*.txt \
        || grown_timers_fail observation "could not read the negative-outcome counters ${label}"
}

grown_timers_produce() {
    local round="$1"
    local count="$2"
    local fixture="${artifact_dir}/fixtures/grown-timers-${round}.ndjson"
    jq -nc --arg run_id "${run_id}" --argjson round "${round}" \
        --argjson customers "${grown_timers_customers}" --argjson partitions "${grown_timers_first_count}" \
        -f "${script_dir}/fixtures/generate-grown-timers.jq" >"${fixture}"
    burst_load_produce grown-timers "${grown_timers_input}" "${fixture}" placed "${count}" \
        || grown_timers_fail controller "round ${round} was not produced; see traffic/grown-timers-bursts.ndjson"
}

grown_timers_orders_delivered() {
    local case_dir="$1"
    local delivered
    delivered="$(burst_load_placed_end "${grown_timers_orders}" "${grown_timers_next_count}")" || return 1
    jq -nc --argjson at_ms "$(epoch_ms)" --argjson delivered "${delivered}" \
        --argjson expected "${grown_timers_expected_orders}" \
        '{at_ms: $at_ms, delivered: $delivered, expected: $expected}' >>"${case_dir}/settle-orders.ndjson"
    ((delivered >= grown_timers_expected_orders))
}

grown_timers_totals_delivered() {
    local case_dir="$1"
    local delivered
    delivered="$(burst_load_placed_end "${grown_timers_totals}" "${grown_timers_next_count}")" || return 1
    jq -nc --argjson at_ms "$(epoch_ms)" --argjson delivered "${delivered}" \
        --argjson expected "${grown_timers_customers}" \
        '{at_ms: $at_ms, delivered: $delivered, expected: $expected}' >>"${case_dir}/settle-totals.ndjson"
    ((delivered >= grown_timers_customers))
}

grown_timers_record_step() {
    local case_dir="$1"
    local step="$2"
    local delivered="$3"
    local ended="$4"
    jq -nc --arg step "${step}" --argjson delivered "${delivered}" --argjson ended "${ended}" \
        --argjson at_ms "$(epoch_ms)" \
        '{step: $step, delivered: $delivered, ended: $ended, at_ms: $at_ms}' >>"${case_dir}/steps.ndjson"
    if [[ "${delivered}" == false || "${ended}" == false ]]; then
        grown_timers_broken=true
    fi
}

grown_timers_settle_orders() {
    local case_dir="$1"
    local step="$2"
    local count="$3"
    grown_timers_expected_orders=$((grown_timers_expected_orders + count))
    local delivered=true
    wait_for "the orders of ${step} delivered" "${grown_timers_settle_bound}" \
        grown_timers_orders_delivered "${case_dir}" || delivered=false
    grown_timers_record_step "${case_dir}" "${step}" "${delivered}" null
}

grown_timers_describe() {
    local file="$1"
    local compose_call_timeout="${grown_timers_describe_bound}"
    rm -f "${file}.json"
    grown_timers_cli 'DESCRIBE PARAMETRIZER by_timer_key;' "${file}.stderr" >"${file}.txt" || return 1
    jq -Rs -L "${script_dir}" 'include "parametrizer-description"; parametrizer_description' \
        "${file}.txt" >"${file}.json"
}

grown_timers_followed() {
    local file="$1"
    if grown_timers_describe "${file}" && jq -e --argjson first "${grown_timers_first_count}" \
        --argjson next "${grown_timers_next_count}" \
        '.partitions == $next and .external_partitions == $next and .previous == $first' \
        "${file}.json" >/dev/null; then
        return 0
    fi
    return 1
}

grown_timers_change_ended() {
    local file="$1"
    grown_timers_describe "${file}" || return 1
    jq -e --argjson next "${grown_timers_next_count}" '.partitions == $next and .previous == null' \
        "${file}.json" >/dev/null
}

grown_timers_verify() {
    local case_dir="$1"
    phase 'grown timers: verdict'
    failure_category=observation
    burst_load_placed_read "${grown_timers_input}" "${grown_timers_next_count}" "${case_dir}/accepted.ndjson" \
        || grown_timers_fail observation 'the accepted orders could not be read'
    burst_load_placed_read "${grown_timers_orders}" "${grown_timers_next_count}" "${case_dir}/placed.ndjson" \
        || grown_timers_fail observation 'the delivered orders could not be read'
    burst_load_placed_read "${grown_timers_totals}" "${grown_timers_next_count}" "${case_dir}/totals.ndjson" \
        || grown_timers_fail observation 'the delivered window totals could not be read'
    jq -c '.record | select(.sequence != 1)' "${case_dir}/accepted.ndjson" >"${case_dir}/expected.ndjson"
    jq -c '.record | del(.total_order)' "${case_dir}/placed.ndjson" >"${case_dir}/delivered.ndjson"
    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${case_dir}/delivered.ndjson" \
        --result "${case_dir}/delivery.json" --source "orders=${case_dir}/expected.ndjson" \
        --negative-outcomes "${case_dir}/negative-outcomes-before.json" "${case_dir}/negative-outcomes-after.json" \
        >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || grown_timers_fail observation 'the delivery ledger could not be verified'
    jq -n --slurpfile steps "${case_dir}/steps.ndjson" --slurpfile delivery "${case_dir}/delivery.json" \
        --slurpfile placed "${case_dir}/placed.ndjson" --slurpfile totals "${case_dir}/totals.ndjson" \
        -f "${script_dir}/verify-grown-timers.jq" >"${case_dir}/verdict.json" \
        || grown_timers_fail observation 'could not judge the grown-timers evidence'
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    local symptom
    while IFS= read -r symptom; do
        recovery_finding "${case_dir}" "${symptom}; see grown-timers/verdict.json"
    done < <(jq -r '.symptoms[] | .name
        + (if .customers then " of \(.customers) customers" else "" end)
        + (if .step then " in \(.step)" else "" end)' "${case_dir}/verdict.json")
}

run_grown_timers() {
    local case_dir="${artifact_dir}/grown-timers"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"

    grown_timers_install "${case_dir}"
    phase 'grown timers: round 0 before growth'
    grown_timers_produce 0 "${grown_timers_first_count}"
    grown_timers_settle_orders "${case_dir}" 'round 0' "${grown_timers_customers}"
    [[ "${grown_timers_broken}" == false ]] \
        || grown_timers_fail product 'the initial orders did not arrive; see grown-timers/settle-orders.ndjson'

    phase 'grown timers: the topic grows'
    broker_admin /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker:9092 --alter \
        --topic "${grown_timers_input}" --partitions "${grown_timers_next_count}" \
        >"${case_dir}/grow-topic.txt" 2>&1 \
        || grown_timers_fail setup "the broker did not grow ${grown_timers_input}; see grown-timers/grow-topic.txt"
    failure_category=product
    wait_for "the partitions of the grown topic" "${grown_timers_follow_bound}" \
        grown_timers_followed "${case_dir}/grown" \
        || grown_timers_fail product "the parametrizer never got the ${grown_timers_next_count} partitions of its topic; see grown-timers/grown.txt"

    local totals_before
    totals_before="$(burst_load_placed_end "${grown_timers_totals}" "${grown_timers_next_count}")" \
        || grown_timers_fail observation 'could not observe the totals topic right after growth'
    ((totals_before == 0)) \
        || grown_timers_fail observation "${totals_before} window totals already arrived before the topic growth settled"

    phase 'grown timers: pre-growth windows close after growth'
    local totals_delivered=true
    wait_for 'the pre-growth window totals delivered' "${grown_timers_totals_bound}" \
        grown_timers_totals_delivered "${case_dir}" || totals_delivered=false
    grown_timers_record_step "${case_dir}" 'window totals' "${totals_delivered}" null

    if [[ "${grown_timers_broken}" == false ]]; then
        phase 'grown timers: repeated and follow-up orders in new partitions'
        grown_timers_produce 1 "${grown_timers_next_count}"
        grown_timers_produce 2 "${grown_timers_next_count}"
        grown_timers_settle_orders "${case_dir}" 'round 2' "${grown_timers_moving_customers}"
    fi

    local ended=true
    wait_for 'the change of the partition count ended' "${grown_timers_end_bound}" \
        grown_timers_change_ended "${case_dir}/ended" || ended=false
    grown_timers_record_step "${case_dir}" 'the growth' null "${ended}"
    sleep "${grown_timers_quiet_seconds}"
    grown_timers_negative_snapshot "${case_dir}" after

    grown_timers_verify "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/grown-timers-progress.json"
}
