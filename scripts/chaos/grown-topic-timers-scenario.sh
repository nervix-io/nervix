#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# grown-topic-timers scenario: a Kafka topic grows while a window processor holds open 30-second
# windows for 64 customers, and a short waiting order moves half of the customers to their new
# partition before their windows close. Nothing further is sent.
#
# The domain chaos_grown_timers installs fixtures/grown-topic-timers.plexus. A junction holds short
# orders back so round 0 (long) opens a 30-second window for every customer in partitions 0..3, the
# topic grows to 8 partitions, and round 1 (short) moves 32 customers to partitions 4..7 in the
# parametrizer without sending anything further to the window processor. Without the fix, the
# former partition's window unit closes those 32 windows while their customers no longer appear in
# the former partition's branch list, so the downstream deduplicator refuses and loses every one of
# those 32 totals.
#
# compose.grown-topic.yaml sets NERVIX_RUNTIME_BRANCH_EXPIRATION_SCAN to 60s, twice the 30-second
# window width, so the scenario verifies that every owed total arrives in about the time the
# statement promises (well before the 60-second scan) without waiting for another customer order,
# and that the partition-count change ends.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"

grown_topic_timers_domain=chaos_grown_timers
grown_topic_timers_input=chaos_grown_timers_input
grown_topic_timers_output=chaos_grown_timers_output
grown_topic_timers_first_count=4
grown_topic_timers_next_count=8
grown_topic_timers_customers=64
# Matches WIDTH 30s DURATION in fixtures/grown-topic-timers.plexus.
grown_topic_timers_window_seconds=30
# Matches NERVIX_RUNTIME_BRANCH_EXPIRATION_SCAN in compose.grown-topic.yaml.
grown_topic_timers_scan_seconds=60
grown_topic_timers_follow_bound=90
# Totals must arrive shortly after the 30-second window closes, without waiting for the 60s scan.
grown_topic_timers_settle_bound=55
grown_topic_timers_end_bound=240
grown_topic_timers_describe_bound=20
grown_topic_timers_quiet_seconds=10
grown_topic_timers_expected=0
grown_topic_timers_opened_ms=0
grown_topic_timers_grown_ms=0
grown_topic_timers_broken=false

grown_topic_timers_fail() {
    recovery_fail "$@"
}

grown_topic_timers_cli() {
    run_cli "${grown_topic_timers_domain}" "$@"
}

grown_topic_timers_install() {
    local case_dir="$1"
    phase 'grown topic timers: install the graph'
    failure_category=product
    cli_command "CREATE UNPACED DOMAIN ${grown_topic_timers_domain};" >"${case_dir}/create-domain.txt" 2>&1
    cp "${script_dir}/fixtures/grown-topic-timers.plexus" "${artifact_dir}/fixtures/grown-topic-timers.plexus"
    grown_topic_timers_cli "$(<"${artifact_dir}/fixtures/grown-topic-timers.plexus")" \
        >"${case_dir}/configure-plexus.txt" 2>&1 \
        || grown_topic_timers_fail product 'the grown-topic-timers graph could not be installed; see grown-topic-timers/configure-plexus.txt'
    grown_topic_timers_cli 'START;' >"${case_dir}/start.txt" 2>&1
    grown_topic_timers_negative_snapshot "${case_dir}" before
}

grown_topic_timers_negative_snapshot() {
    local case_dir="$1"
    local label="$2"
    capture_all_metrics "${case_dir}/metrics-${label}" \
        || grown_topic_timers_fail observation "could not capture the node metrics ${label}"
    "${script_dir}/negative-outcomes.sh" snapshot --domain "${grown_topic_timers_domain}" \
        --ingestor grown_timers_in --emitter grown_timers_out \
        --output "${case_dir}/negative-outcomes-${label}.json" \
        "${case_dir}/metrics-${label}"/metrics-*.txt \
        || grown_topic_timers_fail observation "could not read the negative-outcome counters ${label}"
}

grown_topic_timers_produce() {
    local round="$1"
    local count="$2"
    local fixture="${artifact_dir}/fixtures/grown-topic-timers-${round}.ndjson"
    jq -nc --arg run_id "${run_id}" --argjson round "${round}" \
        --argjson customers "${grown_topic_timers_customers}" \
        --argjson partitions "${grown_topic_timers_first_count}" \
        -f "${script_dir}/fixtures/generate-grown-topic-timers.jq" >"${fixture}"
    burst_load_produce grown-topic-timers "${grown_topic_timers_input}" "${fixture}" placed "${count}" \
        || grown_topic_timers_fail controller "round ${round} was not produced; see traffic/grown-topic-timers-bursts.ndjson"
}

grown_topic_timers_delivered() {
    local case_dir="$1"
    local delivered
    delivered="$(burst_load_placed_end "${grown_topic_timers_output}" "${grown_topic_timers_next_count}")" || return 1
    jq -nc --argjson at_ms "$(epoch_ms)" --argjson delivered "${delivered}" \
        --argjson expected "${grown_topic_timers_expected}" \
        '{at_ms: $at_ms, delivered: $delivered, expected: $expected}' >>"${case_dir}/settle.ndjson"
    ((delivered >= grown_topic_timers_expected))
}

grown_topic_timers_record_step() {
    local case_dir="$1"
    local step="$2"
    local delivered="$3"
    local ended="$4"
    jq -nc --arg step "${step}" --argjson delivered "${delivered}" --argjson ended "${ended}" \
        --argjson at_ms "$(epoch_ms)" \
        '{step: $step, delivered: $delivered, ended: $ended, at_ms: $at_ms}' >>"${case_dir}/steps.ndjson"
    if [[ "${delivered}" == false || "${ended}" == false ]]; then
        grown_topic_timers_broken=true
    fi
}

grown_topic_timers_describe() {
    local file="$1"
    local compose_call_timeout="${grown_topic_timers_describe_bound}"
    rm -f "${file}.json"
    grown_topic_timers_cli 'DESCRIBE PARAMETRIZER by_grown_timer_key;' "${file}.stderr" >"${file}.txt" || return 1
    jq -Rs -L "${script_dir}" 'include "parametrizer-description"; parametrizer_description' \
        "${file}.txt" >"${file}.json"
}

grown_topic_timers_followed() {
    local file="$1"
    local asked_ms
    asked_ms="$(epoch_ms)"
    if grown_topic_timers_describe "${file}" && jq -e --argjson first "${grown_topic_timers_first_count}" \
        --argjson next "${grown_topic_timers_next_count}" \
        '.partitions == $next and .external_partitions == $next and .previous == $first' \
        "${file}.json" >/dev/null; then
        return 0
    fi
    grown_topic_timers_grown_ms="${asked_ms}"
    return 1
}

grown_topic_timers_customers_placed() {
    local file="$1"
    jq -e --argjson count "${grown_topic_timers_next_count}" --argjson taken "$((grown_topic_timers_customers / 2))" '
        [.units[] | select(.kind == "parametrizer")]
        | length == $count and all(.held == 0 and .claiming == 0 and .waiting == 0)
          and (map(.claimed) | add) == $taken' "${file}.json" >/dev/null
}

grown_topic_timers_first_placed() {
    grown_topic_timers_describe "$1" && grown_topic_timers_customers_placed "$1"
}

# True once every initial partition's window unit has opened all 16 customers' windows from round 0.
grown_topic_timers_windows_opened() {
    local file="$1"
    grown_topic_timers_describe "$1" || return 1
    jq -e --argjson first "${grown_topic_timers_first_count}" \
        --argjson per_partition "$((grown_topic_timers_customers / grown_topic_timers_first_count))" '
        [.units[] | select(.kind == "window")]
        | length == $first and all(.held == $per_partition)' "${file}.json" >/dev/null
}

grown_topic_timers_change_ended() {
    local file="$1"
    grown_topic_timers_describe "${file}" || return 1
    jq -e --argjson next "${grown_topic_timers_next_count}" '.partitions == $next and .previous == null' \
        "${file}.json" >/dev/null
}

grown_topic_timers_verify() {
    local case_dir="$1"
    phase 'grown topic timers: verdict'
    failure_category=observation
    burst_load_placed_read "${grown_topic_timers_input}" "${grown_topic_timers_next_count}" "${case_dir}/accepted.ndjson" \
        || grown_topic_timers_fail observation 'the accepted orders could not be read'
    burst_load_placed_read "${grown_topic_timers_output}" "${grown_topic_timers_next_count}" "${case_dir}/placed.ndjson" \
        || grown_topic_timers_fail observation 'the delivered totals could not be read'
    jq -c '.record | select(.sequence == 0)
        | {event_id, branch_name, sequence, content: "total", placed_first, expected_partition, total: .amount}' \
        "${case_dir}/accepted.ndjson" >"${case_dir}/expected.ndjson"
    jq -c '.record' "${case_dir}/placed.ndjson" >"${case_dir}/delivered.ndjson"
    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${case_dir}/delivered.ndjson" \
        --result "${case_dir}/delivery.json" --source "totals=${case_dir}/expected.ndjson" \
        --negative-outcomes "${case_dir}/negative-outcomes-before.json" "${case_dir}/negative-outcomes-after.json" \
        >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || grown_topic_timers_fail observation 'the delivery ledger could not be verified'
    jq -n --slurpfile steps "${case_dir}/steps.ndjson" --slurpfile delivery "${case_dir}/delivery.json" \
        --slurpfile expected "${case_dir}/expected.ndjson" --slurpfile placed "${case_dir}/placed.ndjson" \
        --slurpfile window "${case_dir}/window.json" \
        -f "${script_dir}/verify-grown-topic-timers.jq" >"${case_dir}/verdict.json" \
        || grown_topic_timers_fail observation 'could not judge the grown-topic-timers evidence'
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    local symptom
    while IFS= read -r symptom; do
        recovery_finding "${case_dir}" "${symptom}; see grown-topic-timers/verdict.json"
    done < <(jq -r '.symptoms[] | .name
        + (if .customers then " of \(.customers) customers whose \(.placed_first) order came first" else "" end)
        + (if .step then " in \(.step)" else "" end)' "${case_dir}/verdict.json")
}

run_grown_topic_timers() {
    local case_dir="${artifact_dir}/grown-topic-timers"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"

    grown_topic_timers_install "${case_dir}"

    phase 'grown topic timers: open the windows'
    grown_topic_timers_opened_ms="$(epoch_ms)"
    grown_topic_timers_produce 0 "${grown_topic_timers_first_count}"
    # Give the 4 initial partitions a moment to ingest round 0 before growing, then grow immediately
    # so the move happens well inside the 30-second window.
    sleep 2

    phase 'grown topic timers: the topic grows'
    broker_admin /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker:9092 --alter \
        --topic "${grown_topic_timers_input}" --partitions "${grown_topic_timers_next_count}" \
        >"${case_dir}/grow-topic.txt" 2>&1 \
        || grown_topic_timers_fail setup "the broker did not grow ${grown_topic_timers_input}; see grown-topic-timers/grow-topic.txt"
    grown_topic_timers_grown_ms="$(epoch_ms)"
    failure_category=product
    wait_for "the partitions of the grown topic" "${grown_topic_timers_follow_bound}" \
        grown_topic_timers_followed "${case_dir}/grown" \
        || grown_topic_timers_fail product "the parametrizer never got the ${grown_topic_timers_next_count} partitions of its topic; see grown-topic-timers/grown.txt"

    phase 'grown topic timers: move half the customers while their windows are open'
    grown_topic_timers_produce 1 "${grown_topic_timers_next_count}"
    wait_for 'the moving orders of round 1 placed' "${grown_topic_timers_settle_bound}" \
        grown_topic_timers_first_placed "${case_dir}/placed" \
        || grown_topic_timers_fail product 'the parametrizer never placed the moving orders of round 1; see grown-topic-timers/placed.txt'
    local placed_elapsed_ms=$(($(epoch_ms) - grown_topic_timers_opened_ms))
    if ((placed_elapsed_ms >= grown_topic_timers_window_seconds * 1000)); then
        grown_topic_timers_fail observation "round 1 was placed ${placed_elapsed_ms} ms after round 0, so the ${grown_topic_timers_window_seconds}s windows may already have closed before the move"
    fi

    phase 'grown topic timers: wait for every owed window total'
    grown_topic_timers_expected="${grown_topic_timers_customers}"
    local delivered=true
    wait_for 'all 64 window totals delivered' "${grown_topic_timers_settle_bound}" \
        grown_topic_timers_delivered "${case_dir}" || delivered=false
    local totals_elapsed_ms=$(($(epoch_ms) - grown_topic_timers_grown_ms))
    local delivered_after_scan=false
    if [[ "${delivered}" == true ]] && ((totals_elapsed_ms >= grown_topic_timers_scan_seconds * 1000)); then
        delivered_after_scan=true
    fi
    jq -n --argjson placed_elapsed_ms "${placed_elapsed_ms}" \
        --argjson totals_elapsed_ms "${totals_elapsed_ms}" \
        --argjson window_ms "$((grown_topic_timers_window_seconds * 1000))" \
        --argjson scan_ms "$((grown_topic_timers_scan_seconds * 1000))" \
        --argjson delivered_after_scan "${delivered_after_scan}" \
        '{placed_elapsed_ms: $placed_elapsed_ms, totals_elapsed_ms: $totals_elapsed_ms,
          window_ms: $window_ms, scan_ms: $scan_ms, delivered_after_scan: $delivered_after_scan}' \
        >"${case_dir}/window.json"
    grown_topic_timers_record_step "${case_dir}" 'window totals' "${delivered}" null

    local ended=true
    wait_for 'the change of the partition count ended' "${grown_topic_timers_end_bound}" \
        grown_topic_timers_change_ended "${case_dir}/ended" || ended=false
    grown_topic_timers_record_step "${case_dir}" 'the growth' null "${ended}"
    sleep "${grown_topic_timers_quiet_seconds}"
    grown_topic_timers_negative_snapshot "${case_dir}" after

    grown_topic_timers_verify "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/grown-topic-timers-progress.json"
}
