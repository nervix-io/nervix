#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# restarted-partition scenario: a Kafka topic grows, customers move to their new partitions while
# quiet anchors keep the transition open, every node restarts gracefully, and older orders then
# arrive in the former partitions before repeated orders arrive in the new partitions.
#
# Reuses fixtures/grown-topic.plexus on domain chaos_restarted_partition. Every order is long
# (> 512 B) so grown_collect flushes immediately without holding batches back.
#
#   round 0  first order of 64 customers plus 4 quiet anchors (one per initial partition 0..3)
#   growth   the Kafka topic grows from 4 to 8 partitions
#   round 1  newer order of all 64 customers in partitions 4..7; anchors stay quiet (held=1 on 0..3)
#   restart  graceful rolling restart of every node (stop then start, settled between each)
#   describe check DESCRIBE PARAMETRIZER: partitions 4..7 must still report held=0
#   round 2  older order of all 64 customers in former partitions 0..3
#   round 3  repeated order 0 of all 64 customers in new partitions 4..7 (must be dropped)
#   round 4  new order 4 of all 64 customers in new partitions 4..7 (must see round 0 row)
#   round 5  order 5 of the 4 anchors in new partitions 4..7 so the transition retires
#
# Verdict is strict: zero forgotten-orders (round 3 dropped for every customer), zero forgotten-rows
# (round 0 row preserved for rounds 1, 4, and 5), zero held-after-restart (settled new partitions
# report held=0 after restart), every expected order delivered once from its partition, and the
# transition retires cleanly.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"

rp_domain=chaos_restarted_partition
rp_input=chaos_restarted_partition_input
rp_output=chaos_restarted_partition_output
rp_first_count=4
rp_next_count=8
rp_customers=64
rp_follow_bound=90
rp_settle_bound=90
rp_end_bound=240
rp_describe_bound=20
rp_restart_bound=150
rp_quiet_seconds=10
rp_expected=0
rp_broken=false

rp_fail() {
    recovery_fail "$@"
}

rp_cli() {
    run_cli "${rp_domain}" "$@"
}

rp_install() {
    local case_dir="$1"
    phase 'restarted partition: install the graph'
    failure_category=product
    cli_command "CREATE UNPACED DOMAIN ${rp_domain};" >"${case_dir}/create-domain.txt" 2>&1
    sed -e "s/chaos_grown_input/${rp_input}/g" -e "s/chaos_grown_output/${rp_output}/g" \
        -e "s/input\.sequence = 2/input.sequence = 2 OR input.sequence = 5/" \
        "${script_dir}/fixtures/grown-topic.plexus" >"${artifact_dir}/fixtures/restarted-partition.plexus"
    rp_cli "$(<"${artifact_dir}/fixtures/restarted-partition.plexus")" >"${case_dir}/configure-plexus.txt" 2>&1 \
        || rp_fail product 'the restarted-partition graph could not be installed; see restarted-partition/configure-plexus.txt'
    rp_cli 'START;' >"${case_dir}/start.txt" 2>&1
    rp_negative_snapshot "${case_dir}" before
}

rp_negative_snapshot() {
    local case_dir="$1"
    local label="$2"
    capture_all_metrics "${case_dir}/metrics-${label}" \
        || rp_fail observation "could not capture the node metrics ${label}"
    "${script_dir}/negative-outcomes.sh" snapshot --domain "${rp_domain}" \
        --ingestor grown_in --emitter grown_out \
        --output "${case_dir}/negative-outcomes-${label}.json" \
        "${case_dir}/metrics-${label}"/metrics-*.txt \
        || rp_fail observation "could not read the negative-outcome counters ${label}"
}

rp_produce() {
    local round="$1"
    local count="$2"
    local fixture="${artifact_dir}/fixtures/restarted-partition-${round}.ndjson"
    jq -nc --arg run_id "${run_id}" --argjson round "${round}" \
        --argjson customers "${rp_customers}" --argjson partitions "${rp_first_count}" \
        -f "${script_dir}/fixtures/generate-restarted-partition.jq" >"${fixture}"
    burst_load_produce restarted-partition "${rp_input}" "${fixture}" placed "${count}" \
        || rp_fail controller "round ${round} was not produced; see traffic/restarted-partition-bursts.ndjson"
}

rp_delivered() {
    local case_dir="$1"
    local delivered
    delivered="$(burst_load_placed_end "${rp_output}" "${rp_next_count}")" || return 1
    jq -nc --argjson at_ms "$(epoch_ms)" --argjson delivered "${delivered}" \
        --argjson expected "${rp_expected}" \
        '{at_ms: $at_ms, delivered: $delivered, expected: $expected}' >>"${case_dir}/settle.ndjson"
    ((delivered >= rp_expected))
}

rp_sequence_delivered() {
    local case_dir="$1"
    local seq="$2"
    local expected="$3"
    local snapshot="${case_dir}/placed-seq-${seq}.ndjson"
    burst_load_placed_read "${rp_output}" "${rp_next_count}" "${snapshot}" || return 1
    local count
    count="$(jq -s --argjson seq "${seq}" '[.[] | select(.record.sequence == $seq)] | length' "${snapshot}")" || return 1
    jq -nc --argjson at_ms "$(epoch_ms)" --argjson seq "${seq}" --argjson delivered "${count}" \
        --argjson expected "${expected}" \
        '{at_ms: $at_ms, sequence: $seq, delivered: $delivered, expected: $expected}' >>"${case_dir}/settle.ndjson"
    ((count >= expected))
}

rp_settle() {
    local case_dir="$1"
    local step="$2"
    local count="$3"
    rp_expected=$((rp_expected + count))
    local delivered=true
    wait_for "the orders of ${step} delivered" "${rp_settle_bound}" \
        rp_delivered "${case_dir}" || delivered=false
    rp_record_step "${case_dir}" "${step}" "${delivered}" null
}

rp_settle_sequence() {
    local case_dir="$1"
    local step="$2"
    local seq="$3"
    local count="$4"
    local delivered=true
    wait_for "the orders of ${step} delivered" "${rp_settle_bound}" \
        rp_sequence_delivered "${case_dir}" "${seq}" "${count}" || delivered=false
    rp_record_step "${case_dir}" "${step}" "${delivered}" null
}

rp_record_step() {
    local case_dir="$1"
    local step="$2"
    local delivered="$3"
    local ended="$4"
    jq -nc --arg step "${step}" --argjson delivered "${delivered}" --argjson ended "${ended}" \
        --argjson at_ms "$(epoch_ms)" \
        '{step: $step, delivered: $delivered, ended: $ended, at_ms: $at_ms}' >>"${case_dir}/steps.ndjson"
    if [[ "${delivered}" == false || "${ended}" == false ]]; then
        rp_broken=true
    fi
}

rp_describe() {
    local file="$1"
    local compose_call_timeout="${rp_describe_bound}"
    rm -f "${file}.json"
    rp_cli 'DESCRIBE PARAMETRIZER by_grown_key;' "${file}.stderr" >"${file}.txt" || return 1
    jq -Rs -L "${script_dir}" 'include "parametrizer-description"; parametrizer_description' \
        "${file}.txt" >"${file}.json"
}

rp_followed() {
    local file="$1"
    rp_describe "${file}" && jq -e --argjson first "${rp_first_count}" \
        --argjson next "${rp_next_count}" \
        '.partitions == $next and .external_partitions == $next and .previous == $first' \
        "${file}.json" >/dev/null
}

# True once all 64 customers moved into partitions 4..7 and only the 4 quiet anchors remain held on
# partitions 0..3 across the parametrizer and deduplicator. (grown_rows only writes on rounds 0, 2,
# and 5, so its rows wait in partitions 0..3 until round 2 triggers handover and round 5 moves the
# anchors.)
rp_moved_before_restart() {
    local file="$1"
    rp_describe "${file}" && jq -e --argjson first "${rp_first_count}" \
        --argjson next "${rp_next_count}" --argjson customers "${rp_customers}" '
        .partitions == $next and .previous == $first
        and ([.units[] | select((.kind == "parametrizer" or .kind == "deduplicator") and .unit < $first)]
             | length == 2 * $first and all(.held == 1 and .claiming == 0 and .waiting == 0))
        and ([.units[] | select((.kind == "parametrizer" or .kind == "deduplicator") and .unit >= $first)]
             | length == 2 * ($next - $first)
               and all(.held == 0 and .claiming == 0 and .waiting == 0)
               and (map(.claimed) | add) == 2 * $customers)' "${file}.json" >/dev/null
}

rp_change_ended() {
    local file="$1"
    rp_describe "${file}" || return 1
    jq -e --argjson next "${rp_next_count}" '.partitions == $next and .previous == null' \
        "${file}.json" >/dev/null
}

rp_restart_nodes() {
    local case_dir="$1"
    local host
    for host in "${node_hosts[@]}"; do
        phase "restarted partition: graceful restart of ${host}"
        local node_dir="${case_dir}/restart-${host}"
        mkdir -p "${node_dir}"
        local cid
        cid="$(owned_service_container "${host}")" \
            || rp_fail setup "could not resolve container for ${host}"
        run_bounded 135 docker stop --time 120 "${cid}" >"${node_dir}/stop.txt" 2>&1 \
            || rp_fail product "graceful stop of ${host} failed; see restarted-partition/restart-${host}/stop.txt"
        run_bounded 30 docker start "${cid}" >"${node_dir}/start.txt" 2>&1 \
            || rp_fail setup "docker start of ${host} failed; see restarted-partition/restart-${host}/start.txt"
        wait_for "${host} listeners restored" "${rp_restart_bound}" probe_node "${host}" \
            || rp_fail product "${host} listeners did not return after restart"
        wait_for "cluster settled after ${host} restart" "${rp_restart_bound}" \
            cluster_settled_and_connected "${node_dir}" \
            || rp_fail product "cluster did not settle after ${host} restart"
    done
}

rp_verify() {
    local case_dir="$1"
    phase 'restarted partition: verdict'
    failure_category=observation
    burst_load_placed_read "${rp_input}" "${rp_next_count}" "${case_dir}/accepted.ndjson" \
        || rp_fail observation 'the accepted orders could not be read'
    burst_load_placed_read "${rp_output}" "${rp_next_count}" "${case_dir}/placed.ndjson" \
        || rp_fail observation 'the delivered orders could not be read'
    jq -c '.record | select(.sequence != 3)' "${case_dir}/accepted.ndjson" >"${case_dir}/expected.ndjson"
    jq -c '.record | del(.row_order)' "${case_dir}/placed.ndjson" >"${case_dir}/delivered.ndjson"
    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${case_dir}/delivered.ndjson" \
        --result "${case_dir}/delivery.json" --source "orders=${case_dir}/expected.ndjson" \
        --negative-outcomes "${case_dir}/negative-outcomes-before.json" "${case_dir}/negative-outcomes-after.json" \
        >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || rp_fail observation 'the delivery ledger could not be verified'
    jq -n --argjson first_count "${rp_first_count}" \
        --slurpfile steps "${case_dir}/steps.ndjson" \
        --slurpfile after_restart "${case_dir}/after-restart.json" \
        --slurpfile delivery "${case_dir}/delivery.json" \
        --slurpfile placed "${case_dir}/placed.ndjson" \
        -f "${script_dir}/verify-restarted-partition.jq" >"${case_dir}/verdict.json" \
        || rp_fail observation 'could not judge the restarted-partition evidence'
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    local symptom
    while IFS= read -r symptom; do
        recovery_finding "${case_dir}" "${symptom}; see restarted-partition/verdict.json"
    done < <(jq -r '.symptoms[] | .name
        + (if .customers then " of \(.customers) customers" else "" end)
        + (if .units then " on \(.units) new units (\(.total_held) held)" else "" end)
        + (if .step then " in \(.step)" else "" end)' "${case_dir}/verdict.json")
}

run_restarted_partition() {
    local case_dir="${artifact_dir}/restarted-partition"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"

    rp_install "${case_dir}"
    phase 'restarted partition: round 0 (64 customers + 4 anchors)'
    rp_produce 0 "${rp_first_count}"
    rp_settle "${case_dir}" 'round 0' $((rp_customers + rp_first_count))
    [[ "${rp_broken}" == false ]] \
        || rp_fail product 'round 0 did not arrive; see restarted-partition/settle.ndjson'

    phase 'restarted partition: topic grows from 4 to 8 partitions'
    broker_admin /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker:9092 --alter \
        --topic "${rp_input}" --partitions "${rp_next_count}" \
        >"${case_dir}/grow-topic.txt" 2>&1 \
        || rp_fail setup "the broker did not grow ${rp_input}; see restarted-partition/grow-topic.txt"
    failure_category=product
    wait_for "the partitions of the grown topic" "${rp_follow_bound}" \
        rp_followed "${case_dir}/grown" \
        || rp_fail product "the parametrizer never got ${rp_next_count} partitions; see restarted-partition/grown.txt"

    phase 'restarted partition: round 1 moves 64 customers to new partitions'
    rp_produce 1 "${rp_next_count}"
    rp_settle "${case_dir}" 'round 1' "${rp_customers}"
    wait_for 'all 64 customers settled in partitions 4..7' "${rp_settle_bound}" \
        rp_moved_before_restart "${case_dir}/before-restart" \
        || rp_fail product 'customers did not settle in new partitions before restart; see restarted-partition/before-restart.txt'

    rp_restart_nodes "${case_dir}"
    wait_for 'DESCRIBE PARAMETRIZER after restart' "${rp_follow_bound}" \
        rp_followed "${case_dir}/after-restart" \
        || rp_fail product 'DESCRIBE PARAMETRIZER did not show open transition after restart; see restarted-partition/after-restart.txt'

    phase 'restarted partition: round 2 sends older orders to former partitions'
    rp_produce 2 "${rp_next_count}"
    rp_settle "${case_dir}" 'round 2' "${rp_customers}"

    if [[ "${rp_broken}" == false ]]; then
        phase 'restarted partition: round 3 (repeated) and round 4 (new) in new partitions'
        rp_produce 3 "${rp_next_count}"
        rp_produce 4 "${rp_next_count}"
        rp_settle_sequence "${case_dir}" 'round 4' 4 "${rp_customers}"
    fi

    if [[ "${rp_broken}" == false ]]; then
        phase 'restarted partition: round 5 moves anchors so the transition ends'
        rp_produce 5 "${rp_next_count}"
        rp_settle_sequence "${case_dir}" 'round 5' 5 "${rp_first_count}"
    fi

    local ended=true
    wait_for 'the change of the partition count ended' "${rp_end_bound}" \
        rp_change_ended "${case_dir}/ended" || ended=false
    rp_record_step "${case_dir}" 'the growth' null "${ended}"
    sleep "${rp_quiet_seconds}"
    rp_negative_snapshot "${case_dir}" after

    rp_verify "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/restarted-partition-progress.json"
}
