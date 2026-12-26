#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# moved-relay-order scenario: numbered records for several branches flow from a Kafka ingestor on
# node-2 through an unpartitioned CAPACITY 1 relay on node-1 to an HTTP request emitter on node-3
# whose target holds the first request open so its queue is full. Because node-3 runs only the
# staying emitter, planned moves of the relay do not wait on node-3.
#
# While the emitter is held up:
#   wave 1    numbered records (seq 0) for 200 branches arrive through node-1, filling node-3's
#             emitter queue and piling up behind it after node-3 confirms receipt
#   move      DRAIN NODE node-1 moves the relay to node-2 while node-3's emitter stays held
#   drain+w2  the target shifts from full hold to fast paced responses (25ms each) while wave 2
#             (seq 1) for the same 200 branches streams in 10 reverse-ordered bursts of 20 from
#             node-2 into node-3, then switches to full speed once wave 2 is ingested
#
# The verdict (verify-moved-relay-order.jq) names every branch whose sequences arrived out of order
# under order-broken, and fails on missing, duplicate, changed or unexpected records or if the move
# waited for the held reader.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"

moved_relay_order_domain=chaos_moved_order
moved_relay_order_ingestor=moved_order_ingestor
moved_relay_order_relay=moved_orders
moved_relay_order_emitter=moved_order_emitter
moved_relay_order_input_topic=chaos_moved_order_input
moved_relay_order_branches=200
moved_relay_order_wave1_count=1
moved_relay_order_wave2_count=1
moved_relay_order_per_branch=$((moved_relay_order_wave1_count + moved_relay_order_wave2_count))
moved_relay_order_total=$((moved_relay_order_branches * moved_relay_order_per_branch))
moved_relay_order_slow_delay_ms=25
moved_relay_order_wave2_burst_size=20
moved_relay_order_wave2_burst_gap_seconds=0.25
moved_relay_order_first_owner='node-1'
moved_relay_order_second_owner='node-2'
moved_relay_order_reader_node='node-3'
moved_relay_order_placement_bound=60
moved_relay_order_target_bound=60
moved_relay_order_delivery_bound=120

moved_relay_order_fail() {
    recovery_fail "$@"
}

moved_relay_order_cli() {
    run_cli "${moved_relay_order_domain}" "$1"
}

moved_relay_order_target_call() {
    local method="$1"
    local path="$2"
    compose exec -T moved-relay-order-target \
        python3 -I /opt/chaos/moved-relay-order-target.py --port 8080 --call "${method}" "${path}"
}

moved_relay_order_target_status() {
    moved_relay_order_target_call GET /control/status </dev/null >"$1" 2>"$1.stderr"
}

moved_relay_order_target_ready() {
    moved_relay_order_target_status "$1" || return 1
    jq -e '.holding == true and .in_flight == 0 and .delivered == 0' "$1" >/dev/null
}

moved_relay_order_target_holding_one() {
    moved_relay_order_target_status "$1" || return 1
    jq -e '.holding == true and .in_flight == 1 and .delivered == 0' "$1" >/dev/null
}

moved_relay_order_target_all_delivered() {
    moved_relay_order_target_status "$1" || return 1
    jq -e --argjson total "${moved_relay_order_total}" \
        '.holding == false and .delivered >= $total' "$1" >/dev/null
}

# Writes a JSON array of records [{event_id, branch_name, sequence}] in round-robin branch order
# for sequence range [START, START + COUNT).
moved_relay_order_wave_records() {
    local start="$1"
    local count="$2"
    jq -nc --arg run_id "${run_id}" --argjson branches "${moved_relay_order_branches}" \
        --argjson start "${start}" --argjson count "${count}" '
        [range($start; $start + $count) as $seq
         | range(0; $branches) as $b
         | {event_id: "\($run_id)-k\($b)-s\($seq)", branch_name: "k\($b)", sequence: $seq}]'
}

moved_relay_order_observe_owners() {
    local prefix="$1"
    cli_command 'SHOW CLUSTER STATUS;' >"${prefix}.txt" 2>&1 || return 1
    # shellcheck disable=SC2016
    jq -Rs -L "${script_dir}" --arg domain "${moved_relay_order_domain}" \
        --arg ingestor "${moved_relay_order_ingestor}" \
        --arg relay "${moved_relay_order_relay}" --arg emitter "${moved_relay_order_emitter}" \
        --argjson at_ms "$(epoch_ms)" '
        include "cluster-status-units";
        {at_ms: $at_ms,
         owners: ([status_units[]
                   | select(.domain == $domain and (.name == $ingestor or .name == $relay or .name == $emitter))
                   | {key: .name, value: .owner}] | from_entries)}
    ' "${prefix}.txt" >"${prefix}.json" || return 1
    jq -e --arg ingestor "${moved_relay_order_ingestor}" \
        --arg relay "${moved_relay_order_relay}" --arg emitter "${moved_relay_order_emitter}" \
        '.owners[$ingestor] != null and .owners[$relay] != null and .owners[$emitter] != null' \
        "${prefix}.json" >/dev/null
}

moved_relay_order_owners_match() {
    local prefix="$1"
    local ingestor_owner="$2"
    local relay_owner="$3"
    local emitter_owner="$4"
    moved_relay_order_observe_owners "${prefix}" || return 1
    jq -e --arg ingestor "${moved_relay_order_ingestor}" \
        --arg relay "${moved_relay_order_relay}" --arg emitter "${moved_relay_order_emitter}" \
        --arg i "${ingestor_owner}" --arg r "${relay_owner}" --arg e "${emitter_owner}" \
        '.owners[$ingestor] == $i and .owners[$relay] == $r and .owners[$emitter] == $e' \
        "${prefix}.json" >/dev/null
}

# Publishes one wave to Kafka one sequence round at a time so each sequence produces a distinct
# relay batch per branch, and waits until the Kafka consumer group has committed every record.
moved_relay_order_send_wave() {
    local case_dir="$1"
    local name="$2"
    local start="$3"
    local count="$4"
    local seq batch_file
    for ((seq = start; seq < start + count; seq++)); do
        batch_file="${case_dir}/${name}-s${seq}.ndjson"
        moved_relay_order_wave_records "${seq}" 1 | jq -c '.[]' >"${batch_file}"
        cat "${batch_file}" >>"${case_dir}/accepted.ndjson"
        kcat -b broker:9092 -P -t "${moved_relay_order_input_topic}" -p 0 <"${batch_file}" \
            >"${case_dir}/${name}-s${seq}.out" 2>"${case_dir}/${name}-s${seq}.stderr" \
            || moved_relay_order_fail product "wave ${name} sequence ${seq} failed to publish to Kafka"
        sleep 0.1
    done
}

moved_relay_order_group_offset() {
    local output_file="$1"
    local target="$2"
    broker_admin /opt/kafka/bin/kafka-consumer-groups.sh \
        --bootstrap-server broker:9092 --describe --group chaos_moved_order \
        >"${output_file}" 2>"${output_file}.stderr" </dev/null || return 1
    local offset
    offset="$(awk -v topic="${moved_relay_order_input_topic}" '$2 == topic && $3 == "0" { print $4; exit }' "${output_file}")"
    [[ "${offset}" =~ ^[0-9]+$ ]] && ((offset >= target))
}

moved_relay_order_judge() {
    local case_dir="$1"
    local accepted="$2"
    local output="$3"
    local moves_held="$4"
    jq -n --slurpfile accepted "${accepted}" --slurpfile observed "${output}" \
        --argjson moves_held "${moves_held}" \
        -f "${script_dir}/verify-moved-relay-order.jq" >"${case_dir}/verdict.json" || return 1
    jq --arg scenario "${scenario}" '{scenario: $scenario, verdict_file: "moved-relay-order/verdict.json",
            verdict: .verdict, symptoms: .symptoms}' "${case_dir}/verdict.json" \
        >"${artifact_dir}/results/symptoms.json"
    jq '{scenario, verdict, accepted, delivered, moves_completed_while_reader_held,
         broken_branches: [.order[] | select(.inversions > 0) | .branch]}' \
        "${case_dir}/verdict.json" >"${artifact_dir}/results/${scenario}-progress.json"
}

moved_relay_order_install() {
    local case_dir="$1"
    phase 'moved relay order: graph installation and placement'
    failure_category=product
    cli_command "CREATE UNPACED DOMAIN ${moved_relay_order_domain};" >"${case_dir}/create-domain.txt" 2>&1 \
        || moved_relay_order_fail product "the domain ${moved_relay_order_domain} could not be created"
    cp "${script_dir}/fixtures/moved-relay-order.plexus" "${artifact_dir}/fixtures/moved-relay-order.plexus"
    moved_relay_order_cli "$(<"${artifact_dir}/fixtures/moved-relay-order.plexus")" >"${case_dir}/configure-plexus.txt" 2>&1 \
        || moved_relay_order_fail product 'the moved-relay-order graph could not be installed; see moved-relay-order/configure-plexus.txt'
    moved_relay_order_cli "RELOCATE INGESTOR ${moved_relay_order_ingestor} ONTO NODE ${moved_relay_order_second_owner} IGNORE PREFERENCES;" \
        >"${case_dir}/place-ingestor.txt" 2>&1 \
        || moved_relay_order_fail product 'the ingestor could not be placed on node-2; see moved-relay-order/place-ingestor.txt'
    moved_relay_order_cli "RELOCATE RELAY ${moved_relay_order_relay} ONTO NODE ${moved_relay_order_first_owner} IGNORE PREFERENCES;" \
        >"${case_dir}/place-relay.txt" 2>&1 \
        || moved_relay_order_fail product 'the relay could not be placed on node-1; see moved-relay-order/place-relay.txt'
    moved_relay_order_cli "RELOCATE EMITTER ${moved_relay_order_emitter} ONTO NODE ${moved_relay_order_reader_node} IGNORE PREFERENCES;" \
        >"${case_dir}/place-emitter.txt" 2>&1 \
        || moved_relay_order_fail product 'the emitter could not be placed on node-3; see moved-relay-order/place-emitter.txt'
    wait_for 'initial ingestor, relay and emitter placement' "${moved_relay_order_placement_bound}" \
        moved_relay_order_owners_match "${case_dir}/placed" \
        "${moved_relay_order_second_owner}" "${moved_relay_order_first_owner}" "${moved_relay_order_reader_node}" \
        || moved_relay_order_fail product 'the graph did not take its planned nodes; see moved-relay-order/placed.json'
    moved_relay_order_cli 'START;' >"${case_dir}/start.txt" 2>&1 \
        || moved_relay_order_fail product "START of ${moved_relay_order_domain} was not acknowledged; see moved-relay-order/start.txt"
}

run_moved_relay_order() {
    local case_dir="${artifact_dir}/moved-relay-order"
    mkdir -p "${case_dir}"
    : >"${case_dir}/accepted.ndjson"
    recovery_traffic_startup "${case_dir}"

    phase 'moved relay order: start holding HTTP target'
    failure_category=controller
    compose up -d moved-relay-order-target >"${case_dir}/target-up.txt" 2>&1 \
        || moved_relay_order_fail controller 'moved-relay-order-target could not be started'
    wait_for 'moved-relay-order-target listening' "${moved_relay_order_target_bound}" \
        moved_relay_order_target_ready "${case_dir}/target-ready.json" \
        || moved_relay_order_fail controller 'moved-relay-order-target did not report ready'

    moved_relay_order_install "${case_dir}"

    phase 'moved relay order: wave 1 on node-1 while reader is held'
    failure_category=product
    moved_relay_order_send_wave "${case_dir}" wave1 0 "${moved_relay_order_wave1_count}"
    wait_for 'emitter held on first request' "${moved_relay_order_target_bound}" \
        moved_relay_order_target_holding_one "${case_dir}/held-after-wave1.json" \
        || moved_relay_order_fail product 'the emitter did not reach the held target; see moved-relay-order/held-after-wave1.json'
    local wave1_end=$((moved_relay_order_branches * moved_relay_order_wave1_count))
    wait_for "wave 1 consumed by ingestor (${wave1_end})" "${moved_relay_order_target_bound}" \
        moved_relay_order_group_offset "${case_dir}/wave1-offset.txt" "${wave1_end}" \
        || moved_relay_order_fail product 'wave 1 was not consumed by the ingestor; see moved-relay-order/wave1-offset.txt'

    local moves_held=true
    phase 'moved relay order: DRAIN NODE node-1 while reader is held'
    cli_command "CORDON NODE ${moved_relay_order_reader_node};" >"${case_dir}/cordon-node3.txt" 2>&1 \
        || moved_relay_order_fail product 'CORDON NODE node-3 failed; see moved-relay-order/cordon-node3.txt'
    cli_command "DRAIN NODE ${moved_relay_order_first_owner};" >"${case_dir}/drain-node1.txt" 2>&1 \
        || moved_relay_order_fail product 'DRAIN NODE node-1 failed while reader was held; see moved-relay-order/drain-node1.txt'
    wait_for 'relay on node-2 after DRAIN NODE node-1' "${moved_relay_order_placement_bound}" \
        moved_relay_order_owners_match "${case_dir}/after-drain" \
        "${moved_relay_order_second_owner}" "${moved_relay_order_second_owner}" "${moved_relay_order_reader_node}" \
        || moved_relay_order_fail product 'DRAIN NODE node-1 did not move the relay to node-2; see moved-relay-order/after-drain.json'
    if ! moved_relay_order_target_holding_one "${case_dir}/held-after-drain.json"; then
        moves_held=false
    fi

    phase 'moved relay order: slow reader drains while wave 2 arrives from node-2'
    local wave2_file="${case_dir}/wave2-s${moved_relay_order_wave1_count}.ndjson"
    moved_relay_order_wave_records "${moved_relay_order_wave1_count}" 1 | jq -c 'reverse[]' >"${wave2_file}"
    cat "${wave2_file}" >>"${case_dir}/accepted.ndjson"
    (
        local sent=0
        while IFS= read -r line; do
            printf '%s\n' "${line}"
            sent=$((sent + 1))
            if ((sent % moved_relay_order_wave2_burst_size == 0)); then
                sleep "${moved_relay_order_wave2_burst_gap_seconds}"
            fi
        done <"${wave2_file}"
    ) | kcat -b broker:9092 -P -t "${moved_relay_order_input_topic}" -p 0 \
            -X queue.buffering.max.ms=5 \
        >"${case_dir}/wave2-s${moved_relay_order_wave1_count}.out" \
        2>"${case_dir}/wave2-s${moved_relay_order_wave1_count}.stderr" &
    local wave2_pid=$!
    sleep 0.5
    printf '{"delay_ms":%d}\n' "${moved_relay_order_slow_delay_ms}" \
        | moved_relay_order_target_call POST /control/release >"${case_dir}/release.json" 2>"${case_dir}/release.stderr" \
        || moved_relay_order_fail controller 'could not release moved-relay-order-target into paced mode'
    wait "${wave2_pid}" \
        || moved_relay_order_fail product 'wave 2 failed to publish to Kafka'
    local wave2_end=$((moved_relay_order_branches * (moved_relay_order_wave1_count + moved_relay_order_wave2_count)))
    wait_for "wave 2 consumed by ingestor (${wave2_end})" "${moved_relay_order_target_bound}" \
        moved_relay_order_group_offset "${case_dir}/wave2-offset.txt" "${wave2_end}" \
        || moved_relay_order_fail product 'wave 2 was not consumed by the ingestor; see moved-relay-order/wave2-offset.txt'
    printf '{"delay_ms":0}\n' \
        | moved_relay_order_target_call POST /control/release >"${case_dir}/release-fast.json" 2>"${case_dir}/release-fast.stderr" \
        || moved_relay_order_fail controller 'could not switch moved-relay-order-target to full speed'

    wait_for 'all moved-relay-order records delivered' "${moved_relay_order_delivery_bound}" \
        moved_relay_order_target_all_delivered "${case_dir}/delivered-status.json" \
        || moved_relay_order_fail product 'not all moved-relay-order records arrived after release; see moved-relay-order/delivered-status.json'

    cli_command "UNCORDON NODE ${moved_relay_order_first_owner};" >"${case_dir}/uncordon-node1.txt" 2>&1 \
        || moved_relay_order_fail product 'UNCORDON NODE node-1 failed; see moved-relay-order/uncordon-node1.txt'
    cli_command "UNCORDON NODE ${moved_relay_order_reader_node};" >"${case_dir}/uncordon-node3.txt" 2>&1 \
        || moved_relay_order_fail product 'UNCORDON NODE node-3 failed; see moved-relay-order/uncordon-node3.txt'

    phase 'moved relay order: verdict'
    failure_category=observation
    moved_relay_order_target_call GET /events </dev/null >"${case_dir}/output.ndjson" 2>"${case_dir}/output.stderr" \
        || moved_relay_order_fail observation 'the delivered events could not be read from moved-relay-order-target'
    moved_relay_order_judge "${case_dir}" "${case_dir}/accepted.ndjson" "${case_dir}/output.ndjson" "${moves_held}" \
        || moved_relay_order_fail observation 'the moved-relay-order verdict could not be computed'

    failure_category=product
    local finding
    while IFS= read -r finding; do
        recovery_finding "${case_dir}" "${finding}; see moved-relay-order/verdict.json"
    done < <(jq -r '.symptoms[] | "\(.name): " + (del(.name) | tojson)' "${case_dir}/verdict.json")
    recovery_final_boundary
}
