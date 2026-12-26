#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# lost-relay-owner scenario: a relay's owner dies while a staying junction on another server writes
# into that relay and the relay upstream of that junction fills up. Failover moves both the dead
# server's relay and a consumer of the upstream relay in one swap, so the surviving server must hold
# the upstream relay before replacing the dead relay's route. Every order accepted by the unacked
# Kafka source must arrive once after failover and STOP.
#
# The domain chaos_lost_owner installs fixtures/lost-relay-owner.plexus:
#   node-1: INGESTOR lost_orders (MODE NO ACK), RELAY lost_incoming, JUNCTION lost_first,
#           RELAY lost_between (CAPACITY 1), JUNCTION lost_second
#   node-2: EMITTER lost_out (steady CLI host)
#   node-3: RELAY lost_outgoing, JUNCTION lost_bystander (reads lost_between), RELAY lost_side
#
# Sequence:
#   kill     SIGKILL node-3
#   burst    immediately produce 4 branches x 10 orders one-by-one before failover commits; the
#            first order of each branch blocks in lost_second toward dead node-3, and the rest fill
#            lost_between behind it
#   failover node-1 and node-2 declare node-3 lost and move lost_outgoing and lost_bystander off it
#            in one swap
#   restart  restart node-3 and wait for the cluster to settle
#   stop     STOP chaos_lost_owner and judge strict delivery
#
# On an image without Loop-Free Graph 11, node-1's failover swap holds lost_between first, stalls
# for 30 s waiting for lost_second to drain into dead node-3, fails the try, fences lost_outgoing's
# route on error, rolls back, and refuses the waiting orders — losing them permanently because
# lost_orders runs in MODE NO ACK.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=node-faults.sh
source "${script_dir}/node-faults.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"

lost_relay_owner_domain=chaos_lost_owner
lost_relay_owner_input_topic=chaos_lost_owner_input
lost_relay_owner_output_topic=chaos_lost_owner_output
lost_relay_owner_branches=2
lost_relay_owner_per_branch=16
lost_relay_owner_total=$((lost_relay_owner_branches * lost_relay_owner_per_branch))
lost_relay_owner_sender_node='node-1'
lost_relay_owner_emitter_node='node-2'
lost_relay_owner_killed_node='node-3'
lost_relay_owner_sender_parts='INGESTOR lost_orders, JUNCTION lost_first, JUNCTION lost_second, RELAY lost_incoming, RELAY lost_between'
lost_relay_owner_killed_parts='JUNCTION lost_bystander, RELAY lost_outgoing, RELAY lost_side'
lost_relay_owner_sender_part_names='["lost_orders", "lost_first", "lost_second", "lost_incoming", "lost_between"]'
lost_relay_owner_killed_part_names='["lost_bystander", "lost_outgoing", "lost_side"]'
lost_relay_owner_outage_seconds=65
lost_relay_owner_placement_bound=60
lost_relay_owner_warmup_bound=60
lost_relay_owner_takeover_bound=120
lost_relay_owner_return_bound=180
lost_relay_owner_delivery_bound=60
lost_relay_owner_case_dir=''
lost_relay_owner_burst_fixture=''

lost_relay_owner_fail() {
    recovery_fail "$@"
}

lost_relay_owner_cli() {
    run_cli "${lost_relay_owner_domain}" "$1"
}

lost_relay_owner_fixture() {
    jq -nc --arg run_id "${run_id}" --argjson branches "${lost_relay_owner_branches}" \
        --argjson count "${lost_relay_owner_per_branch}" \
        -f "${script_dir}/fixtures/generate-lost-relay-owner.jq" >"$1"
}

lost_relay_owner_observe_parts() {
    local prefix="$1"
    cli_command 'SHOW CLUSTER STATUS;' >"${prefix}.txt" 2>&1 || return 1
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    jq -Rs -L "${script_dir}" --arg domain "${lost_relay_owner_domain}" \
        --argjson sender "${lost_relay_owner_sender_part_names}" \
        --argjson killed "${lost_relay_owner_killed_part_names}" \
        --argjson at_ms "$(epoch_ms)" '
        include "cluster-status-units";
        ($sender + $killed) as $all
        | {at_ms: $at_ms,
           sender: ([status_units[] | select(.domain == $domain and (.name | IN($sender[])))
                     | {key: .name, value: .owner}] | from_entries),
           killed: ([status_units[] | select(.domain == $domain and (.name | IN($killed[])))
                     | {key: .name, value: .owner}] | from_entries)}
    ' "${prefix}.txt" >"${prefix}.json" || return 1
    jq -e --argjson sender "${lost_relay_owner_sender_part_names}" \
        --argjson killed "${lost_relay_owner_killed_part_names}" '
        (.sender | keys) == ($sender | sort) and (.killed | keys) == ($killed | sort)
    ' "${prefix}.json" >/dev/null
}

lost_relay_owner_placed() {
    lost_relay_owner_observe_parts "$1" || return 1
    jq -e --arg sender "${lost_relay_owner_sender_node}" \
        --arg killed "${lost_relay_owner_killed_node}" '
        all(.sender[]; . == $sender) and all(.killed[]; . == $killed)
    ' "$1.json" >/dev/null
}

lost_relay_owner_replaced() {
    lost_relay_owner_observe_parts "$1" || return 1
    jq -e --arg killed "${lost_relay_owner_killed_node}" '
        all(.killed[]; . != $killed)
    ' "$1.json" >/dev/null
}

lost_relay_owner_before_kill() {
    lost_relay_owner_placed "${lost_relay_owner_case_dir}/before-kill-parts" \
        || lost_relay_owner_fail injection "parts did not keep their placement before killing ${lost_relay_owner_killed_node}; see lost-relay-owner/before-kill-parts.json"
}

lost_relay_owner_warmup_delivered() {
    local end
    end="$(topic_end_offset "${lost_relay_owner_output_topic}")" || return 1
    ((end >= lost_relay_owner_branches))
}

lost_relay_owner_delivered() {
    local case_dir="$1"
    local end
    end="$(topic_end_offset "${lost_relay_owner_output_topic}")" || return 1
    jq -nc --argjson at_ms "$(epoch_ms)" --argjson output_end "${end}" \
        '{at_ms: $at_ms, output_end: $output_end}' >>"${case_dir}/settle.ndjson"
    ((end >= lost_relay_owner_total))
}

lost_relay_owner_during_kill() {
    local steady_host="nervix-${lost_relay_owner_emitter_node#node-}"
    failure_category=controller
    burst_load_produce lost-relay-owner "${lost_relay_owner_input_topic}" \
        "${lost_relay_owner_burst_fixture}" one-by-one \
        || lost_relay_owner_fail controller 'the burst could not be produced after killing the relay owner'
    failure_category=product
    cli_host="${steady_host}"
    wait_for "${lost_relay_owner_killed_node} replaced" "${lost_relay_owner_takeover_bound}" \
        lost_relay_owner_replaced "${lost_relay_owner_case_dir}/taken-over" \
        || lost_relay_owner_fail product "${lost_relay_owner_killed_node} was not replaced; see lost-relay-owner/taken-over.txt"
}

lost_relay_owner_judge() {
    local case_dir="$1"
    local accepted="$2"
    local output="$3"
    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${output}" --source "orders=${accepted}" \
        --result "${case_dir}/delivery.json" >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || return 1
    jq --arg scenario "${scenario}" '{scenario: $scenario, verdict_file: "lost-relay-owner/delivery.json",
            verdict: .verdict, symptoms: .symptoms}' "${case_dir}/delivery.json" \
        >"${artifact_dir}/results/symptoms.json" || return 1
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    jq -n --slurpfile accepted "${accepted}" --slurpfile delivery "${case_dir}/delivery.json" '
        ($delivery[0].sources.orders.missing_ids | map({key: ., value: true}) | from_entries) as $missing
        | $accepted | group_by(.branch_name)
        | {branches: length,
           incomplete: (map({branch: .[0].branch_name, sent: length,
                             missing: (map(select($missing[.event_id] == true)) | length)})
                        | map(select(.missing > 0)))}' \
        >"${case_dir}/branches.json"
}

lost_relay_owner_verify() {
    local case_dir="$1"
    phase 'lost relay owner: verdict'
    failure_category=observation
    burst_load_accepted lost-relay-owner "${lost_relay_owner_input_topic}" "${case_dir}/accepted.ndjson" \
        || lost_relay_owner_fail observation 'the accepted-input ledger could not be read'
    local end
    end="$(topic_end_offset "${lost_relay_owner_output_topic}")" \
        || lost_relay_owner_fail observation 'the output boundary could not be read'
    if ((end > 0)); then
        kcat -q -b broker:9092 -C -t "${lost_relay_owner_output_topic}" -p 0 -o beginning -c "${end}" \
            >"${case_dir}/output.ndjson" 2>"${case_dir}/output.stderr" \
            || lost_relay_owner_fail observation 'the output could not be read'
    else
        : >"${case_dir}/output.ndjson"
    fi
    [[ "$(wc -l <"${case_dir}/output.ndjson")" -eq "${end}" ]] \
        || lost_relay_owner_fail observation "the output ledger does not hold its ${end} records"
    lost_relay_owner_judge "${case_dir}" "${case_dir}/accepted.ndjson" "${case_dir}/output.ndjson" \
        || lost_relay_owner_fail observation 'the strict delivery evidence cannot be judged; see lost-relay-owner/delivery.txt'
    failure_category=product
    local finding
    while IFS= read -r finding; do
        recovery_finding "${case_dir}" "${finding}; see lost-relay-owner/delivery.json"
    done < <(jq -r '.symptoms[] | "\(.name): " + (del(.name) | tojson)' "${case_dir}/delivery.json")
}

lost_relay_owner_install() {
    local case_dir="$1"
    phase 'lost relay owner: graph installation and placement'
    failure_category=product
    cli_command "CREATE UNPACED DOMAIN ${lost_relay_owner_domain};" >"${case_dir}/create-domain.txt" 2>&1 \
        || lost_relay_owner_fail product "the domain ${lost_relay_owner_domain} could not be created"
    cp "${script_dir}/fixtures/lost-relay-owner.plexus" "${artifact_dir}/fixtures/lost-relay-owner.plexus"
    lost_relay_owner_cli "$(<"${artifact_dir}/fixtures/lost-relay-owner.plexus")" >"${case_dir}/configure-plexus.txt" 2>&1 \
        || lost_relay_owner_fail product 'the lost-relay-owner graph could not be installed; see lost-relay-owner/configure-plexus.txt'
    lost_relay_owner_cli "RELOCATE ${lost_relay_owner_sender_parts} ONTO NODE ${lost_relay_owner_sender_node} IGNORE PREFERENCES;" \
        >"${case_dir}/place-sender.txt" 2>&1 \
        || lost_relay_owner_fail product 'the sender-side parts could not be placed; see lost-relay-owner/place-sender.txt'
    lost_relay_owner_cli "RELOCATE EMITTER lost_out ONTO NODE ${lost_relay_owner_emitter_node} IGNORE PREFERENCES;" \
        >"${case_dir}/place-emitter.txt" 2>&1 \
        || lost_relay_owner_fail product 'the emitter could not be placed; see lost-relay-owner/place-emitter.txt'
    lost_relay_owner_cli "RELOCATE ${lost_relay_owner_killed_parts} ONTO NODE ${lost_relay_owner_killed_node} IGNORE PREFERENCES;" \
        >"${case_dir}/place-killed.txt" 2>&1 \
        || lost_relay_owner_fail product 'the killed-node parts could not be placed; see lost-relay-owner/place-killed.txt'
    wait_for "the graph placed across ${lost_relay_owner_sender_node} and ${lost_relay_owner_killed_node}" \
        "${lost_relay_owner_placement_bound}" lost_relay_owner_placed "${case_dir}/placed" \
        || lost_relay_owner_fail product 'the graph did not take its planned nodes; see lost-relay-owner/placed.json'
    lost_relay_owner_cli 'START;' >"${case_dir}/start.txt" 2>&1 \
        || lost_relay_owner_fail product "START of ${lost_relay_owner_domain} was not acknowledged; see lost-relay-owner/start.txt"
}

run_lost_relay_owner() {
    local case_dir="${artifact_dir}/lost-relay-owner"
    local kill_dir="${case_dir}/kill"
    mkdir -p "${kill_dir}/settled"
    lost_relay_owner_case_dir="${case_dir}"
    recovery_traffic_startup "${case_dir}"
    local steady_host="nervix-${lost_relay_owner_emitter_node#node-}"
    cli_host="${steady_host}"
    lost_relay_owner_install "${case_dir}"

    phase 'lost relay owner: prepare burst and warm up consumer'
    failure_category=controller
    lost_relay_owner_fixture "${artifact_dir}/fixtures/lost-relay-owner.ndjson" \
        || lost_relay_owner_fail controller 'the burst could not be generated'
    head -n "${lost_relay_owner_branches}" "${artifact_dir}/fixtures/lost-relay-owner.ndjson" \
        >"${artifact_dir}/fixtures/lost-relay-owner-warmup.ndjson"
    tail -n "+$((lost_relay_owner_branches + 1))" "${artifact_dir}/fixtures/lost-relay-owner.ndjson" \
        >"${artifact_dir}/fixtures/lost-relay-owner-burst.ndjson"
    lost_relay_owner_burst_fixture="${artifact_dir}/fixtures/lost-relay-owner-burst.ndjson"
    burst_load_produce lost-relay-owner "${lost_relay_owner_input_topic}" \
        "${artifact_dir}/fixtures/lost-relay-owner-warmup.ndjson" one-by-one \
        || lost_relay_owner_fail controller 'the warm-up orders could not be produced'
    failure_category=product
    wait_for 'warm-up orders delivered across node-3 before killing it' \
        "${lost_relay_owner_warmup_bound}" lost_relay_owner_warmup_delivered \
        || lost_relay_owner_fail product 'the warm-up orders did not cross node-3 before the fault'

    phase "lost relay owner: kill ${lost_relay_owner_killed_node}, saturate upstream relay, and fail over"
    node_fault_kill "${kill_dir}" "nervix-${lost_relay_owner_killed_node#node-}" \
        "${lost_relay_owner_outage_seconds}" lost_relay_owner_before_kill lost_relay_owner_during_kill
    failure_category=product
    wait_for "the cluster with ${lost_relay_owner_killed_node}" "${lost_relay_owner_return_bound}" \
        cluster_settled_and_connected "${kill_dir}/settled" \
        || lost_relay_owner_fail product "the cluster did not settle once ${lost_relay_owner_killed_node} restarted"
    cli_host="${steady_host}"
    node_fault_check_events "${kill_dir}"
    local delivered=false
    if wait_for "${lost_relay_owner_total} orders on the output" "${lost_relay_owner_delivery_bound}" \
        lost_relay_owner_delivered "${case_dir}"; then
        delivered=true
    fi
    check_support_containers

    phase 'lost relay owner: stop'
    lost_relay_owner_cli 'STOP;' >"${case_dir}/stop.txt" 2>&1 \
        || lost_relay_owner_fail product "STOP of ${lost_relay_owner_domain} was not acknowledged; see lost-relay-owner/stop.txt"

    lost_relay_owner_verify "${case_dir}"
    recovery_final_boundary
    jq -n --arg domain "${lost_relay_owner_domain}" --argjson delivered_before_stop "${delivered}" \
        --slurpfile taken_over "${case_dir}/taken-over.json" \
        --slurpfile branches "${case_dir}/branches.json" \
        --slurpfile symptoms "${artifact_dir}/results/symptoms.json" '
        {domain: $domain, taken_over: $taken_over[0],
         delivered_before_stop: $delivered_before_stop, branches: $branches[0],
         verdict: $symptoms[0].verdict, symptoms: $symptoms[0].symptoms}' \
        >"${artifact_dir}/results/lost-relay-owner-progress.json"
}
