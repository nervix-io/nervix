#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# blocked-replica scenario: a materialized relay on one follower with two replicas (the leader and
# the other follower), a cut between the owner and the follower replica only while the leader still
# reaches both so membership keeps the blocked replica live, newer rows written during the cut, and
# then SIGKILL of the owner so the healthy replica takes over, judged strictly.
#
#   first    alpha and beta write order 1; both replicas copy it before any cut
#   cut      one-way netem cut from the owner to the blocked follower; the leader still reaches both
#            so membership keeps every node live, while the owner's HTTP/2 link to the blocked
#            follower closes on its ping timeout
#   writes   alpha and beta write orders 2, 3 and 4 while the cut stays in place
#   loss     the owner is killed and stays away; the healthy replica (the leader) takes over
#   recall   alpha and beta send recall records and must read order 4 back
#   heal     the owner restarts and the cut heals so the cluster finishes settled
#
# When checkpoint offers loop over replicas sequentially, the offer to the blocked replica waits
# indefinitely for a connection while membership still lists it as live, starving offers to the
# healthy replica so order 4 is lost on failover.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=node-faults.sh
source "${script_dir}/node-faults.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"

blocked_replica_domain=chaos_blocked
blocked_replica_group=chaos_blocked
blocked_replica_relay=blocked_latest
blocked_replica_input_topic=chaos_blocked_input
blocked_replica_output_topic=chaos_blocked_output
# How long the run waits after installing the one-way cut for the existing HTTP/2 connection between
# owner and blocked replica to close on ping timeout (ping_interval=5s + ping_timeout=2.5s = 7.5s
# at node-unavailability-timeout=10s).
blocked_replica_cut_settle_seconds=12
# How long the run holds between writes and before owner loss so snapshots (1s interval) and healthy
# replica catch-up complete. These are scenario holds, never product deadlines.
blocked_replica_write_spacing_seconds=3
blocked_replica_follow_seconds=10
blocked_replica_outage_seconds=5
# External bounds, in seconds.
blocked_replica_settle_bound=60
blocked_replica_placement_bound=60
blocked_replica_takeover_bound=120
blocked_replica_return_bound=180

# Node roles chosen from the settled cluster: the leader is always the healthy replica so Raft
# quorum and membership gossip remain intact across the owner->blocked cut and owner loss.
blocked_replica_owner=''
blocked_replica_blocked=''
blocked_replica_healthy=''
blocked_replica_dir=''

blocked_replica_phase() {
    phase "blocked replica: $1"
}

blocked_replica_cli() {
    run_cli "${blocked_replica_domain}" "$1" "${2:-}"
}

blocked_replica_host() {
    printf 'nervix-%s\n' "${1#node-}"
}

blocked_replica_record_wait() {
    jq -nc --arg step "$2" --argjson reached "$3" '{step: $step, reached: $reached}' >>"$1/waits.ndjson"
}

# Gives every node its part. The leader is the healthy replica so it reaches both followers during
# the cut and keeps quorum with the blocked follower when the owner is killed. Among the two
# followers, the lexicographically smaller one is blocked (first in replica order when smaller than
# the healthy replica), and the other owns the materialized relay.
blocked_replica_choose_nodes() {
    local case_dir="$1"
    mkdir -p "${case_dir}/before"
    wait_for 'the settled cluster and its leader' "${blocked_replica_return_bound}" \
        cluster_settled_and_connected "${case_dir}/before" \
        || recovery_fail product 'the cluster did not settle before the first fault'
    blocked_replica_healthy="$(<"${case_dir}/before/leader.txt")"
    local followers=()
    local node
    for node in "${node_names[@]}"; do
        if [[ "${node}" != "${blocked_replica_healthy}" ]]; then
            followers+=("${node}")
        fi
    done
    ((${#followers[@]} == 2)) \
        || recovery_fail observation "the cluster has ${#followers[@]} followers beside its leader ${blocked_replica_healthy}"
    blocked_replica_blocked="${followers[0]}"
    blocked_replica_owner="${followers[1]}"
    cli_host="$(blocked_replica_host "${blocked_replica_healthy}")"
    jq -n --arg owner "${blocked_replica_owner}" --arg blocked "${blocked_replica_blocked}" \
        --arg healthy "${blocked_replica_healthy}" \
        '{owner: $owner, blocked_replica: $blocked, healthy_replica: $healthy}' >"${case_dir}/nodes.json"
}

# True when SHOW CLUSTER STATUS reports that OWNER owns the materialized relay and, when REPLICAS
# is non-empty (comma-separated), that its replica set equals REPLICAS regardless of order.
blocked_replica_units_on() {
    local file="$1"
    local owner="$2"
    local replicas="${3:-}"
    cli_command 'SHOW CLUSTER STATUS;' >"${file}" 2>&1 || return 1
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    jq -Rse -L "${script_dir}" --arg domain "${blocked_replica_domain}" --arg owner "${owner}" \
        --arg replicas "${replicas}" --arg relay "${blocked_replica_relay}" '
        include "cluster-status-units";
        [status_units[] | select(.domain == $domain and .name == $relay)]
        | length == 1 and all(.[]; .owner == $owner and (
            $replicas == "" or ((.replicas | split(",") | sort) == ($replicas | split(",") | sort))
        ))
    ' "${file}" >/dev/null
}

# True when SHOW CLUSTER STATUS reports that one of the surviving replicas (never the lost owner)
# owns the materialized relay after forced recovery.
blocked_replica_taken_over() {
    local file="$1"
    local lost_owner="$2"
    cli_command 'SHOW CLUSTER STATUS;' >"${file}" 2>&1 || return 1
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    jq -Rse -L "${script_dir}" --arg domain "${blocked_replica_domain}" --arg lost "${lost_owner}" \
        --arg relay "${blocked_replica_relay}" '
        include "cluster-status-units";
        [status_units[] | select(.domain == $domain and .name == $relay)]
        | length == 1 and all(.[]; .owner != $lost and .owner != "-" and .owner != "")
    ' "${file}" >/dev/null
}

blocked_replica_await_units() {
    local case_dir="$1"
    local file="$2"
    local owner="$3"
    local replicas="${4:-}"
    local desc="${blocked_replica_relay} on ${owner}"
    if [[ -n "${replicas}" ]]; then
        desc+=" with replicas ${replicas}"
    fi
    wait_for "${desc}" "${blocked_replica_placement_bound}" \
        blocked_replica_units_on "${case_dir}/${file}" "${owner}" "${replicas}" \
        || recovery_fail product "${desc} was not reached; see blocked-replica/${file}"
}

blocked_replica_install() {
    local case_dir="$1"
    blocked_replica_phase 'install the graph'
    failure_category=product
    blocked_replica_choose_nodes "${case_dir}"
    cli_command "CREATE UNPACED DOMAIN ${blocked_replica_domain};" >"${case_dir}/create-domain.txt" 2>&1 \
        || recovery_fail product 'CREATE UNPACED DOMAIN failed; see blocked-replica/create-domain.txt'
    local graph
    graph="$(<"${script_dir}/fixtures/blocked-replica.plexus")"
    graph="${graph//@OWNER@/${blocked_replica_owner}}"
    graph="${graph//@HEALTHY@/${blocked_replica_healthy}}"
    printf '%s\n' "${graph}" >"${artifact_dir}/fixtures/blocked-replica.plexus"
    blocked_replica_cli "$(<"${artifact_dir}/fixtures/blocked-replica.plexus")" \
        >"${case_dir}/configure-plexus.txt" 2>&1 \
        || recovery_fail product 'the blocked-replica graph could not be installed; see blocked-replica/configure-plexus.txt'
    blocked_replica_cli 'START;' >"${case_dir}/start.txt" 2>&1 \
        || recovery_fail product 'START failed; see blocked-replica/start.txt'
    blocked_replica_await_units "${case_dir}" status-placed.txt \
        "${blocked_replica_owner}" "${blocked_replica_blocked},${blocked_replica_healthy}"
}

blocked_replica_produce() {
    local step="$1"
    local fixture="${artifact_dir}/fixtures/blocked-replica-${step}.ndjson"
    jq -nc --arg run_id "${run_id}" --arg step "${step}" \
        -f "${script_dir}/fixtures/generate-blocked-replica.jq" >"${fixture}"
    burst_load_produce blocked-replica "${blocked_replica_input_topic}" "${fixture}"
}

blocked_replica_settled() {
    local case_dir="$1"
    local step="$2"
    local expected_output="$3"
    local end committed delivered
    end="$(topic_end_offset "${blocked_replica_input_topic}")" || return 1
    committed="$(burst_load_committed "${blocked_replica_group}" "${blocked_replica_input_topic}")" || return 1
    delivered="$(topic_end_offset "${blocked_replica_output_topic}")" || return 1
    jq -nc --argjson at_ms "$(epoch_ms)" --arg step "${step}" --argjson end "${end}" \
        --argjson committed "${committed}" --argjson delivered "${delivered}" \
        --argjson expected "${expected_output}" \
        '{at_ms: $at_ms, step: $step, accepted: $end, committed: $committed,
          delivered: $delivered, expected_output: $expected}' >>"${case_dir}/settle.ndjson"
    ((committed == end && delivered >= expected_output))
}

blocked_replica_send() {
    local case_dir="$1"
    local step="$2"
    local expected_output="$3"
    blocked_replica_phase "${step}"
    blocked_replica_produce "${step}"
    wait_for "blocked-replica ${step} settled" "${blocked_replica_settle_bound}" \
        blocked_replica_settled "${case_dir}" "${step}" "${expected_output}" \
        || recovery_fail product "the ${step} records did not settle; see blocked-replica/settle.ndjson"
}

blocked_replica_cut_and_write() {
    local case_dir="$1"
    local cut_dir="${case_dir}/cut"
    mkdir -p "${cut_dir}"
    blocked_replica_phase "cut ${blocked_replica_owner} to ${blocked_replica_blocked}"
    failure_category=injection
    verify_node_addresses
    plan_one_way "$(blocked_replica_host "${blocked_replica_owner}")" \
        "$(blocked_replica_host "${blocked_replica_blocked}")" "${cut_dir}/plan.json"
    install_partition "${cut_dir}" 1
    sleep "${blocked_replica_cut_settle_seconds}"
    failure_category=product
    blocked_replica_await_units "${case_dir}" status-after-cut.txt \
        "${blocked_replica_owner}" "${blocked_replica_blocked},${blocked_replica_healthy}"

    blocked_replica_send "${case_dir}" second 0
    sleep "${blocked_replica_write_spacing_seconds}"
    blocked_replica_send "${case_dir}" third 0
    sleep "${blocked_replica_write_spacing_seconds}"
    blocked_replica_send "${case_dir}" fourth 0
    sleep "${blocked_replica_follow_seconds}"
    blocked_replica_await_units "${case_dir}" status-before-loss.txt \
        "${blocked_replica_owner}" "${blocked_replica_blocked},${blocked_replica_healthy}"
}

blocked_replica_collect() {
    local case_dir="$1"
    burst_load_accepted blocked-replica "${blocked_replica_input_topic}" "${case_dir}/accepted.ndjson" \
        || recovery_fail observation 'the accepted-input ledger could not be read'
    burst_load_read_topic "${blocked_replica_output_topic}" "${case_dir}/delivered.ndjson" \
        || recovery_fail observation 'the output ledger could not be read'
}

blocked_replica_judge() {
    local case_dir="$1"
    jq -sc -f "${script_dir}/blocked-replica-expected.jq" "${case_dir}/accepted.ndjson" \
        >"${case_dir}/expected.ndjson" \
        || recovery_fail observation 'the expected recalls could not be derived'
    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${case_dir}/delivered.ndjson" \
        --result "${case_dir}/delivery.json" --source "recalls=${case_dir}/expected.ndjson" \
        >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || recovery_fail observation 'the delivery ledger could not be verified; see blocked-replica/delivery.txt'
    jq -n --slurpfile expected "${case_dir}/expected.ndjson" \
        --slurpfile delivered "${case_dir}/delivered.ndjson" \
        --slurpfile waits "${case_dir}/waits.ndjson" \
        --slurpfile delivery "${case_dir}/delivery.json" \
        -f "${script_dir}/verify-blocked-replica.jq" >"${case_dir}/verdict.json" \
        || recovery_fail observation 'could not judge the blocked-replica evidence'
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    local symptom
    while IFS= read -r symptom; do
        recovery_finding "${case_dir}" "${symptom}; see blocked-replica/verdict.json"
    done < <(jq -r '.symptoms[] | .name + (if .count then " (\(.count))" else "" end)' "${case_dir}/verdict.json")
}

blocked_replica_while_lost() {
    blocked_replica_phase "takeover from ${blocked_replica_owner}"
    wait_for "${blocked_replica_relay} taken over from ${blocked_replica_owner}" \
        "${blocked_replica_takeover_bound}" \
        blocked_replica_taken_over "${blocked_replica_dir}/status-taken-over.txt" "${blocked_replica_owner}" \
        || recovery_fail product "${blocked_replica_relay} did not fail over from ${blocked_replica_owner}; see blocked-replica/status-taken-over.txt"
    blocked_replica_phase 'recall'
    blocked_replica_produce recall
    local recalled=true
    wait_for 'both branches recalled' "${blocked_replica_settle_bound}" \
        blocked_replica_settled "${blocked_replica_dir}" recall 2 || recalled=false
    blocked_replica_record_wait "${blocked_replica_dir}" recall "${recalled}"
    blocked_replica_phase 'verdict'
    failure_category=observation
    blocked_replica_collect "${blocked_replica_dir}"
    blocked_replica_judge "${blocked_replica_dir}"
    failure_category=product
}

blocked_replica_lose() {
    local case_dir="$1"
    local loss_dir="${case_dir}/loss"
    mkdir -p "${loss_dir}/settled"
    blocked_replica_phase "lose ${blocked_replica_owner}"
    node_fault_kill "${loss_dir}" "$(blocked_replica_host "${blocked_replica_owner}")" \
        "${blocked_replica_outage_seconds}" '' blocked_replica_while_lost
    blocked_replica_phase 'heal the cut and settle'
    failure_category=injection
    heal_partition "${case_dir}/cut" 1
    failure_category=product
    wait_for 'the whole cluster' "${blocked_replica_return_bound}" \
        cluster_settled_and_connected "${loss_dir}/settled" \
        || recovery_fail product 'the cluster did not settle once the lost owner started again'
    cli_host="$(blocked_replica_host "${blocked_replica_healthy}")"
    node_fault_check_events "${loss_dir}"
}

run_blocked_replica() {
    blocked_replica_dir="${artifact_dir}/blocked-replica"
    local case_dir="${blocked_replica_dir}"
    mkdir -p "${case_dir}"
    : >"${case_dir}/waits.ndjson"
    recovery_traffic_startup "${case_dir}"
    blocked_replica_install "${case_dir}"
    blocked_replica_send "${case_dir}" first 0
    blocked_replica_cli 'SYNC IN MEMORY TO 2 REPLICAS CANCEL AFTER 60s;' \
        >"${case_dir}/sync-first.txt" 2>&1 \
        || recovery_fail product 'both replicas must hold the initial state before the link is cut. See blocked-replica/sync-first.txt'
    blocked_replica_cut_and_write "${case_dir}"
    blocked_replica_lose "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/blocked-replica-progress.json"
}
