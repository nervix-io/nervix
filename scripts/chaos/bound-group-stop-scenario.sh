#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# bound-group-stop scenario: a graceful stop of the node that runs both a node-rule-bound placement
# group (which no other node may take) and an unrestricted window beside it (whose copy another node
# keeps), while readings go on arriving, judged by what the node reported of its moves and by a
# strict ledger.
#
# Each node carries its own zone tag (zone=zone-1, zone=zone-2, zone=zone-3). The domain
# chaos_bound_group installs fixtures/bound-group-stop.plexus with one state replica: a window that
# sums three readings per branch, fed by an acknowledged Kafka source, and beside it a placement
# group (bound_first, bound_between, bound_second) joined by REQUIRE COLOCATION. Before START, a
# node rule binds bound_first to the stopped node's unique zone tag. The steady node (the leader)
# runs the source, the relays and the emitter and answers the CLI. The stopped node runs the bound
# group and the window, and the replica node keeps the window's copy:
#
#   install     the bound group is pinned to the stopped node's unique zone tag before START
#   place       the window moves onto the stopped node with its copy on the replica node
#   link        what the replica node sends to the stopped node arrives 300 milliseconds late
#   load        eight branches in turn send one reading every 50 milliseconds
#   stop        once results arrive, the stopped node is stopped gracefully while load continues
#   takeover    the window runs on another node while the bound group waits for the stopped node
#   completion  every branch sends three more readings
#   return      the stopped node restarts and takes back the bound group
#
# A drain that returns early on an unmovable placement group leaves the window behind on the
# stopping node and reports Moved, exiting cleanly. Failover then starts the window from an older
# replica copy after the node disappears, losing confirmed readings and shifting totals. The verdict
# is strict: the stopped node reports NowhereToMove with exit code 0, and the result ledger matches
# the accepted readings exactly.

# shellcheck source=branch-saves.sh
source "${script_dir}/branch-saves.sh"

branch_saves_scenario=bound-group-stop
branch_saves_domain=chaos_bound_group
branch_saves_group=chaos_bound_group
branch_saves_input_topic=chaos_state_input
branch_saves_output_topic=chaos_bound_totals
branch_saves_window=bound_window
branch_saves_parametrizer=by_bound_key

# The graph nodes the placement rule binds to the stopped node.
bound_group_stop_group=(bound_first bound_between bound_second)
# How many results leave before the node is stopped, two for each branch.
bound_group_stop_results_before=16
# How long the load goes on once the node has exited, so readings arriving right after the stop are
# judged as well.
bound_group_stop_load_after_seconds=5
# How late the replica node's packets reach the stopped node, in milliseconds.
bound_group_stop_link_delay_ms=300
# External bounds, in seconds.
bound_group_stop_placement_bound=60
bound_group_stop_progress_bound=90
bound_group_stop_takeover_bound=120
bound_group_stop_return_bound=180
bound_group_stop_link_lifetime=600
# The nodes' parts, set by bound_group_stop_choose_nodes.
bound_group_stop_stopped=''
bound_group_stop_zone=''
bound_group_stop_replica=''
bound_group_stop_steady=''

# Gives every node its part. The leader is the steady node so stopping a follower exercises drain
# without adding a leader election.
bound_group_stop_choose_nodes() {
    local case_dir="$1"
    mkdir -p "${case_dir}/before"
    wait_for 'the settled cluster and its leader' "${bound_group_stop_return_bound}" \
        cluster_settled_and_connected "${case_dir}/before" \
        || recovery_fail product 'the cluster did not settle before the stop'
    bound_group_stop_steady="$(<"${case_dir}/before/leader.txt")"
    local others=()
    local node
    for node in "${node_names[@]}"; do
        [[ "${node}" == "${bound_group_stop_steady}" ]] || others+=("${node}")
    done
    ((${#others[@]} == 2)) \
        || recovery_fail observation "the cluster has ${#others[@]} nodes beside its leader"
    bound_group_stop_stopped="${others[0]}"
    bound_group_stop_zone="zone-${bound_group_stop_stopped#node-}"
    bound_group_stop_replica="${others[1]}"
    cli_host="$(branch_saves_host "${bound_group_stop_steady}")"
    jq -n --arg stopped "${bound_group_stop_stopped}" --arg zone "${bound_group_stop_zone}" \
        --arg replica "${bound_group_stop_replica}" --arg steady "${bound_group_stop_steady}" \
        '{stopped_node: $stopped, stopped_zone: $zone, replica_node: $replica,
          steady_node: $steady}' >"${case_dir}/nodes.json"
}

# Installs the domain, binds bound_first to the stopped node's unique zone tag, and starts it.
bound_group_stop_install() {
    local case_dir="$1"
    branch_saves_phase 'install the graph'
    failure_category=product
    cli_command "CREATE UNPACED DOMAIN ${branch_saves_domain};" >"${case_dir}/create-domain.txt" 2>&1
    local graph="${branch_saves_scenario}.plexus"
    cp "${script_dir}/fixtures/${graph}" "${artifact_dir}/fixtures/${graph}"
    branch_saves_cli "$(<"${artifact_dir}/fixtures/${graph}")" \
        >"${case_dir}/configure-plexus.txt" 2>&1
    branch_saves_cli "CREATE PLACEMENT bound_zone_only FOR bound_first REQUIRE NODES WHERE tag('zone') = '${bound_group_stop_zone}';" \
        >"${case_dir}/bind-zone.txt" 2>&1 \
        || recovery_fail product 'could not create bound_zone_only placement; see bound-group-stop/bind-zone.txt'
    branch_saves_cli 'START;' >"${case_dir}/start.txt" 2>&1
    branch_saves_cli "DESCRIBE WINDOW PROCESSOR ${branch_saves_window};" >"${case_dir}/window.txt" 2>&1 \
        || recovery_fail product 'the window could not be described; see bound-group-stop/window.txt'
}

# True when SHOW CLUSTER STATUS reports that NAMES run on one of OWNERS (space-separated) and, when
# REPLICA is named, that REPLICA holds the copies of non-relay units in NAMES.
bound_group_stop_units_on() {
    local file="$1"
    local names="$2"
    local owners="$3"
    local replica="${4:-}"
    cli_command 'SHOW CLUSTER STATUS;' >"${file}" 2>&1 || return 1
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    jq -Rse -L "${script_dir}" --arg domain "${branch_saves_domain}" --arg owners "${owners}" \
        --arg replica "${replica}" --arg names "${names}" '
        include "cluster-status-units";
        ($names | split(" ")) as $names
        | ($owners | split(" ")) as $owners
        | [status_units[] | select(.domain == $domain and (.name | IN($names[])))]
        | (map(.name) | sort) == ($names | sort)
            and all(.[]; (.owner | IN($owners[]))
                and ($replica == "" or .kind == "relay" or .replicas == $replica))
    ' "${file}" >/dev/null
}

# Places the window on the stopped node with its copy on the replica node, verifies the bound group
# is on the stopped node, and puts all supporting relays/ingestor/emitter on the steady node.
bound_group_stop_place() {
    local case_dir="$1"
    branch_saves_phase 'place the graph'
    failure_category=product
    branch_saves_relocate "${case_dir}" place-steady "${bound_group_stop_steady}" \
        'INGESTOR bound_ack, RELAY bound_input, RELAY bound_totals, EMITTER bound_results_out, RELAY bound_idle_in, RELAY bound_idle_out'
    branch_saves_relocate "${case_dir}" place-copy "${bound_group_stop_replica}" \
        "WINDOW PROCESSOR ${branch_saves_window}"
    branch_saves_relocate "${case_dir}" place-window "${bound_group_stop_stopped}" \
        "WINDOW PROCESSOR ${branch_saves_window}"
    wait_for "the window on ${bound_group_stop_stopped}, copied to ${bound_group_stop_replica}" \
        "${bound_group_stop_placement_bound}" bound_group_stop_units_on \
        "${case_dir}/status-window-placed.txt" "${branch_saves_window}" \
        "${bound_group_stop_stopped}" "${bound_group_stop_replica}" \
        || recovery_fail product 'the window is not on its planned node; see bound-group-stop/status-window-placed.txt'
    wait_for "the bound group on ${bound_group_stop_stopped}" \
        "${bound_group_stop_placement_bound}" bound_group_stop_units_on \
        "${case_dir}/status-group-placed.txt" "${bound_group_stop_group[*]}" \
        "${bound_group_stop_stopped}" \
        || recovery_fail product 'the bound group is not on the stopped node; see bound-group-stop/status-group-placed.txt'
}

# Delays every packet the replica node sends to the stopped node, until bound_group_stop_restore_link.
bound_group_stop_slow_link() {
    local link_dir="$1/link"
    mkdir -p "${link_dir}"
    branch_saves_phase 'slow the link from the replica node'
    node_fault_netem_start "${link_dir}" "${run_id}-slow-link" \
        "$(branch_saves_host "${bound_group_stop_replica}")" node \
        "$(node_address "$(branch_saves_host "${bound_group_stop_stopped}")")" \
        "${bound_group_stop_link_lifetime}" "delay ${bound_group_stop_link_delay_ms}ms" \
        delay --time "${bound_group_stop_link_delay_ms}" --jitter 0 --correlation 0
}

bound_group_stop_restore_link() {
    node_fault_netem_heal "$1/link" "${run_id}-slow-link" "$(branch_saves_host "${bound_group_stop_replica}")"
}

bound_group_stop_results_reached() {
    local end
    end="$(topic_end_offset "${branch_saves_output_topic}")" || return 1
    ((end >= $1))
}

bound_group_stop_start_load() {
    local case_dir="$1"
    branch_saves_phase 'start the load'
    failure_category=controller
    rm -f "${artifact_dir}/traffic/hold-state-load" "${artifact_dir}/traffic/stop-state-load"
    branch_saves_fixture load "${CHAOS_STATE_LOAD_FILE}"
    [[ -s "${CHAOS_STATE_LOAD_FILE}" ]] || recovery_fail controller 'the load has no readings'
    compose up --detach --no-deps state-load >"${case_dir}/load-start.txt" 2>&1 \
        || recovery_fail controller 'the load could not be started; see bound-group-stop/load-start.txt'
    failure_category=product
    wait_for "${bound_group_stop_results_before} results before the stop" "${bound_group_stop_progress_bound}" \
        bound_group_stop_results_reached "${bound_group_stop_results_before}" \
        || recovery_fail product 'the window produced no results under the load'
}

bound_group_stop_moves() {
    local outcome
    outcome="$(sed -nE 's/.*shutdown move phase finished outcome=([A-Za-z]+).*/\1/p' "$1")"
    [[ "${outcome}" =~ ^[A-Za-z]+$ ]] || return 1
    printf '%s\n' "${outcome}"
}

bound_group_stop_stop() {
    local case_dir="$1"
    local stop_dir="${case_dir}/stop"
    mkdir -p "${stop_dir}"
    branch_saves_phase 'stop the node under the load'
    local arrived_before arrived_after
    arrived_before="$(topic_end_offset "${branch_saves_input_topic}")" \
        || recovery_fail observation 'the readings that arrived before the stop could not be counted'
    node_fault_stop_inject "${stop_dir}" "$(branch_saves_host "${bound_group_stop_stopped}")" 0 '' false ended
    local load_id
    load_id="$(owned_service_container state-load)" || return 1
    container_running "${load_id}" \
        || recovery_fail observation "the load ended before the node did: $(stopped_load_reason "${load_id}" 'lengthen it in fixtures/generate-bound-group-stop.jq')"
    arrived_after="$(topic_end_offset "${branch_saves_input_topic}")" \
        || recovery_fail observation 'the readings that arrived during the stop could not be counted'
    local moves
    moves="$(bound_group_stop_moves "${stop_dir}/phase-outcomes.txt")" \
        || recovery_fail observation 'the stopped node did not report one outcome of its moves; see bound-group-stop/stop/phase-outcomes.txt'
    jq -n --arg node "${bound_group_stop_stopped}" --arg moves "${moves}" \
        --argjson exit_code "$(jq '.[0].State.ExitCode' "${stop_dir}/stopped.json")" \
        --argjson stop_ms "${node_fault_stop_ms}" \
        --argjson arrived "$((arrived_after - arrived_before))" \
        '{node: $node, moves: $moves, exit_code: $exit_code, stop_ms: $stop_ms,
          readings_arrived: $arrived}' >"${case_dir}/stop.json"
}

bound_group_stop_end_load() {
    branch_saves_phase 'end the load'
    sleep "${bound_group_stop_load_after_seconds}"
    touch "${artifact_dir}/traffic/stop-state-load"
    local load_id
    load_id="$(owned_service_container state-load)" || return 1
    wait_for 'the load flushed and exited' 40 load_exited_cleanly "${load_id}" \
        || recovery_fail controller 'the load did not stop'
    run_bounded 20 docker logs "${load_id}" >"${artifact_dir}/traffic/state-producer.log" 2>&1
    local arrived
    arrived="$(topic_end_offset "${branch_saves_input_topic}")" \
        || recovery_fail observation 'the readings of the load could not be counted'
    record_load_pacing state-load "${branch_saves_input_topic}" "${arrived}" "${CHAOS_STATE_LOAD_INTERVAL_MS}"
}

bound_group_stop_complete() {
    local case_dir="$1"
    branch_saves_phase 'another node runs the window'
    wait_for 'the window on another node' "${bound_group_stop_takeover_bound}" \
        bound_group_stop_units_on "${case_dir}/status-taken-over.txt" "${branch_saves_window}" \
        "${bound_group_stop_steady} ${bound_group_stop_replica}" \
        || recovery_fail product "no other node runs the window of ${bound_group_stop_stopped}; see bound-group-stop/status-taken-over.txt"
    branch_saves_observe "${case_dir}" taken-over
    burst_load_read_topic "${branch_saves_input_topic}" "${case_dir}/arrived.ndjson" \
        || recovery_fail observation 'the readings of the load could not be read'
    local expected
    expected="$(
        {
            cat "${case_dir}/arrived.ndjson"
            branch_saves_fixture completion /dev/stdout
        } | jq -sc -f "${script_dir}/window-readings-expected.jq" | wc -l
    )"
    branch_saves_complete "${case_dir}" "${expected}"
    branch_saves_observe "${case_dir}" completed
}

bound_group_stop_judge() {
    local case_dir="$1"
    branch_saves_phase verdict
    failure_category=observation
    branch_saves_read_readings "${case_dir}"
    jq -n -L "${script_dir}" --slurpfile stop "${case_dir}/stop.json" \
        --slurpfile totals "${case_dir}/totals.json" --slurpfile lost "${case_dir}/lost.json" \
        -f "${script_dir}/verify-bound-group-stop.jq" >"${case_dir}/verdict.json" \
        || recovery_fail observation 'could not judge the bound-group-stop evidence'
    branch_saves_report "${case_dir}"
    failure_category=product
}

bound_group_stop_return() {
    local case_dir="$1"
    local stop_dir="${case_dir}/stop"
    local host
    host="$(branch_saves_host "${bound_group_stop_stopped}")"
    branch_saves_phase 'the stopped node starts again'
    node_fault_stop_restart "${stop_dir}" "${host}"
    wait_for "${host} listeners restored" 120 probe_node "${host}"
    node_fault_expected_events=(--target "$(owned_service_container "${host}")"
        --expect kill:15 --expect "die:$(jq '.exit_code' "${case_dir}/stop.json")" --expect start)
    mkdir -p "${stop_dir}/settled"
    wait_for 'the whole cluster' "${bound_group_stop_return_bound}" \
        cluster_settled_and_connected "${stop_dir}/settled" \
        || recovery_fail product 'the cluster did not settle once the stopped node started again'
    wait_for "the bound group back on ${bound_group_stop_stopped}" \
        "${bound_group_stop_placement_bound}" bound_group_stop_units_on \
        "${case_dir}/status-group-returned.txt" "${bound_group_stop_group[*]}" \
        "${bound_group_stop_stopped}" \
        || recovery_fail product 'the bound group did not return to the restarted node; see bound-group-stop/status-group-returned.txt'
    node_fault_check_events "${stop_dir}"
}

run_bound_group_stop() {
    local case_dir="${artifact_dir}/bound-group-stop"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"
    bound_group_stop_choose_nodes "${case_dir}"
    bound_group_stop_install "${case_dir}"
    bound_group_stop_place "${case_dir}"
    bound_group_stop_slow_link "${case_dir}"
    bound_group_stop_start_load "${case_dir}"
    bound_group_stop_stop "${case_dir}"
    bound_group_stop_end_load
    bound_group_stop_restore_link "${case_dir}"
    bound_group_stop_complete "${case_dir}"
    bound_group_stop_judge "${case_dir}"
    bound_group_stop_return "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/bound-group-stop-progress.json"
}
