#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# stopped-owner scenario: a graceful stop of the node that runs a window and a placement group, whose
# copies another node keeps, while readings go on arriving, judged by what the node reported of its
# moves and by a strict ledger.
#
# The domain chaos_stopped installs fixtures/stopped-owner.plexus with one state replica: a window
# that sums three readings per branch, fed by an acknowledged Kafka source that has one reading under
# way at a time, and behind it two junctions that a placement rule keeps on one node together with
# the relay between them. The steady node, which no fault touches, is the cluster's leader. It runs
# the source, the other relays and the emitter and answers the CLI. The stopped node runs the window
# and the group, and the replica node keeps their copies:
#
#   place       the window and the group move onto the stopped node, with their copies on the replica
#               node
#   link        what the replica node sends to the stopped node arrives 300 milliseconds late, as
#               between two regions
#   load        eight branches in turn send one reading every 50 milliseconds. Some begin later than
#               others, so at every moment the windows of some branches are open
#   stop        once results arrive, the stopped node is stopped gracefully. The load goes on until the
#               node has exited, and a few seconds longer
#   takeover    the window and the group run on other nodes
#   completion  every branch sends three more readings
#
# A node that stops while another one can take its units moves every one of them before it exits. A
# planned move leaves the node a unit came from as the unit's replica. A drain that takes such a copy
# for a unit still to move never gets past the group: it moves the group again and again, and the
# window beside it never. The shutdown timeout ends it with the window still on the node. The node
# offers the replica node a last copy then and exits before the request for it arrives, so the replica
# node goes on from an earlier copy, without the last readings that the source heard were done. The
# verdict is strict: the node reports that it moved everything, and the result ledger is exactly what
# the accepted readings produce, three at a time per branch.

# shellcheck source=branch-saves.sh
source "${script_dir}/branch-saves.sh"

branch_saves_scenario=stopped-owner
branch_saves_domain=chaos_stopped
branch_saves_group=chaos_stopped
branch_saves_input_topic=chaos_state_input
branch_saves_output_topic=chaos_stopped_totals
branch_saves_window=stopped_window
branch_saves_parametrizer=by_stopped_key

# The graph nodes the placement rule keeps together.
stopped_owner_group=(stopped_first stopped_between stopped_second)
# How many results leave before the node is stopped, two for each branch.
stopped_owner_results_before=16
# How long the load goes on once the node has exited, so the readings that arrive right after a
# handover are judged as well.
stopped_owner_load_after_seconds=5
# How late the replica node's packets reach the stopped node, in milliseconds: well over what the
# node takes to exit after its last save. A node waits a second for the answer to a health probe, so
# each of the two still sees the other.
stopped_owner_link_delay_ms=300
# External bounds, in seconds.
stopped_owner_placement_bound=60
stopped_owner_progress_bound=90
stopped_owner_takeover_bound=120
stopped_owner_return_bound=180
stopped_owner_link_lifetime=600
# The nodes' parts, set by stopped_owner_choose_nodes.
stopped_owner_stopped=''
stopped_owner_replica=''
stopped_owner_steady=''

# Gives every node its part. The leader is the steady node: it moves the units of a node that stops,
# and a stop of its own would add an election.
stopped_owner_choose_nodes() {
    local case_dir="$1"
    mkdir -p "${case_dir}/before"
    wait_for 'the settled cluster and its leader' "${stopped_owner_return_bound}" \
        cluster_settled_and_connected "${case_dir}/before" \
        || recovery_fail product 'the cluster did not settle before the stop'
    stopped_owner_steady="$(<"${case_dir}/before/leader.txt")"
    local others=()
    local node
    for node in "${node_names[@]}"; do
        [[ "${node}" == "${stopped_owner_steady}" ]] || others+=("${node}")
    done
    ((${#others[@]} == 2)) \
        || recovery_fail observation "the cluster has ${#others[@]} nodes beside its leader"
    stopped_owner_stopped="${others[0]}"
    stopped_owner_replica="${others[1]}"
    # Reading every node's status leaves the CLI on another node.
    cli_host="$(branch_saves_host "${stopped_owner_steady}")"
    jq -n --arg stopped "${stopped_owner_stopped}" --arg replica "${stopped_owner_replica}" \
        --arg steady "${stopped_owner_steady}" \
        '{stopped_node: $stopped, replica_node: $replica, steady_node: $steady}' >"${case_dir}/nodes.json"
}

# True when SHOW CLUSTER STATUS reports that the window and every graph node of the group run on one of
# OWNERS, names with a space between them, and, when REPLICA is named, that exactly this node keeps the
# copies of the window and of the junctions. The relay between them keeps no state, so it has no copy.
# FILE keeps the answer.
stopped_owner_units_on() {
    local file="$1"
    local owners="$2"
    local replica="${3:-}"
    cli_command 'SHOW CLUSTER STATUS;' >"${file}" 2>&1 || return 1
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    jq -Rse -L "${script_dir}" --arg domain "${branch_saves_domain}" --arg owners "${owners}" \
        --arg replica "${replica}" --arg names "${branch_saves_window} ${stopped_owner_group[*]}" '
        include "cluster-status-units";
        ($names | split(" ")) as $names
        | ($owners | split(" ")) as $owners
        | [status_units[] | select(.domain == $domain and (.name | IN($names[])))]
        | (map(.name) | sort) == ($names | sort)
            and all(.[]; (.owner | IN($owners[]))
                and ($replica == "" or .kind == "relay" or .replicas == $replica))
    ' "${file}" >/dev/null
}

# Puts the window and the group on the stopped node with their copies on the replica node, and
# everything else the readings pass on the steady node.
stopped_owner_place() {
    local case_dir="$1"
    branch_saves_phase 'place the graph'
    failure_category=product
    stopped_owner_choose_nodes "${case_dir}"
    local units="WINDOW PROCESSOR ${branch_saves_window}, JUNCTION stopped_first, RELAY stopped_between, JUNCTION stopped_second"
    branch_saves_relocate "${case_dir}" place-steady "${stopped_owner_steady}" \
        'INGESTOR stopped_ack, RELAY stopped_input, RELAY stopped_totals, RELAY stopped_results, EMITTER stopped_results_out'
    # A planned move keeps the node it left as the first replica.
    branch_saves_relocate "${case_dir}" place-copies "${stopped_owner_replica}" "${units}"
    branch_saves_relocate "${case_dir}" place-units "${stopped_owner_stopped}" "${units}"
    wait_for "the window and the group on ${stopped_owner_stopped}, copied to ${stopped_owner_replica}" \
        "${stopped_owner_placement_bound}" stopped_owner_units_on "${case_dir}/status-placed.txt" \
        "${stopped_owner_stopped}" "${stopped_owner_replica}" \
        || recovery_fail product 'the window and the group are not on their planned nodes; see stopped-owner/status-placed.txt'
}

# Delays every packet the replica node sends to the stopped node, until stopped_owner_restore_link.
stopped_owner_slow_link() {
    local link_dir="$1/link"
    mkdir -p "${link_dir}"
    branch_saves_phase 'slow the link from the replica node'
    node_fault_netem_start "${link_dir}" "${run_id}-slow-link" \
        "$(branch_saves_host "${stopped_owner_replica}")" node \
        "$(node_address "$(branch_saves_host "${stopped_owner_stopped}")")" \
        "${stopped_owner_link_lifetime}" "delay ${stopped_owner_link_delay_ms}ms" \
        delay --time "${stopped_owner_link_delay_ms}" --jitter 0 --correlation 0
}

stopped_owner_restore_link() {
    node_fault_netem_heal "$1/link" "${run_id}-slow-link" "$(branch_saves_host "${stopped_owner_replica}")"
}

# True once the output holds at least COUNT results.
stopped_owner_results_reached() {
    local end
    end="$(topic_end_offset "${branch_saves_output_topic}")" || return 1
    ((end >= $1))
}

# Starts the load and waits until the window's results leave.
stopped_owner_start_load() {
    local case_dir="$1"
    branch_saves_phase 'start the load'
    failure_category=controller
    rm -f "${artifact_dir}/traffic/hold-state-load" "${artifact_dir}/traffic/stop-state-load"
    branch_saves_fixture load "${CHAOS_STATE_LOAD_FILE}"
    [[ -s "${CHAOS_STATE_LOAD_FILE}" ]] || recovery_fail controller 'the load has no readings'
    compose up --detach --no-deps state-load >"${case_dir}/load-start.txt" 2>&1 \
        || recovery_fail controller 'the load could not be started; see stopped-owner/load-start.txt'
    failure_category=product
    wait_for "${stopped_owner_results_before} results before the stop" "${stopped_owner_progress_bound}" \
        stopped_owner_results_reached "${stopped_owner_results_before}" \
        || recovery_fail product 'the window produced no results under the load'
}

# Prints what the stopped node reported of its moves, from FILE, which holds how each phase of its
# shutdown ended. Fails unless it reported exactly one outcome.
stopped_owner_moves() {
    local outcome
    outcome="$(sed -nE 's/.*shutdown move phase finished outcome=([A-Za-z]+).*/\1/p' "$1")"
    [[ "${outcome}" =~ ^[A-Za-z]+$ ]] || return 1
    printf '%s\n' "${outcome}"
}

# Stops the node gracefully while the load goes on, and records in CASE_DIR/stop.json how the stop
# ended and how many readings arrived meanwhile. The verdict judges it. A stop that the load did not
# outlast proves nothing.
stopped_owner_stop() {
    local case_dir="$1"
    local stop_dir="${case_dir}/stop"
    mkdir -p "${stop_dir}"
    branch_saves_phase 'stop the node under the load'
    local arrived_before arrived_after
    arrived_before="$(topic_end_offset "${branch_saves_input_topic}")" \
        || recovery_fail observation 'the readings that arrived before the stop could not be counted'
    node_fault_stop_inject "${stop_dir}" "$(branch_saves_host "${stopped_owner_stopped}")" 0 '' false ended
    local load_id
    load_id="$(owned_service_container state-load)" || return 1
    container_running "${load_id}" \
        || recovery_fail observation "the load ended before the node did: $(stopped_load_reason "${load_id}" 'lengthen it in fixtures/generate-stopped-owner.jq')"
    arrived_after="$(topic_end_offset "${branch_saves_input_topic}")" \
        || recovery_fail observation 'the readings that arrived during the stop could not be counted'
    local moves
    moves="$(stopped_owner_moves "${stop_dir}/phase-outcomes.txt")" \
        || recovery_fail observation 'the stopped node did not report one outcome of its moves; see stopped-owner/stop/phase-outcomes.txt'
    jq -n --arg node "${stopped_owner_stopped}" --arg moves "${moves}" \
        --argjson exit_code "$(jq '.[0].State.ExitCode' "${stop_dir}/stopped.json")" \
        --argjson stop_ms "${node_fault_stop_ms}" \
        --argjson arrived "$((arrived_after - arrived_before))" \
        '{node: $node, moves: $moves, exit_code: $exit_code, stop_ms: $stop_ms,
          readings_arrived: $arrived}' >"${case_dir}/stop.json"
}

# Ends the load, once some more readings have arrived, and judges its pacing.
stopped_owner_end_load() {
    branch_saves_phase 'end the load'
    sleep "${stopped_owner_load_after_seconds}"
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

# Waits until other nodes run the window and the group, and sends every branch the readings of the
# last step.
stopped_owner_complete() {
    local case_dir="$1"
    branch_saves_phase 'other nodes take over'
    wait_for 'the window and the group on other nodes' "${stopped_owner_takeover_bound}" \
        stopped_owner_units_on "${case_dir}/status-taken-over.txt" \
        "${stopped_owner_steady} ${stopped_owner_replica}" \
        || recovery_fail product "no other node runs the window and the group of ${stopped_owner_stopped}; see stopped-owner/status-taken-over.txt"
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

# Judges the stop and the window's results into CASE_DIR/verdict.json, and records each symptom as a
# finding.
stopped_owner_judge() {
    local case_dir="$1"
    branch_saves_phase verdict
    failure_category=observation
    branch_saves_read_readings "${case_dir}"
    jq -n -L "${script_dir}" --slurpfile stop "${case_dir}/stop.json" \
        --slurpfile totals "${case_dir}/totals.json" --slurpfile lost "${case_dir}/lost.json" \
        -f "${script_dir}/verify-stopped-owner.jq" >"${case_dir}/verdict.json" \
        || recovery_fail observation 'could not judge the stopped-owner evidence'
    branch_saves_report "${case_dir}"
    failure_category=product
}

# Starts the stopped node again once the run is judged, so the run ends on a whole cluster.
stopped_owner_return() {
    local case_dir="$1"
    local stop_dir="${case_dir}/stop"
    local host
    host="$(branch_saves_host "${stopped_owner_stopped}")"
    branch_saves_phase 'the stopped node starts again'
    node_fault_stop_restart "${stop_dir}" "${host}"
    wait_for "${host} listeners restored" 120 probe_node "${host}"
    node_fault_expected_events=(--target "$(owned_service_container "${host}")"
        --expect kill:15 --expect "die:$(jq '.exit_code' "${case_dir}/stop.json")" --expect start)
    mkdir -p "${stop_dir}/settled"
    wait_for 'the whole cluster' "${stopped_owner_return_bound}" \
        cluster_settled_and_connected "${stop_dir}/settled" \
        || recovery_fail product 'the cluster did not settle once the stopped node started again'
    node_fault_check_events "${stop_dir}"
}

run_stopped_owner() {
    local case_dir="${artifact_dir}/stopped-owner"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"
    branch_saves_install "${case_dir}"
    stopped_owner_place "${case_dir}"
    stopped_owner_slow_link "${case_dir}"
    stopped_owner_start_load "${case_dir}"
    stopped_owner_stop "${case_dir}"
    stopped_owner_end_load
    stopped_owner_restore_link "${case_dir}"
    stopped_owner_complete "${case_dir}"
    stopped_owner_judge "${case_dir}"
    stopped_owner_return "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/stopped-owner-progress.json"
}
