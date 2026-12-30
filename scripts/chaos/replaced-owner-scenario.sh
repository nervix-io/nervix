#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# replaced-owner scenario: a window whose node is taken for lost while it still runs, which comes
# back as the replica of the node that replaced it and takes the window over again once that node is
# lost, judged by a strict result ledger.
#
# The domain chaos_replaced installs fixtures/replaced-owner.plexus: a window that sums three
# readings per branch, under a parametrizer with one partition, fed by an acknowledged Kafka source
# that has one reading under way at a time, with one state replica. The former owner is the node
# that owns the parametrizer's partition, the new owner a second node, and the steady node, which no
# fault touches, runs the source, its relay and the emitter and answers the CLI.
#
# The deployment snapshots state and scans for expired branches once an hour. Within the run, a list
# of branches is therefore saved only when a branch appears or its unit moves or stops, while the
# replica of a window follows it at the publication interval of one second:
#
#   first       alpha sends three readings, and its branch shows which node owns the partition
#   place       the window moves onto the former owner with its replica on the new owner, and a node
#               rule keeps it on these two
#   ahead       alpha sends thirty readings. Each numbers the former owner's list one higher, and no
#               save of it reaches the new owner
#   pause       the former owner is paused until the cluster takes it for lost. The new owner goes on
#               from the list and the window it holds, and the partition fails over as well, so its
#               numbers fall back too
#   beta        beta, a new branch, sends two readings to the new owner
#   return      the former owner resumes, learns that it was replaced, saves its last list, which is
#               numbered higher and names no beta, and becomes the new owner's replica
#   loss        the new owner is killed and stays away. The former owner takes the window over
#   completion  beta sends four readings and alpha three
#
# The former owner's last list belongs to a time that is over, whatever its number. A replica that
# takes it for the newest one keeps it, refuses beta's window and tells the new owner that it is up to
# date, so beta starts from nothing once the new owner is lost. The verdict is strict: the result
# ledger is exactly what the accepted readings produce, three at a time per branch. readings-lost
# names the readings a window passed over, here the two that the source heard were done.
#
# The returned-replica scenario replaces and loses the owner of the same window in the same way, on
# the same graph and readings, while another node owns the partition. What both do is written once
# here. Each keeps its evidence in the directory of its own name.

# shellcheck source=branch-saves.sh
source "${script_dir}/branch-saves.sh"

branch_saves_scenario=replaced-owner
branch_saves_domain=chaos_replaced
branch_saves_group=chaos_replaced
branch_saves_input_topic=chaos_replaced_input
branch_saves_output_topic=chaos_replaced_totals
branch_saves_window=replaced_window
branch_saves_parametrizer=by_replaced_key

# The readings of the ahead step, each of which the window takes as a batch of its own.
replaced_owner_ahead=30
# The pause outlasts the cluster's 15-second unavailability timeout, an election if the former owner
# led the cluster, and beta's readings, within the 99 seconds a finite pause can hold.
replaced_owner_pause_seconds=95
replaced_owner_outage_seconds=5
# How long the run lets a replica follow its window before it takes the window's owner away. No
# public read shows what a replica holds, so the hold is the scenario's own step.
replaced_owner_follow_seconds=15
replaced_owner_placement_bound=60
replaced_owner_return_bound=180
# The part of the node that owns the parametrizer's partition: former, so the partition fails over
# together with the window, or steady, so it stays where it is.
replaced_owner_partition_part=former
# The nodes' parts, set by replaced_owner_choose_nodes, and the run's case directory, which the
# steps held inside a fault read.
replaced_owner_former=''
replaced_owner_new=''
replaced_owner_steady=''
replaced_owner_dir=''

# Holds while the window's replica takes the newest window of every branch.
replaced_owner_let_replica_follow() {
    sleep "${replaced_owner_follow_seconds}"
}

# Gives every node its part. The owner of the partition gets the one replaced_owner_partition_part
# names.
replaced_owner_choose_nodes() {
    local case_dir="$1"
    wait_for 'the owner of the partition' "${replaced_owner_placement_bound}" \
        branch_saves_partition_owned "${case_dir}/metrics-first" \
        || recovery_fail observation 'no single node counts the live branch of the parametrizer'
    local partition_owner
    partition_owner="$(branch_saves_partition_nodes "${case_dir}/metrics-first")"
    local others=()
    local node
    for node in "${node_names[@]}"; do
        [[ "${node}" == "${partition_owner}" ]] || others+=("${node}")
    done
    ((${#others[@]} == 2)) \
        || recovery_fail observation "the cluster has ${#others[@]} nodes beside the owner of the partition"
    replaced_owner_new="${others[0]}"
    if [[ "${replaced_owner_partition_part}" == former ]]; then
        replaced_owner_former="${partition_owner}"
        replaced_owner_steady="${others[1]}"
    else
        replaced_owner_steady="${partition_owner}"
        replaced_owner_former="${others[1]}"
    fi
    cli_host="$(branch_saves_host "${replaced_owner_steady}")"
    jq -n --arg former "${replaced_owner_former}" --arg new "${replaced_owner_new}" \
        --arg steady "${replaced_owner_steady}" \
        '{former_owner: $former, new_owner: $new, steady_node: $steady}' >"${case_dir}/nodes.json"
}

# True when DESCRIBE reports that OWNER runs the window and, when REPLICAS is named, that exactly
# those nodes keep its copy. FILE keeps the answer.
replaced_owner_window_on() {
    local file="$1"
    local owner="$2"
    local replicas="${3:-}"
    branch_saves_cli "DESCRIBE WINDOW PROCESSOR ${branch_saves_window};" >"${file}" 2>&1 || return 1
    grep -Fxq "owner: ${owner}" "${file}" || return 1
    [[ -z "${replicas}" ]] || grep -Fxq "replicas: ${replicas}" "${file}"
}

# Puts the window on the former owner with its copy on the new owner, keeps it on these two, and
# leaves everything else the readings pass on the steady node.
replaced_owner_place() {
    local case_dir="$1"
    branch_saves_phase 'place the graph'
    failure_category=product
    replaced_owner_choose_nodes "${case_dir}"
    branch_saves_relocate "${case_dir}" place-intake "${replaced_owner_steady}" \
        'INGESTOR replaced_ack, RELAY replaced_input, EMITTER replaced_totals_out'
    # A planned move keeps the node it left as the first replica.
    branch_saves_relocate "${case_dir}" place-copy "${replaced_owner_new}" \
        "WINDOW PROCESSOR ${branch_saves_window}"
    branch_saves_relocate "${case_dir}" place-window "${replaced_owner_former}" \
        "WINDOW PROCESSOR ${branch_saves_window}"
    wait_for "the window on ${replaced_owner_former}, copied to ${replaced_owner_new}" \
        "${replaced_owner_placement_bound}" replaced_owner_window_on "${case_dir}/placed-window.txt" \
        "${replaced_owner_former}" "${replaced_owner_new}" \
        || recovery_fail product "the window did not take its planned nodes; see ${branch_saves_scenario}/placed-window.txt"
    branch_saves_cli "CREATE PLACEMENT replaced_pair FOR ${branch_saves_window}, replaced_totals REQUIRE NODES WHERE node.name IN ('${replaced_owner_former}', '${replaced_owner_new}');" \
        >"${case_dir}/place-pair.txt" 2>&1 \
        || recovery_fail product "the node rule of the window was refused; see ${branch_saves_scenario}/place-pair.txt"
}

# The batches the window has taken in on the former owner, by its metrics recorded into DIR now. A
# window that took none there has no series.
replaced_owner_batches() {
    local dir="$1"
    local received
    capture_all_metrics "${dir}" || return 1
    received="$(metric_value "${dir}/metrics-$(branch_saves_host "${replaced_owner_former}").txt" \
        nervix_batches_total "domain=\"${branch_saves_domain}\"" 'target_kind="WINDOW_PROCESSOR"' \
        "target=\"${branch_saves_window}\"" 'direction="received"' 'peer="replaced_input"')" || return 1
    printf '%s\n' "${received:-0}"
}

# True when the window took every reading of the ahead step as a batch of its own, by the batches it
# had counted BEFORE and AFTER the step, and the former owner alone still owns the partition, by the
# metrics in DIR. Each batch numbers the former owner's list one higher, and the partition's numbers
# fall back only when the partition fails over together with the window.
replaced_owner_leads() {
    local before="$1"
    local after="$2"
    local dir="$3"
    [[ "${before}" =~ ^[0-9]+$ && "${after}" =~ ^[0-9]+$ ]] || return 1
    ((after - before == replaced_owner_ahead)) || return 1
    [[ "$(branch_saves_partition_nodes "${dir}")" == "${replaced_owner_former}" ]]
}

# Puts the former owner's list of branches ahead of every list the new owner will save, and lets the
# new owner's copy of alpha's window catch up. A run in which the list does not lead proves nothing.
replaced_owner_run_ahead() {
    local case_dir="$1"
    local before after
    before="$(replaced_owner_batches "${case_dir}/metrics-placed")" \
        || recovery_fail observation 'the batches of the window could not be read before the ahead step'
    branch_saves_send "${case_dir}" ahead 11
    after="$(replaced_owner_batches "${case_dir}/metrics-ahead")" \
        || recovery_fail observation 'the batches of the window could not be read after the ahead step'
    replaced_owner_leads "${before}" "${after}" "${case_dir}/metrics-ahead" \
        || recovery_fail observation "the list of ${replaced_owner_former} does not lead: its window counted ${before} batches before the ahead step and ${after} after it; see ${branch_saves_scenario}/metrics-ahead"
    # Let the replica follow the window's regular publication while the old branch list stays
    # unsaved. A whole-domain SYNC would also save and send the branch list.
    replaced_owner_let_replica_follow
}

# While the former owner is paused: the new owner takes the window over, and beta starts there.
replaced_owner_while_paused() {
    branch_saves_phase 'the owner is replaced'
    wait_for "the window on ${replaced_owner_new}" "${replaced_owner_placement_bound}" \
        replaced_owner_window_on "${replaced_owner_dir}/replaced-window.txt" "${replaced_owner_new}" \
        || recovery_fail product "the window did not fail over onto ${replaced_owner_new}; see ${branch_saves_scenario}/replaced-window.txt"
    branch_saves_send "${replaced_owner_dir}" beta 11
    branch_saves_observe "${replaced_owner_dir}" replaced
}

# Pauses the former owner until it was replaced and beta started, and waits until it is back as the
# new owner's replica.
replaced_owner_replace() {
    local case_dir="$1"
    local pause_dir="${case_dir}/pause"
    mkdir -p "${pause_dir}/settled"
    branch_saves_phase 'pause the owner'
    node_fault_pause "${pause_dir}" "$(branch_saves_host "${replaced_owner_former}")" \
        "${replaced_owner_pause_seconds}" '' replaced_owner_while_paused
    branch_saves_phase 'the former owner returns'
    wait_for 'the cluster with its former owner' "${replaced_owner_return_bound}" \
        cluster_settled_and_connected "${pause_dir}/settled" \
        || recovery_fail product 'the cluster did not settle once the former owner resumed'
    # Reading every node's status leaves the CLI on another node.
    cli_host="$(branch_saves_host "${replaced_owner_steady}")"
    wait_for "the window on ${replaced_owner_new}, copied to ${replaced_owner_former}" \
        "${replaced_owner_return_bound}" replaced_owner_window_on "${case_dir}/returned-window.txt" \
        "${replaced_owner_new}" "${replaced_owner_former}" \
        || recovery_fail product "the former owner did not become the replica; see ${branch_saves_scenario}/returned-window.txt"
    node_fault_check_events "${pause_dir}"
}

# While the new owner is away: the former owner takes the window over and completes it, and the run
# is judged before the new owner starts again.
replaced_owner_while_lost() {
    branch_saves_phase 'the former owner takes over'
    wait_for "the window back on ${replaced_owner_former}" "${replaced_owner_placement_bound}" \
        replaced_owner_window_on "${replaced_owner_dir}/taken-over-window.txt" "${replaced_owner_former}" \
        || recovery_fail product "the window did not fail over onto ${replaced_owner_former}; see ${branch_saves_scenario}/taken-over-window.txt"
    branch_saves_observe "${replaced_owner_dir}" taken-over
    branch_saves_complete "${replaced_owner_dir}" 14
    branch_saves_observe "${replaced_owner_dir}" completed
    branch_saves_phase verdict
    failure_category=observation
    branch_saves_judge_readings "${replaced_owner_dir}"
    failure_category=product
}

# Kills the new owner, and starts it again once the run is judged, so the run can end on a whole
# cluster.
replaced_owner_lose() {
    local case_dir="$1"
    local loss_dir="${case_dir}/loss"
    mkdir -p "${loss_dir}/settled"
    branch_saves_phase 'lose the new owner'
    node_fault_kill "${loss_dir}" "$(branch_saves_host "${replaced_owner_new}")" \
        "${replaced_owner_outage_seconds}" '' replaced_owner_while_lost
    branch_saves_phase 'the new owner starts again'
    wait_for 'the whole cluster' "${replaced_owner_return_bound}" \
        cluster_settled_and_connected "${loss_dir}/settled" \
        || recovery_fail product 'the cluster did not settle once the new owner started again'
    node_fault_check_events "${loss_dir}"
}

run_replaced_owner() {
    replaced_owner_dir="${artifact_dir}/replaced-owner"
    local case_dir="${replaced_owner_dir}"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"
    branch_saves_install "${case_dir}"

    branch_saves_send "${case_dir}" first 1
    replaced_owner_place "${case_dir}"
    replaced_owner_run_ahead "${case_dir}"

    replaced_owner_replace "${case_dir}"
    # The former owner must take the new owner's regular offer even though its own last list
    # has a higher number. SYNC could supply another offer and hide the refusal under test.
    replaced_owner_let_replica_follow
    branch_saves_observe "${case_dir}" returned

    replaced_owner_lose "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/replaced-owner-progress.json"
}
