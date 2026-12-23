#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# reverted-schema scenario: a window whose readings get a field and lose it again while the domain
# runs, and the loss of the window's node after that, judged by a strict result ledger.
#
# The domain chaos_reverted installs fixtures/reverted-schema.plexus: a window that sums three
# readings per branch, fed by an acknowledged Kafka source, with one state replica. The lost node
# runs the window and nothing else of the domain, the second node keeps the window's copy, and the
# steady node, which no fault touches, runs the rest and answers the CLI:
#
#   first       alpha and beta send three readings each, and their branches show which node owns the
#               parametrizer's partition. It is the steady node
#   place       the window moves onto the node to lose, with its copy on the second node
#   placed      both branches send three readings, so the second node keeps the list of branches and
#               both windows as they are before the change
#   add         the readings get a field, in their wire schema and their schema together
#   altered     both branches send three readings that carry the field, so the window's node ran the
#               changed schema
#   drop        the readings lose the field, so the window's schema is the first one again
#   returned    both branches send two readings. The source hears that they were processed, and the
#               run holds while the second node follows the window
#   loss        the window's node is killed and stays away. The second node takes the window over
#   completion  both branches send three readings, the first of which completes the window
#
# A schema change ends what a window holds, so every window is complete when the schema changes. What
# the window held when its node was lost, the second node must have: a node that kept no copy after
# the change was taken back starts both branches from nothing. The verdict is strict: the result
# ledger is exactly what the accepted readings produce, three at a time per branch. readings-lost
# names the readings a window passed over, here the two of each branch from the returned step.

# shellcheck source=branch-saves.sh
source "${script_dir}/branch-saves.sh"

branch_saves_scenario=reverted-schema
branch_saves_domain=chaos_reverted
branch_saves_group=chaos_reverted
branch_saves_input_topic=chaos_reverted_input
branch_saves_output_topic=chaos_reverted_totals
branch_saves_window=reverted_window
branch_saves_parametrizer=by_reverted_key

reverted_schema_outage_seconds=5
# How long the run lets the second node follow the window, which saves its list of branches and each
# branch's window every second. No public read shows what a copy holds, so the hold is the scenario's
# own step, never a product deadline.
reverted_schema_follow_seconds=15
# External bounds, in seconds.
reverted_schema_placement_bound=60
reverted_schema_takeover_bound=120
reverted_schema_return_bound=180
# The nodes' parts, set by reverted_schema_choose_nodes, and the run's case directory, which the
# steps held inside the outage read.
reverted_schema_lost=''
reverted_schema_second=''
reverted_schema_steady=''
reverted_schema_dir=''

# Holds while the second node takes the newest list of branches and the newest window of each.
reverted_schema_let_copy_follow() {
    sleep "${reverted_schema_follow_seconds}"
}

# Gives every node its part: the owner of the parametrizer's partition is the steady node, so the
# loss takes the window alone.
reverted_schema_choose_nodes() {
    local case_dir="$1"
    wait_for 'the owner of the partition' "${reverted_schema_placement_bound}" \
        branch_saves_partition_owned "${case_dir}/metrics-first" "${case_dir}/partition-owner.txt" \
        || recovery_fail observation 'no single node counts the live branches of the parametrizer'
    reverted_schema_steady="$(<"${case_dir}/partition-owner.txt")"
    local others=()
    local node
    for node in "${node_names[@]}"; do
        [[ "${node}" == "${reverted_schema_steady}" ]] || others+=("${node}")
    done
    ((${#others[@]} == 2)) \
        || recovery_fail observation "the cluster has ${#others[@]} nodes beside the owner of the partition"
    reverted_schema_second="${others[0]}"
    reverted_schema_lost="${others[1]}"
    cli_host="$(branch_saves_host "${reverted_schema_steady}")"
    jq -n --arg lost "${reverted_schema_lost}" --arg second "${reverted_schema_second}" \
        --arg steady "${reverted_schema_steady}" \
        '{lost_node: $lost, second_node: $second, steady_node: $steady}' >"${case_dir}/nodes.json"
}

# Waits until the lost node runs the window and the second node keeps its copy. FILE keeps the
# description that shows it.
reverted_schema_await_window() {
    local case_dir="$1"
    local file="$2"
    wait_for "the window on ${reverted_schema_lost}, copied to ${reverted_schema_second}" \
        "${reverted_schema_placement_bound}" branch_saves_window_on "${case_dir}/${file}" \
        "${reverted_schema_lost}" "${reverted_schema_second}" \
        || recovery_fail product "the window is not on its planned nodes; see reverted-schema/${file}"
}

# Puts the window on the lost node with its copy on the second node, and everything else the
# readings pass on the steady node.
reverted_schema_place() {
    local case_dir="$1"
    branch_saves_phase 'place the graph'
    failure_category=product
    reverted_schema_choose_nodes "${case_dir}"
    branch_saves_relocate "${case_dir}" place-steady "${reverted_schema_steady}" \
        'INGESTOR reverted_ack, RELAY reverted_input, RELAY reverted_totals, EMITTER reverted_totals_out'
    # A planned move keeps the node it left as the first replica.
    branch_saves_relocate "${case_dir}" place-copy "${reverted_schema_second}" \
        "WINDOW PROCESSOR ${branch_saves_window}"
    branch_saves_relocate "${case_dir}" place-window "${reverted_schema_lost}" \
        "WINDOW PROCESSOR ${branch_saves_window}"
    reverted_schema_await_window "${case_dir}" window-placed.txt
}

# Makes CHANGE to the wire schema and the schema of the readings in one transaction, since their
# codec refuses a field that only one of them has. CASE_DIR keeps the answer as STEP.
reverted_schema_change() {
    local case_dir="$1"
    local step="$2"
    local change="$3"
    branch_saves_phase "schema change ${step}"
    branch_saves_cli "BEGIN;
ALTER WIRE JSON SCHEMA reverted_reading_wire ${change};
ALTER SCHEMA reverted_reading ${change};
COMMIT;" >"${case_dir}/schema-${step}.txt" 2>&1 \
        || recovery_fail product "the schema change ${step} was refused; see reverted-schema/schema-${step}.txt"
}

# While the window's node is away: the second node takes the window over and completes it, and the
# run is judged before the lost node starts again.
reverted_schema_while_lost() {
    branch_saves_phase 'the second node takes over'
    wait_for "the window on ${reverted_schema_second}" "${reverted_schema_takeover_bound}" \
        branch_saves_window_on "${reverted_schema_dir}/window-taken-over.txt" "${reverted_schema_second}" \
        || recovery_fail product "the window did not fail over onto ${reverted_schema_second}; see reverted-schema/window-taken-over.txt"
    branch_saves_observe "${reverted_schema_dir}" taken-over
    branch_saves_complete "${reverted_schema_dir}" 8
    branch_saves_observe "${reverted_schema_dir}" completed
    branch_saves_phase verdict
    failure_category=observation
    branch_saves_judge_readings "${reverted_schema_dir}"
    failure_category=product
}

# Kills the window's node, and starts it again once the run is judged, so the run ends on a whole
# cluster.
reverted_schema_lose() {
    local case_dir="$1"
    local loss_dir="${case_dir}/loss"
    mkdir -p "${loss_dir}/settled"
    branch_saves_phase "lose the window's node"
    node_fault_kill "${loss_dir}" "$(branch_saves_host "${reverted_schema_lost}")" \
        "${reverted_schema_outage_seconds}" '' reverted_schema_while_lost
    branch_saves_phase 'the lost node starts again'
    wait_for 'the whole cluster' "${reverted_schema_return_bound}" \
        cluster_settled_and_connected "${loss_dir}/settled" \
        || recovery_fail product 'the cluster did not settle once the lost node started again'
    node_fault_check_events "${loss_dir}"
}

run_reverted_schema() {
    reverted_schema_dir="${artifact_dir}/reverted-schema"
    local case_dir="${reverted_schema_dir}"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"
    branch_saves_install "${case_dir}"

    branch_saves_send "${case_dir}" first 2
    reverted_schema_place "${case_dir}"
    branch_saves_send "${case_dir}" placed 4
    reverted_schema_let_copy_follow
    branch_saves_observe "${case_dir}" placed

    reverted_schema_change "${case_dir}" add 'ADD FIELD note STRING OPTIONAL'
    branch_saves_send "${case_dir}" altered 6
    reverted_schema_change "${case_dir}" drop 'DROP FIELD note'
    branch_saves_send "${case_dir}" returned 6
    reverted_schema_let_copy_follow
    # A window that moved after the change would have offered its state anew on its way.
    reverted_schema_await_window "${case_dir}" window-returned.txt
    branch_saves_observe "${case_dir}" returned

    reverted_schema_lose "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/reverted-schema-progress.json"
}
