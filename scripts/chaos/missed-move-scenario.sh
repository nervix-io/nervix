#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# missed-move scenario: a partition count change that moves branches while the node that keeps their
# windows is cut off from the cluster, and that node's return, judged by a strict result ledger.
#
# The domain chaos_missed installs fixtures/missed-move.plexus: a window that sums three readings per
# branch, under a parametrizer with four partitions, fed by an acknowledged Kafka source. Each node
# has a part of its own, which node rules keep there:
#
#   former node   owns the parametrizer's four former partitions, and runs the source and the emitter.
#                 It leads the cluster when the run starts, so the cut takes no leader away
#   new node      owns every partition the change adds
#   window node   runs every partition of the window. No other node may run them, so the windows wait
#                 for this node while it is away, as they do for the only node with a graphics card
#
# The owner of a partition looks after what it knows once per state snapshot interval, two minutes
# here: it takes over the branches that sent nothing since the change, and it tells the nodes that
# missed something. In between, it tells such a node only when a branch of its own sends a reading.
# The new partitions therefore look two minutes after the change, and again two minutes later:
#
#   first       eight branches send a reading each
#   change      four partitions become eight, and two branches of each former partition have to move
#   early       one of the two sends a reading and moves. Every partition tells the window node its
#               list of branches as it does, and only a node that knows all of them deletes a window
#   away        the window node is cut off, and both others take it for lost
#   late        the other of the two has sent nothing. The new partitions look and take it over, and
#               the window node hears nothing of it
#   return      the window node is back
#   staying     a new branch of each former partition sends a reading, so every former partition
#               tells the window node its list of branches. The new partitions tell it theirs only
#               when they look again
#   completion  every branch sends the readings that complete its window
#
# A former partition must keep a late branch until the window node knows where the branch went. One
# that gave it up while the window node was away tells that node only that the branch is gone. No list
# the node knows names the branch then, so it deletes the window, and with it the reading of before
# the change that the source heard was processed. The verdict is strict: the result ledger is exactly
# what the accepted readings produce, three at a time per branch. readings-lost names the readings a
# window passed over, and change-unfinished a change that did not finish once the node was back.

# shellcheck source=branch-saves.sh
source "${script_dir}/branch-saves.sh"
# shellcheck source=partition-moves.sh
source "${script_dir}/partition-moves.sh"

branch_saves_scenario=missed-move
branch_saves_domain=chaos_missed
branch_saves_group=chaos_missed
branch_saves_input_topic=chaos_missed_input
branch_saves_output_topic=chaos_missed_totals
branch_saves_window=missed_window
branch_saves_parametrizer=by_missed_key

missed_move_partitions=4
missed_move_changed_partitions=8
# The deployment's state snapshot interval, after which an owner looks after what it knows.
missed_move_look_seconds="${CHAOS_STATE_SNAPSHOT_INTERVAL%s}"
missed_move_settle_bound=120
missed_move_moves_bound=60
missed_move_lost_bound=60
# The cut outlasts the deployment's 10-second unavailability timeout, and holds until the late
# branches have moved.
missed_move_away_seconds=16
# The nodes' parts, set by missed_move_choose_nodes, the moment the change began, and the run's case
# directory, which the steps held inside the cut read.
missed_move_former_node=''
missed_move_new_node=''
missed_move_window_node=''
missed_move_changed_ms=0
missed_move_dir=''

# Gives every node its part.
missed_move_choose_nodes() {
    local case_dir="$1"
    wait_for 'settled cluster before the placement' "${missed_move_settle_bound}" \
        cluster_settled_and_connected "${case_dir}/placement" \
        || recovery_fail product 'the cluster did not settle before the placement'
    missed_move_former_node="$(<"${case_dir}/placement/leader.txt")"
    local others=()
    local node
    for node in "${node_names[@]}"; do
        [[ "${node}" == "${missed_move_former_node}" ]] || others+=("${node}")
    done
    ((${#others[@]} == 2)) \
        || recovery_fail observation "the cluster has ${#others[@]} nodes beside its leader"
    missed_move_new_node="${others[0]}"
    missed_move_window_node="${others[1]}"
    # Reading every node's status leaves the CLI on another node.
    cli_host="$(branch_saves_host "${missed_move_former_node}")"
    jq -n --arg former "${missed_move_former_node}" --arg new "${missed_move_new_node}" \
        --arg window "${missed_move_window_node}" \
        '{former_node: $former, new_node: $new, window_node: $window}' >"${case_dir}/nodes.json"
}

# Has the graph nodes NODES names run only on the cluster nodes ADMITTED, by the node rule RULE.
missed_move_keep_on() {
    local case_dir="$1"
    local rule="$2"
    local nodes="$3"
    shift 3
    local admitted
    admitted="$(printf "'%s', " "$@")"
    branch_saves_cli "CREATE PLACEMENT ${rule} FOR ${nodes} REQUIRE NODES WHERE node.name IN (${admitted%, });" \
        >"${case_dir}/${rule}.txt" 2>&1 \
        || recovery_fail product "the node rule ${rule} was refused; see ${branch_saves_scenario}/${rule}.txt"
}

# Installs the graph on the former node, moves the window onto its own node, and has every graph node
# stay on the nodes that have its part.
missed_move_install() {
    local case_dir="$1"
    branch_saves_phase placement
    mkdir -p "${case_dir}/placement"
    missed_move_choose_nodes "${case_dir}"
    partition_moves_install_on "${case_dir}" "${missed_move_former_node}" "${missed_move_partitions}" \
        "${missed_move_new_node}" "${missed_move_window_node}"
    branch_saves_relocate "${case_dir}" place-window "${missed_move_window_node}" \
        "WINDOW PROCESSOR ${branch_saves_window}"
    missed_move_keep_on "${case_dir}" missed_windows "${branch_saves_window}" "${missed_move_window_node}"
    missed_move_keep_on "${case_dir}" missed_rest 'missed_ack, missed_input, missed_totals, missed_totals_out' \
        "${missed_move_former_node}" "${missed_move_new_node}"
}

# True when the description in FILE shows the change under way, with every partition of the
# parametrizer and of the window on the node that has that part.
missed_move_placed() {
    local file="$1"
    jq -e --arg former_node "${missed_move_former_node}" --arg new_node "${missed_move_new_node}" \
        --arg window_node "${missed_move_window_node}" --argjson former "${missed_move_partitions}" \
        --argjson partitions "${missed_move_changed_partitions}" '
        .partitions == $partitions and .previous == $former
        and (.units | group_by(.kind) | map({key: .[0].kind, value: (map(.unit) | sort)}) | from_entries)
            == {parametrizer: [range(0; $partitions)], window_processor: [range(0; $partitions)]}
        and all(.units[]; .owner == (if .kind == "window_processor" then $window_node
                                     elif .unit >= $former then $new_node
                                     else $former_node end))' "${file}" >/dev/null
}

# True once every new partition of the parametrizer has taken MOVED branches over, by the description
# it keeps in OUTPUT, while every partition is still where it was placed. The window node need not
# answer for its partitions.
missed_move_taken_over() {
    local output="$1"
    local moved="$2"
    partition_moves_describe "${output}" || return 1
    missed_move_placed "${output}.json" || return 1
    jq -e --argjson moved "${moved}" --argjson former "${missed_move_partitions}" '
        all(.units[] | select(.kind == "parametrizer" and .unit >= $former); .claimed == $moved)' \
        "${output}.json" >/dev/null
}

# True once MOVED branches of each former partition have moved with their windows, and nothing else of
# them is under way: the description, kept in OUTPUT, shows them at their new partitions of both the
# parametrizer and the window, and the others of the two still at the former ones.
missed_move_settled() {
    local output="$1"
    local moved="$2"
    missed_move_taken_over "${output}" "${moved}" || return 1
    jq -e --argjson moved "${moved}" --argjson former "${missed_move_partitions}" '
        all(.units[]; .claiming == 0 and .waiting == 0
            and (if .unit < $former then .held == 2 - $moved and .claimed == 0
                 else .held == 0 and .claimed == $moved end))' "${output}.json" >/dev/null
}

# True while the former and the new node both take the window node, and no other, for lost: they hear
# nothing of it from any node, and it answers no health probe of theirs. A node names application
# health for that while it still probes the lost one, and chitchat, its gossip, once it stopped.
# OUTPUT_DIR keeps what each of them says.
missed_move_out_of_reach() {
    local output_dir="$1"
    mkdir -p "${output_dir}"
    local previous_host="${cli_host}"
    local node status=0
    for node in "${missed_move_former_node}" "${missed_move_new_node}"; do
        partition_node_status "$(branch_saves_host "${node}")" "${output_dir}/${node}.txt" || status=1
    done
    cli_host="${previous_host}"
    ((status == 0)) || return 1
    jq -e -s --arg window "${missed_move_window_node}" '
        def named($state): [.warnings[] | capture("^raft member \u0027(?<node>[^\u0027]+)\u0027 is " + $state + "$")?.node];
        length == 2 and all(.[]; named("not currently visible in gossip") == [$window]
                                 and named("marked unavailable by (application health|chitchat)") == [$window])' \
        "${output_dir}/${missed_move_former_node}.json" "${output_dir}/${missed_move_new_node}.json" >/dev/null
}

# Changes the partition count with every new partition on the new node, moves one branch of each
# former partition, and leaves the other of the two where it is.
missed_move_change() {
    local case_dir="$1"
    missed_move_changed_ms="$(epoch_ms)"
    partition_moves_change "${case_dir}" "${missed_move_changed_partitions}" "${missed_move_former_node}"
    wait_for 'the partitions of the change on their nodes' "${partition_moves_placement_bound}" \
        missed_move_taken_over "${case_dir}/changed" 0 \
        || recovery_fail injection 'the partitions of the change are not on their nodes; see missed-move/changed.txt'
    branch_saves_send "${case_dir}" early 0
    wait_for 'the early branches in their new partitions' "${missed_move_moves_bound}" \
        missed_move_settled "${case_dir}/early" 1 \
        || recovery_fail product 'the early branches did not move; see missed-move/early.txt'
}

# While the window node is cut off: the new partitions take the late branches over. A run whose late
# branches moved before both others had lost the window node, or had not moved when it came back,
# shows nothing.
missed_move_while_away() {
    local case_dir="${missed_move_dir}"
    branch_saves_phase 'the window node is away'
    wait_for "${missed_move_former_node} and ${missed_move_new_node} to take ${missed_move_window_node} for lost" \
        "${missed_move_lost_bound}" missed_move_out_of_reach "${case_dir}/away/lost" \
        || recovery_fail injection "the cut did not make both others take ${missed_move_window_node} for lost; see missed-move/away/lost"
    missed_move_taken_over "${case_dir}/before-late" 1 \
        || recovery_fail injection "a late branch moved before ${missed_move_window_node} was lost; see missed-move/before-late.txt"
    branch_saves_phase late
    wait_for 'the late branches in their new partitions' \
        "$((missed_move_look_seconds + missed_move_moves_bound))" missed_move_taken_over "${case_dir}/late" 2 \
        || recovery_fail product 'the new partitions did not take the late branches over; see missed-move/late.txt'
    # A partition asks the former one to give a branch up right after it took the branch over.
    branch_saves_hold
    missed_move_out_of_reach "${case_dir}/away/late" \
        || recovery_fail injection "${missed_move_window_node} came back before the late branches had moved; see missed-move/away/late"
}

# Cuts the window node off from both others until the late branches have moved, and waits until it is
# back. The former partitions then tell it their lists of branches before the new ones do, or the run
# shows nothing.
missed_move_away() {
    local case_dir="$1"
    local away_dir="${case_dir}/away"
    mkdir -p "${away_dir}/settled"
    node_fault_isolate "${away_dir}" "$(branch_saves_host "${missed_move_window_node}")" \
        "${missed_move_away_seconds}" '' missed_move_while_away
    branch_saves_phase return
    wait_for 'the whole cluster' "${missed_move_settle_bound}" \
        cluster_settled_and_connected "${away_dir}/settled" \
        || recovery_fail product "the cluster did not settle once ${missed_move_window_node} was back"
    # Reading every node's status leaves the CLI on another node.
    cli_host="$(branch_saves_host "${missed_move_former_node}")"
    node_fault_check_events "${away_dir}"
    branch_saves_send "${case_dir}" staying 0
    (($(epoch_ms) < missed_move_changed_ms + 2 * missed_move_look_seconds * 1000)) \
        || recovery_fail injection "the new partitions may have told ${missed_move_window_node} their branches before the former ones did"
    branch_saves_observe "${case_dir}" told
}

# True once the parametrizer runs its new partitions and moves no branch any more. OUTPUT keeps the
# description that shows it.
missed_move_change_finished() {
    local output="$1"
    partition_moves_describe "${output}" || return 1
    partition_moves_finished "${output}.json" "${missed_move_changed_partitions}"
}

# Waits until the change has finished, now that every branch sent a reading and the window node is
# back, and keeps the outcome for the verdict. The new partitions look again within the bound.
missed_move_await_change() {
    local case_dir="$1"
    local finished=true
    branch_saves_phase 'end of the partition change'
    wait_for 'the partition change to finish' "$((2 * missed_move_look_seconds + missed_move_moves_bound))" \
        missed_move_change_finished "${case_dir}/change-finished" || finished=false
    jq -n --argjson finished "${finished}" '{finished: $finished}' >"${case_dir}/change.json"
}

# Judges the run into CASE_DIR/verdict.json and records each symptom as a finding.
missed_move_verify() {
    local case_dir="$1"
    branch_saves_phase verdict
    failure_category=observation
    branch_saves_read_readings "${case_dir}"
    jq -n -L "${script_dir}" --slurpfile totals "${case_dir}/totals.json" \
        --slurpfile lost "${case_dir}/lost.json" --slurpfile change "${case_dir}/change.json" \
        -f "${script_dir}/verify-missed-move.jq" >"${case_dir}/verdict.json" \
        || recovery_fail observation 'could not judge the missed-move evidence'
    branch_saves_report "${case_dir}"
}

run_missed_move() {
    missed_move_dir="${artifact_dir}/missed-move"
    local case_dir="${missed_move_dir}"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"
    missed_move_install "${case_dir}"

    branch_saves_send "${case_dir}" first 0
    missed_move_change "${case_dir}"
    missed_move_away "${case_dir}"

    branch_saves_complete "${case_dir}" 12
    missed_move_await_change "${case_dir}"
    branch_saves_observe "${case_dir}" completed
    missed_move_verify "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/missed-move-progress.json"
}
