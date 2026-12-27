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
# here, and takes over the branches that sent nothing since the change. So the new partitions look two
# minutes after the change. An owner also tells a node what it missed as soon as it reaches the node
# again, so the window node gets the former node back first and the new one later:
#
#   first       eight branches send a reading each
#   change      four partitions become eight, and two branches of each former partition have to move
#   early       one of the two sends a reading and moves. Every partition tells the window node its
#               list of branches as it does, and only a node that knows all of them deletes a window
#   cut         the window node is cut off from both others, and they take it for lost
#   late        the other of the two has sent nothing. The new partitions look and take it over, and
#               the window node hears nothing of it
#   half back   the window node reaches the former partitions' node again, but not the new ones'
#   staying     a new branch of each former partition sends a reading, so every former partition
#               tells the window node its list of branches
#   return      the window node reaches the new partitions' node too
#   completion  every branch sends the readings that complete its window
#
# A former partition must keep a late branch until the window node knows where the branch went. When
# it gives the branch up earlier, the window node hears only that the branch left, and finds it in no
# list it knows. The node must not take such a branch for gone before the owner of every partition has
# told it so. One that does deletes the window, and with it the reading of before the change that the
# source heard was processed. The verdict is strict: the result ledger is exactly what the accepted
# readings produce, three at a time per branch. readings-lost names the readings a window passed over,
# and change-unfinished a change that did not finish once the node was back.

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
missed_move_reached_bound=60
# The nodes' parts, set by missed_move_choose_nodes.
missed_move_former_node=''
missed_move_new_node=''
missed_move_window_node=''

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
    partition_moves_change "${case_dir}" "${missed_move_changed_partitions}" "${missed_move_former_node}"
    wait_for 'the partitions of the change on their nodes' "${partition_moves_placement_bound}" \
        missed_move_taken_over "${case_dir}/changed" 0 \
        || recovery_fail injection 'the partitions of the change are not on their nodes; see missed-move/changed.txt'
    branch_saves_send "${case_dir}" early 0
    wait_for 'the early branches in their new partitions' "${missed_move_moves_bound}" \
        missed_move_settled "${case_dir}/early" 1 \
        || recovery_fail product 'the early branches did not move; see missed-move/early.txt'
}

# Runs STEP, a function of partition-scenario.sh that cuts nodes off from each other, for the links
# between the window node and PEER alone. Those functions work on the hosts node_hosts names, and
# each link has a cut of its own, so one can end while the other holds.
missed_move_on_link() {
    local peer="$1"
    shift
    local node_hosts=("$(branch_saves_host "${peer}")" "$(branch_saves_host "${missed_move_window_node}")")
    "$@"
}

# Cuts the window node off from PEER. DIR keeps the cut's evidence, and ORDINAL names its injectors.
missed_move_cut() {
    local peer="$1"
    local dir="$2"
    local ordinal="$3"
    mkdir -p "${dir}"
    missed_move_on_link "${peer}" plan_isolation "${missed_move_window_node} from ${peer}" \
        "$(branch_saves_host "${missed_move_window_node}")" "${dir}/plan.json"
    missed_move_on_link "${peer}" install_partition "${dir}" "${ordinal}"
    failure_category=product
}

# Ends the cut between the window node and PEER.
missed_move_heal() {
    local peer="$1"
    local dir="$2"
    local ordinal="$3"
    missed_move_on_link "${peer}" heal_partition "${dir}" "${ordinal}"
    failure_category=product
}

# True once the former node reaches the window node again: its own status, kept in OUTPUT, warns of
# nothing about it.
missed_move_reached() {
    local output="$1"
    partition_node_status "$(branch_saves_host "${missed_move_former_node}")" "${output}.txt" || return 1
    jq -e --arg window "${missed_move_window_node}" '
        all(.warnings[]; startswith("raft member \u0027\($window)\u0027") | not)' "${output}.json" >/dev/null
}

# Has the new partitions take the late branches over. They sent nothing since the change, so a new
# partition finds them when it looks. A run whose late branches moved before both others had lost the
# window node shows nothing. Whether the former partitions keep the branches is the verdict's.
missed_move_late() {
    local case_dir="$1"
    missed_move_taken_over "${case_dir}/before-late" 1 \
        || recovery_fail injection "a late branch moved before ${missed_move_window_node} was lost; see missed-move/before-late.txt"
    branch_saves_phase late
    wait_for 'the late branches in their new partitions' \
        "$((missed_move_look_seconds + missed_move_moves_bound))" missed_move_taken_over "${case_dir}/late" 2 \
        || recovery_fail product 'the new partitions did not take the late branches over; see missed-move/late.txt'
    # A partition asks the former one to give a branch up right after it took the branch over.
    branch_saves_hold
}

# Cuts the window node off, has the function MOVE_LATE move the late branches meanwhile, and lets the
# window node hear the former partitions before the new ones. A run in which the window node was not
# lost to both others while the late branches moved, or in which it may have heard the new partitions
# first, shows nothing.
missed_move_away() {
    local case_dir="$1"
    local move_late="$2"
    local away_dir="${case_dir}/away"
    local evidence="${branch_saves_scenario}/away"
    local new_link="${away_dir}/new-node-link"
    local former_link="${away_dir}/former-node-link"
    mkdir -p "${away_dir}/settled"
    branch_saves_phase cut
    node_fault_begin ''
    node_fault_expected_events=()
    missed_move_cut "${missed_move_new_node}" "${new_link}" 1
    missed_move_cut "${missed_move_former_node}" "${former_link}" 2
    wait_for "${missed_move_former_node} and ${missed_move_new_node} to take ${missed_move_window_node} for lost" \
        "${missed_move_lost_bound}" missed_move_out_of_reach "${away_dir}/lost" \
        || recovery_fail injection "the cut did not make both others take ${missed_move_window_node} for lost; see ${evidence}/lost"

    "${move_late}" "${case_dir}"
    missed_move_out_of_reach "${away_dir}/late" \
        || recovery_fail injection "${missed_move_window_node} came back before the late branches had moved; see ${evidence}/late"

    branch_saves_phase 'half back'
    missed_move_heal "${missed_move_former_node}" "${former_link}" 2
    wait_for "${missed_move_former_node} to reach ${missed_move_window_node} again" "${missed_move_reached_bound}" \
        missed_move_reached "${away_dir}/half-back" \
        || recovery_fail product "${missed_move_former_node} did not reach ${missed_move_window_node} again; see ${evidence}/half-back.txt"
    branch_saves_send "${case_dir}" staying 0
    # The window node compares its branches with the lists it knows as soon as one of them changes.
    branch_saves_hold
    missed_move_on_link "${missed_move_new_node}" installed_as_planned "${new_link}" \
        || recovery_fail injection "${missed_move_new_node} may have reached ${missed_move_window_node} before ${missed_move_former_node} did"
    branch_saves_observe "${case_dir}" told

    branch_saves_phase return
    missed_move_heal "${missed_move_new_node}" "${new_link}" 1
    wait_for 'the whole cluster' "${missed_move_settle_bound}" \
        cluster_settled_and_connected "${away_dir}/settled" \
        || recovery_fail product "the cluster did not settle once ${missed_move_window_node} was back"
    # Reading every node's status leaves the CLI on another node.
    cli_host="$(branch_saves_host "${missed_move_former_node}")"
    node_fault_check_events "${away_dir}"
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
    local case_dir="${artifact_dir}/missed-move"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"
    missed_move_install "${case_dir}"

    branch_saves_send "${case_dir}" first 0
    missed_move_change "${case_dir}"
    missed_move_away "${case_dir}" missed_move_late

    branch_saves_complete "${case_dir}" 12
    missed_move_await_change "${case_dir}"
    branch_saves_observe "${case_dir}" completed
    missed_move_verify "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/missed-move-progress.json"
}
