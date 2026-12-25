#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# moved-branch scenario: branches that a partition count change moves to new partitions, and a crash
# after those partitions took them over and before the partitions' next regular save, or the loss of
# a node before that save reached the partitions' replicas, judged by a strict result ledger and by
# the branches every partition says it holds.
#
# The domain chaos_moved installs fixtures/moved-branch.plexus: a materialized relay and a window
# that sums three readings per branch, under a parametrizer with four partitions, fed by an
# acknowledged Kafka source. A run whose nodes come back takes these steps:
#
#   first       five branches send a reading each, and every partition saves what it holds
#   change      four partitions become eight: beta moves from partition 0 to 4, gamma and delta from
#               3 to 7 and alpha from 2 to 6, while acme stays in 1
#   move        beta, gamma and delta send a reading each. Partitions 4 and 7 take their windows
#               over and add the reading, the source hears that it was processed, and the former
#               partitions give their copies up. alpha stays silent, so the change stays open
#   rows        each new partition of the relay takes its rows over without waiting for a reading,
#               and once it saved them the former partitions give theirs up
#   crash       nodes are killed and started again from their own volumes
#   completion  every branch sends the readings that complete its window, alpha included
#
# --fault says which nodes the run kills, and with it which saves the snapshot interval keeps away
# from the crash. A partition starts anew at the change, and saves its list of branches an interval
# after that:
#
#   cluster-restart  every node, which is the default. branch-saves.sh owns how the interval rises to
#                    an hour before the change, which puts every list's regular save out of reach,
#                    and falls back to a second before the crash, so every window and every row is
#                    saved. The new partitions must come back knowing that they took the branches
#                    over: one that does not asks for the former window again and loses the reading
#                    it added to its own. On three nodes the last one starts a few seconds after the
#                    others, once they were told that its name does not exist.
#   holder-crash     only the node that holds every former partition, while the other two nodes hold
#                    the new ones. Those stay up, so they never ask again for what they settled, and
#                    the former partitions must come back without the branches they gave up. The
#                    interval is two minutes from shortly before the change on. Two minutes after the
#                    change the former partitions have saved once more, and the new ones save the rows
#                    they took over, so the former ones give theirs up. Only then do beta, gamma and
#                    delta send the readings that move their windows. The crash follows before the
#                    former partitions save again, and a run whose crash came later is refused.
#   claimant-loss    the node that took delta over, together with everything it saved, while the node
#                    of the former partitions and the node with the lost ones' replicas stay up. The
#                    cluster keeps one state replica, and a partition tells its replica of new
#                    branches at most once every ten minutes, so the snapshot interval of an hour
#                    leaves one way for a branch to reach the replica in time: that its new partition
#                    makes sure of it.
#
# A claimant-loss run moves its windows without giving them a row, because a reading that a branch
# processed is not promised to outlive a node before the replica has it. In place of move and rows:
#
#   primer      beta and gamma send a touch, a record that their window does not take. Their new
#               partitions take the windows over and tell their replicas of them at once, which
#               begins the ten minutes
#   touch       delta sends a touch too. Partition 7 takes its window over, and the source hears that
#               the touch was processed. A partition that has the former one give delta's window up
#               now, before its replica has it, leaves the only copy on its own node
#   loss        the node of partition 7 is killed and its volume emptied, before partition 7 may tell
#               its replica of delta by itself; a run that was slower is refused. Its partitions go
#               on from their replicas on the third node, and completion follows while the node is
#               away. DROP NODE then takes it out of the cluster, and a new server with an empty
#               volume joins in its place
#
# The verdict is strict: the result ledger is exactly what the accepted readings produce, three at a
# time per branch. readings-lost names the readings a window passed over, branches-returned the
# partitions that hold more branches after the crash than right before it, and change-unfinished a
# change that did not finish although every moving branch sent a reading. node-recorded-lost says that
# a leader gave a node up. Every killed node is back long before the cluster may do that, and what
# such a node keeps for its branches is dropped with it.

# shellcheck source=branch-saves.sh
source "${script_dir}/branch-saves.sh"

branch_saves_scenario=moved-branch
branch_saves_domain=chaos_moved
branch_saves_group=chaos_moved
branch_saves_input_topic=chaos_moved_input
branch_saves_output_topic=chaos_moved_totals
branch_saves_window=moved_window
branch_saves_parametrizer=by_moved_key

moved_branch_relay=moved_input
moved_branch_partitions=4
moved_branch_changed_partitions=8
# What the window's partitions hold and took over once the branches of the move step moved:
# partitions 4 and 7 took them over, partitions 0 and 3 gave them up, and partition 2 still holds
# alpha.
moved_branch_window_counts='{
    "0": {"held": 0, "claimed": 0}, "2": {"held": 1, "claimed": 0}, "3": {"held": 0, "claimed": 0},
    "4": {"held": 0, "claimed": 1}, "7": {"held": 0, "claimed": 2}
}'
# What the relay's partitions hold and took over once every row moved, alpha's included.
moved_branch_row_counts='{
    "0": {"held": 0, "claimed": 0}, "2": {"held": 0, "claimed": 0}, "3": {"held": 0, "claimed": 0},
    "4": {"held": 0, "claimed": 1}, "6": {"held": 0, "claimed": 1}, "7": {"held": 0, "claimed": 2}
}'
# The snapshot interval a holder-crash run changes the partition count and crashes under. The moves of
# the windows and the crash must fit between two saves of the former partitions, also on a worker that
# other work slows down.
moved_branch_save_interval=2m
moved_branch_save_interval_ms=120000
moved_branch_change_bound=120
# The bound on the moves of the rows in a holder-crash run exceeds that interval, because the new
# partitions of the relay save the rows they took over after one.
moved_branch_rows_bound=240
# How often a partition of a claimant-loss run may tell its replicas of new branches by itself, which
# compose.claimant-loss.yaml configures.
moved_branch_offer_interval_ms=600000
# The partition that takes delta over, after gamma.
moved_branch_judged_partition=7
moved_branch_placement_bound=60
# The bound on the failover of a lost node's partitions and on the join of the server that takes its
# place.
moved_branch_replacement_bound=180
moved_branch_outage_seconds=5
# DESCRIBE PARAMETRIZER waits for the owner of every partition without a limit of its own.
moved_branch_describe_bound=30
# The node that a run which kills some of the nodes puts the former partitions on, and the others.
moved_branch_holder=''
moved_branch_other_nodes=()
# The node of the partition that takes delta over in a claimant-loss run, and the node that keeps the
# partition's replica.
moved_branch_claimant=''
moved_branch_replica=''
# When the partitions of a claimant-loss run could first tell their replicas of a new branch.
moved_branch_offered_ms=''
# The run's case directory, which the steps held inside a loss read.
moved_branch_dir=''
# When a holder-crash run began to install its interval. The former partitions of the relay save
# their rows an interval after they installed it, and again an interval after that.
moved_branch_interval_set_ms=''

# Reads what the parametrizer says about its partitions and their moves into OUTPUT.txt and parses it
# into OUTPUT.json.
moved_branch_describe() {
    local output="$1"
    local compose_call_timeout="${moved_branch_describe_bound}"
    rm -f "${output}.json"
    branch_saves_cli "DESCRIBE PARAMETRIZER ${branch_saves_parametrizer};" "${output}.stderr" \
        >"${output}.txt" || return 1
    jq -Rs -L "${script_dir}" 'include "parametrizer-description"; parametrizer_description' \
        "${output}.txt" >"${output}.json"
}

# True when the description in OUTPUT.json shows an open change, and every partition of ENTITY that
# COUNTS names with those counts, no claim of its own and no record that waits for one.
moved_branch_shows() {
    local output="$1"
    local entity="$2"
    local counts="$3"
    jq -e --arg entity "${entity}" --argjson counts "${counts}" \
        --argjson former "${moved_branch_partitions}" '
        [.units[] | select("\(.kind) \(.name)" == $entity)] as $units
        | .previous == $former
          and all($counts | to_entries[]; . as $expected
                  | any($units[]; .unit == ($expected.key | tonumber) and .claiming == 0 and .waiting == 0
                                  and .held == $expected.value.held and .claimed == $expected.value.claimed))
    ' "${output}.json" >/dev/null
}

# True once each of PARTS lies in its new partitions and the former ones gave it up, while the change
# is still open: windows are those of the move step's branches, and rows every row of the relay. OUTPUT
# keeps the description that shows it.
moved_branch_taken_over() {
    local output="$1"
    shift
    moved_branch_describe "${output}" || return 1
    local part
    for part in "$@"; do
        case "${part}" in
            windows)
                moved_branch_shows "${output}" "window_processor ${branch_saves_window}" \
                    "${moved_branch_window_counts}" || return 1
                ;;
            rows)
                moved_branch_shows "${output}" "relay ${moved_branch_relay}" \
                    "${moved_branch_row_counts}" || return 1
                ;;
            *) return 1 ;;
        esac
    done
}

# Adds the branches every partition holds, as the description in OUTPUT.json says, to the ledger the
# verdict reads. MOMENT is before-crash or after-crash.
moved_branch_note_holdings() {
    local case_dir="$1"
    local moment="$2"
    local output="$3"
    jq -c --arg moment "${moment}" --argjson at_ms "$(epoch_ms)" \
        '{at_ms: $at_ms, moment: $moment, units: .units}' "${output}.json" >>"${case_dir}/holdings.ndjson"
}

# Reads the description into OUTPUT after the crash. The verdict judges every one of them, so a branch
# that came back counts however briefly it was there.
moved_branch_describe_after_crash() {
    local case_dir="$1"
    local output="$2"
    moved_branch_describe "${output}" || return 1
    moved_branch_note_holdings "${case_dir}" after-crash "${output}"
}

# True once every partition that said what it holds before the crash says so again.
moved_branch_partitions_answer() {
    local case_dir="$1"
    local output="$2"
    moved_branch_describe_after_crash "${case_dir}" "${output}" || return 1
    jq -e --slurpfile before "${case_dir}/before-crash.json" '
        def answering: [.units[] | select(.unavailable == null) | {kind, name, unit}] | sort;
        answering == ($before[0] | answering)' "${output}.json" >/dev/null
}

# True once the parametrizer runs its new partitions and moves no branch any more. OUTPUT keeps the
# description that shows it.
moved_branch_change_finished() {
    local case_dir="$1"
    local output="$2"
    moved_branch_describe_after_crash "${case_dir}" "${output}" || return 1
    jq -e --argjson partitions "${moved_branch_changed_partitions}" \
        '.partitions == $partitions and .previous == null' "${output}.json" >/dev/null
}

# True when the run keeps the former and the new partitions on different nodes, so that it can kill
# the nodes of one side alone.
moved_branch_keeps_apart() {
    [[ "${fault}" != cluster-restart ]]
}

# Picks the node of the former partitions, which leaves the node the CLI talks to up. A holder-crash
# run kills it, so it is the first of node-3 and node-2 that does not lead the cluster, and its crash
# changes no leader. A claimant-loss run keeps it and empties the volume of another node, so it is
# node-1: that one alone would begin a cluster of its own from an empty volume.
moved_branch_choose_holder() {
    local case_dir="$1"
    wait_for 'settled cluster before the placement' 120 cluster_settled "${case_dir}/placement" \
        || recovery_fail product 'the cluster did not settle before the placement'
    local leader node
    leader="$(<"${case_dir}/placement/leader.txt")"
    local candidates=(node-3 node-2 node-1)
    local passed_over="${leader}"
    if [[ "${fault}" == claimant-loss ]]; then
        candidates=(node-1 node-2 node-3)
        passed_over=''
    fi
    moved_branch_holder=''
    moved_branch_other_nodes=()
    for node in "${candidates[@]}"; do
        if [[ -z "${moved_branch_holder}" && "${node}" != "${passed_over}" ]]; then
            moved_branch_holder="${node}"
        else
            moved_branch_other_nodes+=("${node}")
        fi
    done
    jq -n --arg leader "${leader}" --arg holder "${moved_branch_holder}" \
        '{leader: $leader, holder: $holder, others: $ARGS.positional}' \
        --args "${moved_branch_other_nodes[@]}" >"${case_dir}/placement/nodes.json"
}

# Runs STATEMENT, CORDON NODE or UNCORDON NODE, for each of NODES. A cordoned node takes no new work
# and keeps what it has.
moved_branch_cordon() {
    local case_dir="$1"
    local statement="$2"
    shift 2
    local node
    for node in "$@"; do
        printf '%s %s;\n' "${statement}" "${node}" >>"${case_dir}/placement/cordons.txt"
        cli_command "${statement} ${node};" >>"${case_dir}/placement/cordons.txt" 2>&1 \
            || recovery_fail product "${statement} ${node} was refused; see moved-branch/placement/cordons.txt"
    done
}

# Reads SHOW CLUSTER STATUS into OUTPUT.txt and the domain's units with an owner into OUTPUT.json.
moved_branch_read_units() {
    local output="$1"
    cli_command 'SHOW CLUSTER STATUS;' "${output}.stderr" >"${output}.txt" || return 1
    jq -Rs -L "${script_dir}" --arg domain "${branch_saves_domain}" '
        include "cluster-status-units";
        [status_units[] | select(.domain == $domain and .owner != "-") | del(.domain)]' \
        "${output}.txt" >"${output}.json"
}

# True once every unit of the domain, as read into OUTPUT, is on the holder.
moved_branch_on_holder() {
    local output="$1"
    moved_branch_read_units "${output}" || return 1
    jq -e --arg holder "${moved_branch_holder}" --argjson partitions "${moved_branch_partitions}" '
        (map(select(.unit | startswith("partition:")) | .unit) | unique | length) == $partitions
        and all(.[]; .owner == $holder)' "${output}.json" >/dev/null
}

# True when the description in FILE puts exactly the former partitions of every entity on the holder.
moved_branch_partitions_apart() {
    local file="$1"
    jq -e --arg holder "${moved_branch_holder}" --argjson former "${moved_branch_partitions}" '
        (.units | length) > 0 and all(.units[]; (.unit < $former) == (.owner == $holder))' \
        "${file}" >/dev/null
}

# Installs the scenario's graph. A run that keeps the former and the new partitions apart puts all of
# it on the holder, which is then the node of the former partitions, the source and the emitter.
moved_branch_install() {
    local case_dir="$1"
    if ! moved_branch_keeps_apart; then
        branch_saves_install "${case_dir}"
        return
    fi
    branch_saves_phase placement
    mkdir -p "${case_dir}/placement"
    moved_branch_choose_holder "${case_dir}"
    moved_branch_cordon "${case_dir}" 'CORDON NODE' "${moved_branch_other_nodes[@]}"
    branch_saves_install "${case_dir}"
    wait_for "the graph on ${moved_branch_holder}" "${moved_branch_placement_bound}" \
        moved_branch_on_holder "${case_dir}/placement/installed" \
        || recovery_fail injection "the graph is not on ${moved_branch_holder}; see moved-branch/placement/installed.txt"
    moved_branch_cordon "${case_dir}" 'UNCORDON NODE' "${moved_branch_other_nodes[@]}"
}

# Changes the partition count, which moves four of the five branches. A run that keeps the former and
# the new partitions apart keeps the new ones, and their replicas, off the holder.
moved_branch_change_partitions() {
    local case_dir="$1"
    branch_saves_phase 'partition change'
    if moved_branch_keeps_apart; then
        moved_branch_cordon "${case_dir}" 'CORDON NODE' "${moved_branch_holder}"
    fi
    branch_saves_cli "ALTER PARAMETRIZER ${branch_saves_parametrizer} SET PARTITIONS ${moved_branch_changed_partitions};" \
        >"${case_dir}/change.txt" 2>&1 \
        || recovery_fail product 'the partition change was refused; see moved-branch/change.txt'
    if moved_branch_keeps_apart; then
        moved_branch_cordon "${case_dir}" 'UNCORDON NODE' "${moved_branch_holder}"
    fi
}

# Changes the partition count and moves the windows of beta, gamma and delta while every list's
# regular save is an hour away, then lets every partition save its rows and windows, which moves the
# rows. CASE_DIR/before-crash keeps the description that shows both moves.
moved_branch_move_windows_first() {
    local case_dir="$1"
    branch_saves_set_interval "${case_dir}" "${branch_saves_raised_interval}"
    moved_branch_change_partitions "${case_dir}"
    branch_saves_send "${case_dir}" move 0
    wait_for 'the moved windows in their new partitions' "${moved_branch_change_bound}" \
        moved_branch_taken_over "${case_dir}/taken-over" windows \
        || recovery_fail product 'the new partitions did not take the windows over; see moved-branch/taken-over.txt'
    branch_saves_observe "${case_dir}" moved
    branch_saves_set_interval "${case_dir}" "${branch_saves_interval}"
    wait_for 'the moved rows in their new partitions' "${moved_branch_change_bound}" \
        moved_branch_taken_over "${case_dir}/before-crash" windows rows \
        || recovery_fail product 'the new partitions did not take the rows over; see moved-branch/before-crash.txt'
}

# Changes the partition count and waits until the new partitions saved the rows they took over, which
# is when the former ones give theirs up, then moves the windows of beta, gamma and delta. The former
# partitions thus give up both within one interval between two saves of their own. The hold between
# the moves lets every former partition finish the save it makes at the same time as the new ones.
# CASE_DIR/before-crash keeps the description that shows both moves.
moved_branch_move_rows_first() {
    local case_dir="$1"
    moved_branch_interval_set_ms="$(epoch_ms)"
    branch_saves_set_interval "${case_dir}" "${moved_branch_save_interval}"
    moved_branch_change_partitions "${case_dir}"
    wait_for 'the moved rows in their new partitions' "${moved_branch_rows_bound}" \
        moved_branch_taken_over "${case_dir}/taken-over" rows \
        || recovery_fail product 'the new partitions did not take the rows over; see moved-branch/taken-over.txt'
    branch_saves_hold
    branch_saves_send "${case_dir}" move 0
    wait_for 'the moved windows in their new partitions' "${moved_branch_change_bound}" \
        moved_branch_taken_over "${case_dir}/before-crash" windows rows \
        || recovery_fail product 'the new partitions did not take the windows over; see moved-branch/before-crash.txt'
}

# Changes the partition count and has the new partitions take the windows of beta, gamma and delta
# over while every list's regular save is an hour away. Partitions 4 and 7 tell their replicas of
# beta and gamma at once, so partition 7 may tell its own of delta, which comes after the hold, only
# an offer interval later. The last hold waits for no answer of the partitions: whether the former
# one still has delta's window then is what the run is about. CASE_DIR/before-crash keeps what every
# partition holds at its end.
moved_branch_move_without_readings() {
    local case_dir="$1"
    branch_saves_set_interval "${case_dir}" "${branch_saves_raised_interval}"
    moved_branch_change_partitions "${case_dir}"
    moved_branch_choose_claimant "${case_dir}"
    branch_saves_hold
    moved_branch_offered_ms="$(epoch_ms)"
    branch_saves_send "${case_dir}" primer 0
    branch_saves_hold
    branch_saves_send "${case_dir}" touch 0
    branch_saves_hold
    wait_for 'what every partition holds' "${moved_branch_change_bound}" \
        moved_branch_describe "${case_dir}/before-crash" \
        || recovery_fail product 'the partitions did not say what they hold; see moved-branch/before-crash.stderr'
}

# True once every new partition of the window runs beside a replica on another node, as read into
# OUTPUT.
moved_branch_replicated() {
    local output="$1"
    moved_branch_read_units "${output}" || return 1
    jq -e --arg window "${branch_saves_window}" --argjson former "${moved_branch_partitions}" \
        --argjson partitions "${moved_branch_changed_partitions}" '
        [.[] | select(.kind == "window_processor" and .name == $window)
         | select((.unit | ltrimstr("partition:") | tonumber) >= $former)] as $new
        | ($new | length) == $partitions - $former
          and all($new[]; .replicas != "-" and .replicas != .owner)' "${output}.json" >/dev/null
}

# Names the node of the partition that takes delta over, and the one that keeps its replica.
moved_branch_choose_claimant() {
    local case_dir="$1"
    wait_for 'a replica of every new partition' "${moved_branch_placement_bound}" \
        moved_branch_replicated "${case_dir}/placement/changed" \
        || recovery_fail injection 'a new partition has no replica; see moved-branch/placement/changed.txt'
    local unit
    unit="$(jq -c --arg window "${branch_saves_window}" --arg unit "partition:${moved_branch_judged_partition}" '
        .[] | select(.kind == "window_processor" and .name == $window and .unit == $unit)' \
        "${case_dir}/placement/changed.json")"
    moved_branch_claimant="$(jq -r '.owner' <<<"${unit}")"
    moved_branch_replica="$(jq -r '.replicas' <<<"${unit}")"
    jq --arg claimant "${moved_branch_claimant}" --arg replica "${moved_branch_replica}" \
        '. + {claimant: $claimant, replica: $replica}' "${case_dir}/placement/nodes.json" \
        >"${case_dir}/placement/lost-nodes.json"
}

# True when the node died, as the inspected container in KILLED says, before DEADLINE_MS. OUTPUT keeps
# both times.
moved_branch_killed_before() {
    local killed="$1"
    local deadline_ms="$2"
    local output="$3"
    jq --argjson deadline_ms "${deadline_ms}" '
        .[0].State.FinishedAt
        | capture("^(?<seconds>[^.Z]+)([.](?<fraction>[0-9]+))?Z$")
        | (("\(.seconds)Z" | fromdate) * 1000
           + ("\(.fraction // "")000"[:3] | tonumber)) as $killed_ms
        | {killed_ms: $killed_ms, deadline_ms: $deadline_ms}' "${killed}" >"${output}" || return 1
    jq -e '.killed_ms < .deadline_ms' "${output}" >/dev/null
}

# Kills the nodes the fault names and starts each again from its own volume. A holder that died only
# after its partitions could save again has stored what they gave up, whether or not they did so
# before they said it, so such a run shows nothing.
moved_branch_crash() {
    local case_dir="$1"
    if [[ "${fault}" != holder-crash ]]; then
        branch_saves_crash "${case_dir}"
        return
    fi
    branch_saves_phase "crash ${moved_branch_holder}"
    mkdir -p "${case_dir}/crash"
    local host="nervix-${moved_branch_holder#node-}"
    node_fault_kill "${case_dir}/crash" "${host}" "${branch_saves_crash_seconds}" '' ''
    node_fault_check_events "${case_dir}/crash"
    moved_branch_killed_before "${case_dir}/crash/killed-${host}.json" \
        "$((moved_branch_interval_set_ms + 2 * moved_branch_save_interval_ms))" "${case_dir}/crash/timing.json" \
        || recovery_fail injection 'the holder died after its partitions could save again; see moved-branch/crash/timing.json'
}

# True once no unit of the domain, as read into OUTPUT, is on the claimant any more, and the
# partition that took delta over goes on where its replica was.
moved_branch_claimant_replaced() {
    local output="$1"
    moved_branch_read_units "${output}" || return 1
    jq -e --arg claimant "${moved_branch_claimant}" --arg replica "${moved_branch_replica}" \
        --arg window "${branch_saves_window}" --arg unit "partition:${moved_branch_judged_partition}" '
        all(.[]; .owner != $claimant)
        and any(.[]; .kind == "window_processor" and .name == $window and .unit == $unit
                     and .owner == $replica)' "${output}.json" >/dev/null
}

# While the claimant is lost: nothing it saved is left, its partitions go on from their replicas,
# every branch completes its window, and the cluster gives the node up.
moved_branch_while_lost() {
    local case_dir="${moved_branch_dir}"
    local loss_dir="${case_dir}/loss"
    local host
    host="$(branch_saves_host "${moved_branch_claimant}")"
    moved_branch_killed_before "${loss_dir}/killed-${host}.json" \
        "$((moved_branch_offered_ms + moved_branch_offer_interval_ms))" "${loss_dir}/timing.json" \
        || recovery_fail injection 'the node was lost after its partitions could tell their replicas of every branch; see moved-branch/loss/timing.json'
    node_fault_empty_volume "${loss_dir}" "${host}"
    branch_saves_phase "${moved_branch_replica} takes over"
    wait_for "the partitions of ${moved_branch_claimant} on other nodes" "${moved_branch_replacement_bound}" \
        moved_branch_claimant_replaced "${loss_dir}/replaced" \
        || recovery_fail product "the partitions of ${moved_branch_claimant} did not go on from their replicas; see moved-branch/loss/replaced.txt"
    moved_branch_await_partitions "${case_dir}"
    branch_saves_observe "${case_dir}" replaced
    branch_saves_complete "${case_dir}" 5
    branch_saves_phase "drop ${moved_branch_claimant}"
    cli_command "DROP NODE ${moved_branch_claimant};" >"${loss_dir}/drop-node.txt" 2>&1 \
        || recovery_fail product "DROP NODE ${moved_branch_claimant} was refused; see moved-branch/loss/drop-node.txt"
}

# Loses the claimant and everything it saved, and gives the cluster a new server in its place once
# every branch completed its window without it. The snapshot interval falls back then, so the rows
# can move and the change can finish.
moved_branch_lose_claimant() {
    local case_dir="$1"
    local loss_dir="${case_dir}/loss"
    mkdir -p "${loss_dir}/settled"
    branch_saves_phase "lose ${moved_branch_claimant}"
    node_fault_kill "${loss_dir}" "$(branch_saves_host "${moved_branch_claimant}")" \
        "${moved_branch_outage_seconds}" '' moved_branch_while_lost
    branch_saves_phase 'a new server joins'
    wait_for 'the whole cluster' "${moved_branch_replacement_bound}" \
        cluster_settled_and_connected "${loss_dir}/settled" \
        || recovery_fail product 'the cluster did not settle once a new server took the place of the lost one'
    node_fault_check_events "${loss_dir}"
    branch_saves_set_interval "${case_dir}" "${branch_saves_interval}"
}

# Waits until every partition says again what it holds. A holder-crash run also requires that every
# partition is still where it was: one that another node took over starts without its own saves.
moved_branch_await_partitions() {
    local case_dir="$1"
    branch_saves_phase 'partitions after the crash'
    wait_for 'every partition to say what it holds' "${moved_branch_change_bound}" \
        moved_branch_partitions_answer "${case_dir}" "${case_dir}/after-crash" \
        || recovery_fail product 'a partition did not say what it holds after the crash; see moved-branch/after-crash.txt'
    if [[ "${fault}" == holder-crash ]]; then
        moved_branch_partitions_apart "${case_dir}/after-crash.json" \
            || recovery_fail injection "a partition did not come back on ${moved_branch_holder}; see moved-branch/after-crash.txt"
    fi
}

# Waits until the change has finished, now that every moving branch sent a reading, and keeps the
# outcome for the verdict.
moved_branch_await_change() {
    local case_dir="$1"
    local finished=true
    branch_saves_phase 'end of the partition change'
    wait_for 'the partition change to finish' "${moved_branch_change_bound}" \
        moved_branch_change_finished "${case_dir}" "${case_dir}/change-finished" || finished=false
    jq -n --argjson finished "${finished}" '{finished: $finished}' >"${case_dir}/change.json"
}

# Reads into CASE_DIR/losses.json how many times a leader recorded a node's run lost, by the counters
# of every node, and how many nodes the run itself lost for good, which the leader has to record. A
# counter starts with its process, so it leaves out what a killed node recorded before the crash.
moved_branch_read_losses() {
    local case_dir="$1"
    local recorded=0
    local meant=0
    local host counted
    capture_all_metrics "${case_dir}/metrics-completed" \
        || recovery_fail observation 'the metrics after the change could not be read'
    for host in "${node_hosts[@]}"; do
        counted="$(metric_value "${case_dir}/metrics-completed/metrics-${host}.txt" \
            nervix_control_plane_node_loss_proposals_total 'ruling="record"' 'outcome="applied"')"
        [[ "${counted}" =~ ^[0-9]+$ ]] \
            || recovery_fail observation "${host} does not report how many runs it recorded lost" \
            || return 1
        recorded=$((recorded + counted))
    done
    if [[ "${fault}" == claimant-loss ]]; then
        meant=1
    fi
    jq -n --argjson recorded "${recorded}" --argjson meant "${meant}" \
        '{recorded: $recorded, meant: $meant}' >"${case_dir}/losses.json"
}

# Judges the run into CASE_DIR/verdict.json and records each symptom as a finding.
moved_branch_verify() {
    local case_dir="$1"
    branch_saves_phase verdict
    failure_category=observation
    branch_saves_read_ledgers "${case_dir}" "${script_dir}/window-readings-expected.jq"
    jq -nc --slurpfile accepted "${case_dir}/accepted.ndjson" --slurpfile totals "${case_dir}/totals.ndjson" \
        -f "${script_dir}/window-readings-lost.jq" >"${case_dir}/lost.json" \
        || recovery_fail observation 'the readings the window passed over could not be read'
    moved_branch_read_losses "${case_dir}"
    jq -n --slurpfile totals "${case_dir}/totals.json" --slurpfile lost "${case_dir}/lost.json" \
        --slurpfile holdings "${case_dir}/holdings.ndjson" --slurpfile change "${case_dir}/change.json" \
        --slurpfile losses "${case_dir}/losses.json" \
        -f "${script_dir}/verify-moved-branch.jq" >"${case_dir}/verdict.json" \
        || recovery_fail observation 'could not judge the moved-branch evidence'
    branch_saves_report "${case_dir}"
}

run_moved_branch() {
    moved_branch_dir="${artifact_dir}/moved-branch"
    local case_dir="${moved_branch_dir}"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"
    moved_branch_install "${case_dir}"

    branch_saves_send "${case_dir}" first 0
    # Every partition of the window saves its list, each branch its window and every partition of the
    # relay its rows, on the deployment's interval.
    branch_saves_hold
    case "${fault}" in
        holder-crash) moved_branch_move_rows_first "${case_dir}" ;;
        claimant-loss) moved_branch_move_without_readings "${case_dir}" ;;
        *) moved_branch_move_windows_first "${case_dir}" ;;
    esac
    moved_branch_note_holdings "${case_dir}" before-crash "${case_dir}/before-crash"
    if moved_branch_keeps_apart; then
        moved_branch_partitions_apart "${case_dir}/before-crash.json" \
            || recovery_fail injection "the former and the new partitions share a node; see moved-branch/before-crash.txt"
    fi
    branch_saves_observe "${case_dir}" before-crash

    if [[ "${fault}" == claimant-loss ]]; then
        moved_branch_lose_claimant "${case_dir}"
    else
        moved_branch_crash "${case_dir}"
        moved_branch_await_partitions "${case_dir}"
        branch_saves_observe "${case_dir}" restarted
        branch_saves_complete "${case_dir}" 5
    fi
    moved_branch_await_change "${case_dir}"
    branch_saves_observe "${case_dir}" completed
    moved_branch_verify "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/moved-branch-progress.json"
}
