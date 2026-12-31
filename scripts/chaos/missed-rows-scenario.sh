#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# missed-rows scenario: a statement that shows a relay's materialized rows and one that deletes them,
# while the node with the rows has not heard where a branch went, judged by the rows there are.
#
# The domain chaos_missed_rows installs fixtures/missed-rows.plexus: a relay that keeps the last
# reading of every branch as its row, under a parametrizer whose partitions are those of the source's
# topic. A statement finds the branches in the lists of the partitions. The node with the rows has a
# copy of each list, and the owner of the list tells it what changes. The topic starts with partitions
# 0 to 3 and gets partition 4 within the run, and its producer writes every branch there from then on.
# Each node has a part, which the placement and the node rules give it. missed-move-scenario.sh, which
# owns the parts and the cuts, calls the last one the window node:
#
#   former node   runs the source, and owns the lists of partitions 0 to 3. It leads the cluster when
#                 the run starts, so no cut takes a leader away
#   new node      owns the list of partition 4
#   window node   keeps the rows of every partition, and the state replica of the list of partition 4.
#                 No other node may run the relay
#
#   first       four branches send a reading each, one in each partition
#   change      the topic gets partition 4, and the parametrizer with it
#   early       three branches send a reading in partition 4 and move, and their rows with them. The
#               window node has a copy of every list from then on
#   apart       the window node is cut off from the new node alone, until the new node hears of it only
#               through the former one
#   late        the fourth branch sends a reading in partition 4. The new node puts it on its list, and
#               the former node tells the window node that the branch left partition 3. The new node still
#               takes the window node for present, so it wants to tell it before it answers the source
#   alone       the window node is cut off from the former node too. Now nobody hears of it, the new
#               node goes on without it, and the source hands the reading over. The cluster commits a
#               label meanwhile, which the window node lacks when it returns
#   back        the window node reaches the former node again, before the cluster takes it for lost. The
#               former node still leads the cluster. The reading arrives, and the row of the branch moves
#               to partition 4
#   statements  SHOW has to answer with the row of every branch. Then the DELETE of all rows starts
#   return      the window node reaches the new node too
#
# During the statements the row of the late branch lies in partition 4, and the window node's copy of
# that list does not name the branch. A DELETE that goes by this copy alone passes over the row and
# says that it is done, which rows-left names. The list of partition 3 still says that the branch left.
# It keeps that until the state replica of the new list names the branch, and this replica lies on the
# window node. So the window node knows of the move, and has no reason to take its copies for outdated.
#
# A run in which the list of partition 3 forgot the branch, in which another node took the lead or the
# cluster took a node for lost, or in which the new node may have told the window node its list before the
# DELETE got there shows nothing. The verdict is strict: SHOW answers with exactly the last reading of
# every branch, the DELETE counts exactly these rows, none is left at the end, and the partition change
# finishes.

# shellcheck source=missed-inherited-move-scenario.sh
source "${script_dir}/missed-inherited-move-scenario.sh"

branch_saves_scenario=missed-rows
branch_saves_domain=chaos_missed_rows
branch_saves_group=chaos_missed_rows
branch_saves_input_topic=chaos_missed_rows_input
# Nothing leaves the graph.
branch_saves_output_topic=''
branch_saves_window=''
branch_saves_parametrizer=by_kept_key

missed_move_changed_partitions=5
missed_rows_relay=kept_rows
missed_rows_source=kept_in
# The deployment takes a node for lost after a minute without an answer.
missed_rows_apart_bound=120
# The new node gives the window node up within seconds once nobody hears of it. The cut of the former
# node has to end well within the minute after which that node takes the window node for lost.
missed_rows_alone_bound=30
missed_rows_read_bound=60
# The DELETE starts before the window node reaches the new node, and may need an answer from there. The
# bound covers the return of the whole cluster as well.
missed_rows_delete_bound=300
missed_rows_delete_pid=''
# The readings the source had handed over before the late one.
missed_rows_handed=''
missed_rows_label_pid=''
# The last entry in the former node's log before the label.
missed_rows_log_before=''

# True once the source has confirmed everything it read. It takes the place of the one
# missed-inherited-move-scenario.sh knows for a graph with an output. Appends each observation to
# CASE_DIR/settle.ndjson.
branch_saves_settled() {
    local case_dir="$1"
    local step="$2"
    local progress
    progress="$(missed_inherited_move_source_progress)" || return 1
    jq -c --argjson at_ms "$(epoch_ms)" --arg step "${step}" \
        '{at_ms: $at_ms, step: $step, input_end: .end, committed}' <<<"${progress}" >>"${case_dir}/settle.ndjson"
    jq -e '.committed == .end' <<<"${progress}" >/dev/null
}

# Installs the graph on the former node, moves the relay with the rows onto its own node, and has every
# graph node stay on the nodes that have its part. The lists stay where they are.
missed_rows_install() {
    local case_dir="$1"
    branch_saves_phase placement
    mkdir -p "${case_dir}/placement"
    missed_move_choose_nodes "${case_dir}"
    partition_moves_install_on "${case_dir}" "${missed_move_former_node}" "${missed_move_partitions}" \
        "${missed_move_new_node}" "${missed_move_window_node}"
    branch_saves_relocate "${case_dir}" place-rows "${missed_move_window_node}" "RELAY ${missed_rows_relay}"
    missed_move_keep_on "${case_dir}" kept_state "${missed_rows_relay}" "${missed_move_window_node}"
    missed_move_keep_on "${case_dir}" kept_intake "${missed_rows_source}" "${missed_move_former_node}"
    missed_move_keep_on "${case_dir}" kept_rest 'kept_first_spare, kept_second_spare' \
        "${missed_move_former_node}" "${missed_move_new_node}"
}

# True when the description in FILE shows the change under way, with the list and the rows of every
# partition on the node that has that part.
missed_rows_placed() {
    local file="$1"
    jq -e --arg former_node "${missed_move_former_node}" --arg new_node "${missed_move_new_node}" \
        --arg window_node "${missed_move_window_node}" --argjson former "${missed_move_partitions}" \
        --argjson partitions "${missed_move_changed_partitions}" '
        .partitions == $partitions and .previous == $former
        and (.units | group_by(.kind) | map({key: .[0].kind, value: (map(.unit) | sort)}) | from_entries)
            == {parametrizer: [range(0; $partitions)], relay: [range(0; $partitions)]}
        and all(.units[]; .owner == (if .kind == "relay" then $window_node
                                     elif .unit < $former then $former_node
                                     else $new_node end))' "${file}" >/dev/null
}

# True once every unit counts the branches the step expects, by the description it keeps in OUTPUT,
# with every part where it was placed and nothing under way. LISTS is what the lists count and ROWS
# what the relay counts, one number for each partition: a former partition counts the branches it had
# before the change and has not forgotten, and the new one those it has taken over. Without ROWS the
# relay may count any.
missed_rows_counted() {
    local output="$1"
    local lists="$2"
    local rows="${3:-}"
    partition_moves_describe "${output}" || return 1
    missed_rows_placed "${output}.json" || return 1
    jq -e --argjson former "${missed_move_partitions}" --arg lists "${lists}" --arg rows "${rows}" '
        def settled($kind):
            all(.units[] | select(.kind == $kind); .claiming == 0 and .waiting == 0
                and (if .unit < $former then .claimed else .held end) == 0);
        def counts($kind): [.units[] | select(.kind == $kind)] | sort_by(.unit)
            | map(if .unit < $former then .held else .claimed end);
        def numbers: split(" ") | map(tonumber);
        settled("parametrizer") and counts("parametrizer") == ($lists | numbers)
        and ($rows == "" or (settled("relay") and counts("relay") == ($rows | numbers)))' \
        "${output}.json" >/dev/null
}

# Grows the source's topic while the former node takes no new work, so the new node gets the list of the
# partition the growth adds, and moves the early branches there.
missed_rows_change() {
    local case_dir="$1"
    branch_saves_phase 'partition change'
    partition_moves_cordon "${case_dir}" 'CORDON NODE' "${missed_move_former_node}"
    missed_inherited_move_grow "${case_dir}"
    wait_for 'the new partition on its nodes' "${partition_moves_placement_bound}" \
        missed_rows_counted "${case_dir}/changed" '1 1 1 1 0' '1 1 1 1 0' \
        || recovery_fail injection 'the new partition is not on its nodes; see missed-rows/changed.txt'
    partition_moves_cordon "${case_dir}" 'UNCORDON NODE' "${missed_move_former_node}"
    branch_saves_send "${case_dir}" early 0
    wait_for 'the early branches in the new partition' "${missed_move_moves_bound}" \
        missed_rows_counted "${case_dir}/early" '0 0 0 1 3' '0 0 0 1 3' \
        || recovery_fail product 'the early branches did not move; see missed-rows/early.txt'
}

# True once the new node hears of the window node only through the former one: its own status, kept in
# OUTPUT, warns of the window node's health probes and of nothing else about it.
missed_rows_apart() {
    local output="$1"
    local previous_host="${cli_host}"
    local status=0
    partition_node_status "$(branch_saves_host "${missed_move_new_node}")" "${output}.txt" || status=1
    cli_host="${previous_host}"
    ((status == 0)) || return 1
    jq -e --arg window "${missed_move_window_node}" '
        "raft member \u0027\($window)\u0027" as $member
        | [.warnings[] | select(startswith($member))]
            == ["\($member) is marked unavailable by application health"]' "${output}.json" >/dev/null
}

# Cuts the window node off from the new node alone. From here to the end of the statements the run
# makes no change to the schedule, which would have every list told anew.
missed_rows_part() {
    local case_dir="$1"
    mkdir -p "${case_dir}/away/settled"
    branch_saves_phase apart
    node_fault_begin ''
    node_fault_expected_events=()
    missed_move_cut "${missed_move_new_node}" "${case_dir}/away/new-node-link" 1
    wait_for "${missed_move_new_node} to get no answer from ${missed_move_window_node}" \
        "${missed_rows_apart_bound}" missed_rows_apart "${case_dir}/away/apart" \
        || recovery_fail injection "${missed_move_new_node} may still reach ${missed_move_window_node}; see missed-rows/away/apart.txt"
}

# Prints how many readings the source has handed to the relay's branches, by the metrics of its node,
# which DIR keeps. It counts a reading once the owner of the list has answered for its branch, and
# before the node with the rows has it.
missed_rows_handed_over() {
    local dir="$1"
    local host
    host="$(branch_saves_host "${missed_move_former_node}")"
    mkdir -p "${dir}"
    node_metrics "${host}" "${dir}/metrics-${host}.txt" || return 1
    metric_series_total "${dir}" nervix_messages_total 'direction="sent"' \
        "domain=\"${branch_saves_domain}\"" "target=\"${missed_rows_source}\"" "relay=\"${missed_rows_relay}\""
}

# True once the source has handed over a reading more than before the late one. DIR keeps the metrics.
missed_rows_late_handed_over() {
    local handed
    handed="$(missed_rows_handed_over "$1")" || return 1
    [[ "${handed}" =~ ^[0-9]+$ ]] && ((handed > missed_rows_handed))
}

# Sends the late reading, and waits until the list of the new partition has its branch.
missed_rows_late() {
    local case_dir="$1"
    branch_saves_phase late
    missed_rows_handed="$(missed_rows_handed_over "${case_dir}/away/before-late")" || missed_rows_handed=''
    [[ "${missed_rows_handed}" =~ ^[0-9]+$ ]] \
        || recovery_fail observation 'the metrics of the source could not be read; see missed-rows/away/before-late'
    branch_saves_produce late
    wait_for 'the late branch in its new list' "${missed_move_moves_bound}" \
        missed_rows_counted "${case_dir}/late" '0 0 0 1 4' \
        || recovery_fail product 'the new list did not take the late branch over; see missed-rows/late.txt'
}

# Prints FIELD of the former node's own status, which OUTPUT keeps.
missed_rows_former_status() {
    local output="$1"
    local field="$2"
    partition_node_status "$(branch_saves_host "${missed_move_former_node}")" "${output}.txt" || return 1
    jq -r --arg field "${field}" '.[$field]' "${output}.json"
}

# True once the former node has applied an entry that was not in its log before the label. OUTPUT keeps
# its status.
missed_rows_label_committed() {
    local applied
    applied="$(missed_rows_former_status "$1" last_applied)" || return 1
    [[ "${applied}" =~ ^[0-9]+$ ]] && ((applied > missed_rows_log_before))
}

# Commits an entry that the window node lacks when it returns. A node that returns with everything the
# leader has committed can win an election before the leader's next heartbeat reaches it. The window node
# would then lead the cluster and take the new node for lost, which it cannot reach yet. A node that lacks
# an entry cannot win. The label belongs to another domain and to no schedule. Its statement answers only
# once the window node has applied the label too, so it runs beside the next steps.
missed_rows_leave_behind() {
    local case_dir="$1"
    missed_rows_log_before="$(missed_rows_former_status "${case_dir}/away/before-label" last_log_index)" \
        || missed_rows_log_before=''
    [[ "${missed_rows_log_before}" =~ ^[0-9]+$ ]] \
        || recovery_fail observation "the status of ${missed_move_former_node} could not be read; see missed-rows/away/before-label.txt"
    (
        trap - EXIT INT TERM HUP
        local status=0
        cli_command "SET LABELS ON DOMAIN chaos_baseline { 'missed_rows' = 'alone' };" \
            >"${case_dir}/away/label.txt" 2>&1 || status=$?
        printf '%s\n' "${status}" >"${case_dir}/away/label.exit"
    ) &
    missed_rows_label_pid=$!
    wait_for "an entry ${missed_move_window_node} lacks" "${missed_rows_alone_bound}" \
        missed_rows_label_committed "${case_dir}/away/after-label" \
        || recovery_fail product "${missed_move_former_node} did not commit the label; see missed-rows/away/label.txt"
}

# Waits for the answer to the label, now that the window node can apply it.
missed_rows_await_label() {
    local case_dir="$1"
    wait "${missed_rows_label_pid}" || true
    missed_rows_label_pid=''
    [[ "$(cat "${case_dir}/away/label.exit" 2>/dev/null)" == 0 ]] \
        || recovery_fail product 'the label was not set; see missed-rows/away/label.txt'
}

# Cuts the window node off from the former node too, until the source has handed the late reading over,
# and waits until the reading has reached its row.
missed_rows_alone() {
    local case_dir="$1"
    local former_link="${case_dir}/away/former-node-link"
    branch_saves_phase alone
    missed_move_cut "${missed_move_former_node}" "${former_link}" 2
    missed_rows_leave_behind "${case_dir}"
    wait_for "${missed_move_new_node} to go on without ${missed_move_window_node}" "${missed_rows_alone_bound}" \
        missed_rows_late_handed_over "${case_dir}/away/after-late" \
        || recovery_fail injection "${missed_move_new_node} did not answer the source for the late branch; see missed-rows/away/after-late"

    branch_saves_phase back
    missed_move_heal "${missed_move_former_node}" "${former_link}" 2
    wait_for "${missed_move_former_node} to reach ${missed_move_window_node} again" "${missed_move_reached_bound}" \
        missed_move_reached "${case_dir}/away/back" \
        || recovery_fail product "${missed_move_former_node} did not reach ${missed_move_window_node} again; see missed-rows/away/back.txt"
    grep -Fxq "raft.current_leader: ${missed_move_former_node}" "${case_dir}/away/back.txt" \
        || recovery_fail injection "${missed_move_former_node} no longer leads the cluster; see missed-rows/away/back.txt"
    grep -Fxq 'raft.lost_nodes: (none)' "${case_dir}/away/back.txt" \
        || recovery_fail injection 'the cluster took a node for lost; see missed-rows/away/back.txt'
    missed_rows_await_label "${case_dir}"
    wait_for 'the late reading at its row' "${branch_saves_settle_bound}" \
        branch_saves_settled "${case_dir}" late \
        || recovery_fail product 'the late reading did not settle; see missed-rows/settle.ndjson'
    wait_for 'the row of the late branch in the new partition' "${missed_move_moves_bound}" \
        missed_rows_counted "${case_dir}/moved" '0 0 0 1 4' '0 0 0 0 4' \
        || recovery_fail injection 'the late branch or its row is not where the statements have to find it; see missed-rows/moved.txt'
}

# Reads the rows the relay shows into CASE_DIR/rows-LABEL.json as {answered, rows}, and keeps the answer
# itself beside it. A read the product refuses is an answer for the verdict, and one that cannot be
# understood ends the run.
missed_rows_read() {
    local case_dir="$1"
    local label="$2"
    local output="${case_dir}/rows-${label}"
    if ! branch_saves_cli "SHOW RELAY ${missed_rows_relay} MATERIALIZED STATE record LIMIT 100 FORMAT JSON;" \
        "${output}.stderr" >"${output}.txt"; then
        jq -n '{answered: false, rows: []}' >"${output}.json"
        return 0
    fi
    sed -n '/^{/,$p' "${output}.txt" \
        | jq -s --arg domain "${branch_saves_domain}" --arg relay "${missed_rows_relay}" \
            -f "${script_dir}/materialized-rows.jq" >"${output}.json" \
        || recovery_fail observation "the rows the relay shows could not be read; see missed-rows/rows-${label}.txt"
}

# Starts the DELETE of every row and leaves it running. CASE_DIR/delete.txt keeps its answer, and
# delete.exit how the CLI ended, once it did.
missed_rows_start_delete() {
    local case_dir="$1"
    (
        trap - EXIT INT TERM HUP
        # shellcheck disable=SC2034
        local compose_call_timeout="${missed_rows_delete_bound}"
        local status=0
        branch_saves_cli "DELETE RELAY ${missed_rows_relay} MATERIALIZED STATE record;" \
            "${case_dir}/delete.stderr" >"${case_dir}/delete.txt" || status=$?
        printf '%s\n' "${status}" >"${case_dir}/delete.exit"
    ) &
    missed_rows_delete_pid=$!
}

# Runs both statements while the window node reaches the former node alone. The DELETE has reached the
# window node by the end of the hold. A run in which the new node may have told the window node its
# list by then shows nothing.
missed_rows_statements() {
    local case_dir="$1"
    branch_saves_phase statements
    missed_rows_read "${case_dir}" told
    missed_rows_start_delete "${case_dir}"
    branch_saves_hold
    local answered=false
    [[ ! -s "${case_dir}/delete.exit" ]] || answered=true
    jq -n --argjson answered "${answered}" '{answered_during_cut: $answered}' >"${case_dir}/delete-held.json"
    branch_saves_observe "${case_dir}" told
    missed_move_on_link "${missed_move_new_node}" installed_as_planned "${case_dir}/away/new-node-link" \
        || recovery_fail injection "${missed_move_new_node} may have reached ${missed_move_window_node} before the DELETE did"
}

# Ends the cut between the window node and the new one, and waits until the cluster has settled.
missed_rows_return() {
    local case_dir="$1"
    branch_saves_phase return
    missed_move_heal "${missed_move_new_node}" "${case_dir}/away/new-node-link" 1
    wait_for 'the whole cluster' "${missed_move_settle_bound}" \
        cluster_settled_and_connected "${case_dir}/away/settled" \
        || recovery_fail product "the cluster did not settle once ${missed_move_window_node} was back"
    # Reading every node's status leaves the CLI on another node.
    cli_host="$(branch_saves_host "${missed_move_former_node}")"
    node_fault_check_events "${case_dir}/away"
}

# Waits until the DELETE has answered, and keeps whether it finished and how many rows it says it
# deleted in CASE_DIR/delete.json.
missed_rows_await_delete() {
    local case_dir="$1"
    local finished=false
    local rows=null
    branch_saves_phase 'end of the delete'
    wait "${missed_rows_delete_pid}" || true
    missed_rows_delete_pid=''
    if [[ "$(cat "${case_dir}/delete.exit" 2>/dev/null)" == 0 ]]; then
        finished=true
        rows="$(sed -nE 's/^deleted ([0-9]+) rows? of table .*$/\1/p' "${case_dir}/delete.txt")"
        [[ "${rows}" =~ ^[0-9]+$ ]] \
            || recovery_fail observation 'the report of the DELETE could not be read; see missed-rows/delete.txt'
    fi
    jq -n --argjson finished "${finished}" --argjson rows "${rows}" '{finished: $finished, rows: $rows}' \
        >"${case_dir}/delete.json"
}

# True once the relay answers for all its rows, which CASE_DIR/rows-left.json keeps.
missed_rows_answered() {
    local case_dir="$1"
    missed_rows_read "${case_dir}" left
    jq -e '.answered' "${case_dir}/rows-left.json" >/dev/null
}

# Judges the run into CASE_DIR/verdict.json and records each symptom as a finding.
missed_rows_verify() {
    local case_dir="$1"
    branch_saves_phase verdict
    failure_category=observation
    missed_inherited_move_read_accepted "${case_dir}"
    jq -n --slurpfile readings "${case_dir}/accepted.ndjson" --slurpfile told "${case_dir}/rows-told.json" \
        --slurpfile left "${case_dir}/rows-left.json" --slurpfile delete "${case_dir}/delete.json" \
        --slurpfile change "${case_dir}/change.json" \
        -f "${script_dir}/verify-missed-rows.jq" >"${case_dir}/verdict.json" \
        || recovery_fail observation 'could not judge the missed-rows evidence'
    branch_saves_report "${case_dir}"
}

run_missed_rows() {
    local case_dir="${artifact_dir}/missed-rows"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"
    missed_rows_install "${case_dir}"

    branch_saves_send "${case_dir}" first 0
    missed_rows_change "${case_dir}"
    missed_rows_part "${case_dir}"
    missed_rows_late "${case_dir}"
    missed_rows_alone "${case_dir}"
    missed_rows_statements "${case_dir}"
    missed_rows_return "${case_dir}"

    missed_rows_await_delete "${case_dir}"
    missed_move_await_change "${case_dir}"
    wait_for 'the rows that are left' "${missed_rows_read_bound}" missed_rows_answered "${case_dir}" \
        || recovery_fail product 'the relay did not answer for its rows at the end; see missed-rows/rows-left.txt'
    branch_saves_observe "${case_dir}" completed
    missed_rows_verify "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/missed-rows-progress.json"
}
