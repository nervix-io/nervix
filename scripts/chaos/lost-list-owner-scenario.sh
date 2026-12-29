#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# lost-list-owner scenario: a DELETE of a relay's materialized rows after the server with a new
# partition's branch list crashes for good before its replica has a moved branch, while the next
# owner's periodic maintenance scan is an hour away, judged by the rows shown, deleted and left.
#
# The graph, the readings and the first steps are those of the missed-rows scenario
# (missed-rows-scenario.sh):
#
#   first       four branches send a reading each, one in each partition (0..3)
#   change      the topic grows to 5 partitions; partition 4's list lands on new_node, its state
#               replica and all kept_rows rows on window_node, and partitions 0..3 on former_node
#   early       alpha, beta and gamma move to partition 4 and replicate to window_node
#   apart       window_node is cut off from new_node alone, so delta cannot reach partition 4's
#               replica on window_node
#   late        delta moves from partition 3 to partition 4; partition 3 keeps delta as given away
#   alone/back  window_node is cut off from former_node briefly so new_node lets delta's record go
#               on, then reconnects to former_node; delta's row settles in kept_rows partition 4 on
#               window_node while new_node is still cut off from window_node
#   check-cut   verifies that new_node is still cut off from window_node before the kill; with the
#               60s snapshot interval and hourly branch expiration scan, the promoted owner of
#               partition 4 will not reconcile delta on a periodic maintenance tick before DELETE
#   lose        new_node is SIGKILLed, the partition rules are healed, and new_node's data volume is
#               emptied so it is lost for good. Partition 4 fails over onto its replica (window_node)
#               without delta (claimed=0 since promotion), while partition 3 still holds delta as
#               given away (held=1) and kept_rows partition 4 holds all four rows (claimed=4)
#   statements  SHOW must answer with all four rows (including delta). DELETE RELAY kept_rows
#               MATERIALIZED STATE record; runs immediately while new_node is dead and must delete
#               all four rows instead of skipping delta and reporting success
#   rejoin      DROP NODE removes the lost node, the container starts fresh with its empty volume,
#               the snapshot interval returns to 5s, and the partition change finishes
#
# A run in which new_node may have reached window_node before the kill, or in which the replacement
# owner did not start missing delta while partition 3 still held it, shows nothing. The verdict is
# strict: SHOW answers with the last reading of every branch, DELETE counts all four rows, none is
# left at the end, and the partition change finishes.

# shellcheck source=missed-rows-scenario.sh
source "${script_dir}/missed-rows-scenario.sh"

branch_saves_scenario=lost-list-owner
branch_saves_graph=missed-rows

# With a 60s state snapshot interval, moved rows leave their former relay partitions on the next
# periodic save, so give missed_rows_change and missed_rows_alone room for one snapshot interval
# plus replication slack.
missed_move_moves_bound=120
lost_list_owner_dir=''
lost_list_owner_outage_seconds=5
# Failover waits for the 60s unavailability timeout plus election/reassignment slack.
lost_list_owner_failover_bound=180
lost_list_owner_rejoin_bound=180

# Verifies that new_node was still cut off from window_node right before the kill, so delta never
# reached partition 4's replica on window_node.
lost_list_owner_verify_cut() {
    local case_dir="$1"
    branch_saves_phase 'verify cut before kill'
    missed_move_on_link "${missed_move_new_node}" installed_as_planned "${case_dir}/away/new-node-link" \
        || recovery_fail injection "${missed_move_new_node} may have reached ${missed_move_window_node} before the kill"
}

# True once partition 4's branch list has failed over off the lost new_node onto a surviving node
# without having reconciled delta (claimed=0 since promotion), while partition 3 still remembers
# giving delta away (held=1) and kept_rows partition 4 still holds all four rows (claimed=4).
# OUTPUT keeps the description.
lost_list_owner_replaced() {
    local output="$1"
    partition_moves_describe "${output}" || return 1
    jq -e --arg former_node "${missed_move_former_node}" --arg new_node "${missed_move_new_node}" \
        --arg window_node "${missed_move_window_node}" --argjson former "${missed_move_partitions}" \
        --argjson partitions "${missed_move_changed_partitions}" '
        def settled($kind):
            all(.units[] | select(.kind == $kind); .claiming == 0 and .waiting == 0
                and (if .unit < $former then .claimed else .held end) == 0);
        def counts($kind): [.units[] | select(.kind == $kind)] | sort_by(.unit)
            | map(if .unit < $former then .held else .claimed end);
        .partitions == $partitions and .previous == $former
        and (.units | group_by(.kind) | map({key: .[0].kind, value: (map(.unit) | sort)}) | from_entries)
            == {parametrizer: [range(0; $partitions)], relay: [range(0; $partitions)]}
        and all(.units[] | select(.kind == "relay"); .owner == $window_node)
        and all(.units[] | select(.kind == "parametrizer" and .unit < $former); .owner == $former_node)
        and any(.units[]; .kind == "parametrizer" and .unit == $former and .owner != $new_node)
        and settled("parametrizer") and counts("parametrizer") == [0, 0, 0, 1, 0]
        and settled("relay") and counts("relay") == [0, 0, 0, 0, 4]' "${output}.json" >/dev/null
}

# Runs DELETE synchronously and keeps whether it finished and how many rows it reported deleting in
# CASE_DIR/delete.json.
lost_list_owner_delete() {
    local case_dir="$1"
    local finished=false
    local rows=null
    local status=0
    # shellcheck disable=SC2034
    local compose_call_timeout="${missed_rows_delete_bound}"
    branch_saves_cli "DELETE RELAY ${missed_rows_relay} MATERIALIZED STATE record;" \
        "${case_dir}/delete.stderr" >"${case_dir}/delete.txt" || status=$?
    printf '%s\n' "${status}" >"${case_dir}/delete.exit"
    if [[ "${status}" == 0 ]]; then
        finished=true
        rows="$(sed -nE 's/^deleted ([0-9]+) rows? of table .*$/\1/p' "${case_dir}/delete.txt")"
        [[ "${rows}" =~ ^[0-9]+$ ]] \
            || recovery_fail observation "the report of the DELETE could not be read; see ${branch_saves_scenario}/delete.txt"
    fi
    jq -n --argjson finished "${finished}" --argjson rows "${rows}" '{finished: $finished, rows: $rows}' \
        >"${case_dir}/delete.json"
}

# While new_node is dead: remove the stale network cut on window_node, wipe new_node's data volume
# so it is lost for good, wait for partition 4 to fail over without delta, run SHOW and DELETE,
# observe what remains, and drop the lost node so a fresh server can replace it.
lost_list_owner_while_lost() {
    local case_dir="${lost_list_owner_dir}"
    local loss_dir="${case_dir}/loss"
    local new_host
    new_host="$(branch_saves_host "${missed_move_new_node}")"

    branch_saves_phase 'heal network cut'
    run_bounded 120 "${script_dir}/network-faults.sh" heal --run-id "${run_id}" \
        --nettools "${CHAOS_NETTOOLS_IMAGE}" --output "${case_dir}/away/heal.txt" \
        >"${case_dir}/away/heal-status.txt" 2>&1 \
        || recovery_fail injection "network fault healing failed after killing ${missed_move_new_node}; see ${branch_saves_scenario}/away/heal.txt"

    node_fault_empty_volume "${loss_dir}" "${new_host}"

    branch_saves_phase 'failover without delta'
    wait_for "partition 4 to fail over without delta" "${lost_list_owner_failover_bound}" \
        lost_list_owner_replaced "${loss_dir}/replaced" \
        || recovery_fail injection "partition 4 did not fail over into the missing-branch state; see ${branch_saves_scenario}/loss/replaced.txt"
    branch_saves_observe "${case_dir}" replaced

    branch_saves_phase statements
    missed_rows_read "${case_dir}" told
    lost_list_owner_delete "${case_dir}"
    branch_saves_observe "${case_dir}" deleted
    missed_rows_read "${case_dir}" after-delete

    branch_saves_phase "drop ${missed_move_new_node}"
    cli_command "DROP NODE ${missed_move_new_node};" >"${loss_dir}/drop-node.txt" 2>&1 \
        || recovery_fail product "DROP NODE ${missed_move_new_node} was refused; see ${branch_saves_scenario}/loss/drop-node.txt"
}

# Loses new_node for good, runs the statements while it is away, lets a fresh server take its place,
# and lowers the snapshot interval back to 5s so the partition change can finish.
lost_list_owner_lose() {
    local case_dir="$1"
    local loss_dir="${case_dir}/loss"
    mkdir -p "${loss_dir}/settled"
    branch_saves_phase "lose ${missed_move_new_node}"
    node_fault_kill "${loss_dir}" "$(branch_saves_host "${missed_move_new_node}")" \
        "${lost_list_owner_outage_seconds}" '' lost_list_owner_while_lost
    branch_saves_phase 'a new server joins'
    wait_for 'the whole cluster' "${lost_list_owner_rejoin_bound}" \
        cluster_settled_and_connected "${loss_dir}/settled" \
        || recovery_fail product 'the cluster did not settle once a new server took the place of the lost one'
    # Reading every node's status leaves the CLI on another node.
    cli_host="$(branch_saves_host "${missed_move_former_node}")"
    node_fault_check_events "${loss_dir}"
    branch_saves_set_interval "${case_dir}" 5s
}

# Judges the run into CASE_DIR/verdict.json and records each symptom as a finding.
lost_list_owner_verify() {
    local case_dir="$1"
    branch_saves_phase verdict
    failure_category=observation
    missed_inherited_move_read_accepted "${case_dir}"
    jq -n --slurpfile readings "${case_dir}/accepted.ndjson" --slurpfile told "${case_dir}/rows-told.json" \
        --slurpfile left "${case_dir}/rows-left.json" --slurpfile delete "${case_dir}/delete.json" \
        --slurpfile change "${case_dir}/change.json" \
        -f "${script_dir}/verify-lost-list-owner.jq" >"${case_dir}/verdict.json" \
        || recovery_fail observation 'could not judge the lost-list-owner evidence'
    branch_saves_report "${case_dir}"
}

run_lost_list_owner() {
    lost_list_owner_dir="${artifact_dir}/${branch_saves_scenario}"
    local case_dir="${lost_list_owner_dir}"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"
    missed_rows_install "${case_dir}"

    branch_saves_send "${case_dir}" first 0
    missed_rows_change "${case_dir}"
    missed_rows_part "${case_dir}"
    missed_rows_late "${case_dir}"
    missed_rows_alone "${case_dir}"
    lost_list_owner_verify_cut "${case_dir}"
    lost_list_owner_lose "${case_dir}"

    missed_move_await_change "${case_dir}"
    wait_for 'the rows that are left' "${missed_rows_read_bound}" missed_rows_answered "${case_dir}" \
        || recovery_fail product "the relay did not answer for its rows at the end; see ${branch_saves_scenario}/rows-left.txt"
    branch_saves_observe "${case_dir}" completed
    lost_list_owner_verify "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/${branch_saves_scenario}-progress.json"
}
