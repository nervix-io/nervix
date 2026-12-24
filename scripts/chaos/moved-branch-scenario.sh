#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# moved-branch scenario: window branches that a partition count change moves to new partitions, and a
# crash of every node after those partitions took the windows over and before their lists of branches
# were due to be saved, judged by a strict result ledger.
#
# The domain chaos_moved installs fixtures/moved-branch.plexus: a window that sums three readings
# per branch, under a parametrizer with four partitions, fed by an acknowledged Kafka source.
# branch-saves.sh owns how the snapshot interval keeps a list's save apart from the windows':
#
#   first       five branches send a reading each, and every partition of the window saves its list
#   raise       the interval rises to an hour, so the next regular save of a list is an hour away
#   change      four partitions become eight: beta moves from partition 0 to 4, gamma and delta from
#               3 to 7 and alpha from 2 to 6, while acme stays in 1
#   move        beta, gamma and delta send a reading each. Partitions 4 and 7 take their windows
#               over and add the reading, the source hears that it was processed, and the former
#               partitions give their copies up. alpha stays silent, so the change stays open
#   lower       the interval falls back, so every window saves at once
#   crash       every node is killed and started again from its own volume
#   completion  every branch sends the readings that complete its window, alpha included
#
# The former partitions come back with the windows as they handed them over, since their saved lists
# still name the branches. The new ones must come back knowing that they took the branches over: one
# that does not asks for the former window again and loses the reading it added to its own. The
# verdict is strict: the result ledger is exactly what the accepted readings produce, three at a time
# per branch. readings-lost names the readings a window passed over, and change-unfinished a change
# that did not finish although every moving branch sent a reading.

# shellcheck source=branch-saves.sh
source "${script_dir}/branch-saves.sh"

branch_saves_scenario=moved-branch
branch_saves_domain=chaos_moved
branch_saves_group=chaos_moved
branch_saves_input_topic=chaos_moved_input
branch_saves_output_topic=chaos_moved_totals
branch_saves_window=moved_window
branch_saves_parametrizer=by_moved_key

moved_branch_partitions=4
moved_branch_changed_partitions=8
# What each of the window's partitions reports once the branches of the move step moved: partitions 4
# and 7 took them over, partitions 0 and 3 gave them up, and partition 2 still holds alpha.
declare -A moved_branch_counts=(
    [0]='held=0 claiming=0 waiting=0 claimed=0'
    [2]='held=1 claiming=0 waiting=0 claimed=0'
    [3]='held=0 claiming=0 waiting=0 claimed=0'
    [4]='held=0 claiming=0 waiting=0 claimed=1'
    [7]='held=0 claiming=0 waiting=0 claimed=2'
)
moved_branch_change_bound=120

# Reads what the parametrizer says about its partitions and their moves into OUTPUT.
moved_branch_describe() {
    branch_saves_cli "DESCRIBE PARAMETRIZER ${branch_saves_parametrizer};" >"$1" 2>&1
}

# True once every branch of the move step lies in its new partition of the window and its former one
# gave it up, while the change is still open. OUTPUT keeps the description that shows it.
moved_branch_taken_over() {
    local output="$1"
    moved_branch_describe "${output}" || return 1
    grep -Fxq "previous partitions: ${moved_branch_partitions}" "${output}" || return 1
    local partition
    for partition in "${!moved_branch_counts[@]}"; do
        grep -Exq "window_processor ${branch_saves_window} partition ${partition}: owner=[^ ]+ ${moved_branch_counts[${partition}]}" \
            "${output}" || return 1
    done
}

# True once the parametrizer runs its new partitions and moves no branch any more. OUTPUT keeps the
# description that shows it.
moved_branch_change_finished() {
    local output="$1"
    moved_branch_describe "${output}" || return 1
    grep -Fxq "partitions: ${moved_branch_changed_partitions}" "${output}" || return 1
    if grep -q '^previous partitions: ' "${output}"; then
        return 1
    fi
}

# Changes the partition count, which moves four of the five branches.
moved_branch_change_partitions() {
    local case_dir="$1"
    branch_saves_phase 'partition change'
    branch_saves_cli "ALTER PARAMETRIZER ${branch_saves_parametrizer} SET PARTITIONS ${moved_branch_changed_partitions};" \
        >"${case_dir}/change.txt" 2>&1 \
        || recovery_fail product 'the partition change was refused; see moved-branch/change.txt'
}

# Waits until the change has finished, now that every moving branch sent a reading, and keeps the
# outcome for the verdict.
moved_branch_await_change() {
    local case_dir="$1"
    local finished=true
    branch_saves_phase 'end of the partition change'
    wait_for 'the partition change to finish' "${moved_branch_change_bound}" \
        moved_branch_change_finished "${case_dir}/change-finished.txt" || finished=false
    jq -n --argjson finished "${finished}" '{finished: $finished}' >"${case_dir}/change.json"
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
    jq -n --slurpfile totals "${case_dir}/totals.json" --slurpfile lost "${case_dir}/lost.json" \
        --slurpfile change "${case_dir}/change.json" -f "${script_dir}/verify-moved-branch.jq" \
        >"${case_dir}/verdict.json" \
        || recovery_fail observation 'could not judge the moved-branch evidence'
    branch_saves_report "${case_dir}"
}

run_moved_branch() {
    local case_dir="${artifact_dir}/moved-branch"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"
    branch_saves_install "${case_dir}"

    branch_saves_send "${case_dir}" first 0
    # Every partition of the window saves its list, and each branch its window, on the deployment's
    # interval.
    branch_saves_hold
    branch_saves_set_interval "${case_dir}" "${branch_saves_raised_interval}"
    moved_branch_change_partitions "${case_dir}"
    if [[ "${fault}" == follower-link ]]; then
        # shellcheck source=moved-branch-follower.sh
        source "${script_dir}/moved-branch-follower.sh"
        run_moved_branch_follower "${case_dir}"
        return
    fi
    branch_saves_send "${case_dir}" move 0
    wait_for 'the moved branches in their new partitions' "${moved_branch_change_bound}" \
        moved_branch_taken_over "${case_dir}/taken-over.txt" \
        || recovery_fail product 'the new partitions did not take the moved branches over; see moved-branch/taken-over.txt'
    branch_saves_observe "${case_dir}" moved
    branch_saves_set_interval "${case_dir}" "${branch_saves_interval}"
    branch_saves_observe "${case_dir}" before-crash

    branch_saves_crash "${case_dir}"

    branch_saves_observe "${case_dir}" restarted
    branch_saves_complete "${case_dir}" 5
    moved_branch_await_change "${case_dir}"
    branch_saves_observe "${case_dir}" completed
    moved_branch_verify "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/moved-branch-progress.json"
}
