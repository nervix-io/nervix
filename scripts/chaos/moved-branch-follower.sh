# A moving key's window stays on a node that the new partition temporarily cannot reach. The
# former partition can still tell the window's node about the key, so it must keep its entry until
# that node has learned where the key went. Reuse the repartitioned window and its exact ledger.

# shellcheck source=partition-scenario.sh
source "${script_dir}/partition-scenario.sh"

# The public schedule omits parametrizer units. Their owners prefer the owners of the relays
# carrying the same partition's keys; this graph has both of its relays on those same nodes. Read
# the input relay's partition owners before traffic resumes. Prefer a former owner that is the
# leader, so the leader can still reach the window node throughout the link fault.
moved_branch_follower_roles() {
    local case_dir="$1"
    cli_command 'SHOW CLUSTER STATUS;' >"${case_dir}/roles.txt" || return 1
    jq -eRs -L "${script_dir}" \
        --arg domain "${branch_saves_domain}" --arg name moved_input \
        --arg leader "$(status_value "${case_dir}/roles.txt" raft.current_leader)" \
        --argjson nodes "$(printf '%s\n' "${node_names[@]}" | jq -R . | jq -s .)" '
        include "cluster-status-units";
        (status_units | map(select(.domain == $domain and .kind == "relay" and .name == $name))
         | map({key: .unit, value: .owner}) | from_entries) as $owners
        # Only beta, gamma and delta receive a reading during the cut. Alpha moves 2 -> 6
        # later, so choosing it here would never exercise the forget we are checking.
        | [{previous: 0, current: 4}, {previous: 3, current: 7}]
        | map(. + {holder: $owners["partition:\(.previous)"], claimant: $owners["partition:\(.current)"]})
        | map(select(.holder != null and .claimant != null and .holder != .claimant))
        | sort_by(.holder != $leader)
        | first
        | select(. != null)
        | . + {follower: ($nodes - [.holder, .claimant] | first)}
    ' "${case_dir}/roles.txt" >"${case_dir}/roles.json"
}

moved_branch_follower_status() {
    local host="$1" output="$2"
    local cli_host="${host}"
    cli_command 'SHOW CLUSTER STATUS;' >"${output}" \
        && grep -Fxq "raft.id: node-${host##*-}" "${output}"
}

moved_branch_follower_window_placed() {
    local output="$1" follower="$2" previous="$3" current="$4"
    cli_command 'SHOW CLUSTER STATUS;' >"${output}" || return 1
    jq -eRs -L "${script_dir}" --arg domain "${branch_saves_domain}" \
        --arg name "${branch_saves_window}" --arg follower "${follower}" \
        --arg previous "partition:${previous}" --arg current "partition:${current}" '
        include "cluster-status-units";
        status_units
        | map(select(.domain == $domain and .kind == "window_processor" and .name == $name))
        | all(.[] | select(.unit == $previous or .unit == $current);
              .owner == $follower and (.state_recovery == null or .state_recovery == "complete"))
          and (map(select(.unit == $previous or .unit == $current))
               | length == (if $previous == $current then 1 else 2 end))
    ' "${output}" >/dev/null
}

moved_branch_follower_claimed() {
    local output="$1" current="$2"
    moved_branch_describe "${output}" || return 1
    grep -Eq "^window_processor ${branch_saves_window} partition ${current}: owner=[^ ]+ .*claimed=[1-9][0-9]*$" "${output}"
}

# The link is cut only from the claimant. Observe both nodes' health views so a full failover or
# the loss of contact in both directions cannot count as a reproduction of the missed table.
moved_branch_follower_unavailable() {
    local case_dir="$1" claimant_host="$2" holder_host="$3" follower="$4"
    moved_branch_follower_status "${claimant_host}" "${case_dir}/claimant-status.txt" || return 1
    moved_branch_follower_status "${holder_host}" "${case_dir}/holder-status.txt" || return 1
    grep -Fq "raft member '${follower}' is marked unavailable" "${case_dir}/claimant-status.txt" \
        && ! grep -Fq "raft member '${follower}' is marked unavailable" "${case_dir}/holder-status.txt"
}

run_moved_branch_follower() {
    local case_dir="$1"
    local fault_dir="${case_dir}/missing-follower"
    mkdir -p "${fault_dir}"
    wait_for 'the new and former owners of a moving key' 60 moved_branch_follower_roles "${fault_dir}" \
        || recovery_fail observation 'no moving key has owners on two different nodes'
    local holder claimant follower previous current
    holder="$(jq -r .holder "${fault_dir}/roles.json")"
    claimant="$(jq -r .claimant "${fault_dir}/roles.json")"
    follower="$(jq -r .follower "${fault_dir}/roles.json")"
    previous="$(jq -r .previous "${fault_dir}/roles.json")"
    current="$(jq -r .current "${fault_dir}/roles.json")"
    branch_saves_cli "RELOCATE WINDOW PROCESSOR ${branch_saves_window} PARTITION ${previous} ONTO NODE ${follower} IGNORE PREFERENCES;" \
        >"${fault_dir}/place-window.txt" 2>&1 \
        || recovery_fail product 'the former window must run on the third node'
    wait_for 'the former window to recover on the third node' 90 \
        moved_branch_follower_window_placed "${fault_dir}/former-window-placement.txt" \
        "${follower}" "${previous}" "${previous}" \
        || recovery_fail observation 'the former window did not recover on the node that will miss the new table'
    branch_saves_cli "RELOCATE WINDOW PROCESSOR ${branch_saves_window} PARTITION ${current} ONTO NODE ${follower} IGNORE PREFERENCES;" \
        >"${fault_dir}/place-new-window.txt" 2>&1 \
        || recovery_fail product 'the new window must run on the third node'
    wait_for 'the old and new windows to recover on the third node' 90 \
        moved_branch_follower_window_placed "${fault_dir}/window-placement.txt" \
        "${follower}" "${previous}" "${current}" \
        || recovery_fail observation 'both windows did not recover on the node that will miss the new table'

    local claimant_host="nervix-${claimant##*-}" holder_host="nervix-${holder##*-}"
    plan_one_way "${claimant_host}" "nervix-${follower##*-}" "${fault_dir}/plan.json"
    install_partition "${fault_dir}" 1
    local observed=false
    if wait_for 'only the claimant to report the window node unavailable' 45 \
        moved_branch_follower_unavailable "${fault_dir}" "${claimant_host}" "${holder_host}" "${follower}"; then
        observed=true
        # No wait for the source here. A healthy window can need the healed link to take in the
        # reading for its new partition.
        branch_saves_produce move
        wait_for 'the new partition to claim its moving branch during the cut' 60 \
            moved_branch_follower_claimed "${fault_dir}/claimed-during-cut.txt" "${current}" \
            || recovery_fail observation 'the claimant did not place a moving key during the cut'
        branch_saves_observe "${case_dir}" link-down
    fi
    heal_partition "${fault_dir}" 1
    [[ "${observed}" == true ]] \
        || recovery_fail observation 'the cut link did not make only the claimant omit the window node'
    branch_saves_set_interval "${case_dir}" "${branch_saves_interval}"
    branch_saves_complete "${case_dir}" 4
    moved_branch_await_change "${case_dir}"
    moved_branch_verify "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/moved-branch-progress.json"
}
