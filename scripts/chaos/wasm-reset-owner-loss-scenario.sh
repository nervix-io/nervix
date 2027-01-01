#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# wasm-reset-owner-loss scenario: an operator resets two branches of a WASM processor, and the server
# that runs the processor is lost once the copy of their new state had time to follow, judged by a
# strict delivery ledger and by the guest's own count.
#
# The graph of wasm-replica-graph.sh runs on one server and has its only copy on another:
#
#   counted   eight rounds, each settled before the next, so the state of every branch was saved at
#             least eight times and the copy followed
#   reset     guest-requested reset of one branch of each source, whose count starts again
#   fresh     a round small enough that a reset branch was saved less often than the state it replaced
#   loss      SIGKILL of the server that runs the graph; the server with the copy takes the graph over
#   promoted  a round while the lost server is down
#   returned  a round after the lost server is back
#
# Nothing is under way when the reset or the loss comes, and the copies had ten seconds to follow. So
# the verdict is strict: every accepted record reaches the output once, no source sees a negative
# acknowledgement, no publish fails, and the n-th record of a branch carries the count n, or the
# n-th since its reset in a branch that was reset.

# shellcheck source=wasm-replica-graph.sh
source "${script_dir}/wasm-replica-graph.sh"

replica_loss_bursts=(counted_1 counted_2 counted_3 counted_4 counted_5 counted_6 counted_7 counted_8
    fresh promoted returned)
replica_loss_burst_records=4
# The rounds before the reset, and the branches it takes: one of each source. The other branch of
# each source keeps its state.
reset_owner_loss_counted=("${replica_loss_bursts[@]:0:8}")
reset_owner_loss_branches=(no_ack-a ack-a)
reset_owner_loss_outage_seconds=45
# How long the copies have to follow before the loss, and how long the run waits for a late
# repetition after the last round.
reset_owner_loss_quiet_seconds=10

# True once DESCRIBE reports the processor on OWNER. FILE keeps the answer.
reset_owner_loss_promoted() {
    local owner="$1"
    local file="$2"
    replica_loss_cli 'DESCRIBE WASM PROCESSOR replica_loss_counter;' >"${file}" 2>&1 || return 1
    [[ "$(replica_loss_placement_value "${file}" owner)" == "${owner}" ]]
}

# True once SHOW WASM PROCESSOR reports generation >= 2 for BRANCH. FILE keeps the answer.
reset_owner_loss_branch_generation_advanced() {
    local branch="$1"
    local file="$2"
    replica_loss_cli "SHOW WASM PROCESSOR replica_loss_counter STATE header WHERE branch.branch_name = '${branch}' AND state.generation >= 2 FORMAT JSON;" \
        >"${file}" 2>&1 || return 1
    jq -e '.outcome == "table" and (.rows // 0) >= 1' "${file}" >/dev/null 2>&1
}

# Triggers a guest-requested reset of every branch the run resets via the unledgered trigger topic
# and waits for each branch's state generation to advance.
reset_owner_loss_reset() {
    local case_dir="$1"
    local branch
    for branch in "${reset_owner_loss_branches[@]}"; do
        local file="${artifact_dir}/fixtures/${scenario}-reset-${branch}.ndjson"
        jq -nc --arg run_id "${run_id}" --arg branch "${branch}" \
            '{event_id: ($run_id + "-guest-reset-" + $branch), branch_name: $branch, sequence: -1, branch_index: 0, dedup_key: ("reset-" + $branch), content: "__guest_reset__"}' \
            >"${file}"
        burst_load_produce "${scenario}-reset-trigger" chaos_replica_loss_reset_input "${file}" \
            >"${case_dir}/reset-produce-${branch}.log" 2>&1 \
            || replica_loss_fail controller "could not produce guest reset trigger for ${branch}"
        wait_for "guest-requested reset of ${branch} to advance generation" 60 \
            reset_owner_loss_branch_generation_advanced "${branch}" "${case_dir}/reset-${branch}.txt" \
            || replica_loss_fail product "the guest-requested reset of ${branch} did not advance generation; see wasm-reset-owner-loss/reset-${branch}.txt"
    done
}

# Waits until the server with the copy runs the processor, and sends a round to it while the lost
# server is still down.
reset_owner_loss_outage() {
    local case_dir="${replica_loss_case_dir}"
    phase 'wasm reset owner loss: take over'
    wait_for 'the processor on the server with its copy' 120 reset_owner_loss_promoted \
        "${replica_loss_replica}" "${case_dir}/promoted.txt" \
        || replica_loss_fail product 'the server with the copy did not take the processor over; see wasm-reset-owner-loss/promoted.txt'
    phase 'wasm reset owner loss: promoted'
    replica_loss_produce promoted
    replica_loss_settle "${case_dir}" promoted
    replica_loss_observe "${case_dir}" promoted
}

# Judges the run into CASE_DIR/verdict.json and records each symptom as a finding. The lost server
# took the counters of its sources and its emitter with it, so they are read right before the loss.
reset_owner_loss_verify() {
    local case_dir="$1"
    phase 'wasm reset owner loss: verdict'
    failure_category=observation
    replica_loss_delivery "${case_dir}"
    local status=0
    "${script_dir}/negative-outcomes.sh" compare --before "${case_dir}/negative-outcomes-before.json" \
        --after "${case_dir}/negative-outcomes-loss.json" \
        --output "${case_dir}/negative-outcomes-lost-server.json" \
        >"${case_dir}/negative-outcomes-lost-server.txt" 2>&1 || status=$?
    ((status <= 1)) || replica_loss_fail observation 'the counters of the lost server could not be judged'
    jq -n --argjson reset "$(printf '%s\n' "${reset_owner_loss_branches[@]}" | jq -R . | jq -s .)" \
        --argjson records_before "$((${#reset_owner_loss_counted[@]} * replica_loss_burst_records))" \
        --slurpfile delivery "${case_dir}/delivery.json" \
        --slurpfile lost_server "${case_dir}/negative-outcomes-lost-server.json" \
        --slurpfile counted "${case_dir}/counted.ndjson" \
        -f "${script_dir}/verify-wasm-reset-owner-loss.jq" >"${case_dir}/verdict.json" \
        || replica_loss_fail observation 'could not judge the wasm-reset-owner-loss evidence'
    replica_loss_findings "${case_dir}"
}

run_wasm_reset_owner_loss() {
    replica_loss_case_dir="${artifact_dir}/wasm-reset-owner-loss"
    local case_dir="${replica_loss_case_dir}"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"

    replica_loss_install "${case_dir}"
    replica_loss_negative_snapshot "${case_dir}" before

    phase 'wasm reset owner loss: counted'
    local round
    for round in "${reset_owner_loss_counted[@]}"; do
        replica_loss_produce "${round}"
        replica_loss_settle "${case_dir}" "${round}"
    done
    sleep "${reset_owner_loss_quiet_seconds}"
    replica_loss_observe "${case_dir}" counted

    phase 'wasm reset owner loss: reset'
    reset_owner_loss_reset "${case_dir}"
    phase 'wasm reset owner loss: fresh'
    replica_loss_produce fresh
    replica_loss_settle "${case_dir}" fresh
    sleep "${reset_owner_loss_quiet_seconds}"
    replica_loss_observe "${case_dir}" fresh
    replica_loss_negative_snapshot "${case_dir}" loss

    phase 'wasm reset owner loss: lose the owner'
    mkdir -p "${case_dir}/loss"
    node_fault_kill "${case_dir}/loss" "$(replica_loss_host "${replica_loss_owner}")" \
        "${reset_owner_loss_outage_seconds}" "" reset_owner_loss_outage
    node_fault_check_events "${case_dir}/loss"

    phase 'wasm reset owner loss: returned'
    replica_loss_produce returned
    replica_loss_settle "${case_dir}" returned
    sleep "${reset_owner_loss_quiet_seconds}"
    replica_loss_observe "${case_dir}" returned
    replica_loss_negative_snapshot "${case_dir}" after
    replica_loss_uncordon "${case_dir}"

    reset_owner_loss_verify "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/wasm-reset-owner-loss-progress.json"
}
