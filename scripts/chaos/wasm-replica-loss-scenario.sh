#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# wasm-replica-loss scenario: the loss of the only replica of a WASM processor's state, while no
# other server can take its place, judged by a strict delivery ledger and by the guest's own count.
#
# The graph of wasm-replica-graph.sh runs on one server and has its only copy on another:
#
#   before    a burst, so every branch has a count and the replica holds it
#   loss      SIGKILL of the server that holds only the replica
#   lost      a burst while that server is down
#   waiting   another burst, which finds the first one still being processed if a step waits for the
#             lost copy
#   replan    the cluster takes the lost server out of the processor's placement, and nothing can
#             replace it
#   returned  a burst after the lost server is back
#
# The server that runs the graph is never touched, so nothing may happen to any record. The verdict
# is strict: every accepted record reaches the output once, no source sees a negative
# acknowledgement, no publish fails, the count of every branch rises by one with every record and
# ends at the records the branch accepted, and no record waits for the lost server.

# shellcheck source=wasm-replica-graph.sh
source "${script_dir}/wasm-replica-graph.sh"

replica_loss_bursts=(before lost waiting returned)
replica_loss_burst_records=40
# The bursts sent while the replica's server is down.
replica_loss_outage_bursts=(lost waiting)
replica_loss_outage_seconds=45
# The longest a record sent during the outage may take to reach the output. A step that waits for the
# lost copy waits until the cluster gives the server up, after the deployment's 15 seconds.
replica_loss_delivery_bound_ms=10000
# How long the run waits for a late repetition after the last burst arrived.
replica_loss_quiet_seconds=10

# True once DESCRIBE reports the processor on OWNER without a replica. FILE keeps the answer.
replica_loss_replanned() {
    local owner="$1"
    local file="$2"
    replica_loss_cli 'DESCRIBE WASM PROCESSOR replica_loss_counter;' >"${file}" 2>&1 || return 1
    [[ "$(replica_loss_placement_value "${file}" owner)" == "${owner}" \
        && "$(replica_loss_placement_value "${file}" replicas)" == - ]]
}

# Sends the outage's bursts while the replica's server is down, and waits until the cluster has taken
# the server out of the processor's placement and the bursts have settled.
replica_loss_outage() {
    local case_dir="${replica_loss_case_dir}"
    local owner="${replica_loss_owner}"
    local burst
    for burst in "${replica_loss_outage_bursts[@]}"; do
        phase "wasm replica loss: ${burst}"
        replica_loss_produce "${burst}"
    done
    phase 'wasm replica loss: replan'
    wait_for 'the processor without its lost replica' 120 replica_loss_replanned "${owner}" \
        "${case_dir}/replanned.txt" \
        || replica_loss_fail product 'the cluster kept the lost server in the processor placement; see wasm-replica-loss/replanned.txt'
    replica_loss_settle "${case_dir}" outage
    replica_loss_observe "${case_dir}" outage
}

# Writes the bursts of the outage to CASE_DIR/outage.ndjson, each with its event ids and the moment
# the broker held them all.
replica_loss_outage_ledger() {
    local case_dir="$1"
    local source burst
    : >"${case_dir}/outage.ndjson"
    for source in "${replica_loss_sources[@]}"; do
        for burst in "${replica_loss_outage_bursts[@]}"; do
            local fixture
            fixture="$(replica_loss_fixture_file "${source}" "${burst}")"
            jq -c --arg burst "${burst}" --arg fixture "${fixture#"${artifact_dir}/"}" \
                --slurpfile records "${fixture}" \
                'select(.fixture == $fixture)
                 | {burst: $burst, topic, ended_ms, event_ids: ($records | map(.event_id))}' \
                "${artifact_dir}/traffic/$(replica_loss_load_name "${source}")-bursts.ndjson" \
                >>"${case_dir}/outage.ndjson" || return 1
        done
    done
    [[ "$(wc -l <"${case_dir}/outage.ndjson")" -eq $((${#replica_loss_sources[@]} * ${#replica_loss_outage_bursts[@]})) ]]
}

# Judges the run into CASE_DIR/verdict.json and records each symptom as a finding.
replica_loss_verify() {
    local case_dir="$1"
    phase 'wasm replica loss: verdict'
    failure_category=observation
    replica_loss_delivery "${case_dir}"
    replica_loss_outage_ledger "${case_dir}" \
        || replica_loss_fail observation 'the bursts of the outage could not be read'
    jq -n --argjson bound_ms "${replica_loss_delivery_bound_ms}" \
        --slurpfile delivery "${case_dir}/delivery.json" --slurpfile accepted "${case_dir}/accepted.ndjson" \
        --slurpfile counted "${case_dir}/counted.ndjson" --slurpfile outage "${case_dir}/outage.ndjson" \
        -f "${script_dir}/verify-wasm-replica-loss.jq" >"${case_dir}/verdict.json" \
        || replica_loss_fail observation 'could not judge the wasm-replica-loss evidence'
    replica_loss_findings "${case_dir}"
}

run_wasm_replica_loss() {
    replica_loss_case_dir="${artifact_dir}/wasm-replica-loss"
    local case_dir="${replica_loss_case_dir}"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"

    replica_loss_install "${case_dir}"

    phase 'wasm replica loss: before'
    replica_loss_produce before
    replica_loss_settle "${case_dir}" before
    replica_loss_cli 'SYNC IN MEMORY TO 1 REPLICAS CANCEL AFTER 60s;' \
        >"${case_dir}/sync-before.txt" 2>&1 \
        || replica_loss_fail product 'the guest state did not reach the replica. See wasm-replica-loss/sync-before.txt'
    replica_loss_observe "${case_dir}" before
    replica_loss_negative_snapshot "${case_dir}" before

    phase 'wasm replica loss: lose the only replica'
    mkdir -p "${case_dir}/loss"
    node_fault_kill "${case_dir}/loss" "$(replica_loss_host "${replica_loss_replica}")" \
        "${replica_loss_outage_seconds}" "" replica_loss_outage
    node_fault_check_events "${case_dir}/loss"

    phase 'wasm replica loss: returned'
    replica_loss_produce returned
    replica_loss_settle "${case_dir}" returned
    sleep "${replica_loss_quiet_seconds}"
    replica_loss_observe "${case_dir}" returned
    replica_loss_negative_snapshot "${case_dir}" after
    replica_loss_uncordon "${case_dir}"

    replica_loss_verify "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/wasm-replica-loss-progress.json"
}
