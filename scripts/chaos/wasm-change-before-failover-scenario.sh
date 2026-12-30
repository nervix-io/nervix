#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# wasm-change-before-failover scenario: an unrelated schema change commits after the server running
# an ungrouped WASM processor is killed and before failover moves the processor to its replica,
# judged by a strict delivery ledger and by the guest's own count.
#
# Unlike wasm-replica-loss and wasm-reset-owner-loss, this graph declares no colocation group, so
# the WASM processor is planned as an ungrouped unit:
#
#   before    one burst settled and copied to the replica
#   loss      SIGKILL of the processor's owner while a tight loop creates and drops unused schemas
#             until failover promotes the replica
#   promoted  one burst while the killed owner is still down
#   returned  one burst after the killed owner is back
#
# Nothing is in flight when the owner is killed, and the copy had ten seconds to follow. So the
# verdict is strict: every accepted record reaches the output once, no source sees a negative
# acknowledgement, no publish fails, unrelated schema changes committed during the outage, and the
# n-th record of every branch carries count n.

# shellcheck source=wasm-replica-graph.sh
source "${script_dir}/wasm-replica-graph.sh"

replica_loss_bursts=(before promoted returned)
replica_loss_burst_records=8
change_before_failover_outage_seconds=45
change_before_failover_quiet_seconds=10
change_before_failover_loop_limit_seconds=90

# Installs the ungrouped WASM counting graph on the two non-cordoned servers, naming the processor's
# owner in replica_loss_owner, its replica in replica_loss_replica, and the cordoned leader in
# replica_loss_spare.
change_before_failover_install() {
    local case_dir="$1"
    phase 'wasm change before failover: install the ungrouped graph'
    failure_category=product
    replica_loss_spare="$(replica_loss_leader "${case_dir}/leader.txt")" \
        || replica_loss_fail observation 'the cluster reported no leader'
    cli_host="$(replica_loss_host "${replica_loss_spare}")"
    cli_command "CORDON NODE ${replica_loss_spare};" >"${case_dir}/cordon.txt" 2>&1 \
        || replica_loss_fail product "CORDON NODE ${replica_loss_spare} was refused"
    cli_command "CREATE UNPACED DOMAIN ${replica_loss_domain};" >"${case_dir}/create-domain.txt" 2>&1
    replica_loss_upload_guest "${case_dir}"
    cp "${script_dir}/fixtures/wasm-change-before-failover.plexus" \
        "${artifact_dir}/fixtures/wasm-change-before-failover.plexus"
    replica_loss_cli "$(<"${artifact_dir}/fixtures/wasm-change-before-failover.plexus")" \
        >"${case_dir}/configure-plexus.txt" 2>&1
    replica_loss_cli 'START;' >"${case_dir}/start.txt" 2>&1
    wait_for 'the processor on one server with its replica on another' 60 replica_loss_placed \
        "${replica_loss_spare}" "${case_dir}/placed.txt" \
        || replica_loss_fail product "the processor has no replica beside its owner; see ${scenario}/placed.txt"
    replica_loss_owner="$(replica_loss_placement_value "${case_dir}/placed.txt" owner)"
    replica_loss_replica="$(replica_loss_placement_value "${case_dir}/placed.txt" replicas)"
    jq -n --arg owner "${replica_loss_owner}" --arg replica "${replica_loss_replica}" \
        --arg cordoned "${replica_loss_spare}" \
        '{owner: $owner, replica: $replica, cordoned: $cordoned}' >"${case_dir}/placement.json"
}

# True once DESCRIBE reports the processor and every other unit of the graph on OWNER.
change_before_failover_promoted() {
    local owner="$1"
    local case_dir="$2"
    local file="$3"
    replica_loss_cli 'DESCRIBE WASM PROCESSOR replica_loss_counter;' >"${file}" 2>&1 || return 1
    [[ "$(replica_loss_placement_value "${file}" owner)" == "${owner}" ]] || return 1
    replica_loss_on_one_server "${case_dir}" "${owner}"
}

# Runs unrelated CREATE SCHEMA / DROP SCHEMA commands inside the admin helper until stopped or
# until the bounded limit elapses, writing one JSON line per committed change.
change_before_failover_run_schema_loop() {
    local output_file="$1"
    local limit="${change_before_failover_loop_limit_seconds}"
    compose exec -T --interactive=false admin timeout -k 5s "${limit}s" \
        bash -c '
            server="$1"
            domain="$2"
            password="$3"
            i=0
            while :; do
                i=$((i + 1))
                schema="unused_change_${i}"
                if nervix-cli --server "${server}" --domain "${domain}" --password "${password}" \
                    --command "CREATE SCHEMA ${schema} ( id STRING );" >/dev/null 2>&1; then
                    printf "{\"op\":\"create\",\"schema\":\"%s\",\"at_ms\":%s}\n" "${schema}" "$(date +%s%3N)"
                    if nervix-cli --server "${server}" --domain "${domain}" --password "${password}" \
                        --command "DROP SCHEMA ${schema};" >/dev/null 2>&1; then
                        printf "{\"op\":\"drop\",\"schema\":\"%s\",\"at_ms\":%s}\n" "${schema}" "$(date +%s%3N)"
                    fi
                fi
            done
        ' _ "http://${cli_host}:47391" "${replica_loss_domain}" "${CHAOS_PASSWORD}" \
        </dev/null >"${output_file}" 2>"${output_file%.ndjson}.stderr"
}

# Continuously commits unrelated schema changes while the owner is down until failover promotes the
# replica, then sends the promoted round while the lost owner is still stopped.
change_before_failover_outage() {
    local case_dir="${replica_loss_case_dir}"
    local changes_file="${case_dir}/schema-changes.ndjson"
    : >"${changes_file}"
    phase 'wasm change before failover: commit unrelated schemas until takeover'
    change_before_failover_run_schema_loop "${changes_file}" &
    local loop_pid=$!
    local promoted_status=0
    wait_for 'the processor on the server with its copy' 120 change_before_failover_promoted \
        "${replica_loss_replica}" "${case_dir}" "${case_dir}/promoted.txt" || promoted_status=$?
    kill "${loop_pid}" 2>/dev/null || true
    wait "${loop_pid}" 2>/dev/null || true
    if ((promoted_status != 0)); then
        replica_loss_fail product 'the server with the copy did not take the processor over; see wasm-change-before-failover/promoted.txt'
    fi
    cli_command 'SHOW CLUSTER STATUS;' >"${case_dir}/status-after-failover.txt" 2>&1 || true
    phase 'wasm change before failover: promoted'
    replica_loss_produce promoted
    replica_loss_settle "${case_dir}" promoted
    replica_loss_observe "${case_dir}" promoted
}

# Judges the run into CASE_DIR/verdict.json and records each symptom as a finding.
change_before_failover_verify() {
    local case_dir="$1"
    phase 'wasm change before failover: verdict'
    failure_category=observation
    replica_loss_delivery "${case_dir}"
    local status=0
    "${script_dir}/negative-outcomes.sh" compare --before "${case_dir}/negative-outcomes-before.json" \
        --after "${case_dir}/negative-outcomes-loss.json" \
        --output "${case_dir}/negative-outcomes-lost-server.json" \
        >"${case_dir}/negative-outcomes-lost-server.txt" 2>&1 || status=$?
    ((status <= 1)) || replica_loss_fail observation 'the counters of the lost server could not be judged'
    local changes_file="${case_dir}/schema-changes.ndjson"
    [[ -f "${changes_file}" ]] || : >"${changes_file}"
    jq -n --slurpfile delivery "${case_dir}/delivery.json" \
        --slurpfile lost_server "${case_dir}/negative-outcomes-lost-server.json" \
        --slurpfile counted "${case_dir}/counted.ndjson" \
        --slurpfile changes "${changes_file}" \
        -f "${script_dir}/verify-wasm-change-before-failover.jq" >"${case_dir}/verdict.json" \
        || replica_loss_fail observation 'could not judge the wasm-change-before-failover evidence'
    replica_loss_findings "${case_dir}"
}

run_wasm_change_before_failover() {
    replica_loss_case_dir="${artifact_dir}/wasm-change-before-failover"
    local case_dir="${replica_loss_case_dir}"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"

    change_before_failover_install "${case_dir}"
    replica_loss_negative_snapshot "${case_dir}" before

    phase 'wasm change before failover: before'
    replica_loss_produce before
    replica_loss_settle "${case_dir}" before
    sleep "${change_before_failover_quiet_seconds}"
    replica_loss_observe "${case_dir}" before
    replica_loss_negative_snapshot "${case_dir}" loss

    phase 'wasm change before failover: lose the owner'
    mkdir -p "${case_dir}/loss"
    node_fault_kill "${case_dir}/loss" "$(replica_loss_host "${replica_loss_owner}")" \
        "${change_before_failover_outage_seconds}" "" change_before_failover_outage
    node_fault_check_events "${case_dir}/loss"

    phase 'wasm change before failover: returned'
    replica_loss_produce returned
    replica_loss_settle "${case_dir}" returned
    sleep "${change_before_failover_quiet_seconds}"
    replica_loss_observe "${case_dir}" returned
    replica_loss_negative_snapshot "${case_dir}" after
    replica_loss_uncordon "${case_dir}"

    change_before_failover_verify "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/wasm-change-before-failover-progress.json"
}
