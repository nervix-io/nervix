#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external four-node cluster and the baseline graph are ready.
# Owns the interrupted-takeover scenario: a deduplicator's owner is lost, another server with no
# local copy takes the deduplicator over by fetching its copy from the surviving replica, and the
# connection between the taking-over server and that replica breaks while the copy is on its way.
#
# The domain chaos_takeover installs fixtures/interrupted-takeover.plexus: an acknowledged Kafka
# source feeds a deduplicator that drops a repeated payment. It remembers each payment by a key of
# 8 KiB, so 4,000 payments make a ~32 MiB checkpoint that takes ~30 seconds to stream across a
# slowed link. Four nodes serve distinct roles so Raft keeps a three-of-four quorum and intact
# membership across both the owner's loss and the direct link cut:
#
#   relaying     the leader; runs the source, the source relay and the emitter, answers the
#                controller, and reaches every surviving node throughout
#   owner        runs the deduplicator and its colocated relay, then dies via SIGKILL
#   replica      receives the full ~32 MiB copy before the fault, then is cordoned so failover
#                cannot promote it while it keeps its surviving copy
#   destination  stays cordoned until the replica has its copy, holds no local copy, and is the
#                only uncordoned survivor when owner dies, so forced recovery places the
#                deduplicator there and must fetch the copy from replica
#
#   budget       raises OWNERSHIP_FORCED_RECOVERY_BUDGET to 90s so the slowed copy plus the
#                15-second connection cut fit comfortably inside one forced-recovery attempt
#   first        4,000 payments pass through owner with no replica yet
#   replicate    replica uncordons and receives the whole ~32 MiB copy cleanly (no fault)
#   route        replica cordons (keeping its copy) and destination uncordons; replica -> destination
#                packets are delayed 700 ms
#   loss + cut   owner dies via SIGKILL; once destination has received >= 256 KiB of the forced
#                recovery copy, destination -> replica packets suffer 100% loss for 15 s until the
#                bulk connection ends, then both faults heal
#   again        once destination owns the deduplicator, all 4,000 payments are sent again plus 200
#                new payments
#
# A server that does not ask the surviving replica again on a fresh connection within the recovery
# budget abandons the copy, resets the deduplicator to empty (state_recovery=reset), and lets every
# repeated payment pass a second time. A fixed server asks again once the link returns and preserves
# every payment without resetting state.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=node-faults.sh
source "${script_dir}/node-faults.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"

interrupted_takeover_domain=chaos_takeover
interrupted_takeover_group=chaos_takeover
interrupted_takeover_input_topic=chaos_takeover_input
interrupted_takeover_output_topic=chaos_takeover_output
interrupted_takeover_deduplicator=takeover_dedup
interrupted_takeover_payments=4000
interrupted_takeover_new_payments=200
interrupted_takeover_key_bytes=8192
interrupted_takeover_state_bytes=$((interrupted_takeover_payments * interrupted_takeover_key_bytes))
# A forced-recovery copy is on its way once destination has received at least 256 KiB of bulk
# stream bytes since before owner died.
interrupted_takeover_started_bytes=262144
interrupted_takeover_budget=90s
interrupted_takeover_link_delay_ms=700
# With NODE_UNAVAILABILITY_TIMEOUT=15s, an idle or cut interconnect link times out in <= 11.25s.
interrupted_takeover_cut_seconds=15
interrupted_takeover_fault_lifetime=900
interrupted_takeover_outage_seconds=5
# External bounds, in seconds.
interrupted_takeover_budget_bound=60
interrupted_takeover_settle_bound=240
interrupted_takeover_whole_bound=120
interrupted_takeover_start_bound=90
interrupted_takeover_takeover_bound=180
interrupted_takeover_return_bound=180

interrupted_takeover_relaying=''
interrupted_takeover_owner=''
interrupted_takeover_replica=''
interrupted_takeover_destination=''
interrupted_takeover_dir=''

interrupted_takeover_phase() {
    phase "interrupted takeover: $1"
}

interrupted_takeover_cli() {
    run_cli "${interrupted_takeover_domain}" "$1"
}

interrupted_takeover_host() {
    printf 'nervix-%s\n' "${1#node-}"
}

interrupted_takeover_choose_nodes() {
    local case_dir="$1"
    local node
    local others=()
    interrupted_takeover_relaying="$(status_value "${case_dir}/cluster-status.txt" raft.current_leader)"
    for node in "${node_names[@]}"; do
        [[ "${node}" == "${interrupted_takeover_relaying}" ]] || others+=("${node}")
    done
    ((${#others[@]} == 3)) \
        || recovery_fail observation "the cluster reports '${interrupted_takeover_relaying}' as its leader among ${#node_names[@]} nodes"
    interrupted_takeover_owner="${others[0]}"
    interrupted_takeover_replica="${others[1]}"
    interrupted_takeover_destination="${others[2]}"
    cli_host="$(interrupted_takeover_host "${interrupted_takeover_relaying}")"
    jq -n --arg relaying "${interrupted_takeover_relaying}" \
        --arg owner "${interrupted_takeover_owner}" \
        --arg replica "${interrupted_takeover_replica}" \
        --arg destination "${interrupted_takeover_destination}" \
        '{relaying: $relaying, owner: $owner, replica: $replica, destination: $destination}' \
        >"${case_dir}/nodes.json"
}

interrupted_takeover_cordon() {
    local case_dir="$1"
    local statement="$2"
    local node="$3"
    cli_command "${statement} NODE ${node};" >>"${case_dir}/cordons.txt" 2>&1 \
        || recovery_fail product "${statement} NODE ${node} failed; see interrupted-takeover/cordons.txt"
}

# True once DESCRIBE CLUSTER shows the committed ownership-forced-recovery-budget installed on
# every node at the committed revision.
interrupted_takeover_budget_installed() {
    local file="$1"
    local nodes
    cli_command 'DESCRIBE CLUSTER;' >"${file}" 2>&1 || return 1
    nodes="$(printf '%s\n' "${node_names[@]}" | jq -Rsc 'split("\n")[:-1]')" || return 1
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    jq -Rse --argjson nodes "${nodes}" '
        split("\n") | map(sub("\r$"; "")) as $lines |
        [$lines[] | capture("^ownership-forced-recovery-budget committed=(?<value>.+) revision=(?<revision>[1-9][0-9]*)$")] as $committed |
        [$lines[] | capture("^node=(?<node>[^ ]+) ownership-forced-recovery-budget running=(?<value>.+) revision=(?<revision>[1-9][0-9]*)$")] as $running |
        ($committed | length) == 1
        and ($committed[0].value != "5s")
        and (($running | map(.node) | unique | sort) == ($nodes | sort))
        and all($running[]; .value == $committed[0].value and .revision == $committed[0].revision)
    ' "${file}" >/dev/null
}

interrupted_takeover_set_budget() {
    local case_dir="$1"
    interrupted_takeover_phase 'set forced recovery budget'
    cli_command "ALTER CLUSTER SET OWNERSHIP_FORCED_RECOVERY_BUDGET = ${interrupted_takeover_budget};" \
        >"${case_dir}/set-budget.txt" 2>&1 \
        || recovery_fail product 'setting OWNERSHIP_FORCED_RECOVERY_BUDGET failed; see interrupted-takeover/set-budget.txt'
    wait_for 'forced recovery budget installed on every node' "${interrupted_takeover_budget_bound}" \
        interrupted_takeover_budget_installed "${case_dir}/budget-cluster.txt" \
        || recovery_fail product 'OWNERSHIP_FORCED_RECOVERY_BUDGET did not install on every node; see interrupted-takeover/budget-cluster.txt'
}

interrupted_takeover_install() {
    local case_dir="$1"
    interrupted_takeover_phase 'install the graph'
    failure_category=product
    cli_command 'SHOW CLUSTER STATUS;' >"${case_dir}/cluster-status.txt" 2>&1 \
        || recovery_fail observation 'the cluster status could not be read'
    interrupted_takeover_choose_nodes "${case_dir}"
    interrupted_takeover_set_budget "${case_dir}"
    domain_cli_command "RELOCATE RELAY chaos_records ONTO NODE ${interrupted_takeover_relaying} IGNORE PREFERENCES;" \
        >"${case_dir}/place-baseline.txt" 2>&1 \
        || recovery_fail product 'the baseline relay could not be moved; see interrupted-takeover/place-baseline.txt'
    interrupted_takeover_cordon "${case_dir}" CORDON "${interrupted_takeover_owner}"
    interrupted_takeover_cordon "${case_dir}" CORDON "${interrupted_takeover_replica}"
    interrupted_takeover_cordon "${case_dir}" CORDON "${interrupted_takeover_destination}"
    cli_command "CREATE UNPACED DOMAIN ${interrupted_takeover_domain};" >"${case_dir}/create-domain.txt" 2>&1
    cp "${script_dir}/fixtures/interrupted-takeover.plexus" "${artifact_dir}/fixtures/interrupted-takeover.plexus"
    interrupted_takeover_cli "$(<"${artifact_dir}/fixtures/interrupted-takeover.plexus")" \
        >"${case_dir}/configure-plexus.txt" 2>&1
    interrupted_takeover_cordon "${case_dir}" UNCORDON "${interrupted_takeover_owner}"
    interrupted_takeover_cordon "${case_dir}" CORDON "${interrupted_takeover_relaying}"
    interrupted_takeover_cli "RELOCATE DEDUPLICATOR ${interrupted_takeover_deduplicator} ONTO NODE ${interrupted_takeover_owner} IGNORE PREFERENCES;" \
        >"${case_dir}/move.txt" 2>&1 \
        || recovery_fail product 'the deduplicator could not be moved; see interrupted-takeover/move.txt'
    interrupted_takeover_cli 'START;' >"${case_dir}/start.txt" 2>&1
}

interrupted_takeover_fixture() {
    jq -nc --arg run_id "${run_id}" --argjson first "$1" --argjson count "$2" --argjson again "$3" \
        -f "${script_dir}/fixtures/generate-interrupted-copy.jq" >"$4"
}

interrupted_takeover_step_fixture() {
    local step="$1"
    local file="$2"
    if [[ "${step}" == first ]]; then
        interrupted_takeover_fixture 1 "${interrupted_takeover_payments}" false "${file}"
        return
    fi
    interrupted_takeover_fixture 1 "${interrupted_takeover_payments}" true "${file}"
    interrupted_takeover_fixture "$((interrupted_takeover_payments + 1))" "${interrupted_takeover_new_payments}" \
        false "${file}.new"
    cat "${file}.new" >>"${file}"
    rm -f "${file}.new"
}

interrupted_takeover_settled() {
    local case_dir="$1"
    local step="$2"
    local expected="$3"
    local end committed delivered
    end="$(topic_end_offset "${interrupted_takeover_input_topic}")" || return 1
    committed="$(burst_load_committed "${interrupted_takeover_group}" "${interrupted_takeover_input_topic}")" \
        || return 1
    delivered="$(topic_end_offset "${interrupted_takeover_output_topic}")" || return 1
    jq -nc --argjson at_ms "$(epoch_ms)" --arg step "${step}" --argjson end "${end}" \
        --argjson committed "${committed}" --argjson delivered "${delivered}" \
        --argjson expected "${expected}" \
        '{at_ms: $at_ms, step: $step, input_end: $end, committed: $committed, delivered: $delivered,
          expected: $expected}' >>"${case_dir}/settle.ndjson"
    ((committed == end && delivered >= expected))
}

interrupted_takeover_send() {
    local case_dir="$1"
    local step="$2"
    local expected="$3"
    local fixture="${artifact_dir}/fixtures/interrupted-takeover-${step}.ndjson"
    interrupted_takeover_step_fixture "${step}" "${fixture}"
    burst_load_produce interrupted-takeover "${interrupted_takeover_input_topic}" "${fixture}"
    wait_for "interrupted-takeover ${step} settled" "${interrupted_takeover_settle_bound}" \
        interrupted_takeover_settled "${case_dir}" "${step}" "${expected}" \
        || jq -nc --arg step "${step}" '{step: $step, settled: false}' >>"${case_dir}/unsettled.ndjson"
}

interrupted_takeover_observe() {
    local case_dir="$1"
    local label="$2"
    interrupted_takeover_cli "DESCRIBE DEDUPLICATOR ${interrupted_takeover_deduplicator};" \
        >"${case_dir}/deduplicator-${label}.txt" 2>&1 || true
    cli_command 'SHOW CLUSTER STATUS;' >"${case_dir}/status-${label}.txt" 2>&1 || true
}

# True when SHOW CLUSTER STATUS reports that OWNER runs the deduplicator and, when REPLICA is named,
# that exactly this node keeps its copy, no node is lost and relaying still leads the cluster.
interrupted_takeover_placed() {
    local file="$1"
    local owner="$2"
    local replica="${3:-}"
    cli_command 'SHOW CLUSTER STATUS;' >"${file}" 2>&1 || return 1
    if [[ -n "${replica}" ]]; then
        grep -Fxq 'raft.lost_nodes: (none)' "${file}" || return 1
        [[ "$(status_value "${file}" raft.current_leader)" == "${interrupted_takeover_relaying}" ]] || return 1
    fi
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    jq -Rse -L "${script_dir}" --arg domain "${interrupted_takeover_domain}" \
        --arg name "${interrupted_takeover_deduplicator}" --arg owner "${owner}" --arg replica "${replica}" '
        include "cluster-status-units";
        [status_units[] | select(.domain == $domain and .name == $name)]
        | length == 1 and all(.[]; .owner == $owner and ($replica == "" or .replicas == $replica))
    ' "${file}" >/dev/null
}

# Extracts the deduplicator's state_recovery and resets from SHOW CLUSTER STATUS FILE into OUTPUT.
interrupted_takeover_record_recovery() {
    local file="$1"
    local output="$2"
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    jq -Rs -L "${script_dir}" --arg domain "${interrupted_takeover_domain}" \
        --arg name "${interrupted_takeover_deduplicator}" '
        include "cluster-status-units";
        [status_units[] | select(.domain == $domain and .name == $name)]
        | if length == 1 then .[0] | {owner, replicas, state_recovery, resets}
          else error("expected one deduplicator unit in SHOW CLUSTER STATUS") end
    ' "${file}" >"${output}"
}

interrupted_takeover_received() {
    local received
    received="$(metric_value "$1" nervix_interconnect_bulk_bytes_total 'class="bulk"' 'direction="received"')"
    [[ "${received}" =~ ^[0-9]+$ ]] || return 1
    printf '%s\n' "${received}"
}

interrupted_takeover_connections_ended() {
    local ended
    ended="$(metric_value "$1" nervix_interconnect_connection_failures_total 'class="bulk"' 'reason="closed"')"
    [[ "${ended}" =~ ^[0-9]+$ ]] || return 1
    printf '%s\n' "${ended}"
}

interrupted_takeover_scrape() {
    local node="$1"
    local file="$2"
    local host
    host="$(interrupted_takeover_host "${node}")"
    capture_metrics "${host}" || return 1
    cp "${artifact_dir}/public/metrics-${host}.txt" "${file}"
}

interrupted_takeover_received_since() {
    local node="$1"
    local base="$2"
    local bytes="$3"
    local file="$4"
    interrupted_takeover_scrape "${node}" "${file}" || return 1
    local before now
    before="$(interrupted_takeover_received "${base}")" || return 1
    now="$(interrupted_takeover_received "${file}")" || return 1
    ((now - before >= bytes))
}

interrupted_takeover_record_cut() {
    local case_dir="$1"
    local cut="$2"
    local base="$3"
    local started="$4"
    local ended="$5"
    local before at_start at_end ended_before ended_after
    before="$(interrupted_takeover_received "${base}")" \
        && at_start="$(interrupted_takeover_received "${started}")" \
        && at_end="$(interrupted_takeover_received "${ended}")" \
        && ended_before="$(interrupted_takeover_connections_ended "${started}")" \
        && ended_after="$(interrupted_takeover_connections_ended "${ended}")" || return 1
    jq -nc --argjson cut "${cut}" --argjson before "${before}" --argjson at_start "${at_start}" \
        --argjson at_end "${at_end}" --argjson ended_before "${ended_before}" \
        --argjson ended_after "${ended_after}" --argjson state "${interrupted_takeover_state_bytes}" \
        --argjson at_ms "$(epoch_ms)" \
        '{cut: $cut, at_ms: $at_ms, received_when_cut: ($at_start - $before),
          received_bytes: ($at_end - $before), state_bytes: $state,
          connections_ended: ($ended_after - $ended_before)}' >>"${case_dir}/cuts.ndjson"
}

interrupted_takeover_exercised() {
    jq -es 'length > 0 and all(.[]; .connections_ended > 0 and .received_when_cut > 0
        and .received_bytes < .state_bytes)' "$1/cuts.ndjson" >/dev/null
}

# Lets replica take its copy cleanly, then cordons replica (so it keeps its copy without being
# promoted on failover) and uncordons destination (the only uncordoned survivor).
interrupted_takeover_replicate() {
    local case_dir="$1"
    interrupted_takeover_phase 'replicate full copy to surviving replica'
    interrupted_takeover_scrape "${interrupted_takeover_replica}" "${case_dir}/metrics-before-replica.txt" \
        || recovery_fail observation "the metrics of ${interrupted_takeover_replica} could not be read before replication"
    interrupted_takeover_cordon "${case_dir}" UNCORDON "${interrupted_takeover_replica}"
    wait_for "replica assigned on ${interrupted_takeover_replica}" "${interrupted_takeover_whole_bound}" \
        interrupted_takeover_placed "${case_dir}/status-replicated.txt" \
            "${interrupted_takeover_owner}" "${interrupted_takeover_replica}" \
        || recovery_fail product "the deduplicator did not assign its replica to ${interrupted_takeover_replica}; see interrupted-takeover/status-replicated.txt"
    wait_for "whole copy received on ${interrupted_takeover_replica}" "${interrupted_takeover_whole_bound}" \
        interrupted_takeover_received_since "${interrupted_takeover_replica}" \
            "${case_dir}/metrics-before-replica.txt" "${interrupted_takeover_state_bytes}" \
            "${case_dir}/metrics-replica-copied.txt" \
        || recovery_fail product "${interrupted_takeover_replica} did not receive the whole ~32 MiB copy before failover"
    interrupted_takeover_cli 'SYNC DURABLE TO 1 REPLICAS CANCEL AFTER 60s;' \
        >"${case_dir}/sync-before-loss.txt" 2>&1 \
        || recovery_fail product 'the replica did not store the seed for forced recovery. See interrupted-takeover/sync-before-loss.txt'

    interrupted_takeover_phase 'route failover onto destination and slow replica link'
    interrupted_takeover_cordon "${case_dir}" CORDON "${interrupted_takeover_replica}"
    interrupted_takeover_cordon "${case_dir}" UNCORDON "${interrupted_takeover_destination}"
    interrupted_takeover_placed "${case_dir}/status-before-loss.txt" \
        "${interrupted_takeover_owner}" "${interrupted_takeover_replica}" \
        || recovery_fail observation "cordoning ${interrupted_takeover_replica} or uncordoning ${interrupted_takeover_destination} moved the deduplicator or its replica; see interrupted-takeover/status-before-loss.txt"
    node_fault_netem_start "${case_dir}" "${run_id}-slow-link" \
        "$(interrupted_takeover_host "${interrupted_takeover_replica}")" node \
        "$(node_address "$(interrupted_takeover_host "${interrupted_takeover_destination}")")" \
        "${interrupted_takeover_fault_lifetime}" "delay ${interrupted_takeover_link_delay_ms}ms" \
        delay --time "${interrupted_takeover_link_delay_ms}" --jitter 0 --correlation 0
    interrupted_takeover_scrape "${interrupted_takeover_destination}" "${case_dir}/metrics-before-takeover.txt" \
        || recovery_fail observation "the metrics of ${interrupted_takeover_destination} could not be read before failover"
}

# While owner is away: wait until destination starts receiving the forced-recovery copy from
# replica, cut destination -> replica until the bulk connection breaks, heal both faults, wait for
# destination to own the deduplicator, and send every payment a second time plus 200 new ones.
interrupted_takeover_while_lost() {
    local case_dir="${interrupted_takeover_dir}"
    local cut_dir="${case_dir}/cut-1"
    local destination_host replica_host replica_address
    destination_host="$(interrupted_takeover_host "${interrupted_takeover_destination}")"
    replica_host="$(interrupted_takeover_host "${interrupted_takeover_replica}")"
    replica_address="$(node_address "${replica_host}")"
    mkdir -p "${cut_dir}"

    interrupted_takeover_phase 'cut connection mid-takeover copy'
    wait_for "takeover copy on its way to ${interrupted_takeover_destination}" \
        "${interrupted_takeover_start_bound}" \
        interrupted_takeover_received_since "${interrupted_takeover_destination}" \
            "${case_dir}/metrics-before-takeover.txt" "${interrupted_takeover_started_bytes}" \
            "${cut_dir}/metrics-started.txt" \
        || recovery_fail observation "the forced-recovery copy to ${interrupted_takeover_destination} did not start within ${interrupted_takeover_start_bound}s"

    node_fault_netem_start "${cut_dir}" "${run_id}-cut-1" "${destination_host}" node \
        "${replica_address}" "${interrupted_takeover_fault_lifetime}" 'loss 100%' loss --percent 100
    sleep "${interrupted_takeover_cut_seconds}"
    interrupted_takeover_scrape "${interrupted_takeover_destination}" "${cut_dir}/metrics-ended.txt" \
        && interrupted_takeover_record_cut "${case_dir}" 1 \
            "${case_dir}/metrics-before-takeover.txt" \
            "${cut_dir}/metrics-started.txt" "${cut_dir}/metrics-ended.txt" \
        || recovery_fail observation "what ${interrupted_takeover_destination} received during the cut could not be read"

    interrupted_takeover_phase 'heal cut and wait for destination takeover'
    node_fault_netem_heal "${cut_dir}" "${run_id}-cut-1" "${destination_host}"
    node_fault_netem_heal "${case_dir}" "${run_id}-slow-link" "${replica_host}"

    wait_for "the deduplicator on ${interrupted_takeover_destination}" \
        "${interrupted_takeover_takeover_bound}" \
        interrupted_takeover_placed "${case_dir}/status-replaced.txt" \
            "${interrupted_takeover_destination}" \
        || recovery_fail product "the deduplicator did not fail over onto ${interrupted_takeover_destination}; see interrupted-takeover/status-replaced.txt"
    interrupted_takeover_record_recovery "${case_dir}/status-replaced.txt" "${case_dir}/takeover.json" \
        || recovery_fail observation 'could not read the deduplicator recovery state from status-replaced.txt'
    interrupted_takeover_observe "${case_dir}" taken-over

    interrupted_takeover_phase 'every payment a second time'
    interrupted_takeover_send "${case_dir}" again \
        "$((interrupted_takeover_payments + interrupted_takeover_new_payments))"
    interrupted_takeover_observe "${case_dir}" repeated
}

interrupted_takeover_lose() {
    local case_dir="$1"
    local loss_dir="${case_dir}/loss"
    mkdir -p "${loss_dir}/settled"
    interrupted_takeover_phase 'lose the owner'
    node_fault_kill "${loss_dir}" "$(interrupted_takeover_host "${interrupted_takeover_owner}")" \
        "${interrupted_takeover_outage_seconds}" '' interrupted_takeover_while_lost
    interrupted_takeover_phase 'the owner starts again'
    interrupted_takeover_cordon "${case_dir}" UNCORDON "${interrupted_takeover_relaying}"
    interrupted_takeover_cordon "${case_dir}" UNCORDON "${interrupted_takeover_replica}"
    wait_for 'the whole four-node cluster' "${interrupted_takeover_return_bound}" \
        cluster_settled_and_connected "${loss_dir}/settled" \
        || recovery_fail product 'the four-node cluster did not settle once the owner started again'
    node_fault_check_events "${loss_dir}"
}

interrupted_takeover_negative_snapshot() {
    local case_dir="$1"
    local label="$2"
    capture_all_metrics "${case_dir}/metrics-${label}" \
        || recovery_fail observation "could not capture the node metrics ${label}"
    "${script_dir}/negative-outcomes.sh" snapshot --domain "${interrupted_takeover_domain}" \
        --ingestor takeover_reader --emitter takeover_writer \
        --output "${case_dir}/negative-outcomes-${label}.json" \
        "${case_dir}/metrics-${label}"/metrics-*.txt \
        || recovery_fail observation "could not read the negative-outcome counters ${label}"
}

interrupted_takeover_collect() {
    local case_dir="$1"
    burst_load_accepted interrupted-takeover "${interrupted_takeover_input_topic}" "${case_dir}/accepted.ndjson" \
        || recovery_fail observation 'the accepted-input ledger could not be read'
    local end
    end="$(topic_end_offset "${interrupted_takeover_output_topic}")" \
        || recovery_fail observation 'the output boundary could not be read'
    if ((end > 0)); then
        kcat -q -b broker:9092 -C -t "${interrupted_takeover_output_topic}" -p 0 -o beginning -c "${end}" \
            >"${case_dir}/delivered.ndjson" 2>"${case_dir}/delivered.stderr" \
            || recovery_fail observation 'the output ledger could not be read'
    else
        : >"${case_dir}/delivered.ndjson"
    fi
    [[ "$(wc -l <"${case_dir}/delivered.ndjson")" -eq "${end}" ]] \
        || recovery_fail observation "the output ledger does not hold its ${end} payments"
}

interrupted_takeover_judge() {
    local case_dir="$1"
    local keep
    jq -sc -f "${script_dir}/first-payments.jq" "${case_dir}/accepted.ndjson" >"${case_dir}/first.ndjson"
    for keep in repeats rest; do
        jq -nc --arg keep "${keep}" --slurpfile delivered "${case_dir}/delivered.ndjson" \
            --slurpfile accepted "${case_dir}/accepted.ndjson" --slurpfile first "${case_dir}/first.ndjson" \
            -f "${script_dir}/repeated-payments.jq" >"${case_dir}/delivered-${keep}.ndjson" \
            || recovery_fail observation 'the repeated payments could not be told from the first ones'
    done
    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${case_dir}/delivered-rest.ndjson" \
        --result "${case_dir}/delivery.json" --source "payments=${case_dir}/first.ndjson" \
        --negative-outcomes "${case_dir}/negative-outcomes-before.json" "${case_dir}/negative-outcomes-after.json" \
        >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || recovery_fail observation 'the delivery ledger could not be verified; see interrupted-takeover/delivery.txt'
    jq -n --slurpfile takeover "${case_dir}/takeover.json" --slurpfile repeats "${case_dir}/delivered-repeats.ndjson" \
        --slurpfile delivery "${case_dir}/delivery.json" -f "${script_dir}/verify-interrupted-takeover.jq" \
        >"${case_dir}/verdict.json" \
        || recovery_fail observation 'could not judge the interrupted-takeover evidence'
}

interrupted_takeover_verify() {
    local case_dir="$1"
    interrupted_takeover_phase verdict
    failure_category=observation
    interrupted_takeover_exercised "${case_dir}" \
        || recovery_fail observation 'the cut ended no takeover copy that was on its way; see interrupted-takeover/cuts.ndjson'
    interrupted_takeover_collect "${case_dir}"
    interrupted_takeover_judge "${case_dir}"
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    local symptom
    while IFS= read -r symptom; do
        recovery_finding "${case_dir}" "${symptom}; see interrupted-takeover/verdict.json"
    done < <(jq -r '.symptoms[] | .name + (if .count then " (\(.count))" else "" end)' "${case_dir}/verdict.json")
}

run_interrupted_takeover() {
    interrupted_takeover_dir="${artifact_dir}/interrupted-takeover"
    local case_dir="${interrupted_takeover_dir}"
    mkdir -p "${case_dir}"
    : >"${case_dir}/cuts.ndjson"
    recovery_traffic_startup "${case_dir}"

    interrupted_takeover_install "${case_dir}"
    interrupted_takeover_negative_snapshot "${case_dir}" before
    interrupted_takeover_phase 'the payments the deduplicator sees first'
    interrupted_takeover_send "${case_dir}" first "${interrupted_takeover_payments}"
    interrupted_takeover_observe "${case_dir}" first

    interrupted_takeover_replicate "${case_dir}"
    interrupted_takeover_observe "${case_dir}" replicated

    interrupted_takeover_lose "${case_dir}"
    interrupted_takeover_negative_snapshot "${case_dir}" after
    interrupted_takeover_verify "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/interrupted-takeover-progress.json"
}
