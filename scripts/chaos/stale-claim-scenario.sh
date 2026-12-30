#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# stale-claim scenario: a partition claim whose checkpoint fetch outlives a forced takeover of its
# own partition must install nothing once the fetch finishes, so it never overwrites a newer replica
# copy the server now keeps for the partition's next owner.
#
# The domain chaos_stale_claim installs fixtures/stale-claim.plexus: an acknowledged Kafka source
# feeds a partitioned deduplicator (four partitions, growing to eight) that drops a branch's
# repeated payment and remembers each payment by an 8 KiB key, so 4,000 payments make a ~32 MiB
# checkpoint. Branch `beta` lies in partition 1 under four partitions and in partition 5 under
# eight. The nodes have three parts:
#
#   relaying  the leader. Runs the Kafka source, the emitter, partition 5's relays, and the
#             baseline relay. Takes over partition 5 when the claimant is isolated from it, and is
#             killed in the end so the claimant promotes from its replica copy.
#   holder    runs partition 1 of the deduplicator throughout, and is cordoned before the partition
#             count grows so partition 5 and its replica stay on relaying and claimant.
#   claimant  owns partition 5 first, starts a slow fetch of `beta` from holder, is cut off from
#             relaying while that fetch runs, returns as partition 5's replica to copy the newer
#             state from relaying, and finally promotes when relaying is killed.
#
#   first     4,000 payments for `beta` settle on partition 1 (holder).
#   grow      holder is cordoned; partitions grow 4 -> 8; partition 5 of the deduplicator moves onto
#             claimant (replica on relaying) and partition 5's relays move onto relaying.
#   fetch     holder's egress toward claimant is capped at 512 kbit/s so a 32 MiB fetch takes
#             minutes. Payment #4001 triggers claimant to claim `beta` from holder; the run waits
#             until at least 256 KiB of bulk data has arrived on claimant while the full copy is
#             still in flight.
#   takeover  the link between relaying and claimant is dropped both ways while holder -> claimant
#             keeps trickling. After the unavailability timeout relaying takes over partition 5,
#             claims `beta` from holder at full speed, processes 200 new payments (#4002..#4201)
#             and snapshots them.
#   rejoin    relaying <-> claimant heals while holder -> claimant stays capped. Claimant becomes
#             partition 5's replica and copies relaying's newer ~32 MiB state. Then the cap on
#             holder -> claimant heals so any uncancelled stale fetch finishes promptly.
#   loss      relaying is SIGKILLed; claimant takes over partition 5 and the source/emitter.
#             Payments #4002..#4201 are sent a second time alongside 50 fresh payments.
#
# The verdict is strict: every payment passes exactly once. payments-forgotten counts payments whose
# second copy passed because the stale fetch overwrote claimant's newer replica copy.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=node-faults.sh
source "${script_dir}/node-faults.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"

stale_claim_domain=chaos_stale_claim
stale_claim_group=chaos_stale_claim
stale_claim_input_topic=chaos_stale_claim_input
stale_claim_trigger_topic=chaos_stale_claim_trigger
stale_claim_output_topic=chaos_stale_claim_output
stale_claim_parametrizer=by_stale_claim_customer
stale_claim_deduplicator=stale_claim_dedup
stale_claim_payments_relay=stale_claim_payments
stale_claim_initial_payments=6000
stale_claim_takeover_payments=200
stale_claim_fresh_payments=50
# Each payment key is padded to 8 KiB in fixtures/stale-claim.plexus.
stale_claim_key_bytes=8192
stale_claim_state_bytes=$((stale_claim_initial_payments * stale_claim_key_bytes))
# Proves the throttled fetch from holder to claimant is open and streaming chunks.
stale_claim_started_bytes=262144
# 1200 ms one-way delay stretches a 48 MiB fetch to ~95 s while keeping gossip and keepalive pings
# well below their timeouts.
stale_claim_link_delay_ms=1200
stale_claim_link_delay_expected="delay 1.2s"
stale_claim_fault_lifetime=900
# Hold after the leader processes the 200 takeover payments so the 1 s snapshot interval persists.
stale_claim_snapshot_seconds=3
# Hold after claimant receives the newer replica copy from relaying so it stores and acks it.
stale_claim_follow_seconds=5
# Hold after healing the rate cap on holder -> claimant so any still-open stale fetch completes.
stale_claim_finish_seconds=10
stale_claim_outage_seconds=5
# External bounds, in seconds.
stale_claim_settle_bound=240
stale_claim_place_bound=60
stale_claim_start_bound=60
stale_claim_takeover_bound=120
stale_claim_rejoin_bound=120
stale_claim_copy_bound=90
stale_claim_return_bound=180
# The nodes' parts, set by stale_claim_choose_nodes, and the case directory for the loss hook.
stale_claim_relaying=''
stale_claim_holder=''
stale_claim_claimant=''
stale_claim_dir=''

stale_claim_phase() {
    phase "stale claim: $1"
}

stale_claim_cli() {
    run_cli "${stale_claim_domain}" "$1"
}

stale_claim_host() {
    printf 'nervix-%s\n' "${1#node-}"
}

stale_claim_choose_nodes() {
    local case_dir="$1"
    local node
    local others=()
    stale_claim_relaying="$(status_value "${case_dir}/cluster-status.txt" raft.current_leader)"
    for node in "${node_names[@]}"; do
        [[ "${node}" == "${stale_claim_relaying}" ]] || others+=("${node}")
    done
    ((${#others[@]} == 2)) \
        || recovery_fail observation "the cluster reports '${stale_claim_relaying}' as its leader"
    stale_claim_holder="${others[0]}"
    stale_claim_claimant="${others[1]}"
    cli_host="$(stale_claim_host "${stale_claim_relaying}")"
    jq -n --arg relaying "${stale_claim_relaying}" --arg holder "${stale_claim_holder}" \
        --arg claimant "${stale_claim_claimant}" \
        '{relaying: $relaying, holder: $holder, claimant: $claimant}' >"${case_dir}/nodes.json"
}

stale_claim_cordon() {
    local case_dir="$1"
    local statement="$2"
    local node="$3"
    cli_command "${statement} NODE ${node};" >>"${case_dir}/cordons.txt" 2>&1 \
        || recovery_fail product "${statement} NODE ${node} failed; see stale-claim/cordons.txt"
}

# True when SHOW CLUSTER STATUS shows partition PARTITION of the deduplicator owned by OWNER and,
# when REPLICA is non-empty, replicated on REPLICA with no lost nodes and relaying still leading.
stale_claim_partition_placed() {
    local file="$1"
    local partition="$2"
    local owner="$3"
    local replica="${4:-}"
    cli_command 'SHOW CLUSTER STATUS;' >"${file}" 2>&1 || return 1
    if [[ -n "${replica}" ]]; then
        grep -Fxq 'raft.lost_nodes: (none)' "${file}" || return 1
        [[ "$(status_value "${file}" raft.current_leader)" == "${stale_claim_relaying}" ]] || return 1
    fi
    # shellcheck disable=SC2016
    jq -Rse -L "${script_dir}" --arg domain "${stale_claim_domain}" \
        --arg name "${stale_claim_deduplicator}" --arg unit "partition:${partition}" \
        --arg owner "${owner}" --arg replica "${replica}" '
        include "cluster-status-units";
        [status_units[] | select(.domain == $domain and .name == $name and .unit == $unit)]
        | length == 1 and all(.[]; .owner == $owner and ($replica == "" or .replicas == $replica))
    ' "${file}" >/dev/null
}

stale_claim_fixture() {
    jq -nc --arg run_id "${run_id}" --argjson first "$1" --argjson count "$2" --argjson again "$3" \
        -f "${script_dir}/fixtures/generate-stale-claim.jq" >"$4"
}

stale_claim_step_fixture() {
    local step="$1"
    local file="$2"
    local takeover_first=$((stale_claim_initial_payments + 1))
    local fresh_first=$((takeover_first + stale_claim_takeover_payments))
    case "${step}" in
        first)
            stale_claim_fixture 1 "${stale_claim_initial_payments}" false "${file}"
            ;;
        trigger)
            # Repeat payment #1 through the separate NO ACK trigger ingestor so claimant starts
            # claiming `beta` without parking any ACK-mode batch on stale_claim_reader.
            stale_claim_fixture 1 1 true "${file}"
            ;;
        takeover)
            stale_claim_fixture "${takeover_first}" "${stale_claim_takeover_payments}" false "${file}"
            ;;
        again)
            stale_claim_fixture "${takeover_first}" "${stale_claim_takeover_payments}" true "${file}"
            stale_claim_fixture "${fresh_first}" "${stale_claim_fresh_payments}" false "${file}.new"
            cat "${file}.new" >>"${file}"
            rm -f "${file}.new"
            ;;
        *)
            recovery_fail controller "unknown stale-claim step: ${step}"
            ;;
    esac
}

stale_claim_settled() {
    local case_dir="$1"
    local step="$2"
    local expected="$3"
    local end committed delivered
    end="$(topic_end_offset "${stale_claim_input_topic}")" || return 1
    committed="$(burst_load_committed "${stale_claim_group}" "${stale_claim_input_topic}")" || return 1
    delivered="$(topic_end_offset "${stale_claim_output_topic}")" || return 1
    jq -nc --argjson at_ms "$(epoch_ms)" --arg step "${step}" --argjson end "${end}" \
        --argjson committed "${committed}" --argjson delivered "${delivered}" \
        --argjson expected "${expected}" \
        '{at_ms: $at_ms, step: $step, input_end: $end, committed: $committed, delivered: $delivered,
          expected: $expected}' >>"${case_dir}/settle.ndjson"
    ((committed == end && delivered >= expected))
}

stale_claim_send() {
    local case_dir="$1"
    local step="$2"
    local expected="$3"
    local fixture="${artifact_dir}/fixtures/stale-claim-${step}.ndjson"
    stale_claim_step_fixture "${step}" "${fixture}"
    burst_load_produce stale-claim "${stale_claim_input_topic}" "${fixture}"
    if ((expected > 0)); then
        wait_for "stale-claim ${step} settled" "${stale_claim_settle_bound}" \
            stale_claim_settled "${case_dir}" "${step}" "${expected}" \
            || jq -nc --arg step "${step}" '{step: $step, settled: false}' >>"${case_dir}/unsettled.ndjson"
    fi
}

stale_claim_observe() {
    local case_dir="$1"
    local label="$2"
    stale_claim_cli "DESCRIBE PARAMETRIZER ${stale_claim_parametrizer};" \
        >"${case_dir}/parametrizer-${label}.txt" 2>&1 || true
    cli_command 'SHOW CLUSTER STATUS;' >"${case_dir}/status-${label}.txt" 2>&1 || true
}

stale_claim_received() {
    local received
    received="$(metric_value "$1" nervix_interconnect_bulk_bytes_total 'class="bulk"' 'direction="received"')"
    [[ "${received}" =~ ^[0-9]+$ ]] || return 1
    printf '%s\n' "${received}"
}

stale_claim_scrape_claimant() {
    local host
    host="$(stale_claim_host "${stale_claim_claimant}")"
    capture_metrics "${host}" || return 1
    cp "${artifact_dir}/public/metrics-${host}.txt" "$1"
}

stale_claim_received_since() {
    local base="$1"
    local bytes="$2"
    local file="$3"
    stale_claim_scrape_claimant "${file}" || return 1
    local before now
    before="$(stale_claim_received "${base}")" || return 1
    now="$(stale_claim_received "${file}")" || return 1
    ((now - before >= bytes))
}

stale_claim_install() {
    local case_dir="$1"
    stale_claim_phase 'install the graph'
    failure_category=product
    cli_command 'SHOW CLUSTER STATUS;' >"${case_dir}/cluster-status.txt" 2>&1 \
        || recovery_fail observation 'the cluster status could not be read'
    stale_claim_choose_nodes "${case_dir}"
    domain_cli_command "RELOCATE RELAY chaos_records ONTO NODE ${stale_claim_relaying} IGNORE PREFERENCES;" \
        >"${case_dir}/place-baseline.txt" 2>&1 \
        || recovery_fail product 'the baseline relay could not be moved; see stale-claim/place-baseline.txt'
    stale_claim_cordon "${case_dir}" CORDON "${stale_claim_holder}"
    stale_claim_cordon "${case_dir}" CORDON "${stale_claim_claimant}"
    cli_command "CREATE UNPACED DOMAIN ${stale_claim_domain};" >"${case_dir}/create-domain.txt" 2>&1
    cp "${script_dir}/fixtures/stale-claim.plexus" "${artifact_dir}/fixtures/stale-claim.plexus"
    stale_claim_cli "$(<"${artifact_dir}/fixtures/stale-claim.plexus")" \
        >"${case_dir}/configure-plexus.txt" 2>&1
    stale_claim_cordon "${case_dir}" UNCORDON "${stale_claim_holder}"
    stale_claim_cli "RELOCATE DEDUPLICATOR ${stale_claim_deduplicator} PARTITION 1 ONTO NODE ${stale_claim_holder} IGNORE PREFERENCES;" \
        >"${case_dir}/place-holder.txt" 2>&1 \
        || recovery_fail product 'partition 1 could not be moved onto holder; see stale-claim/place-holder.txt'
    stale_claim_cli 'START;' >"${case_dir}/start.txt" 2>&1
    wait_for "partition 1 on ${stale_claim_holder}" "${stale_claim_place_bound}" \
        stale_claim_partition_placed "${case_dir}/status-initial.txt" 1 "${stale_claim_holder}" \
        || recovery_fail product "partition 1 was not placed on ${stale_claim_holder}; see stale-claim/status-initial.txt"
}

stale_claim_grow() {
    local case_dir="$1"
    stale_claim_phase 'grow partitions from 4 to 8'
    stale_claim_cordon "${case_dir}" UNCORDON "${stale_claim_claimant}"
    stale_claim_cordon "${case_dir}" CORDON "${stale_claim_holder}"
    stale_claim_cli "ALTER PARAMETRIZER ${stale_claim_parametrizer} SET PARTITIONS 8;" \
        >"${case_dir}/alter.txt" 2>&1 \
        || recovery_fail product 'ALTER PARAMETRIZER SET PARTITIONS 8 failed; see stale-claim/alter.txt'
    stale_claim_cli "RELOCATE RELAY ${stale_claim_payments_relay} PARTITION 5 ONTO NODE ${stale_claim_relaying} IGNORE PREFERENCES;" \
        >"${case_dir}/place-payments-p5.txt" 2>&1 \
        || recovery_fail product 'partition 5 input relay could not move onto relaying'
    stale_claim_cli "RELOCATE DEDUPLICATOR ${stale_claim_deduplicator} PARTITION 5 ONTO NODE ${stale_claim_claimant} IGNORE PREFERENCES;" \
        >"${case_dir}/place-claimant.txt" 2>&1 \
        || recovery_fail product 'partition 5 could not move onto claimant; see stale-claim/place-claimant.txt'
    wait_for "partition 5 on ${stale_claim_claimant} with replica ${stale_claim_relaying}" \
        "${stale_claim_place_bound}" \
        stale_claim_partition_placed "${case_dir}/status-grown.txt" 5 "${stale_claim_claimant}" "${stale_claim_relaying}" \
        || recovery_fail product "partition 5 was not placed on ${stale_claim_claimant} with replica ${stale_claim_relaying}; see stale-claim/status-grown.txt"
    stale_claim_partition_placed "${case_dir}/status-holder-check.txt" 1 "${stale_claim_holder}" \
        || recovery_fail observation "partition 1 left ${stale_claim_holder} during partition growth"
}

stale_claim_start_slow_fetch() {
    local case_dir="$1"
    stale_claim_phase 'start slow claim fetch from holder to claimant'
    node_fault_netem_start "${case_dir}" "${run_id}-slow-fetch" \
        "$(stale_claim_host "${stale_claim_holder}")" node \
        "$(node_address "$(stale_claim_host "${stale_claim_claimant}")")" \
        "${stale_claim_fault_lifetime}" "${stale_claim_link_delay_expected}" \
        delay --time "${stale_claim_link_delay_ms}" --jitter 0 --correlation 0
    stale_claim_scrape_claimant "${case_dir}/metrics-before-claim.txt" \
        || recovery_fail observation "the metrics of ${stale_claim_claimant} could not be read before the claim"
    local trigger_fixture="${artifact_dir}/fixtures/stale-claim-trigger.ndjson"
    stale_claim_step_fixture trigger "${trigger_fixture}"
    burst_load_produce stale-claim-trigger "${stale_claim_trigger_topic}" "${trigger_fixture}"
    wait_for 'slow claim fetch in flight on claimant' "${stale_claim_start_bound}" \
        stale_claim_received_since "${case_dir}/metrics-before-claim.txt" \
        "${stale_claim_started_bytes}" "${case_dir}/metrics-claim-started.txt" \
        || recovery_fail observation 'claimant never began receiving the throttled checkpoint from holder'
    local before started received
    before="$(stale_claim_received "${case_dir}/metrics-before-claim.txt")"
    started="$(stale_claim_received "${case_dir}/metrics-claim-started.txt")"
    received=$((started - before))
    ((received < stale_claim_state_bytes)) \
        || recovery_fail observation "the throttled claim fetch finished before isolation (${received} >= ${stale_claim_state_bytes})"
}

stale_claim_takeover() {
    local case_dir="$1"
    stale_claim_phase 'isolate claimant from relaying while fetch stays open'
    local relaying_host claimant_host relaying_address claimant_address
    relaying_host="$(stale_claim_host "${stale_claim_relaying}")"
    claimant_host="$(stale_claim_host "${stale_claim_claimant}")"
    relaying_address="$(node_address "${relaying_host}")"
    claimant_address="$(node_address "${claimant_host}")"
    node_fault_netem_start "${case_dir}" "${run_id}-cut-relaying" "${relaying_host}" node \
        "${claimant_address}" "${stale_claim_fault_lifetime}" 'loss 100%' loss --percent 100
    node_fault_netem_start "${case_dir}" "${run_id}-cut-claimant" "${claimant_host}" node \
        "${relaying_address}" "${stale_claim_fault_lifetime}" 'loss 100%' loss --percent 100

    stale_claim_phase 'wait for relaying to take over partition 5'
    wait_for "partition 5 taken over by ${stale_claim_relaying}" "${stale_claim_takeover_bound}" \
        stale_claim_partition_placed "${case_dir}/status-takeover.txt" 5 "${stale_claim_relaying}" \
        || recovery_fail product "relaying did not take over partition 5 while claimant was isolated; see stale-claim/status-takeover.txt"

    stale_claim_phase 'process 200 new payments on relaying after takeover'
    local expected=$((stale_claim_initial_payments + stale_claim_takeover_payments))
    stale_claim_send "${case_dir}" takeover "${expected}"
    # Let the new owner publish its regular copy while the claimant is isolated. A domain SYNC
    # also waits for the older branch lists, which this fault leaves unsettled.
    sleep "${stale_claim_snapshot_seconds}"
    stale_claim_observe "${case_dir}" after-takeover
}

stale_claim_rejoin_and_heal() {
    local case_dir="$1"
    stale_claim_phase 'heal relaying <-> claimant so claimant returns as replica'
    stale_claim_scrape_claimant "${case_dir}/metrics-before-rejoin.txt" \
        || recovery_fail observation "the metrics of ${stale_claim_claimant} could not be read before rejoin"
    node_fault_netem_heal "${case_dir}" "${run_id}-cut-relaying" "$(stale_claim_host "${stale_claim_relaying}")"
    node_fault_netem_heal "${case_dir}" "${run_id}-cut-claimant" "$(stale_claim_host "${stale_claim_claimant}")"

    wait_for "claimant returned as partition 5 replica" "${stale_claim_rejoin_bound}" \
        stale_claim_partition_placed "${case_dir}/status-rejoined.txt" 5 \
        "${stale_claim_relaying}" "${stale_claim_claimant}" \
        || recovery_fail product "claimant did not return as partition 5 replica; see stale-claim/status-rejoined.txt"

    wait_for 'claimant copied newer replica state from relaying' "${stale_claim_copy_bound}" \
        stale_claim_received_since "${case_dir}/metrics-before-rejoin.txt" \
        "${stale_claim_state_bytes}" "${case_dir}/metrics-replica-copied.txt" \
        || recovery_fail product 'claimant did not copy the newer checkpoint from relaying after returning as replica'
    sleep "${stale_claim_follow_seconds}"

    stale_claim_phase 'heal holder -> claimant rate cap so any stale fetch finishes'
    stale_claim_scrape_claimant "${case_dir}/metrics-before-stale-finish.txt" \
        || recovery_fail observation "the metrics of ${stale_claim_claimant} could not be read before healing rate cap"
    node_fault_netem_heal "${case_dir}" "${run_id}-slow-fetch" "$(stale_claim_host "${stale_claim_holder}")"
    sleep "${stale_claim_finish_seconds}"
    stale_claim_scrape_claimant "${case_dir}/metrics-after-stale-finish.txt" \
        || recovery_fail observation "the metrics of ${stale_claim_claimant} could not be read after healing rate cap"
    jq -nc \
        --argjson before_claim "$(stale_claim_received "${case_dir}/metrics-before-claim.txt")" \
        --argjson claim_started "$(stale_claim_received "${case_dir}/metrics-claim-started.txt")" \
        --argjson before_rejoin "$(stale_claim_received "${case_dir}/metrics-before-rejoin.txt")" \
        --argjson replica_copied "$(stale_claim_received "${case_dir}/metrics-replica-copied.txt")" \
        --argjson before_heal "$(stale_claim_received "${case_dir}/metrics-before-stale-finish.txt")" \
        --argjson after_heal "$(stale_claim_received "${case_dir}/metrics-after-stale-finish.txt")" \
        --argjson state "${stale_claim_state_bytes}" \
        '{started_bytes: ($claim_started - $before_claim),
          replica_copy_bytes: ($replica_copied - $before_rejoin),
          after_rate_heal_bytes: ($after_heal - $before_heal),
          state_bytes: $state}' >"${case_dir}/transfers.json"
    stale_claim_observe "${case_dir}" after-heal
}

stale_claim_while_lost() {
    local case_dir="${stale_claim_dir}"
    cli_host="$(stale_claim_host "${stale_claim_claimant}")"
    stale_claim_phase 'claimant promotes partition 5 after relaying is killed'
    wait_for "partition 5 promoted on ${stale_claim_claimant}" "${stale_claim_takeover_bound}" \
        stale_claim_partition_placed "${case_dir}/status-promoted.txt" 5 "${stale_claim_claimant}" \
        || recovery_fail product "partition 5 did not promote onto ${stale_claim_claimant}; see stale-claim/status-promoted.txt"
    stale_claim_observe "${case_dir}" promoted
    stale_claim_phase 'repeat the 200 takeover payments alongside 50 fresh ones'
    local expected=$((stale_claim_initial_payments + stale_claim_takeover_payments + stale_claim_fresh_payments))
    stale_claim_send "${case_dir}" again "${expected}"
    stale_claim_observe "${case_dir}" repeated
}

stale_claim_lose_relaying() {
    local case_dir="$1"
    local loss_dir="${case_dir}/loss"
    mkdir -p "${loss_dir}/settled"
    stale_claim_phase 'lose relaying'
    node_fault_kill "${loss_dir}" "$(stale_claim_host "${stale_claim_relaying}")" \
        "${stale_claim_outage_seconds}" '' stale_claim_while_lost
    stale_claim_phase 'relaying starts again'
    stale_claim_cordon "${case_dir}" UNCORDON "${stale_claim_holder}"
    wait_for 'the whole cluster' "${stale_claim_return_bound}" \
        cluster_settled_and_connected "${loss_dir}/settled" \
        || recovery_fail product 'the cluster did not settle once relaying started again'
    node_fault_check_events "${loss_dir}"
}

stale_claim_negative_snapshot() {
    local case_dir="$1"
    local label="$2"
    capture_all_metrics "${case_dir}/metrics-${label}" \
        || recovery_fail observation "could not capture the node metrics ${label}"
    "${script_dir}/negative-outcomes.sh" snapshot --domain "${stale_claim_domain}" \
        --ingestor stale_claim_reader --emitter stale_claim_writer \
        --output "${case_dir}/negative-outcomes-${label}.json" \
        "${case_dir}/metrics-${label}"/metrics-*.txt \
        || recovery_fail observation "could not read the negative-outcome counters ${label}"
}

stale_claim_collect() {
    local case_dir="$1"
    burst_load_accepted stale-claim "${stale_claim_input_topic}" "${case_dir}/accepted.ndjson" \
        || recovery_fail observation 'the accepted-input ledger could not be read'
    local end
    end="$(topic_end_offset "${stale_claim_output_topic}")" \
        || recovery_fail observation 'the output boundary could not be read'
    if ((end > 0)); then
        kcat -q -b broker:9092 -C -t "${stale_claim_output_topic}" -p 0 -o beginning -c "${end}" \
            >"${case_dir}/delivered.ndjson" 2>"${case_dir}/delivered.stderr" \
            || recovery_fail observation 'the output ledger could not be read'
    else
        : >"${case_dir}/delivered.ndjson"
    fi
    [[ "$(wc -l <"${case_dir}/delivered.ndjson")" -eq "${end}" ]] \
        || recovery_fail observation "the output ledger does not hold its ${end} payments"
}

stale_claim_judge() {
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
    ((status <= 1)) || recovery_fail observation 'the delivery ledger could not be verified; see stale-claim/delivery.txt'
    jq -n --slurpfile repeats "${case_dir}/delivered-repeats.ndjson" \
        --slurpfile delivery "${case_dir}/delivery.json" -f "${script_dir}/verify-stale-claim.jq" \
        >"${case_dir}/verdict.json" \
        || recovery_fail observation 'could not judge the stale-claim evidence'
}

stale_claim_verify() {
    local case_dir="$1"
    stale_claim_phase verdict
    failure_category=observation
    stale_claim_collect "${case_dir}"
    stale_claim_judge "${case_dir}"
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    local symptom
    while IFS= read -r symptom; do
        recovery_finding "${case_dir}" "${symptom}; see stale-claim/verdict.json"
    done < <(jq -r '.symptoms[] | .name + (if .count then " (\(.count))" else "" end)' "${case_dir}/verdict.json")
}

run_stale_claim() {
    stale_claim_dir="${artifact_dir}/stale-claim"
    local case_dir="${stale_claim_dir}"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"

    stale_claim_install "${case_dir}"
    stale_claim_negative_snapshot "${case_dir}" before
    stale_claim_phase 'initial 6,000 payments on partition 1'
    stale_claim_send "${case_dir}" first "${stale_claim_initial_payments}"
    stale_claim_cli 'SYNC DURABLE TO OWNER CANCEL AFTER 60s;' \
        >"${case_dir}/sync-first.txt" 2>&1 \
        || recovery_fail product 'the first owner did not save the initial payments. See stale-claim/sync-first.txt'
    stale_claim_observe "${case_dir}" first

    stale_claim_grow "${case_dir}"
    stale_claim_start_slow_fetch "${case_dir}"
    stale_claim_takeover "${case_dir}"
    stale_claim_rejoin_and_heal "${case_dir}"

    stale_claim_lose_relaying "${case_dir}"
    stale_claim_negative_snapshot "${case_dir}" after
    stale_claim_verify "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/stale-claim-progress.json"
}
