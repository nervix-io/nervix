#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# claimed-timers scenario: keys changing partition while their old partitions move to another
# server, judged by a strict window result ledger.
#
# The domain chaos_claimed_timers installs fixtures/claimed-timers.plexus: an acknowledged Kafka
# source feeds a 12-second tumbling window over a parametrizer that starts with 4 partitions (0..3)
# placed on one follower (holder). The leader runs the source, relays and emitter.
#
#   1. first    280 branches send reading 0 (value 10): 240 moving branches, 20 silent moving
#               branches and 20 silent staying branches. Each carries a pseudo-random note so the
#               window's captured snapshot has real bytes to cross the shaped link.
#   2. grow     ALTER PARAMETRIZER ... SET PARTITIONS 8 places new partitions 4..7 on the leader.
#   3. move     With holder -> receiver rate-limited and leader <-> receiver delayed, a single
#               RELOCATE moves old window partitions 0..3 from holder to receiver in the background.
#   4. claim    While the move streams the captured snapshots, the 240 moving branches send reading
#               1 (value 20) well before the 12-second window falls due. Partitions 4..7 on the
#               leader claim them from the frozen holder, accumulate total=30, and have their
#               Forgets refused until receiver publishes holdings after the move commits.
#   5. settle   The 12-second windows fall due before the move commits. Partitions 4..7 emit the
#               240 combined results (samples=2, total=30). Once receiver starts partitions 0..3,
#               it must send nothing for the 240 claimed branches (even while Forget is delayed on
#               the slow link) and must still wake and send the 20 silent moving and 20 silent
#               staying branches (samples=1, total=10) without waiting for another record.
#
# The verdict is strict: exactly 280 results matching the accepted readings field for field, zero
# unexpected partial results, zero duplicates, zero missing results, zero negative outcomes, and no
# refused move.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=node-faults.sh
source "${script_dir}/node-faults.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"

claimed_timers_domain=chaos_claimed_timers
claimed_timers_group=chaos_claimed_timers
claimed_timers_input_topic=chaos_claimed_timers_input
claimed_timers_totals_topic=chaos_claimed_timers_totals
claimed_timers_width_ms=28000
claimed_timers_note_bytes=10240
claimed_timers_first_count=84
claimed_timers_claim_count=60
# Rate limit on holder -> receiver so the 4-partition snapshot transfer spans the 28-second window
# deadline while staying well inside the 30-second handoff preparation timeout, plus one-way delay
# between leader and receiver so retried Forgets arrive after receiver restores partitions 0..3.
claimed_timers_transfer_mbit=1
claimed_timers_forget_delay_ms=100
claimed_timers_link_lifetime=900
claimed_timers_settle_bound=120
claimed_timers_claim_delay_s=2
claimed_timers_move_delay_s=0

claimed_timers_leader=''
claimed_timers_holder=''
claimed_timers_receiver=''
claimed_timers_move_pid=''

claimed_timers_fail() {
    recovery_fail "$@"
}

claimed_timers_cli() {
    run_cli "${claimed_timers_domain}" "$1"
}

claimed_timers_host() {
    printf 'nervix-%s\n' "${1#node-}"
}

claimed_timers_cordon() {
    local case_dir="$1"
    local statement="$2"
    shift 2
    local node
    for node in "$@"; do
        printf '%s NODE %s;\n' "${statement}" "${node}" >>"${case_dir}/cordons.txt"
        cli_command "${statement} NODE ${node};" >>"${case_dir}/cordons.txt" 2>&1 \
            || claimed_timers_fail product "${statement} NODE ${node} was refused; see claimed-timers/cordons.txt"
    done
}

claimed_timers_choose_nodes() {
    local case_dir="$1"
    cli_command 'SHOW CLUSTER STATUS;' >"${case_dir}/cluster-status.txt" 2>&1 \
        || claimed_timers_fail observation 'the cluster status could not be read'
    claimed_timers_leader="$(status_value "${case_dir}/cluster-status.txt" raft.current_leader)"
    local followers=()
    local node
    for node in "${node_names[@]}"; do
        [[ "${node}" == "${claimed_timers_leader}" ]] || followers+=("${node}")
    done
    ((${#followers[@]} == 2)) \
        || claimed_timers_fail observation "the cluster reports '${claimed_timers_leader}' as its leader"
    claimed_timers_holder="${followers[0]}"
    claimed_timers_receiver="${followers[1]}"
    jq -n --arg leader "${claimed_timers_leader}" \
        --arg holder "${claimed_timers_holder}" \
        --arg receiver "${claimed_timers_receiver}" \
        '{leader: $leader, holder: $holder, receiver: $receiver}' >"${case_dir}/nodes.json"
}

claimed_timers_install() {
    local case_dir="$1"
    phase 'claimed timers: install and place the graph'
    failure_category=product
    claimed_timers_choose_nodes "${case_dir}"
    # Cordon leader and receiver while creating the domain so initial partitions 0..3 land on holder.
    claimed_timers_cordon "${case_dir}" CORDON "${claimed_timers_leader}" "${claimed_timers_receiver}"
    cli_command "CREATE UNPACED DOMAIN ${claimed_timers_domain};" >"${case_dir}/create-domain.txt" 2>&1
    cp "${script_dir}/fixtures/claimed-timers.plexus" "${artifact_dir}/fixtures/claimed-timers.plexus"
    claimed_timers_cli "$(<"${artifact_dir}/fixtures/claimed-timers.plexus")" \
        >"${case_dir}/configure-plexus.txt" 2>&1 \
        || claimed_timers_fail product 'the claimed-timers graph could not be installed; see claimed-timers/configure-plexus.txt'
    claimed_timers_cordon "${case_dir}" UNCORDON "${claimed_timers_leader}" "${claimed_timers_receiver}"
    claimed_timers_cli "RELOCATE INGESTOR claimed_readings, RELAY claimed_input, RELAY claimed_totals, EMITTER claimed_totals_out ONTO NODE ${claimed_timers_leader} IGNORE PREFERENCES;" \
        >"${case_dir}/place-ends.txt" 2>&1 \
        || claimed_timers_fail product 'could not place the graph ends on the leader; see claimed-timers/place-ends.txt'
    claimed_timers_cli "RELOCATE WINDOW PROCESSOR claimed_window PARTITION 0, WINDOW PROCESSOR claimed_window PARTITION 1, WINDOW PROCESSOR claimed_window PARTITION 2, WINDOW PROCESSOR claimed_window PARTITION 3 ONTO NODE ${claimed_timers_holder} IGNORE PREFERENCES;" \
        >"${case_dir}/place-windows.txt" 2>&1 \
        || claimed_timers_fail product 'could not place partitions 0..3 on the holder; see claimed-timers/place-windows.txt'
    claimed_timers_cli 'START;' >"${case_dir}/start.txt" 2>&1
    claimed_timers_negative_snapshot "${case_dir}" before
}

claimed_timers_shape_links() {
    local case_dir="$1"
    local link_dir="${case_dir}/links"
    mkdir -p "${link_dir}"
    local leader_host holder_host receiver_host
    leader_host="$(claimed_timers_host "${claimed_timers_leader}")"
    holder_host="$(claimed_timers_host "${claimed_timers_holder}")"
    receiver_host="$(claimed_timers_host "${claimed_timers_receiver}")"
    local leader_addr receiver_addr
    leader_addr="$(node_address "${leader_host}")"
    receiver_addr="$(node_address "${receiver_host}")"

    node_fault_netem_start "${link_dir}" "${run_id}-ct-transfer" "${holder_host}" node \
        "${receiver_addr}" "${claimed_timers_link_lifetime}" "rate ${claimed_timers_transfer_mbit}Mbit" \
        rate --rate "${claimed_timers_transfer_mbit}mbit"
    node_fault_netem_start "${link_dir}" "${run_id}-ct-l2r" "${leader_host}" node \
        "${receiver_addr}" "${claimed_timers_link_lifetime}" "delay ${claimed_timers_forget_delay_ms}ms" \
        delay --time "${claimed_timers_forget_delay_ms}" --jitter 0 --correlation 0
    node_fault_netem_start "${link_dir}" "${run_id}-ct-r2l" "${receiver_host}" node \
        "${leader_addr}" "${claimed_timers_link_lifetime}" "delay ${claimed_timers_forget_delay_ms}ms" \
        delay --time "${claimed_timers_forget_delay_ms}" --jitter 0 --correlation 0
}

claimed_timers_heal_links() {
    local case_dir="$1"
    local link_dir="${case_dir}/links"
    local leader_host holder_host receiver_host
    leader_host="$(claimed_timers_host "${claimed_timers_leader}")"
    holder_host="$(claimed_timers_host "${claimed_timers_holder}")"
    receiver_host="$(claimed_timers_host "${claimed_timers_receiver}")"

    node_fault_netem_heal "${link_dir}" "${run_id}-ct-transfer" "${holder_host}"
    node_fault_netem_heal "${link_dir}" "${run_id}-ct-l2r" "${leader_host}"
    node_fault_netem_heal "${link_dir}" "${run_id}-ct-r2l" "${receiver_host}"
}

claimed_timers_committed_reaches() {
    local expected="$1"
    local committed
    committed="$(burst_load_committed "${claimed_timers_group}" "${claimed_timers_input_topic}")" || return 1
    ((committed >= expected))
}

claimed_timers_prepare_fixtures() {
    local step fixture
    for step in first claim; do
        fixture="${artifact_dir}/fixtures/claimed-timers-${step}.ndjson"
        jq -nc --arg run_id "${run_id}" --arg step "${step}" \
            --argjson note_bytes "${claimed_timers_note_bytes}" \
            -f "${script_dir}/fixtures/generate-claimed-timers.jq" >"${fixture}"
    done
}

claimed_timers_produce() {
    local step="$1"
    local expected_committed="$2"
    local fixture="${artifact_dir}/fixtures/claimed-timers-${step}.ndjson"
    burst_load_produce claimed-timers "${claimed_timers_input_topic}" "${fixture}"
    wait_for "claimed-timers ${step} committed (${expected_committed})" 60 \
        claimed_timers_committed_reaches "${expected_committed}" \
        || claimed_timers_fail product "the ${step} readings were not all committed"
}

claimed_timers_negative_snapshot() {
    local case_dir="$1"
    local label="$2"
    capture_all_metrics "${case_dir}/metrics-${label}" \
        || claimed_timers_fail observation "could not capture the node metrics ${label}"
    "${script_dir}/negative-outcomes.sh" snapshot --domain "${claimed_timers_domain}" \
        --ingestor claimed_readings --emitter claimed_totals_out \
        --output "${case_dir}/negative-outcomes-${label}.json" \
        "${case_dir}/metrics-${label}"/metrics-*.txt \
        || claimed_timers_fail observation "could not read the negative-outcome counters ${label}"
}

claimed_timers_settled_ends=()
claimed_timers_settled() {
    local case_dir="$1"
    local expected="$2"
    local end
    end="$(topic_end_offset "${claimed_timers_totals_topic}")" || return 1
    jq -nc --argjson at_ms "$(epoch_ms)" --argjson results "${end}" --argjson expected "${expected}" \
        '{at_ms: $at_ms, results: $results, expected: $expected}' >>"${case_dir}/settle.ndjson"
    claimed_timers_settled_ends+=("${end}")
    local count="${#claimed_timers_settled_ends[@]}"
    if ((end >= expected && count >= 3)) \
        && ((claimed_timers_settled_ends[count - 1] == claimed_timers_settled_ends[count - 2])) \
        && ((claimed_timers_settled_ends[count - 1] == claimed_timers_settled_ends[count - 3])); then
        return 0
    fi
    sleep 2
    return 1
}

claimed_timers_settle() {
    local case_dir="$1"
    claimed_timers_settled_ends=()
    wait_for "every result of the ${claimed_timers_first_count} claimed-timers branches" \
        "${claimed_timers_settle_bound}" \
        claimed_timers_settled "${case_dir}" "${claimed_timers_first_count}"
}

claimed_timers_verify() {
    local case_dir="$1"
    phase 'claimed timers: verdict'
    failure_category=observation
    burst_load_accepted claimed-timers "${claimed_timers_input_topic}" "${case_dir}/accepted.ndjson" \
        || claimed_timers_fail observation 'the accepted-input ledger could not be read'
    jq -sc -f "${script_dir}/claimed-timers-expected.jq" "${case_dir}/accepted.ndjson" \
        >"${case_dir}/expected.ndjson"
    local end
    end="$(topic_end_offset "${claimed_timers_totals_topic}")" \
        || claimed_timers_fail observation 'the boundary of the results could not be read'
    if ((end > 0)); then
        kcat -q -b broker:9092 -C -t "${claimed_timers_totals_topic}" -p 0 -o beginning -c "${end}" \
            >"${case_dir}/totals.ndjson" 2>"${case_dir}/totals.stderr" \
            || claimed_timers_fail observation 'the ledger of the results could not be read'
    else
        : >"${case_dir}/totals.ndjson"
    fi
    [[ "$(wc -l <"${case_dir}/totals.ndjson")" -eq "${end}" ]] \
        || claimed_timers_fail observation "the ledger of the results does not hold its ${end} results"
    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${case_dir}/totals.ndjson" \
        --result "${case_dir}/delivery.json" --source "results=${case_dir}/expected.ndjson" \
        --negative-outcomes "${case_dir}/negative-outcomes-before.json" "${case_dir}/negative-outcomes-after.json" \
        >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || claimed_timers_fail observation 'the ledger of the results could not be verified'
    jq -n --slurpfile delivery "${case_dir}/delivery.json" --slurpfile move "${case_dir}/move.json" \
        -f "${script_dir}/verify-claimed-timers.jq" >"${case_dir}/verdict.json" \
        || claimed_timers_fail observation 'could not judge the claimed-timers evidence'
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    local symptom
    while IFS= read -r symptom; do
        recovery_finding "${case_dir}" "${symptom}; see claimed-timers/verdict.json"
    done < <(jq -r '.symptoms[]
        | (.count // ([.sources[]?.count] | add)) as $count
        | .name + (if $count then " (\($count))" else "" end)' "${case_dir}/verdict.json")
}

run_claimed_timers() {
    local case_dir="${artifact_dir}/claimed-timers"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"
    claimed_timers_install "${case_dir}"

    phase 'claimed timers: shape links'
    claimed_timers_prepare_fixtures
    claimed_timers_shape_links "${case_dir}"

    phase 'claimed timers: first readings and partition growth'
    failure_category=product
    local first_started_ms first_committed_ms
    first_started_ms="$(epoch_ms)"
    claimed_timers_produce first "${claimed_timers_first_count}"
    first_committed_ms="$(epoch_ms)"

    # Place new partitions 4..7 on the leader.
    claimed_timers_cordon "${case_dir}" CORDON "${claimed_timers_holder}" "${claimed_timers_receiver}"
    claimed_timers_cli 'ALTER PARAMETRIZER by_claimed_key SET PARTITIONS 8;' \
        >"${case_dir}/alter.txt" 2>&1 \
        || claimed_timers_fail product 'ALTER PARAMETRIZER SET PARTITIONS 8 was refused; see claimed-timers/alter.txt'
    claimed_timers_cordon "${case_dir}" UNCORDON "${claimed_timers_receiver}"

    sleep "${claimed_timers_move_delay_s}"

    phase 'claimed timers: move old partitions 0..3 while claiming keys'
    local move_started_ms move_ended_ms move_refused=false
    move_started_ms="$(epoch_ms)"
    rm -f "${case_dir}/move-ended-ms.txt"
    (
        trap - EXIT INT TERM HUP
        # shellcheck disable=SC2034
        local compose_call_timeout=180
        local status=0
        claimed_timers_cli "RELOCATE WINDOW PROCESSOR claimed_window PARTITION 0, WINDOW PROCESSOR claimed_window PARTITION 1, WINDOW PROCESSOR claimed_window PARTITION 2, WINDOW PROCESSOR claimed_window PARTITION 3 ONTO NODE ${claimed_timers_receiver} IGNORE PREFERENCES;" \
            >"${case_dir}/relocate.txt" 2>&1 || status=$?
        epoch_ms >"${case_dir}/move-ended-ms.txt"
        exit "${status}"
    ) &
    claimed_timers_move_pid=$!

    sleep "${claimed_timers_claim_delay_s}"
    local claim_started_ms claim_committed_ms
    claim_started_ms="$(epoch_ms)"
    claimed_timers_produce claim $((claimed_timers_first_count + claimed_timers_claim_count))
    claim_committed_ms="$(epoch_ms)"

    if ! wait "${claimed_timers_move_pid}"; then
        move_refused=true
    fi
    claimed_timers_move_pid=''
    if [[ -s "${case_dir}/move-ended-ms.txt" ]]; then
        move_ended_ms="$(<"${case_dir}/move-ended-ms.txt")"
    else
        move_ended_ms="$(epoch_ms)"
    fi

    jq -n \
        --arg from "${claimed_timers_holder}" --arg to "${claimed_timers_receiver}" \
        --argjson refused "${move_refused}" \
        --argjson width_ms "${claimed_timers_width_ms}" \
        --argjson first_started_ms "${first_started_ms}" \
        --argjson first_committed_ms "${first_committed_ms}" \
        --argjson move_started_ms "${move_started_ms}" \
        --argjson move_ended_ms "${move_ended_ms}" \
        --argjson claim_started_ms "${claim_started_ms}" \
        --argjson claim_committed_ms "${claim_committed_ms}" \
        '{from: $from, to: $to, refused: $refused, width_ms: $width_ms,
          first_started_ms: $first_started_ms, first_committed_ms: $first_committed_ms,
          move_started_ms: $move_started_ms, move_ended_ms: $move_ended_ms,
          move_duration_ms: ($move_ended_ms - $move_started_ms),
          claim_started_ms: $claim_started_ms, claim_committed_ms: $claim_committed_ms,
          claim_margin_before_due_ms: ($first_started_ms + $width_ms - $claim_committed_ms),
          move_past_due_ms: ($move_ended_ms - ($first_started_ms + $width_ms))}' \
        >"${case_dir}/move.json"

    claimed_timers_cordon "${case_dir}" UNCORDON "${claimed_timers_holder}"

    if [[ "${move_refused}" == false ]]; then
        grep -Eq -- "name=claimed_window .*owner=${claimed_timers_holder} moves=yes" "${case_dir}/relocate.txt" \
            || claimed_timers_fail observation "partitions 0..3 did not leave ${claimed_timers_holder}; see claimed-timers/relocate.txt"
        jq -e '.claim_margin_before_due_ms > 0 and .move_past_due_ms >= -500' "${case_dir}/move.json" >/dev/null \
            || claimed_timers_fail observation 'the move and claims did not bracket the window deadline; see claimed-timers/move.json'
    fi

    phase 'claimed timers: settle results and heal links'
    claimed_timers_settle "${case_dir}" || true
    claimed_timers_heal_links "${case_dir}"
    claimed_timers_negative_snapshot "${case_dir}" after

    claimed_timers_verify "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/claimed-timers-progress.json"
}
