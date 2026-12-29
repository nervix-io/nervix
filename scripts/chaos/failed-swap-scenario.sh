#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# failed-swap scenario: a customer that moves during a partition-count shrink while the claimant
# server's swap fails on a later entity (`swap_out` timing out its drain against a blocked broker)
# and retries.
#
# The domain `chaos_failed_swap` installs fixtures/failed-swap.plexus: an HTTP endpoint ingestor
# (`MODE NO ACK`) feeds a 3-message window processor (`swap_totals`), and a `DETACHED` Kafka
# emitter (`swap_out`) writes completed window summaries to `chaos_failed_swap_output`.
#
# Placement before shrinking from 8 to 4 partitions:
# - `holder_node` runs partitions 4..7 (`xi`, `beta`, `lambda`, `kappa` live here under 8).
# - `claimant_node` runs partitions 0..3 (`eta`, `gamma` stay here; `xi`, `beta`, `lambda`,
#   `kappa` move here under 4) AND runs `swap_out`.
#
# Fault sequence:
# 1. Reading 1 (`amount: 100`) is posted for all 4 moving customers (`xi`, `beta`, `lambda`,
#    `kappa` on `holder_node` partitions 4..7); `SHOW WINDOW PROCESSOR` confirms all 4 windows
#    hold 1 row.
# 2. `NODE_UNAVAILABILITY_TIMEOUT` is raised to 60 s, `ENTITY_GATE_DEADLINE` is set to 16 s,
#    `DOMAIN_DRAIN_TIMEOUT` is lowered to 10 s, and `RUNTIME_STATE_SNAPSHOT_INTERVAL` is set to
#    1 s (so partition maintenance ticks within 1 s inside the 10 s emitter drain timeout).
#    Packets from `broker` toward `claimant_node` are dropped, and 3 readings of `eta`
#    (partition 0, local to `claimant_node`) make `swap_out` hold one publish on the wire so the
#    entity gate pauses every node while the network is fast.
# 3. `ALTER PARAMETRIZER by_swap_customer SET PARTITIONS 4;` begins. Once `claimant_node` enters
#    its 16 s entity hold, egress from `leader` toward `claimant_node` is delayed by 12 s, and the
#    broker link heals 4 s into the hold so `eta`'s summary finishes, the entity gate completes,
#    and `leader` + `holder_node` commit and install epoch 3 while the commit is still in flight
#    to `claimant_node`. The broker link toward `claimant_node` is immediately blocked again.
# 4. `claimant_node`'s 16 s entity hold expires while epoch 3 is still delayed on the wire. Once
#    `swap_http` leaves quiesce on `claimant_node`, 3 readings of `gamma` (partition 1, local to
#    `claimant_node` so they do not touch `holder_node`) produce `{count: 3, total: 30}` that
#    `swap_out` stalls publishing against the blocked broker link. The `leader` -> `claimant_node`
#    delay then heals so epoch 3 arrives at `claimant_node`: it installs epoch-3 partitions first
#    and then blocks for 10 s in `stop_swapped_emitter` before failing with
#    `failed to stop emitter 'swap_out' for its swap`.
# 5. During that 10 s window, on the unfixed image, `claimant_node`'s prematurely live epoch-3
#    partition maintenance ticks after 1 s and eagerly claims `xi`, `beta`, `lambda`, `kappa`
#    from `holder_node` (which forgets them); when `swap_out`'s stop times out, `claimant_node`
#    rolls back to epoch 2 and drops those keys, so on retry no partition names them and their
#    windows are deleted.
# 6. Once `claimant_node` logs the failed swap, the broker link heals, `claimant_node` retries and
#    completes epoch 3, and Reading 2 (`amount: 20`) + Reading 3 (`amount: 3`) are posted for all
#    4 moving customers.
#
# The verdict is strict: every moving customer emits exactly one summary `{count: 3, total: 123}`
# (plus staying `eta` `{count: 3, total: 3}` and `gamma` `{count: 3, total: 30}`), the first swap
# must have failed on `claimant_node`, and the transition must retire cleanly.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=node-faults.sh
source "${script_dir}/node-faults.sh"
# shellcheck source=pause-limits.sh
source "${script_dir}/pause-limits.sh"

failed_swap_domain=chaos_failed_swap
failed_swap_parametrizer=by_swap_customer
failed_swap_output_topic=chaos_failed_swap_output
failed_swap_target_partitions=4
failed_swap_unavailability_timeout=60s
failed_swap_default_unavailability_timeout=10s
failed_swap_entity_gate_deadline=20s
failed_swap_default_entity_gate_deadline=30s
failed_swap_drain_timeout=10s
failed_swap_default_drain_timeout=30s
failed_swap_snapshot_interval=1s
failed_swap_default_snapshot_interval=30s
failed_swap_leader_delay_ms=11000
failed_swap_broker_heal_after_hold_ms=3000
failed_swap_link_lifetime=180
failed_swap_statement_bound=120
failed_swap_end_bound=120
failed_swap_describe_bound=20
failed_swap_settle_bound=90
failed_swap_quiet_seconds=5
failed_swap_customers=(xi beta lambda kappa)
failed_swap_leader=""
failed_swap_holder_node=""
failed_swap_claimant_node=""
failed_swap_leader_host=""
failed_swap_holder_host=""
failed_swap_claimant_host=""

failed_swap_fail() {
    recovery_fail "$@"
}

failed_swap_cli() {
    run_cli "${failed_swap_domain}" "$1"
}

failed_swap_cli_on() {
    local host="$1"
    local statement="$2"
    local previous_host="${cli_host}"
    local status=0
    cli_host="${host}"
    run_cli "${failed_swap_domain}" "${statement}" || status=$?
    cli_host="${previous_host}"
    return "${status}"
}

failed_swap_set_cluster_parameters() {
    local case_dir="$1"
    local label="$2"
    local unavailability="$3"
    local gate_deadline="$4"
    local drain_timeout="$5"
    local snapshot_interval="$6"
    cli_command "ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = ${unavailability}, ENTITY_GATE_DEADLINE = ${gate_deadline}, DOMAIN_DRAIN_TIMEOUT = ${drain_timeout}, RUNTIME_STATE_SNAPSHOT_INTERVAL = ${snapshot_interval};" \
        >"${case_dir}/cluster-params-${label}.txt" 2>&1 \
        || failed_swap_fail product "cluster parameters (${label}) could not be set; see failed-swap/cluster-params-${label}.txt"
}

failed_swap_post() {
    local host="$1"
    local tenant="$2"
    local seq="$3"
    local amount="$4"
    local payload
    payload="$(jq -nc --arg tenant "${tenant}" --argjson seq "${seq}" --argjson amount "${amount}" \
        '{tenant: $tenant, seq: $seq, amount: $amount}')"
    helper_request probe wget -q -T 15 -O /dev/null \
        --header='Host: failed-swap.example' --header='Content-Type: application/json' \
        --post-data="${payload}" "http://${host}:8080/readings"
}

failed_swap_cordon() {
    local case_dir="$1"
    local statement="$2"
    local node="$3"
    cli_command "${statement} NODE ${node};" >>"${case_dir}/cordons.txt" 2>&1 \
        || failed_swap_fail product "${statement} NODE ${node} failed; see failed-swap/cordons.txt"
}

failed_swap_install() {
    local case_dir="$1"
    cli_command 'SHOW CLUSTER STATUS;' >"${case_dir}/cluster-status.txt" 2>&1 \
        || failed_swap_fail observation 'the cluster status could not be read'
    local node
    local followers=()
    failed_swap_leader="$(status_value "${case_dir}/cluster-status.txt" raft.current_leader)"
    # Prefer node-2 (which owns only the baseline relay and has no baseline Kafka traffic) as the
    # claimant whose broker link is dropped, and node-3 as the holder, so blocking broker ->
    # claimant packets stalls only swap_out without dropping ACKs for the baseline Kafka emitter.
    for node in node-3 node-2 node-1; do
        [[ "${node}" == "${failed_swap_leader}" ]] || followers+=("${node}")
    done
    [[ "${#followers[@]}" -eq 2 ]] \
        || failed_swap_fail observation "the cluster reports '${failed_swap_leader}' as its leader"
    failed_swap_holder_node="${followers[0]}"
    failed_swap_claimant_node="${followers[1]}"
    failed_swap_leader_host="nervix-${failed_swap_leader#node-}"
    failed_swap_holder_host="nervix-${failed_swap_holder_node#node-}"
    failed_swap_claimant_host="nervix-${failed_swap_claimant_node#node-}"
    jq -n --arg leader "${failed_swap_leader}" --arg holder "${failed_swap_holder_node}" \
        --arg claimant "${failed_swap_claimant_node}" \
        '{leader: $leader, holder: $holder, claimant: $claimant}' >"${case_dir}/nodes.json"

    # Cordon leader and holder so initial partitions 0..3 (parametrizer, relays, window) and
    # swap_out are created on claimant_node.
    failed_swap_cordon "${case_dir}" CORDON "${failed_swap_leader}"
    failed_swap_cordon "${case_dir}" CORDON "${failed_swap_holder_node}"
    cli_command "CREATE UNPACED DOMAIN ${failed_swap_domain};" >"${case_dir}/create-domain.txt" 2>&1 \
        || failed_swap_fail product "the domain ${failed_swap_domain} could not be created; see failed-swap/create-domain.txt"
    cp "${script_dir}/fixtures/failed-swap.plexus" "${artifact_dir}/fixtures/failed-swap.plexus"
    failed_swap_cli "$(<"${artifact_dir}/fixtures/failed-swap.plexus")" >"${case_dir}/configure-plexus.txt" 2>&1 \
        || failed_swap_fail product 'the failed-swap graph could not be installed; see failed-swap/configure-plexus.txt'
    failed_swap_cli 'START;' >"${case_dir}/start.txt" 2>&1 \
        || failed_swap_fail product "START of ${failed_swap_domain} was not acknowledged; see failed-swap/start.txt"

    # Now cordon claimant and uncordon holder so growing 4 -> 8 keeps partitions 0..3 on
    # claimant_node and places new partitions 4..7 on holder_node.
    failed_swap_cordon "${case_dir}" UNCORDON "${failed_swap_holder_node}"
    failed_swap_cordon "${case_dir}" CORDON "${failed_swap_claimant_node}"
    failed_swap_cli "ALTER PARAMETRIZER ${failed_swap_parametrizer} SET PARTITIONS 8;" \
        >"${case_dir}/setup-grow-8.txt" 2>&1 \
        || failed_swap_fail product 'initial setup growth 4 -> 8 failed; see failed-swap/setup-grow-8.txt'
    failed_swap_cordon "${case_dir}" UNCORDON "${failed_swap_leader}"
    failed_swap_cordon "${case_dir}" UNCORDON "${failed_swap_claimant_node}"

    wait_for 'initial 4 -> 8 setup transition retired' 60 \
        failed_swap_change_ended 8 "${case_dir}/setup-describe-8.txt" \
        || failed_swap_fail product 'initial 4 -> 8 setup transition did not retire; see failed-swap/setup-describe-8.txt'
    cli_command 'SHOW CLUSTER STATUS;' >"${case_dir}/placement-after-setup.txt" 2>&1 \
        || failed_swap_fail observation 'cluster status after setup could not be read'
}

failed_swap_window_rows_ready() {
    local expected_rows="$1"
    local file="$2"
    local compose_call_timeout="${failed_swap_describe_bound}"
    failed_swap_cli 'SHOW WINDOW PROCESSOR swap_totals STATE rows LIMIT 100 FORMAT JSON;' >"${file}" 2>&1 || return 1
    jq -e --argjson expected "${expected_rows}" '(.rows // 0) >= $expected' "${file}" >/dev/null 2>&1
}

failed_swap_node_at_epoch() {
    local host="$1"
    local node="$2"
    local count="$3"
    local epoch="$4"
    local file="$5"
    local compose_call_timeout="${failed_swap_describe_bound}"
    failed_swap_cli_on "${host}" "DESCRIBE PARAMETRIZER ${failed_swap_parametrizer};" >"${file}" 2>&1 || return 1
    awk -F ': ' -v count="${count}" -v epoch="${epoch}" '
        $1 == "partitions" { current = $2 }
        $1 == "partition epoch" { ep = $2 }
        END { exit !(current == count && ep == epoch) }
    ' "${file}" || return 1
    ! grep -Fq "owner=${node} unavailable" "${file}"
}

failed_swap_change_ended() {
    local count="$1"
    local file="$2"
    local compose_call_timeout="${failed_swap_describe_bound}"
    failed_swap_cli "DESCRIBE PARAMETRIZER ${failed_swap_parametrizer};" >"${file}" 2>&1 || return 1
    awk -F ': ' -v count="${count}" '
        $1 == "partitions" { current = $2 }
        $1 == "previous partitions" { changing = 1 }
        END { exit !(current == count && !changing) }
    ' "${file}"
}

failed_swap_claimant_entered_hold() {
    local since="$1"
    local container_id
    container_id="$(owned_service_container "${failed_swap_claimant_host}")" || return 1
    run_bounded 10 docker logs --since "${since}" "${container_id}" 2>&1 \
        | grep -Fq "ingestor entered quiesce"
}

failed_swap_claimant_left_hold() {
    local file="$1"
    local compose_call_timeout="${failed_swap_describe_bound}"
    failed_swap_cli_on "${failed_swap_claimant_host}" 'DESCRIBE INGESTOR swap_http;' >"${file}" 2>&1 || return 1
    grep -Fq 'quiesce state: none' "${file}"
}

failed_swap_claimant_failed_once() {
    local since="$1"
    local log="$2"
    local container_id
    container_id="$(owned_service_container "${failed_swap_claimant_host}")" || return 1
    run_bounded 10 docker logs --since "${since}" "${container_id}" >"${log}" 2>&1 || return 1
    grep -Fq "failed to stop emitter 'swap_out' for its swap" "${log}"
}

failed_swap_topic_has_count() {
    local minimum="$1"
    local end
    end="$(topic_end_offset "${failed_swap_output_topic}")" || return 1
    ((end >= minimum))
}

failed_swap_negative_snapshot() {
    local case_dir="$1"
    local label="$2"
    capture_all_metrics "${case_dir}/metrics-${label}" \
        || failed_swap_fail observation "could not capture the node metrics ${label}"
    "${script_dir}/negative-outcomes.sh" snapshot --domain "${failed_swap_domain}" \
        --ingestor swap_http \
        --output "${case_dir}/negative-outcomes-${label}.json" \
        "${case_dir}/metrics-${label}"/metrics-*.txt \
        || failed_swap_fail observation "could not read the negative-outcome counters ${label}"
}

failed_swap_verify() {
    local case_dir="$1"
    phase 'failed swap: verdict'
    failure_category=observation
    local end
    end="$(topic_end_offset "${failed_swap_output_topic}")" \
        || failed_swap_fail observation 'the output boundary could not be read'
    if ((end > 0)); then
        kcat -q -b broker:9092 -C -t "${failed_swap_output_topic}" -p 0 -o beginning -c "${end}" \
            >"${case_dir}/delivered.ndjson" 2>"${case_dir}/delivered.stderr" \
            || failed_swap_fail observation 'the output ledger could not be read'
    else
        : >"${case_dir}/delivered.ndjson"
    fi
    [[ "$(wc -l <"${case_dir}/delivered.ndjson")" -eq "${end}" ]] \
        || failed_swap_fail observation "the output ledger does not hold its ${end} summaries"

    # Build expected list: eta warmup1 (total=3) + gamma warmup2 (total=30) + all 4 moving customers (count=3, total=123).
    jq -nc --args '
        [{tenant: "eta", count: 3, total: 3}, {tenant: "gamma", count: 3, total: 30}]
        + [$ARGS.positional[] | {tenant: ., count: 3, total: 123}]
    ' "${failed_swap_customers[@]}" >"${case_dir}/expected.json"

    local neg_status=0
    "${script_dir}/negative-outcomes.sh" compare \
        --before "${case_dir}/negative-outcomes-before.json" \
        --after "${case_dir}/negative-outcomes-after.json" \
        --output "${case_dir}/negative-diff.json" \
        >"${case_dir}/negative-diff.stdout" 2>"${case_dir}/negative-diff.stderr" || neg_status=$?
    ((neg_status <= 1)) \
        || failed_swap_fail observation 'could not compare negative-outcome counters; see failed-swap/negative-diff.stderr'

    jq -n --slurpfile delivered "${case_dir}/delivered.ndjson" \
        --slurpfile expected "${case_dir}/expected.json" \
        --slurpfile changes "${case_dir}/changes.ndjson" \
        --slurpfile negative "${case_dir}/negative-diff.json" \
        -f "${script_dir}/verify-failed-swap.jq" >"${case_dir}/verdict.json" \
        || failed_swap_fail observation 'could not judge the failed-swap evidence'
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"

    failure_category=product
    local symptom
    while IFS= read -r symptom; do
        recovery_finding "${case_dir}" "${symptom}; see failed-swap/verdict.json"
    done < <(jq -r '.symptoms[] | .name + (if .count then " (\(.count))" else "" end)
        + (if .round then " in round \(.round)" else "" end)' "${case_dir}/verdict.json")
}

run_failed_swap() {
    local case_dir="${artifact_dir}/failed-swap"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"
    : >"${case_dir}/changes.ndjson"

    phase 'failed swap: install and place the graph'
    failure_category=product
    failed_swap_install "${case_dir}"
    failed_swap_negative_snapshot "${case_dir}" before

    phase 'failed swap: open windows for moving and staying customers'
    local tenant
    for tenant in "${failed_swap_customers[@]}"; do
        failed_swap_post "${failed_swap_holder_host}" "${tenant}" 1 100 \
            || failed_swap_fail product "wave 1 POST failed for ${tenant}"
    done
    wait_for 'all 4 initial window rows stored' 30 \
        failed_swap_window_rows_ready "${#failed_swap_customers[@]}" "${case_dir}/window-wave1.txt" \
        || failed_swap_fail product 'initial window rows did not appear; see failed-swap/window-wave1.txt'

    phase 'failed swap: stall swap_out on claimant and shrink 8 -> 4'
    failed_swap_set_cluster_parameters "${case_dir}" active \
        "${failed_swap_unavailability_timeout}" \
        "${failed_swap_entity_gate_deadline}" \
        "${failed_swap_drain_timeout}" \
        "${failed_swap_snapshot_interval}"

    local claimant_addr
    claimant_addr="$(node_address "${failed_swap_claimant_host}")"
    local broker_gate_1="${run_id}-failed-swap-broker-1"
    node_fault_netem_start "${case_dir}" "${broker_gate_1}" broker broker "${claimant_addr}" \
        "${failed_swap_link_lifetime}" 'loss 100%' loss --percent 100

    local seq
    for seq in 1 2 3; do
        failed_swap_post "${failed_swap_claimant_host}" eta "${seq}" 1 \
            || failed_swap_fail product "warmup1 (eta) POST ${seq} failed"
    done
    sleep 1

    local requested_ms answered_ms hold_entered_ms since_alter exit_code=0 ended=false
    requested_ms="$(epoch_ms)"
    since_alter="$(pause_limits_log_time "${requested_ms}")"
    (
        local compose_call_timeout="${failed_swap_statement_bound}"
        failed_swap_cli "ALTER PARAMETRIZER ${failed_swap_parametrizer} SET PARTITIONS ${failed_swap_target_partitions};"
    ) >"${case_dir}/alter-1.txt" 2>&1 &
    local alter_pid=$!

    failure_category=injection
    wait_for "${failed_swap_claimant_node} entered entity hold" 30 \
        failed_swap_claimant_entered_hold "${since_alter}" \
        || failed_swap_fail injection "${failed_swap_claimant_node} did not enter entity hold"
    hold_entered_ms="$(epoch_ms)"

    # Delay leader -> claimant while claimant is in its 16 s entity hold, then heal broker so the
    # entity gate completes and leader + holder commit epoch 3 before claimant receives it.
    local leader_delay="${run_id}-failed-swap-leader-delay"
    node_fault_netem_start "${case_dir}" "${leader_delay}" "${failed_swap_leader_host}" node \
        "${claimant_addr}" "${failed_swap_link_lifetime}" "delay 11(\.0)?s" \
        delay --time "${failed_swap_leader_delay_ms}" --jitter 0 --correlation 0

    local heal_at_ms=$((hold_entered_ms + failed_swap_broker_heal_after_hold_ms))
    local now_ms
    now_ms="$(epoch_ms)"
    if ((heal_at_ms > now_ms)); then
        local wait_ms=$((heal_at_ms - now_ms))
        sleep "$((wait_ms / 1000)).$(printf '%03d' $((wait_ms % 1000)))"
    fi
    node_fault_netem_heal "${case_dir}" "${broker_gate_1}" broker

    wait_for "${failed_swap_holder_node} reached epoch 3 (4 partitions)" 30 \
        failed_swap_node_at_epoch "${failed_swap_holder_host}" "${failed_swap_holder_node}" \
        "${failed_swap_target_partitions}" 3 "${case_dir}/holder-epoch3.txt" \
        || failed_swap_fail injection "${failed_swap_holder_node} did not reach epoch 3 after gate completed"
    wait_for 'warmup1 (eta) summary delivered' 30 \
        failed_swap_topic_has_count 1 \
        || failed_swap_fail product 'warmup1 (eta) summary was not delivered after broker healed'

    # Re-block broker -> claimant before claimant's 16 s entity hold expires, so gamma's summary
    # (partition 1, local to claimant_node) stalls swap_out before epoch 3 arrives.
    local broker_gate_2="${run_id}-failed-swap-broker-2"
    node_fault_netem_start "${case_dir}" "${broker_gate_2}" broker broker "${claimant_addr}" \
        "${failed_swap_link_lifetime}" 'loss 100%' loss --percent 100

    wait_for "${failed_swap_claimant_node} left entity hold before epoch 3 arrived" 30 \
        failed_swap_claimant_left_hold "${case_dir}/claimant-left-hold.txt" \
        || failed_swap_fail injection "${failed_swap_claimant_node} did not leave entity hold before epoch 3 arrived"

    for seq in 1 2 3; do
        failed_swap_post "${failed_swap_claimant_host}" gamma "${seq}" 10 \
            || failed_swap_fail product "warmup2 (gamma) POST ${seq} failed"
    done
    sleep 2
    failed_swap_cli_on "${failed_swap_claimant_host}" 'DESCRIBE EMITTER swap_out;' \
        >"${case_dir}/swap-out-stalled.txt" 2>&1 || true

    # Deliver epoch 3 to claimant_node now that swap_out is stalled on gamma's summary.
    node_fault_netem_heal "${case_dir}" "${leader_delay}" "${failed_swap_leader_host}"

    wait_for "${failed_swap_claimant_node} failed first swap on swap_out" 45 \
        failed_swap_claimant_failed_once "${since_alter}" "${case_dir}/claimant-swap-fail.log" \
        || failed_swap_fail injection "${failed_swap_claimant_node} did not fail its swap on swap_out; see failed-swap/claimant-swap-fail.log"

    phase 'failed swap: heal broker link and let claimant retry commit'
    node_fault_netem_heal "${case_dir}" "${broker_gate_2}" broker
    wait "${alter_pid}" || exit_code=$?
    answered_ms="$(epoch_ms)"

    failure_category=product
    wait_for "${failed_swap_claimant_node} finished retry to epoch 3" 60 \
        failed_swap_node_at_epoch "${failed_swap_claimant_host}" "${failed_swap_claimant_node}" \
        "${failed_swap_target_partitions}" 3 "${case_dir}/claimant-epoch3.txt" \
        || failed_swap_fail product "${failed_swap_claimant_node} did not complete epoch 3 after retry"
    wait_for 'warmup2 (gamma) summary delivered after broker healed' 30 \
        failed_swap_topic_has_count 2 \
        || failed_swap_fail product 'warmup2 (gamma) summary was not delivered after broker healed'

    phase 'failed swap: post readings 2 and 3 and verify every window completes'
    for tenant in "${failed_swap_customers[@]}"; do
        failed_swap_post "${failed_swap_claimant_host}" "${tenant}" 2 20 \
            || failed_swap_fail product "wave 2 POST failed for ${tenant}"
        failed_swap_post "${failed_swap_claimant_host}" "${tenant}" 3 3 \
            || failed_swap_fail product "wave 3 POST failed for ${tenant}"
    done

    local expected_total=$((2 + ${#failed_swap_customers[@]}))
    wait_for "all ${expected_total} window summaries delivered" "${failed_swap_settle_bound}" \
        failed_swap_topic_has_count "${expected_total}" || true
    sleep "${failed_swap_quiet_seconds}"

    if wait_for "failed-swap transition ended (${failed_swap_target_partitions} partitions)" \
        "${failed_swap_end_bound}" failed_swap_change_ended "${failed_swap_target_partitions}" \
        "${case_dir}/describe-final.txt"; then
        ended=true
    fi
    jq -nc --argjson round 1 --argjson partitions "${failed_swap_target_partitions}" \
        --argjson requested_ms "${requested_ms}" --argjson answered_ms "${answered_ms}" \
        --argjson exit_code "${exit_code}" --argjson ended "${ended}" \
        '{round: $round, partitions: $partitions, requested_ms: $requested_ms,
          answered_ms: $answered_ms, duration_ms: ($answered_ms - $requested_ms),
          exit_code: $exit_code, ended: $ended}' >>"${case_dir}/changes.ndjson"

    failed_swap_set_cluster_parameters "${case_dir}" restore \
        "${failed_swap_default_unavailability_timeout}" \
        "${failed_swap_default_entity_gate_deadline}" \
        "${failed_swap_default_drain_timeout}" \
        "${failed_swap_default_snapshot_interval}"
    failed_swap_negative_snapshot "${case_dir}" after

    failed_swap_verify "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/failed-swap-progress.json"
}
