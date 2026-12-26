#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# late-switch scenario: new customers whose first payments arrive at a server that switches to a
# new partition count later than the partition's owner, judged by what a deduplicator still
# remembers of them.
#
# The domain chaos_late installs fixtures/late-switch.plexus: an HTTP endpoint ingestor in
# MODE NO ACK with ON QUIESCE BUFFER MAX SIZE 4MiB RESPOND IMMEDIATE feeds a deduplicator that
# drops a customer's repeated payment, and every customer is a branch of its own. The parametrizer
# starts with 4 partitions on the leader, the relays and deduplicator run on one follower (the
# late server), and the Kafka emitter runs on the other follower (the fast server).
#
# To make the late server switch to epoch 2 well after the leader has built epoch 2 and after the
# late server's entity hold has expired:
# 1. NODE_UNAVAILABILITY_TIMEOUT is raised to 60 s (so interconnect probes tolerate a 4 s delay)
#    and ENTITY_GATE_DEADLINE is set to 12 s.
# 2. Packets from the broker toward the fast server (where late_out runs) are dropped, and one
#    warmup payment is posted so late_out holds one publish on the wire.
# 3. ALTER PARAMETRIZER by_late_customer SET PARTITIONS 8 begins. Because the interconnect between
#    all three nodes is fast, every node enters its 12 s entity hold immediately and the late
#    server's phases drain at once, while the fast server's emitter phase waits for the broker.
# 4. While the entity gate waits on the fast server's emitter, egress from the leader and fast
#    server toward the late server is delayed by 4 s and late-switch-load begins streaming
#    brand-new customers to the late server (buffered in ON QUIESCE BUFFER).
# 5. Four seconds before the 12 s entity-gate deadline, the broker link heals. The fast server
#    finishes publishing, the leader commits and immediately installs epoch 2's partition owners,
#    the late server's 12 s entity hold expires while the committed revision is still in transit
#    over the 4 s link, and the buffered first payments reach the late server's old-epoch path
#    while the leader already holds epoch 2's owners.
# 6. Once the 4 s link heals and fresh post-switch customers take new lifetimes on epoch 2, the
#    first wave stops and settles, and every accepted customer's payment is posted a second time
#    with a new event_id and the same branch_name and sequence.
#
# The verdict is strict: every accepted first payment arrives once, no repeated payment passes
# (branches-forgotten), no post gets anything other than 202, the partition-count change succeeds
# and retires, and no negative outcome counter increases.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=node-faults.sh
source "${script_dir}/node-faults.sh"
# shellcheck source=endpoint-statements.sh
source "${script_dir}/endpoint-statements.sh"
# shellcheck source=pause-limits.sh
source "${script_dir}/pause-limits.sh"

late_switch_domain=chaos_late
late_switch_parametrizer=by_late_customer
late_switch_ingestor=late_http
late_switch_late_graph='RELAY late_payments, DEDUPLICATOR late_dedup, RELAY late_unique'
late_switch_output_topic=chaos_late_output
late_switch_target_partitions=8
late_switch_records=30000
late_switch_unavailability_timeout=60s
late_switch_entity_gate_deadline=12s
late_switch_entity_gate_deadline_ms=12000
late_switch_default_unavailability_timeout=10s
late_switch_default_entity_gate_deadline=30s
late_switch_to_late_delay_ms=5000
late_switch_link_lifetime=180
late_switch_broker_heal_after_hold_ms=2800
late_switch_post_switch_seconds=3
late_switch_statement_bound=120
late_switch_end_bound=120
late_switch_describe_bound=20
late_switch_client_bound=60
late_switch_settle_bound=180
late_switch_quiet_seconds=10
late_switch_workers=2
late_switch_repeat_workers=8
late_switch_leader=""
late_switch_late_node=""
late_switch_fast_node=""
late_switch_leader_host=""
late_switch_late_host=""
late_switch_fast_host=""

late_switch_fail() {
    recovery_fail "$@"
}

late_switch_cli() {
    run_cli "${late_switch_domain}" "$1"
}

late_switch_cordon() {
    local case_dir="$1"
    local statement="$2"
    local node="$3"
    cli_command "${statement} NODE ${node};" >>"${case_dir}/cordons.txt" 2>&1 \
        || late_switch_fail product "${statement} NODE ${node} failed; see late-switch/cordons.txt"
}

late_switch_set_cluster_parameters() {
    local case_dir="$1"
    local label="$2"
    local unavailability="$3"
    local gate_deadline="$4"
    cli_command "ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = ${unavailability}, ENTITY_GATE_DEADLINE = ${gate_deadline};" \
        >"${case_dir}/cluster-params-${label}.txt" 2>&1 \
        || late_switch_fail product "cluster parameters (${label}) could not be set; see late-switch/cluster-params-${label}.txt"
}

late_switch_install() {
    local case_dir="$1"
    cli_command 'SHOW CLUSTER STATUS;' >"${case_dir}/cluster-status.txt" 2>&1 \
        || late_switch_fail observation 'the cluster status could not be read'
    local node
    local followers=()
    late_switch_leader="$(status_value "${case_dir}/cluster-status.txt" raft.current_leader)"
    # Prefer node-2 as the late server and node-3 as the fast emitter server.
    for node in node-2 node-3 node-1; do
        [[ "${node}" == "${late_switch_leader}" ]] || followers+=("${node}")
    done
    [[ "${#followers[@]}" -eq 2 ]] \
        || late_switch_fail observation "the cluster reports '${late_switch_leader}' as its leader"
    late_switch_late_node="${followers[0]}"
    late_switch_fast_node="${followers[1]}"
    late_switch_leader_host="nervix-${late_switch_leader#node-}"
    late_switch_late_host="nervix-${late_switch_late_node#node-}"
    late_switch_fast_host="nervix-${late_switch_fast_node#node-}"
    jq -n --arg leader "${late_switch_leader}" --arg late "${late_switch_late_node}" --arg fast "${late_switch_fast_node}" \
        '{leader: $leader, late: $late, fast: $fast}' >"${case_dir}/nodes.json"

    # Cordon both followers so the parametrizer's 4 partitions are created on the leader.
    late_switch_cordon "${case_dir}" CORDON "${late_switch_late_node}"
    late_switch_cordon "${case_dir}" CORDON "${late_switch_fast_node}"
    cli_command "CREATE UNPACED DOMAIN ${late_switch_domain};" >"${case_dir}/create-domain.txt" 2>&1 \
        || late_switch_fail product "the domain ${late_switch_domain} could not be created; see late-switch/create-domain.txt"
    cp "${script_dir}/fixtures/late-switch.plexus" "${artifact_dir}/fixtures/late-switch.plexus"
    late_switch_cli "$(<"${artifact_dir}/fixtures/late-switch.plexus")" >"${case_dir}/configure-plexus.txt" 2>&1 \
        || late_switch_fail product 'the late-switch graph could not be installed; see late-switch/configure-plexus.txt'
    late_switch_cordon "${case_dir}" UNCORDON "${late_switch_late_node}"
    late_switch_cordon "${case_dir}" UNCORDON "${late_switch_fast_node}"
    late_switch_cli "RELOCATE ${late_switch_late_graph} ONTO NODE ${late_switch_late_node} IGNORE PREFERENCES;" \
        >"${case_dir}/place-late.txt" 2>&1 \
        || late_switch_fail product "the graph could not be placed on ${late_switch_late_node}; see late-switch/place-late.txt"
    late_switch_cli "RELOCATE EMITTER late_out ONTO NODE ${late_switch_fast_node} IGNORE PREFERENCES;" \
        >"${case_dir}/place-emitter.txt" 2>&1 \
        || late_switch_fail product "late_out could not be placed on ${late_switch_fast_node}; see late-switch/place-emitter.txt"
}

late_switch_slow_to_late() {
    local case_dir="$1"
    local late_addr
    late_addr="$(node_address "${late_switch_late_host}")"
    node_fault_netem_start "${case_dir}" "${run_id}-late-from-${late_switch_leader_host}" \
        "${late_switch_leader_host}" node "${late_addr}" "${late_switch_link_lifetime}" \
        "delay 5(\.0)?s" \
        delay --time "${late_switch_to_late_delay_ms}" --jitter 0 --correlation 0
}

late_switch_heal_to_late() {
    local case_dir="$1"
    node_fault_netem_heal "${case_dir}" "${run_id}-late-from-${late_switch_leader_host}" "${late_switch_leader_host}"
}

late_switch_change_ended() {
    local count="$1"
    local file="$2"
    local compose_call_timeout="${late_switch_describe_bound}"
    late_switch_cli "DESCRIBE PARAMETRIZER ${late_switch_parametrizer};" >"${file}" 2>&1 || return 1
    awk -F ': ' -v count="${count}" '
        $1 == "partitions" { current = $2 }
        $1 == "previous partitions" { changing = 1 }
        END { exit !(current == count && !changing) }
    ' "${file}"
}

late_switch_capture_holds() {
    local case_dir="$1"
    local number="$2"
    local since_ms="$3"
    local limit_ms="$4"
    local since host container_id log
    local logs=()
    since="$(pause_limits_log_time "${since_ms}")"
    mkdir -p "${case_dir}/holds"
    for host in "${node_hosts[@]}"; do
        container_id="$(owned_service_container "${host}")"
        log="${case_dir}/holds/node-${host}-${number}.log"
        run_bounded 30 docker logs --since "${since}" "${container_id}" >"${log}" 2>&1 \
            || late_switch_fail observation "what ${host} logged about round ${number} could not be read"
        logs+=("${log}")
    done
    jq -nRc --arg ingestor "${late_switch_ingestor}" --argjson statement "${number}" \
        --argjson hosts "$(jq -nc '$ARGS.positional' --args "${node_hosts[@]}")" --argjson limit_ms "${limit_ms}" \
        -f "${script_dir}/pause-limits.jq" "${logs[@]}" >"${case_dir}/holds-${number}.ndjson"
}

late_switch_late_entered_hold() {
    local since="$1"
    local container_id
    container_id="$(owned_service_container "${late_switch_late_host}")" || return 1
    run_bounded 10 docker logs --since "${since}" "${container_id}" 2>&1 \
        | grep -Fq "ingestor entered quiesce"
}

late_switch_summarize_answers() {
    local ledger="$1"
    local output="$2"
    jq -s '
        [.[] | select(.kind == "post")] as $posts
        | def sequences(f): [$posts[] | select(f) | .sequence] | sort;
        {posts: ($posts | length),
         by_status: ($posts | group_by(.status) | map({key: (.[0].status | tostring), value: length})
                     | from_entries),
         taken: sequences(.status == 202),
         not_found: sequences(.status == 404),
         unavailable: sequences(.status == 503),
         unanswered: sequences(.status == null),
         unexpected: [$posts[] | select(.status != null and .status != 202 and .status != 404
                                        and .status != 503) | {sequence, status}]}
    ' "${ledger}" >"${output}"
}

late_switch_negative_snapshot() {
    local case_dir="$1"
    local label="$2"
    capture_all_metrics "${case_dir}/metrics-${label}" \
        || late_switch_fail observation "could not capture the node metrics ${label}"
    "${script_dir}/negative-outcomes.sh" snapshot --domain "${late_switch_domain}" \
        --ingestor late_http --emitter late_out \
        --output "${case_dir}/negative-outcomes-${label}.json" \
        "${case_dir}/metrics-${label}"/metrics-*.txt \
        || late_switch_fail observation "could not read the negative-outcome counters ${label}"
}

late_switch_exercised() {
    local case_dir="$1"
    jq -e -s --slurpfile changes "${case_dir}/changes.ndjson" '
        [.[] | select(.kind == "post" and .status == 202)] as $posts
        | ($changes | length) > 0
        and any($changes[]; . as $c
            | any($posts[]; .started_ms <= $c.answered_ms and .at_ms >= $c.requested_ms))
    ' "${case_dir}/posts.ndjson" >/dev/null
}

late_switch_verify() {
    local case_dir="$1"
    phase 'late switch: verdict'
    failure_category=controller
    late_switch_summarize_answers "${case_dir}/posts.ndjson" "${case_dir}/answers.json" \
        || late_switch_fail controller 'the first-wave answers could not be read from posts.ndjson'
    late_switch_summarize_answers "${case_dir}/repeat-posts.ndjson" "${case_dir}/repeat-answers.json" \
        || late_switch_fail controller 'the repeat-wave answers could not be read from repeat-posts.ndjson'
    failure_category=injection
    late_switch_exercised "${case_dir}" \
        || late_switch_fail injection 'no post overlapped the partition-count change; see late-switch/changes.ndjson and posts.ndjson'

    failure_category=observation
    local end
    end="$(topic_end_offset "${late_switch_output_topic}")" \
        || late_switch_fail observation 'the output boundary could not be read'
    if ((end > 0)); then
        kcat -q -b broker:9092 -C -t "${late_switch_output_topic}" -p 0 -o beginning -c "${end}" \
            >"${case_dir}/delivered.ndjson" 2>"${case_dir}/delivered.stderr" \
            || late_switch_fail observation 'the output ledger could not be read'
    else
        : >"${case_dir}/delivered.ndjson"
    fi
    [[ "$(wc -l <"${case_dir}/delivered.ndjson")" -eq "${end}" ]] \
        || late_switch_fail observation "the output ledger does not hold its ${end} payments"

    jq -nc --slurpfile answers "${case_dir}/answers.json" --slurpfile repeat_answers "${case_dir}/repeat-answers.json" '
        (($answers[0].unanswered + $repeat_answers[0].unanswered)
         | map({key: tostring, value: true}) | from_entries) as $uncertain
        | inputs | select($uncertain[.sequence | tostring] != true)
    ' "${case_dir}/delivered.ndjson" >"${case_dir}/judged.ndjson" \
        || late_switch_fail observation 'the judged output could not be written'

    cat "${case_dir}/accepted-first.ndjson" "${case_dir}/accepted-repeat.ndjson" >"${case_dir}/accepted-all.ndjson"
    local keep
    for keep in repeats rest; do
        jq -nc --arg keep "${keep}" --slurpfile delivered "${case_dir}/judged.ndjson" \
            --slurpfile accepted "${case_dir}/accepted-all.ndjson" \
            --slurpfile first "${case_dir}/accepted-first.ndjson" \
            -f "${script_dir}/repeated-payments.jq" >"${case_dir}/delivered-${keep}.ndjson" \
            || late_switch_fail observation 'the repeated payments could not be told from the first ones'
    done

    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${case_dir}/delivered-rest.ndjson" \
        --result "${case_dir}/delivery.json" --source "http=${case_dir}/accepted-first.ndjson" \
        --negative-outcomes "${case_dir}/negative-outcomes-before.json" "${case_dir}/negative-outcomes-after.json" \
        >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || late_switch_fail observation 'the delivery ledger could not be verified; see late-switch/delivery.txt'

    jq -n --slurpfile repeats "${case_dir}/delivered-repeats.ndjson" \
        --slurpfile delivery "${case_dir}/delivery.json" \
        --slurpfile answers "${case_dir}/answers.json" \
        --slurpfile repeat_answers "${case_dir}/repeat-answers.json" \
        --slurpfile changes "${case_dir}/changes.ndjson" \
        -f "${script_dir}/verify-late-switch.jq" >"${case_dir}/verdict.json" \
        || late_switch_fail observation 'could not judge the late-switch evidence'
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    failure_category=product
    local symptom
    while IFS= read -r symptom; do
        recovery_finding "${case_dir}" "${symptom}; see late-switch/verdict.json"
    done < <(jq -r '.symptoms[] | .name + (if .count then " (\(.count))" else "" end)
        + (if .round then " in round \(.round)" else "" end)' "${case_dir}/verdict.json")
}

run_late_switch() {
    local case_dir="${artifact_dir}/late-switch"
    mkdir -p "${case_dir}" "${artifact_dir}/endpoints/control"
    recovery_traffic_startup "${case_dir}"
    : >"${case_dir}/changes.ndjson"

    phase 'late switch: install and place the graph'
    failure_category=product
    late_switch_install "${case_dir}"
    late_switch_cli 'START;' >"${case_dir}/start.txt" 2>&1 \
        || late_switch_fail product "START of ${late_switch_domain} was not acknowledged; see late-switch/start.txt"
    late_switch_negative_snapshot "${case_dir}" before

    phase "late switch: hold emitter drain, delay late server and SET PARTITIONS ${late_switch_target_partitions}"
    late_switch_set_cluster_parameters "${case_dir}" active \
        "${late_switch_unavailability_timeout}" "${late_switch_entity_gate_deadline}"
    failure_category=controller
    jq -nc --arg run_id "${run_id}" --argjson count "${late_switch_records}" \
        -f "${script_dir}/fixtures/generate-late-switch.jq" >"${artifact_dir}/endpoints/late-switch-input.ndjson"
    [[ "$(wc -l <"${artifact_dir}/endpoints/late-switch-input.ndjson")" -eq "${late_switch_records}" ]] \
        || late_switch_fail controller 'the late-switch fixture generation was incomplete'
    rm -f "${artifact_dir}/endpoints/control/stop-late-switch"

    # Drop broker -> fast_host packets and post one warmup payment so late_out holds one publish on
    # the wire during Phase 4 of the entity gate drain.
    local fast_addr
    fast_addr="$(node_address "${late_switch_fast_host}")"
    local broker_gate="${run_id}-late-broker"
    node_fault_netem_start "${case_dir}" "${broker_gate}" broker broker "${fast_addr}" \
        "${late_switch_link_lifetime}" 'loss 100%' loss --percent 100

    local warmup_record
    warmup_record="$(jq -nc --arg run_id "${run_id}" \
        '{event_id: "\($run_id)-late-warmup", branch_name: "late-warmup", sequence: 0, content: "warmup payment"}')"
    printf '%s\n' "${warmup_record}" >"${case_dir}/warmup-accepted.ndjson"
    helper_request probe wget -q -T 10 -O /dev/null \
        --header='Host: late-switch.example' --header='Content-Type: application/json' \
        --post-data="${warmup_record}" "http://${late_switch_late_host}:8080/payments" \
        || late_switch_fail product 'warmup payment POST failed'
    sleep 1

    local answer="${case_dir}/change-1.txt"
    local requested_ms answered_ms hold_entered_ms exit_code=0 ended=false since_hold
    requested_ms="$(epoch_ms)"
    since_hold="$(pause_limits_log_time "${requested_ms}")"
    (
        local compose_call_timeout="${late_switch_statement_bound}"
        late_switch_cli "ALTER PARAMETRIZER ${late_switch_parametrizer} SET PARTITIONS ${late_switch_target_partitions};"
    ) >"${answer}" 2>&1 &
    local alter_pid=$!

    failure_category=injection
    wait_for "${late_switch_late_node} entered entity hold" 30 \
        late_switch_late_entered_hold "${since_hold}" \
        || late_switch_fail injection "${late_switch_late_node} did not enter entity hold"
    hold_entered_ms="$(epoch_ms)"

    # Now that the late server already entered its 12 s entity hold at 0 ms delay and its local
    # phases drained, install the 4 s delay toward the late server and start streaming new customers.
    late_switch_slow_to_late "${case_dir}"
    failure_category=controller
    CHAOS_ENDPOINT_TARGETS="${late_switch_late_host}:8080" compose up --detach --no-deps late-switch-load \
        || late_switch_fail controller 'the late-switch client could not be started'

    # Heal the broker gate shortly after the late-link delay is in place so the warmup publish
    # finishes quickly, CheckDrain confirms node-2 across the 5 s link well before the 12 s
    # deadline, and the leader commits and installs epoch 2 while the committed revision is delayed
    # past the late server's 12 s hold expiry.
    local heal_at_ms=$((hold_entered_ms + late_switch_broker_heal_after_hold_ms))
    local now_ms
    now_ms="$(epoch_ms)"
    if ((heal_at_ms > now_ms)); then
        local wait_ms=$((heal_at_ms - now_ms))
        sleep "$((wait_ms / 1000)).$(printf '%03d' $((wait_ms % 1000)))"
    fi

    phase 'late switch: heal broker gate and wait for late switch'
    node_fault_netem_heal "${case_dir}" "${broker_gate}" broker

    # Wait until past the 12 s hold expiry + 4 s link delay so the late server leaves its hold on
    # epoch 1 before receiving the committed revision, then heal the 4 s delay.
    local release_at_ms=$((hold_entered_ms + late_switch_entity_gate_deadline_ms + late_switch_to_late_delay_ms + 1000))
    now_ms="$(epoch_ms)"
    if ((release_at_ms > now_ms)); then
        local wait_ms=$((release_at_ms - now_ms))
        sleep "$((wait_ms / 1000)).$(printf '%03d' $((wait_ms % 1000)))"
    fi
    late_switch_heal_to_late "${case_dir}"

    wait "${alter_pid}" || exit_code=$?
    answered_ms="$(epoch_ms)"
    late_switch_capture_holds "${case_dir}" 1 "${requested_ms}" "${late_switch_entity_gate_deadline_ms}"

    # Let fresh post-switch customers take new branch lifetimes so no forgotten branch can match a
    # later lifetime by coincidence.
    sleep "${late_switch_post_switch_seconds}"

    failure_category=controller
    touch "${artifact_dir}/endpoints/control/stop-late-switch"
    wait_for 'the late-switch client stopped' "${late_switch_client_bound}" \
        endpoint_statement_client_exited late-switch-load \
        || late_switch_fail controller 'the late-switch client did not stop'
    endpoint_statement_read_ledger late-switch-load "${case_dir}/posts.ndjson" \
        || late_switch_fail controller 'the first-wave client ledger could not be read'
    jq -e -s --argjson workers "${late_switch_workers}" '[.[] | select(.kind == "posts_finished")] | length == $workers' \
        "${case_dir}/posts.ndjson" >/dev/null \
        || late_switch_fail controller 'a first-wave client worker did not record its end'
    late_switch_set_cluster_parameters "${case_dir}" restore \
        "${late_switch_default_unavailability_timeout}" "${late_switch_default_entity_gate_deadline}"

    {
        cat "${case_dir}/warmup-accepted.ndjson"
        jq -nc --slurpfile posts "${case_dir}/posts.ndjson" '
            ([$posts[] | select(.kind == "post" and .status == 202) | {key: (.sequence | tostring), value: true}] | from_entries) as $taken
            | inputs | select($taken[.sequence | tostring] == true)
        ' "${artifact_dir}/endpoints/late-switch-input.ndjson"
    } >"${case_dir}/accepted-first.ndjson" \
        || late_switch_fail observation 'could not extract accepted first payments'
    local first_taken
    first_taken="$(wc -l <"${case_dir}/accepted-first.ndjson")"
    failure_category=product
    endpoint_statement_settled_ends=()
    wait_for "late-switch first wave settled (${first_taken})" "${late_switch_settle_bound}" \
        endpoint_statement_settled "${case_dir}" "${late_switch_output_topic}" "${first_taken}" \
        || jq -nc --arg step first '{step: $step, settled: false}' >>"${case_dir}/unsettled.ndjson"

    phase 'late switch: post every accepted customer a second time'
    failure_category=controller
    jq -c '.event_id += "-again"' "${case_dir}/accepted-first.ndjson" \
        >"${artifact_dir}/endpoints/late-switch-repeat-input.ndjson"
    rm -f "${artifact_dir}/endpoints/control/stop-late-switch-repeat"
    CHAOS_ENDPOINT_TARGETS="${late_switch_late_host}:8080" compose up --detach --no-deps late-switch-repeat \
        || late_switch_fail controller 'the late-switch repeat client could not be started'
    wait_for 'the late-switch repeat client finished' "${late_switch_settle_bound}" \
        endpoint_statement_client_exited late-switch-repeat \
        || late_switch_fail controller 'the late-switch repeat client did not finish'
    endpoint_statement_read_ledger late-switch-repeat "${case_dir}/repeat-posts.ndjson" \
        || late_switch_fail controller 'the repeat-wave client ledger could not be read'
    jq -e -s --argjson workers "${late_switch_repeat_workers}" '[.[] | select(.kind == "posts_finished")] | length == $workers' \
        "${case_dir}/repeat-posts.ndjson" >/dev/null \
        || late_switch_fail controller 'a repeat-wave client worker did not record its end'
    jq -nc --slurpfile posts "${case_dir}/repeat-posts.ndjson" '
        ([$posts[] | select(.kind == "post" and .status == 202) | {key: (.sequence | tostring), value: true}] | from_entries) as $taken
        | inputs | select($taken[.sequence | tostring] == true)
    ' "${artifact_dir}/endpoints/late-switch-repeat-input.ndjson" >"${case_dir}/accepted-repeat.ndjson" \
        || late_switch_fail observation 'could not extract accepted repeat payments'

    if [[ "${exit_code}" -eq 0 ]]; then
        if wait_for "late-switch transition ended (${late_switch_target_partitions} partitions)" \
            "${late_switch_end_bound}" late_switch_change_ended "${late_switch_target_partitions}" \
            "${case_dir}/describe-1.txt"; then
            ended=true
        fi
    fi
    jq -nc --argjson round 1 --argjson partitions "${late_switch_target_partitions}" \
        --argjson requested_ms "${requested_ms}" --argjson answered_ms "${answered_ms}" \
        --argjson exit_code "${exit_code}" --argjson ended "${ended}" \
        '{round: $round, partitions: $partitions, requested_ms: $requested_ms,
          answered_ms: $answered_ms, duration_ms: ($answered_ms - $requested_ms),
          exit_code: $exit_code, ended: $ended}' >>"${case_dir}/changes.ndjson"

    sleep "${late_switch_quiet_seconds}"
    late_switch_negative_snapshot "${case_dir}" after

    late_switch_verify "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/late-switch-progress.json"
}
