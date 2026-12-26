#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# stopped-retry scenario: a domain STOP while an emitter on one node holds a record for retry behind
# a down HTTP destination and the acknowledged Kafka source runs on another node. The link from the
# leader to the emitter's node is delayed by 280 ms (below the 400 ms interconnect health probe
# timeout, so the node stays healthy) so the source's node receives the committed Stopped state and
# closes its Kafka consumer while the emitter's node still holds the retrying task; the HTTP
# destination recovers in that window.
#
# Without the fix, the emitter fires its scheduled retry during teardown, delivers the record to
# the destination without telling the already-closed Kafka source, and reports nothing cut; the
# next START redelivers the record, causing duplicates. With the fix, the emitter rests once the
# stop begins confirming rest, starts no new retry during teardown, lists the held record as cut,
# and START delivers each record exactly once.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"
# shellcheck source=node-faults.sh
source "${script_dir}/node-faults.sh"

stopped_retry_domain=chaos_stop_retry
stopped_retry_input_topic=chaos_stop_retry_input
stopped_retry_group=chaos_stop_retry
stopped_retry_ingestor=chaos_stop_retry_source
stopped_retry_relay=chaos_stop_retry_records
stopped_retry_emitter=chaos_stop_retry_publisher
stopped_retry_load=stopped-retry
stopped_retry_rounds=4
stopped_retry_burst=1
# One-way delay from the leader to the emitter's node, in milliseconds. Kept below the 400 ms
# interconnect health probe timeout so the emitter's node never fails health checks, while giving
# a ~200 ms teardown gap after the source's node closes its Kafka consumer for a 100 ms retry.
stopped_retry_delay_ms=280
stopped_retry_rest_bound=90
stopped_retry_statement_bound=300
stopped_retry_position_bound=90
stopped_retry_source_node=''
stopped_retry_emitter_node=''
stopped_retry_leader=''
stopped_retry_statement_seq=0
stopped_retry_refused=false

stopped_retry_fail() {
    recovery_fail "$@"
}

stopped_retry_cli() {
    run_cli "${stopped_retry_domain}" "$1"
}

stopped_retry_set_mode() {
    local mode="$1"
    local tmp="${CHAOS_RETRY_DIR}/mode.tmp.$$"
    printf '%s\n' "${mode}" >"${tmp}"
    mv "${tmp}" "${CHAOS_RETRY_DIR}/mode"
}

stopped_retry_refusal_count() {
    local events="${CHAOS_RETRY_DIR}/events.ndjson"
    if [[ ! -s "${events}" ]]; then
        printf '0\n'
        return 0
    fi
    jq -s '[.[] | select(.kind == "refused")] | length' "${events}"
}

stopped_retry_delivered_count() {
    local events="${CHAOS_RETRY_DIR}/events.ndjson"
    if [[ ! -s "${events}" ]]; then
        printf '0\n'
        return 0
    fi
    jq -s '[.[] | select(.kind == "delivered") | .count] | add // 0' "${events}"
}

stopped_retry_destination_listening() {
    local events="${CHAOS_RETRY_DIR}/events.ndjson"
    [[ -s "${events}" ]] && jq -se 'any(.[]; .kind == "listening")' "${events}" >/dev/null
}

stopped_retry_choose_nodes() {
    local case_dir="$1"
    cli_command 'SHOW CLUSTER STATUS;' >"${case_dir}/cluster-status.txt" 2>&1 \
        || stopped_retry_fail observation 'the cluster status could not be read'
    stopped_retry_leader="$(status_value "${case_dir}/cluster-status.txt" raft.current_leader)"
    local others=()
    local node
    for node in node-1 node-2 node-3; do
        [[ "${node}" == "${stopped_retry_leader}" ]] || others+=("${node}")
    done
    if ((${#others[@]} != 2)); then
        stopped_retry_fail observation "the cluster reports '${stopped_retry_leader}' as its leader"
        return 1
    fi
    stopped_retry_source_node="${others[0]}"
    stopped_retry_emitter_node="${others[1]}"
    jq -n --arg source "${stopped_retry_source_node}" \
        --arg emitter "${stopped_retry_emitter_node}" --arg leader "${stopped_retry_leader}" \
        '{source_node: $source, emitter_node: $emitter, leader: $leader}' >"${case_dir}/nodes.json"
}

stopped_retry_place() {
    local case_dir="$1"
    local step="$2"
    local node="$3"
    local nodes="$4"
    stopped_retry_cli "RELOCATE ${nodes} ONTO NODE ${node} IGNORE PREFERENCES;" \
        >"${case_dir}/${step}.txt" 2>&1 \
        || stopped_retry_fail product "the RELOCATE of ${nodes} was refused; see stopped-retry/${step}.txt"
}

stopped_retry_position() {
    local file="$1"
    local end committed
    end="$(topic_end_offset "${stopped_retry_input_topic}")" || return 1
    committed="$(burst_load_committed "${stopped_retry_group}" "${stopped_retry_input_topic}")" \
        || return 1
    jq -nc --argjson at_ms "$(epoch_ms)" --argjson end "${end}" --argjson committed "${committed}" \
        '{at_ms: $at_ms, end: $end, committed: (if $committed < 0 then null else $committed end)}' >"${file}"
}

stopped_retry_node_total() {
    local dir="$1/$2"
    local host="nervix-${2#node-}"
    local family="$3"
    shift 3
    mkdir -p "${dir}"
    capture_metrics "${host}" || return 1
    cp "${artifact_dir}/public/metrics-${host}.txt" "${dir}/metrics-${host}.txt"
    local total
    total="$(metric_series_total "${dir}" "${family}" "domain=\"${stopped_retry_domain}\"" "$@")" || return 1
    if [[ "${total}" == absent ]]; then
        total=0
    fi
    printf '%s\n' "${total}"
}

stopped_retry_buffered_and_retrying() {
    local case_dir="$1"
    local round="$2"
    local min_refusals="$3"
    local refusals
    refusals="$(stopped_retry_refusal_count)" || return 1
    ((refusals >= min_refusals)) || return 1
    local dir="${case_dir}/metrics-round-${round}"
    local buffered
    buffered="$(stopped_retry_node_total "${dir}" "${stopped_retry_emitter_node}" \
        nervix_emitter_work_messages "emitter=\"${stopped_retry_emitter}\"" 'state="buffered"')" || return 1
    ((buffered >= 1))
}

# Watches the source node's logs from SINCE for two admitted registry revisions (Stopping, then
# Stopped) with sub-10 ms wakeup latency so the destination can recover immediately after the
# source node starts closing its Kafka consumer, while Stopped is still crossing the 280 ms link
# delay to the emitter's node.
stopped_retry_wait_source_admits_stop() {
    local source_container="$1"
    local since="$2"
    local timeout_s="$3"
    local marker='published the registry view of an admitted revision'
    local fifo="${artifact_dir}/stopped-retry/watch.fifo"
    rm -f "${fifo}"
    mkfifo "${fifo}"
    timeout "${timeout_s}" docker logs -f --since "${since}" "${source_container}" >"${fifo}" 2>&1 &
    local log_pid=$!
    local seen=0
    local line
    while IFS= read -r line; do
        if [[ "${line}" == *"${marker}"* ]]; then
            seen=$((seen + 1))
            if ((seen >= 2)); then
                break
            fi
        fi
    done <"${fifo}"
    kill "${log_pid}" >/dev/null 2>&1 || true
    wait "${log_pid}" >/dev/null 2>&1 || true
    rm -f "${fifo}"
    ((seen >= 2))
}

stopped_retry_committed_reaches() {
    local file="$1"
    local expected="$2"
    stopped_retry_position "${file}" || return 1
    jq -e --argjson expected "${expected}" '(.committed // -1) >= $expected' "${file}" >/dev/null
}

stopped_retry_statement() {
    local case_dir="$1"
    local kind="$2"
    stopped_retry_statement_seq=$((stopped_retry_statement_seq + 1))
    local number="${stopped_retry_statement_seq}"
    local answer="${case_dir}/statement-${number}.txt"
    local status=0
    local requested_ms answered_ms
    requested_ms="$(epoch_ms)"
    (
        local compose_call_timeout="${stopped_retry_statement_bound}"
        stopped_retry_cli "${kind};"
    ) >"${answer}" 2>&1 || status=$?
    answered_ms="$(epoch_ms)"
    local cut=false
    if grep -Fq 'cut' "${answer}"; then
        cut=true
    fi
    jq -nc --argjson statement "${number}" --arg kind "${kind}" --argjson requested_ms "${requested_ms}" \
        --argjson answered_ms "${answered_ms}" --argjson exit_code "${status}" --argjson cut "${cut}" \
        '{statement: $statement, kind: $kind, requested_ms: $requested_ms, answered_ms: $answered_ms,
          duration_ms: ($answered_ms - $requested_ms), exit_code: $exit_code, cut: $cut}' \
        >>"${case_dir}/statements.ndjson"
    printf '%s answered in %sms with exit %s: %s\n' "${kind}" "$((answered_ms - requested_ms))" \
        "${status}" "$(tr '\n' ' ' <"${answer}")"
    if ((status != 0)); then
        stopped_retry_refused=true
    fi
}

stopped_retry_delay_name() {
    printf '%s-leader-to-emitter\n' "${run_id}"
}

stopped_retry_install_delay() {
    local case_dir="$1"
    local leader_host="nervix-${stopped_retry_leader#node-}"
    local emitter_host="nervix-${stopped_retry_emitter_node#node-}"
    local emitter_addr
    emitter_addr="$(node_address "${emitter_host}")"
    node_fault_netem_start "${case_dir}" "$(stopped_retry_delay_name)" "${leader_host}" node \
        "${emitter_addr}" "${overall_timeout}" 'delay 280(\.0)?ms' \
        delay --time "${stopped_retry_delay_ms}" --jitter 0 --correlation 0
}

stopped_retry_heal_delay() {
    local case_dir="$1"
    local leader_host="nervix-${stopped_retry_leader#node-}"
    node_fault_netem_heal "${case_dir}" "$(stopped_retry_delay_name)" "${leader_host}"
}

stopped_retry_produce() {
    local round="$1"
    local fixture="${artifact_dir}/fixtures/stopped-retry-${round}.ndjson"
    jq -nc --arg run_id "${run_id}" --argjson first "$((round * stopped_retry_burst))" \
        --argjson count "${stopped_retry_burst}" \
        -f "${script_dir}/fixtures/generate-stopped-retry.jq" >"${fixture}"
    burst_load_produce "${stopped_retry_load}" "${stopped_retry_input_topic}" "${fixture}"
}

stopped_retry_round() {
    local case_dir="$1"
    local round="$2"
    phase "stopped retry: round ${round}, produce while destination returns 503"
    failure_category=controller
    stopped_retry_set_mode 503
    local refusals_before
    refusals_before="$(stopped_retry_refusal_count)"
    stopped_retry_produce "${round}" \
        || stopped_retry_fail controller "the burst of round ${round} was not produced"
    wait_for "the source's position before round ${round}" "${stopped_retry_position_bound}" \
        stopped_retry_position "${case_dir}/round-${round}-before.json" \
        || stopped_retry_fail controller "the source's position before round ${round} could not be read"
    local expected_end
    expected_end="$(jq -r '.end' "${case_dir}/round-${round}-before.json")"

    failure_category=product
    stopped_retry_statement "${case_dir}" START
    [[ "${stopped_retry_refused}" == false ]] || return 0
    wait_for "round ${round}: emitter holds record in retry backoff" "${stopped_retry_rest_bound}" \
        stopped_retry_buffered_and_retrying "${case_dir}" "${round}" "$((refusals_before + 2))" \
        || stopped_retry_fail product "the emitter did not hold round ${round} in retry backoff"

    phase "stopped retry: round ${round}, STOP while destination recovers during teardown"
    local source_host="nervix-${stopped_retry_source_node#node-}"
    local source_container
    source_container="$(owned_service_container "${source_host}")" \
        || stopped_retry_fail observation "could not find container for ${source_host}"
    local watch_since
    watch_since="$(date -u +%Y-%m-%dT%H:%M:%S.%NZ)"
    local delivered_before_stop
    delivered_before_stop="$(stopped_retry_delivered_count)"

    stopped_retry_statement_seq=$((stopped_retry_statement_seq + 1))
    local stop_num="${stopped_retry_statement_seq}"
    local stop_answer="${case_dir}/statement-${stop_num}.txt"
    local stop_exit_file="${case_dir}/statement-${stop_num}.exit"
    local stop_requested_ms
    stop_requested_ms="$(epoch_ms)"
    (
        local compose_call_timeout="${stopped_retry_statement_bound}"
        local rc=0
        stopped_retry_cli 'STOP;' >"${stop_answer}" 2>&1 || rc=$?
        printf '%s\n' "${rc}" >"${stop_exit_file}"
    ) &
    local stop_pid=$!

    if stopped_retry_wait_source_admits_stop "${source_container}" "${watch_since}" 30; then
        # Wait 80 ms so the source node finishes closing its Kafka consumer, then recover the
        # HTTP destination while Stopped is still crossing the 280 ms delay to the emitter's node.
        sleep 0.08
    fi
    stopped_retry_set_mode 204

    wait "${stop_pid}" || true
    local stop_answered_ms
    stop_answered_ms="$(epoch_ms)"
    local stop_rc
    stop_rc="$(<"${stop_exit_file}")"
    local stop_cut=false
    if grep -Fq 'cut' "${stop_answer}"; then
        stop_cut=true
    fi
    local delivered_after_stop
    delivered_after_stop="$(stopped_retry_delivered_count)"
    local delivered_during_stop=$((delivered_after_stop - delivered_before_stop))

    jq -nc --argjson statement "${stop_num}" --arg kind STOP --argjson requested_ms "${stop_requested_ms}" \
        --argjson answered_ms "${stop_answered_ms}" --argjson exit_code "${stop_rc}" --argjson cut "${stop_cut}" \
        '{statement: $statement, kind: $kind, requested_ms: $requested_ms, answered_ms: $answered_ms,
          duration_ms: ($answered_ms - $requested_ms), exit_code: $exit_code, cut: $cut}' \
        >>"${case_dir}/statements.ndjson"
    printf 'STOP answered in %sms with exit %s (delivered_during_stop=%s): %s\n' \
        "$((stop_answered_ms - stop_requested_ms))" "${stop_rc}" "${delivered_during_stop}" \
        "$(tr '\n' ' ' <"${stop_answer}")"
    if ((stop_rc != 0)); then
        stopped_retry_refused=true
        return 0
    fi

    wait_for "round ${round}: position after retry STOP" "${stopped_retry_position_bound}" \
        stopped_retry_position "${case_dir}/round-${round}-after-retry-stop.json" \
        || stopped_retry_fail controller "the source's position after round ${round} STOP could not be read"

    phase "stopped retry: round ${round}, START after recovery"
    stopped_retry_statement "${case_dir}" START
    [[ "${stopped_retry_refused}" == false ]] || return 0
    wait_for "round ${round}: source commits all records" "${stopped_retry_position_bound}" \
        stopped_retry_committed_reaches "${case_dir}/round-${round}-after-start.json" "${expected_end}" \
        || stopped_retry_fail product "round ${round} did not commit to offset ${expected_end} after START"

    stopped_retry_statement "${case_dir}" STOP
    [[ "${stopped_retry_refused}" == false ]] || return 0

    local after_retry_committed after_start_committed
    after_retry_committed="$(jq -r '.committed' "${case_dir}/round-${round}-after-retry-stop.json")"
    after_start_committed="$(jq -r '.committed' "${case_dir}/round-${round}-after-start.json")"
    jq -nc --argjson round "${round}" --argjson end "${expected_end}" \
        --argjson retry_stop_exit "${stop_rc}" --argjson retry_stop_cut "${stop_cut}" \
        --argjson delivered_during_stop "${delivered_during_stop}" \
        --argjson after_retry_stop_committed "${after_retry_committed}" \
        --argjson after_start_committed "${after_start_committed}" \
        '{round: $round, end: $end, retry_stop_exit: $retry_stop_exit, retry_stop_cut: $retry_stop_cut,
          delivered_during_stop: $delivered_during_stop,
          after_retry_stop_committed: $after_retry_stop_committed,
          after_start_committed: $after_start_committed}' >>"${case_dir}/rounds.ndjson"
}

stopped_retry_verify() {
    local case_dir="$1"
    phase 'stopped retry: verdict'
    failure_category=observation
    burst_load_accepted "${stopped_retry_load}" "${stopped_retry_input_topic}" \
        "${case_dir}/accepted.ndjson" \
        || stopped_retry_fail observation 'the accepted-input ledger could not be read'
    if [[ -f "${CHAOS_RETRY_DIR}/delivered.ndjson" ]]; then
        cp "${CHAOS_RETRY_DIR}/delivered.ndjson" "${case_dir}/delivered.ndjson"
    else
        : >"${case_dir}/delivered.ndjson"
    fi
    if [[ -f "${CHAOS_RETRY_DIR}/events.ndjson" ]]; then
        cp "${CHAOS_RETRY_DIR}/events.ndjson" "${case_dir}/destination-events.ndjson"
    fi
    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${case_dir}/delivered.ndjson" \
        --source "retry=${case_dir}/accepted.ndjson" \
        --result "${case_dir}/delivery.json" >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || stopped_retry_fail observation 'the strict delivery evidence cannot be judged; see stopped-retry/delivery.txt'
    jq -n --slurpfile delivery "${case_dir}/delivery.json" --slurpfile statements "${case_dir}/statements.ndjson" \
        --slurpfile rounds "${case_dir}/rounds.ndjson" \
        -f "${script_dir}/verify-stopped-retry.jq" >"${case_dir}/verdict.json" \
        || stopped_retry_fail observation 'could not judge the stopped-retry evidence'
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    failure_category=product
    local finding
    while IFS= read -r finding; do
        recovery_finding "${case_dir}" "${finding}; see stopped-retry/verdict.json"
    done < <(jq -r '.symptoms[] | "\(.name): " + ({statement, round, sources, count, end, committed, delivered_during_stop} | with_entries(select(.value != null)) | tojson)' \
        "${case_dir}/verdict.json")
}

run_stopped_retry() {
    local case_dir="${artifact_dir}/stopped-retry"
    mkdir -p "${case_dir}"
    : >"${case_dir}/statements.ndjson"
    : >"${case_dir}/rounds.ndjson"
    stopped_retry_set_mode 503
    recovery_traffic_startup "${case_dir}"

    phase 'stopped retry: start destination server'
    failure_category=setup
    compose up --detach --no-deps retry-destination \
        >"${case_dir}/start-destination.txt" 2>&1 \
        || stopped_retry_fail setup 'the retry destination server could not be started'
    wait_for 'the retry destination server' 30 stopped_retry_destination_listening \
        || stopped_retry_fail setup 'the retry destination server did not start'

    phase 'stopped retry: install and place the graph'
    failure_category=product
    stopped_retry_choose_nodes "${case_dir}"
    cli_command "CREATE UNPACED DOMAIN ${stopped_retry_domain};" >"${case_dir}/create-domain.txt" 2>&1 \
        || stopped_retry_fail product "the domain ${stopped_retry_domain} could not be created; see stopped-retry/create-domain.txt"
    cp "${script_dir}/fixtures/stopped-retry.plexus" "${artifact_dir}/fixtures/stopped-retry.plexus"
    stopped_retry_cli "$(<"${artifact_dir}/fixtures/stopped-retry.plexus")" \
        >"${case_dir}/configure-plexus.txt" 2>&1 \
        || stopped_retry_fail product 'the stopped-retry graph could not be installed; see stopped-retry/configure-plexus.txt'
    stopped_retry_place "${case_dir}" place-source "${stopped_retry_source_node}" \
        "INGESTOR ${stopped_retry_ingestor}, RELAY ${stopped_retry_relay}"
    stopped_retry_place "${case_dir}" place-emitter "${stopped_retry_emitter_node}" \
        "EMITTER ${stopped_retry_emitter}"

    phase 'stopped retry: delay the link from the leader to the emitter node'
    failure_category=injection
    stopped_retry_install_delay "${case_dir}"

    local round
    for ((round = 0; round < stopped_retry_rounds; round++)); do
        stopped_retry_round "${case_dir}" "${round}"
        [[ "${stopped_retry_refused}" == false ]] || break
    done

    phase 'stopped retry: heal the link'
    failure_category=injection
    stopped_retry_heal_delay "${case_dir}"
    check_support_containers

    stopped_retry_verify "${case_dir}"
    recovery_final_boundary
    jq -n --arg domain "${stopped_retry_domain}" --slurpfile nodes "${case_dir}/nodes.json" \
        --slurpfile statements "${case_dir}/statements.ndjson" \
        --slurpfile rounds "${case_dir}/rounds.ndjson" --slurpfile verdict "${case_dir}/verdict.json" \
        '{domain: $domain, nodes: $nodes[0],
          statements: [$statements[] | {statement, kind, duration_ms, exit_code, cut}],
          rounds: $rounds,
          verdict: $verdict[0].verdict, symptoms: $verdict[0].symptoms,
          evidence: {verdict: "stopped-retry/verdict.json", delivery: "stopped-retry/delivery.json",
                     symptoms: "results/symptoms.json"}}' \
        >"${artifact_dir}/results/stopped-retry-progress.json"
}
