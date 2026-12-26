#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# stopped-timers scenario: domain STOPs while open windows behind a slow-flushing junction fall due
# between the stop's confirmation and the window server's teardown, judged by a strict result
# ledger.
#
# The domain chaos_stop_timers installs fixtures/stopped-timers.plexus. A Kafka source without
# acknowledgements feeds the window timer_window, which sends one result for every branch twelve
# seconds after the branch's readings arrived. Each payload holds the three readings of a branch of
# its own, so a burst opens every branch's window at once with all three readings. Behind the window
# sits a junction (timer_buffer) that holds rows for ten seconds before flushing them to the output
# relay and Kafka emitter.
#
# The cluster's leader runs the source, the input and output relays, and the emitter. One of the
# other two nodes runs the window, its output relay and the junction; the third node forms a fast
# Raft quorum with the leader. The directed link from the leader to the window's node is slowed by
# 180 ms with Pumba netem delay, so once the stop settles, the leader commits Stopped and ends the
# output relay right away while the window's node learns of Stopped roughly 180 ms later.
#
# After calibrating the duration of an idle STOP on the degraded cluster, the scenario runs eight
# rounds that sweep the STOP launch time around the predicted [Settle, Teardown] gap in 90 ms steps,
# starting from the center outward. When windows fall due in that gap without resting, they send
# their results into timer_buffer and save themselves empty; the teardown then cuts timer_buffer's
# batch and reports a cut, and START restores empty windows whose results never arrive.
#
# The verdict is strict (verify-stopped-timers.jq over verify-strict-delivery.sh): every STOP and
# START succeeds, every STOP answers that every message in motion finished, every expected window
# result arrives exactly once with every field intact, no negative-outcome counter rises, and no
# error event is seen. A run in which no window fell due during any round's STOP proves nothing
# about the defect and fails as an observation failure.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"
# shellcheck source=events-observer.sh
source "${script_dir}/events-observer.sh"
# shellcheck source=link-degradation.sh
source "${script_dir}/link-degradation.sh"

stopped_timers_domain=chaos_stop_timers
stopped_timers_input_topic=chaos_stop_timers_input
stopped_timers_totals_topic=chaos_stop_timers_totals
stopped_timers_ingestor=timer_readings
stopped_timers_window=timer_window
stopped_timers_emitter=timer_totals_out
stopped_timers_load=stopped-timers
# Branches per round (three readings each, unfolded by the ingestor's codec).
stopped_timers_payloads=12
# How long after its readings a window falls due, as fixtures/stopped-timers.plexus declares it.
stopped_timers_width_ms=12000
# Sweep offsets in milliseconds around the predicted center of the ~195 ms [Confirm, Stopped] gap,
# ordered from the center outward in 90 ms steps so the first rounds aim directly at the gap and the
# full sweep covers +-360 ms of stop-duration variance.
stopped_timers_offsets=(0 90 -90 180 -180 270 -270 360)
# Estimated share of an idle STOP's duration between the center of the [Confirm, Stopped] gap on
# the window's node and the CLI answer of STOP (half of the 180 ms leader->window hop plus teardown,
# stop-report commit and CLI exit, which measured ~33% of total STOP duration). Scaling with the
# calibrated STOP duration keeps the aim centered on faster and slower workers alike.
stopped_timers_gap_percent=33
# Estimated milliseconds between the broker timestamp of a burst and the window opening its branches.
stopped_timers_ingest_lead_ms=30
# External bounds, in seconds.
stopped_timers_ready_bound=60
stopped_timers_statement_bound=300
stopped_timers_settle_bound=40
# Where each part runs, set by stopped_timers_choose_nodes.
stopped_timers_leader=''
stopped_timers_window_node=''
stopped_timers_quorum_node=''
# Calibrated duration of an idle STOP with the degraded link in place, in milliseconds.
stopped_timers_baseline_stop_ms=0
# Statement sequence number and whether any STOP or START failed.
stopped_timers_statement_number=0
stopped_timers_refused=false

stopped_timers_fail() {
    recovery_fail "$@"
}

stopped_timers_cli() {
    run_cli "${stopped_timers_domain}" "$1"
}

# Assigns each node its role: the leader runs the source, the input and output relays, and the
# emitter; the first other node runs the window, its output relay and the slow-flushing junction;
# the last node forms a fast Raft quorum with the leader.
stopped_timers_choose_nodes() {
    local case_dir="$1"
    cli_command 'SHOW CLUSTER STATUS;' >"${case_dir}/cluster-status.txt" 2>&1 \
        || stopped_timers_fail observation 'the cluster status could not be read'
    stopped_timers_leader="$(status_value "${case_dir}/cluster-status.txt" raft.current_leader)"
    local others=()
    local node
    for node in node-1 node-2 node-3; do
        [[ "${node}" == "${stopped_timers_leader}" ]] || others+=("${node}")
    done
    if ((${#others[@]} != 2)); then
        stopped_timers_fail observation "the cluster reports '${stopped_timers_leader}' as its leader"
        return 1
    fi
    stopped_timers_window_node="${others[0]}"
    stopped_timers_quorum_node="${others[1]}"
    jq -n --arg leader "${stopped_timers_leader}" --arg window_node "${stopped_timers_window_node}" \
        --arg quorum_node "${stopped_timers_quorum_node}" \
        '{leader: $leader, window_node: $window_node, quorum_node: $quorum_node}' >"${case_dir}/nodes.json"
}

# Places the graph nodes NODES names on NODE with one RELOCATE, whose answer CASE_DIR keeps as STEP.
stopped_timers_place() {
    local case_dir="$1"
    local step="$2"
    local node="$3"
    local nodes="$4"
    stopped_timers_cli "RELOCATE ${nodes} ONTO NODE ${node} IGNORE PREFERENCES;" \
        >"${case_dir}/${step}.txt" 2>&1 \
        || stopped_timers_fail product "the RELOCATE of ${nodes} was refused; see stopped-timers/${step}.txt"
}

# Requires the link from the leader to the window's node to be slow now, by a ping that
# CASE_DIR/link keeps as WHEN.
stopped_timers_require_slow_link() {
    local link_dir="$1/link"
    local when="$2"
    local sender="nervix-${stopped_timers_leader#node-}"
    local receiver="nervix-${stopped_timers_window_node#node-}"
    link_ping "${link_dir}/ping-${when}.txt" "${sender}" "${receiver}" delay
    "${script_dir}/verify-degraded-evidence.sh" effect delay "${link_dir}/ping-baseline.json" \
        "${link_dir}/ping-${when}.json" >"${link_dir}/effect-${when}.txt" 2>&1 \
        || stopped_timers_fail injection "the link from ${sender} to ${receiver} was not slow ${when} the stops"
}

# Slows the link from the leader to the window's node until stopped_timers_heal_link, so Stopped
# reaches the window's node ~180 ms after the leader already committed it and ended the output relay.
stopped_timers_slow_link() {
    local case_dir="$1"
    local link_dir="${case_dir}/link"
    local sender="nervix-${stopped_timers_leader#node-}"
    local receiver="nervix-${stopped_timers_window_node#node-}"
    mkdir -p "${link_dir}"
    link_ping "${link_dir}/ping-baseline.txt" "${sender}" "${receiver}" baseline
    link_degradation_start "${link_dir}" "${sender}" "${receiver}" delay "${project_name}-slow-link" \
        "${overall_timeout}"
    link_degradation_verify "${link_dir}" "${sender}" "${receiver}" delay
    stopped_timers_require_slow_link "${case_dir}" before
}

stopped_timers_heal_link() {
    local link_dir="$1/link"
    link_degradation_heal "${link_dir}" "nervix-${stopped_timers_leader#node-}" \
        "nervix-${stopped_timers_window_node#node-}" "${link_degradation_injector_id}" \
        "${link_dir}/ping-baseline.json"
}

# True when a STOP answer file reports that every message in motion finished with no cut clause.
stopped_timers_answer_finished() {
    local answer="$1"
    grep -Fxq "stopped domain '${stopped_timers_domain}': every message in motion finished" "${answer}"
}

# Executes KIND (STOP or START) through the packaged CLI, appends its record to
# CASE_DIR/statements.ndjson, and stores its duration in stopped_timers_last_duration_ms.
# ROUND is null for calibration statements and the zero-based round number for round statements.
stopped_timers_last_duration_ms=0
stopped_timers_statement() {
    local case_dir="$1"
    local round_json="$2"
    local kind="$3"
    stopped_timers_statement_number=$((stopped_timers_statement_number + 1))
    local number="${stopped_timers_statement_number}"
    local answer="${case_dir}/statement-${number}.txt"
    local status=0
    local requested_ms answered_ms duration_ms
    requested_ms="$(epoch_ms)"
    (
        # shellcheck disable=SC2034
        local compose_call_timeout="${stopped_timers_statement_bound}"
        stopped_timers_cli "${kind};"
    ) >"${answer}" 2>&1 || status=$?
    answered_ms="$(epoch_ms)"
    duration_ms=$((answered_ms - requested_ms))
    stopped_timers_last_duration_ms="${duration_ms}"
    local finished=false
    if stopped_timers_answer_finished "${answer}"; then
        finished=true
    fi
    jq -nc --argjson statement "${number}" --argjson round "${round_json}" --arg kind "${kind}" \
        --argjson requested_ms "${requested_ms}" --argjson answered_ms "${answered_ms}" \
        --argjson duration_ms "${duration_ms}" --argjson exit_code "${status}" \
        --argjson finished "${finished}" \
        '{statement: $statement, round: $round, kind: $kind, requested_ms: $requested_ms,
          answered_ms: $answered_ms, duration_ms: $duration_ms, exit_code: $exit_code,
          finished: $finished}' >>"${case_dir}/statements.ndjson"
    printf '%s (round=%s) answered in %sms with exit %s: %s\n' "${kind}" "${round_json}" \
        "${duration_ms}" "${status}" "$(tr '\n' ' ' <"${answer}")"
    if ((status != 0)); then
        stopped_timers_refused=true
    fi
}

# True once the Kafka ingestor reports ready so a produced burst is read immediately.
stopped_timers_ingestor_ready() {
    local case_dir="$1"
    local out="${case_dir}/ingestor-ready.txt"
    stopped_timers_cli "DESCRIBE INGESTOR ${stopped_timers_ingestor};" >"${out}" 2>&1 || return 1
    grep -Fq 'ready: true' "${out}"
}

# The messages received by timer_window on the window's own node, or 0 before its first reading.
stopped_timers_window_received() {
    local dir="$1"
    local host="nervix-${stopped_timers_window_node#node-}"
    mkdir -p "${dir}"
    capture_metrics "${host}" || return 1
    cp "${artifact_dir}/public/metrics-${host}.txt" "${dir}/metrics-${host}.txt"
    local total
    total="$(metric_series_total "${dir}" nervix_messages_total "domain=\"${stopped_timers_domain}\"" \
        'target_kind="WINDOW_PROCESSOR"' "target=\"${stopped_timers_window}\"" 'direction="received"')" || return 1
    if [[ "${total}" == absent ]]; then
        total=0
    fi
    printf '%s\n' "${total}"
}

# True once timer_window on the window's node has received at least TARGET readings.
stopped_timers_window_at() {
    local dir="$1"
    local target="$2"
    local received
    received="$(stopped_timers_window_received "${dir}")" || return 1
    ((received >= target))
}

# Target epoch millisecond for launching a round's STOP, given the broker timestamp of the round's
# burst, the calibrated idle STOP duration and the round's sweep offset.
stopped_timers_target_stop_ms() {
    local broker_ms="$1"
    local baseline_stop_ms="$2"
    local offset_ms="$3"
    local gap_before_answer_ms=$((baseline_stop_ms * stopped_timers_gap_percent / 100))
    printf '%d\n' "$((broker_ms + stopped_timers_width_ms + stopped_timers_ingest_lead_ms - baseline_stop_ms + gap_before_answer_ms + offset_ms))"
}

# Sleeps until TARGET_MS on epoch_ms, doing nothing when TARGET_MS is already in the past.
stopped_timers_sleep_until_ms() {
    local target_ms="$1"
    local now_ms remaining_ms delay
    now_ms="$(epoch_ms)"
    remaining_ms=$((target_ms - now_ms))
    if ((remaining_ms <= 0)); then
        return 0
    fi
    delay="$(awk -v ms="${remaining_ms}" 'BEGIN { printf "%.3f\n", ms / 1000.0 }')"
    sleep "${delay}"
}

# True once the EXPECTED results have left and no other one followed for three observations in a row.
stopped_timers_settled_ends=()
stopped_timers_settled() {
    local case_dir="$1"
    local expected="$2"
    local end
    end="$(topic_end_offset "${stopped_timers_totals_topic}")" || return 1
    jq -nc --argjson at_ms "$(epoch_ms)" --argjson results "${end}" --argjson expected "${expected}" \
        '{at_ms: $at_ms, results: $results, expected: $expected}' >>"${case_dir}/settle.ndjson"
    stopped_timers_settled_ends+=("${end}")
    local count="${#stopped_timers_settled_ends[@]}"
    if ((end >= expected && count >= 3)) \
        && ((stopped_timers_settled_ends[count - 1] == stopped_timers_settled_ends[count - 2])) \
        && ((stopped_timers_settled_ends[count - 1] == stopped_timers_settled_ends[count - 3])); then
        return 0
    fi
    sleep 1
    return 1
}

# Waits until every result of the first ROUNDS rounds has left. Returns nonzero when some never do.
stopped_timers_settle() {
    local case_dir="$1"
    local rounds="$2"
    stopped_timers_settled_ends=()
    wait_for "every result of ${rounds} rounds" "${stopped_timers_settle_bound}" \
        stopped_timers_settled "${case_dir}" $((rounds * stopped_timers_payloads))
}

# Calibrates the duration of an idle STOP under the degraded link so the round sweep aims accurately
# at the [Confirm, Stopped] gap on any worker speed or build mode. A first warm-up STOP/START clears
# cold-start overhead; the second idle STOP sets the baseline duration.
stopped_timers_calibrate() {
    local case_dir="$1"
    phase 'stopped timers: calibrate idle STOP'
    failure_category=product
    local pass
    for pass in 1 2; do
        wait_for "ingestor ${stopped_timers_ingestor} ready before calibration ${pass}" "${stopped_timers_ready_bound}" \
            stopped_timers_ingestor_ready "${case_dir}" \
            || stopped_timers_fail product "the ingestor did not become ready before calibration ${pass}"
        stopped_timers_statement "${case_dir}" null STOP
        [[ "${stopped_timers_refused}" == false ]] || return 0
        stopped_timers_baseline_stop_ms="${stopped_timers_last_duration_ms}"
        stopped_timers_statement "${case_dir}" null START
        [[ "${stopped_timers_refused}" == false ]] || return 0
    done
    jq -n --argjson baseline_stop_ms "${stopped_timers_baseline_stop_ms}" \
        '{baseline_stop_ms: $baseline_stop_ms}' >"${case_dir}/calibration.json"
}

# Runs ROUND: ensures the source is ready, produces one burst opening stopped_timers_payloads
# windows at once, waits until timer_window on the window's node has received all readings, sleeps
# until the round's sweep target time, runs STOP and START, and records timing metadata.
stopped_timers_round() {
    local case_dir="$1"
    local round="$2"
    local offset_ms="${stopped_timers_offsets[${round}]}"
    phase "stopped timers: round ${round} (offset ${offset_ms}ms)"
    failure_category=product
    wait_for "round ${round}: ingestor ${stopped_timers_ingestor} ready" "${stopped_timers_ready_bound}" \
        stopped_timers_ingestor_ready "${case_dir}" \
        || stopped_timers_fail product "the ingestor did not become ready before round ${round}"

    local received_before
    received_before="$(stopped_timers_window_received "${case_dir}/metrics-round-${round}-before")" \
        || stopped_timers_fail observation "could not read timer_window received count before round ${round}"
    local target_received=$((received_before + stopped_timers_payloads * 3))

    failure_category=controller
    local offset_before
    offset_before="$(topic_end_offset "${stopped_timers_input_topic}")" \
        || stopped_timers_fail observation "could not read input topic offset before round ${round}"
    local fixture="${artifact_dir}/fixtures/stopped-timers-${round}.ndjson"
    jq -nc --arg run_id "${run_id}" --argjson round "${round}" --argjson payloads "${stopped_timers_payloads}" \
        -f "${script_dir}/fixtures/generate-stopped-timers.jq" >"${fixture}"
    burst_load_produce "${stopped_timers_load}" "${stopped_timers_input_topic}" "${fixture}" \
        || stopped_timers_fail controller "the burst of round ${round} was not produced"

    local broker_ms
    broker_ms="$(kcat -q -b broker:9092 -C -t "${stopped_timers_input_topic}" -p 0 \
        -o "$((offset_before + stopped_timers_payloads - 1))" -c 1 -f '%T\n' \
        2>"${case_dir}/round-${round}-broker-ts.stderr")" \
        || stopped_timers_fail observation "could not read broker timestamp for round ${round}"
    [[ "${broker_ms}" =~ ^[0-9]+$ ]] \
        || stopped_timers_fail observation "invalid broker timestamp '${broker_ms}' for round ${round}"

    failure_category=product
    wait_for "round ${round}: readings in timer_window" "${stopped_timers_ready_bound}" \
        stopped_timers_window_at "${case_dir}/metrics-round-${round}-open" "${target_received}" \
        || stopped_timers_fail product "round ${round} readings did not reach timer_window on ${stopped_timers_window_node}"

    local target_stop_ms
    target_stop_ms="$(stopped_timers_target_stop_ms "${broker_ms}" "${stopped_timers_baseline_stop_ms}" "${offset_ms}")"
    jq -nc --argjson round "${round}" --argjson offset_ms "${offset_ms}" \
        --argjson broker_ms "${broker_ms}" --argjson target_stop_ms "${target_stop_ms}" \
        --argjson baseline_stop_ms "${stopped_timers_baseline_stop_ms}" \
        '{round: $round, offset_ms: $offset_ms, broker_ms: $broker_ms,
          target_stop_ms: $target_stop_ms, baseline_stop_ms: $baseline_stop_ms}' \
        >>"${case_dir}/schedule.ndjson"
    stopped_timers_sleep_until_ms "${target_stop_ms}"

    stopped_timers_statement "${case_dir}" "${round}" STOP
    [[ "${stopped_timers_refused}" == false ]] || return 0
    stopped_timers_statement "${case_dir}" "${round}" START
}

# Reads the negative-outcome counters from every node's public metrics into CASE_DIR, as WHEN.
stopped_timers_counters() {
    local case_dir="$1"
    local when="$2"
    capture_all_metrics "${case_dir}/metrics-${when}" \
        || stopped_timers_fail controller "the metrics ${when} the run could not be read"
    "${script_dir}/negative-outcomes.sh" snapshot --domain "${stopped_timers_domain}" \
        --ingestor "${stopped_timers_ingestor}" --emitter "${stopped_timers_emitter}" \
        --output "${case_dir}/negative-outcomes-${when}.json" "${case_dir}/metrics-${when}"/metrics-*.txt \
        || stopped_timers_fail controller "the negative-outcome counters ${when} the run could not be read"
}

# Counts the windows that fell due during each round's STOP into CASE_DIR/due.json, and fails a run
# in which no window fell due during any STOP: its ledger would prove nothing about the defect.
stopped_timers_require_due() {
    local case_dir="$1"
    local payloads
    payloads="$(wc -l <"${artifact_dir}/traffic/${stopped_timers_load}-payloads.ndjson")"
    kcat -q -b broker:9092 -C -t "${stopped_timers_input_topic}" -p 0 -o beginning -c "${payloads}" -f '%T\n' \
        >"${case_dir}/arrivals.txt" 2>"${case_dir}/arrivals.stderr" \
        || stopped_timers_fail observation 'the arrival times of the readings could not be read'
    jq -n --slurpfile arrivals "${case_dir}/arrivals.txt" --slurpfile statements "${case_dir}/statements.ndjson" \
        --argjson width_ms "${stopped_timers_width_ms}" \
        -f "${script_dir}/stopped-timers-due.jq" >"${case_dir}/due.json" \
        || stopped_timers_fail observation 'the windows that fell due during the stops could not be counted'
    jq -e 'length > 0 and (map(.due) | add // 0) > 0' "${case_dir}/due.json" >/dev/null \
        || stopped_timers_fail observation 'no window fell due during any STOP; see stopped-timers/due.json'
}

# Judges the run into CASE_DIR/verdict.json and records each symptom as a finding.
stopped_timers_verify() {
    local case_dir="$1"
    phase 'stopped timers: verdict'
    failure_category=observation
    burst_load_accepted "${stopped_timers_load}" "${stopped_timers_input_topic}" "${case_dir}/accepted.ndjson" \
        || stopped_timers_fail observation 'the accepted-input ledger could not be read'
    stopped_timers_require_due "${case_dir}"
    jq -sc -f "${script_dir}/window-readings-expected.jq" "${case_dir}/accepted.ndjson" \
        >"${case_dir}/expected.ndjson"
    local end
    end="$(topic_end_offset "${stopped_timers_totals_topic}")" \
        || stopped_timers_fail observation 'the boundary of the results could not be read'
    if ((end > 0)); then
        kcat -q -b broker:9092 -C -t "${stopped_timers_totals_topic}" -p 0 -o beginning -c "${end}" \
            >"${case_dir}/totals.ndjson" 2>"${case_dir}/totals.stderr" \
            || stopped_timers_fail observation 'the ledger of the results could not be read'
    else
        : >"${case_dir}/totals.ndjson"
    fi
    [[ "$(wc -l <"${case_dir}/totals.ndjson")" -eq "${end}" ]] \
        || stopped_timers_fail observation "the ledger of the results does not hold its ${end} results"
    local transcripts=()
    local host
    for host in "${node_hosts[@]}"; do
        transcripts+=(--events "${case_dir}/events-${host}.log")
    done
    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${case_dir}/totals.ndjson" \
        --source "results=${case_dir}/expected.ndjson" \
        --negative-outcomes "${case_dir}/negative-outcomes-before.json" "${case_dir}/negative-outcomes-after.json" \
        --events-window "${case_dir}/events-window.json" "${transcripts[@]}" \
        --result "${case_dir}/delivery.json" >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || stopped_timers_fail observation 'the strict delivery evidence cannot be judged; see stopped-timers/delivery.txt'
    jq -n --slurpfile delivery "${case_dir}/delivery.json" --slurpfile statements "${case_dir}/statements.ndjson" \
        -f "${script_dir}/verify-stopped-timers.jq" >"${case_dir}/verdict.json" \
        || stopped_timers_fail observation 'could not judge the stopped-timers evidence'
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    failure_category=product
    local finding
    while IFS= read -r finding; do
        recovery_finding "${case_dir}" "${finding}; see stopped-timers/verdict.json"
    done < <(jq -r '.symptoms[] | "\(.name): " + ({statement, sources, count} | with_entries(select(.value != null)) | tojson)' \
        "${case_dir}/verdict.json")
}

run_stopped_timers() {
    local case_dir="${artifact_dir}/stopped-timers"
    mkdir -p "${case_dir}"
    : >"${case_dir}/statements.ndjson"
    : >"${case_dir}/schedule.ndjson"
    stopped_timers_statement_number=0
    stopped_timers_refused=false
    recovery_traffic_startup "${case_dir}"

    phase 'stopped timers: error-event observers'
    failure_category=controller
    events_observer_prepare "${case_dir}" \
        || stopped_timers_fail controller 'the error-event observers'"'"' quiet domain could not be created; see stopped-timers/observer-*.txt'
    events_observer_start "${case_dir}" \
        || stopped_timers_fail controller 'the error-event observers did not attach'

    phase 'stopped timers: install and place the graph'
    failure_category=product
    stopped_timers_choose_nodes "${case_dir}"
    cli_command "CREATE UNPACED DOMAIN ${stopped_timers_domain};" >"${case_dir}/create-domain.txt" 2>&1 \
        || stopped_timers_fail product "the domain ${stopped_timers_domain} could not be created; see stopped-timers/create-domain.txt"
    cp "${script_dir}/fixtures/stopped-timers.plexus" "${artifact_dir}/fixtures/stopped-timers.plexus"
    stopped_timers_cli "$(<"${artifact_dir}/fixtures/stopped-timers.plexus")" \
        >"${case_dir}/configure-plexus.txt" 2>&1 \
        || stopped_timers_fail product 'the stopped-timers graph could not be installed; see stopped-timers/configure-plexus.txt'
    stopped_timers_place "${case_dir}" place-ends "${stopped_timers_leader}" \
        "INGESTOR ${stopped_timers_ingestor}, RELAY timer_input, RELAY timer_totals, EMITTER ${stopped_timers_emitter}"
    stopped_timers_place "${case_dir}" place-window "${stopped_timers_window_node}" \
        "WINDOW PROCESSOR ${stopped_timers_window}, RELAY timer_window_out, JUNCTION timer_buffer"
    stopped_timers_cli 'START;' >"${case_dir}/start.txt" 2>&1 \
        || stopped_timers_fail product 'the initial START was refused; see stopped-timers/start.txt'
    failure_category=controller
    stopped_timers_counters "${case_dir}" before

    phase 'stopped timers: slow the way from leader to window node'
    failure_category=injection
    stopped_timers_slow_link "${case_dir}"

    stopped_timers_calibrate "${case_dir}"

    local round
    local round_count="${#stopped_timers_offsets[@]}"
    if [[ "${stopped_timers_refused}" == false ]]; then
        for ((round = 0; round < round_count; round++)); do
            stopped_timers_round "${case_dir}" "${round}"
            [[ "${stopped_timers_refused}" == false ]] || break
            # A round whose results never all arrive after START is the last one. The verdict names
            # what was cut and what is missing.
            stopped_timers_settle "${case_dir}" $((round + 1)) || break
        done
    fi

    phase 'stopped timers: the link heals'
    failure_category=injection
    stopped_timers_require_slow_link "${case_dir}" after
    stopped_timers_heal_link "${case_dir}"
    failure_category=controller
    stopped_timers_counters "${case_dir}" after
    events_observer_collect "${case_dir}" \
        || stopped_timers_fail controller 'the error-event observers'"'"' transcripts could not be read'
    check_support_containers

    stopped_timers_verify "${case_dir}"
    recovery_final_boundary
    jq -n --arg domain "${stopped_timers_domain}" --slurpfile nodes "${case_dir}/nodes.json" \
        --slurpfile statements "${case_dir}/statements.ndjson" --slurpfile due "${case_dir}/due.json" \
        --slurpfile verdict "${case_dir}/verdict.json" \
        '{domain: $domain, nodes: $nodes[0],
          statements: [$statements[] | {statement, round, kind, duration_ms, exit_code, finished}],
          due: $due[0], verdict: $verdict[0].verdict, symptoms: $verdict[0].symptoms,
          evidence: {verdict: "stopped-timers/verdict.json", delivery: "stopped-timers/delivery.json",
                     due: "stopped-timers/due.json", symptoms: "results/symptoms.json"}}' \
        >"${artifact_dir}/results/stopped-timers-progress.json"
}
