#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# stopped-confirmations scenario: domain STOPs that deliver records on one node while the Kafka
# source that waits for their acknowledgements runs on another, judged by a strict verdict. The
# baseline path keeps its own traffic and exact ledger in its domain.
#
# The domain chaos_confirm installs fixtures/stopped-confirmations.plexus: a Kafka source that
# confirms a payload to its broker only once the payload's record was delivered, one relay, and an
# emitter that holds its records for an hour. The source and the relay run on one node, the emitter
# on another, and the cluster's leader keeps a node of its own. The link from the emitter's node to
# the source's node is slow: what is sent over it arrives 180 ms later. That is the way every
# acknowledgement takes. The leader reaches both nodes at full speed, so a stop learns that no node
# holds a record long before the source has heard that its records were delivered.
#
# Each round produces a burst while the domain is stopped, makes a START, waits until every record the
# source has not confirmed rests in the emitter, and makes a STOP, which publishes them. The stop owes
# the source the outcome of each of these records: once it has answered, the source's consumer group
# must have committed the topic to its end. A source that was stopped before it heard reads its
# records again after the next START, and the next STOP publishes them a second time.
#
# The verdict is strict (verify-stopped-confirmations.jq over verify-strict-delivery.sh): every STOP
# and START succeeds, every STOP answers that every message in motion finished, the source confirmed
# everything after each STOP, every record is delivered exactly once, no negative-outcome counter
# rises, and no error event is seen. A failing verdict names its symptoms in results/symptoms.json,
# which an expected failure (--expect-failure) matches.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"
# shellcheck source=events-observer.sh
source "${script_dir}/events-observer.sh"
# shellcheck source=link-degradation.sh
source "${script_dir}/link-degradation.sh"

stopped_confirmations_domain=chaos_confirm
stopped_confirmations_input_topic=chaos_confirm_input
stopped_confirmations_output_topic=chaos_confirm_output
stopped_confirmations_group=chaos_confirm
stopped_confirmations_ingestor=chaos_confirm_source
stopped_confirmations_relay=chaos_confirm_records
stopped_confirmations_emitter=chaos_confirm_publisher
# The load's name in the manifest and the artifacts.
stopped_confirmations_load=stopped-confirmations
stopped_confirmations_rounds=4
# The records of a round's burst. The source reads its next batch only once every record of the last
# one was delivered, and a batch takes at most 64. The bursts of all rounds fit into one together, so
# the source reads everything it has not confirmed at once, however much its last STOP left behind.
stopped_confirmations_burst=12
# External bounds, in seconds.
stopped_confirmations_rest_bound=90
stopped_confirmations_statement_bound=300
stopped_confirmations_position_bound=60
# Where each part runs, set by stopped_confirmations_choose_nodes.
stopped_confirmations_source_node=''
stopped_confirmations_emitter_node=''
stopped_confirmations_leader=''
# Whether a STOP or START was refused, which ends the rounds. The verdict judges what came before it.
stopped_confirmations_refused=false

stopped_confirmations_fail() {
    recovery_fail "$@"
}

stopped_confirmations_cli() {
    run_cli "${stopped_confirmations_domain}" "$1"
}

# Gives every node its part: the leader runs nothing of the domain, the first other node runs the
# source and its relay, and the last one the emitter.
stopped_confirmations_choose_nodes() {
    local case_dir="$1"
    cli_command 'SHOW CLUSTER STATUS;' >"${case_dir}/cluster-status.txt" 2>&1 \
        || stopped_confirmations_fail observation 'the cluster status could not be read'
    stopped_confirmations_leader="$(status_value "${case_dir}/cluster-status.txt" raft.current_leader)"
    local others=()
    local node
    for node in node-1 node-2 node-3; do
        [[ "${node}" == "${stopped_confirmations_leader}" ]] || others+=("${node}")
    done
    if ((${#others[@]} != 2)); then
        stopped_confirmations_fail observation "the cluster reports '${stopped_confirmations_leader}' as its leader"
        return 1
    fi
    stopped_confirmations_source_node="${others[0]}"
    stopped_confirmations_emitter_node="${others[1]}"
    jq -n --arg source "${stopped_confirmations_source_node}" \
        --arg emitter "${stopped_confirmations_emitter_node}" --arg leader "${stopped_confirmations_leader}" \
        '{source_node: $source, emitter_node: $emitter, leader: $leader}' >"${case_dir}/nodes.json"
}

# Moves the graph nodes NODES names onto NODE with one RELOCATE, whose answer CASE_DIR keeps as STEP.
stopped_confirmations_place() {
    local case_dir="$1"
    local step="$2"
    local node="$3"
    local nodes="$4"
    stopped_confirmations_cli "RELOCATE ${nodes} ONTO NODE ${node} IGNORE PREFERENCES;" \
        >"${case_dir}/${step}.txt" 2>&1 \
        || stopped_confirmations_fail product "the RELOCATE of ${nodes} was refused; see stopped-confirmations/${step}.txt"
}

# Requires the link from the emitter's node to the source's node to be slow now, by a ping that
# CASE_DIR/link keeps as WHEN.
stopped_confirmations_require_slow_link() {
    local link_dir="$1/link"
    local when="$2"
    local sender="nervix-${stopped_confirmations_emitter_node#node-}"
    local receiver="nervix-${stopped_confirmations_source_node#node-}"
    link_ping "${link_dir}/ping-${when}.txt" "${sender}" "${receiver}" delay
    "${script_dir}/verify-degraded-evidence.sh" effect delay "${link_dir}/ping-baseline.json" \
        "${link_dir}/ping-${when}.json" >"${link_dir}/effect-${when}.txt" 2>&1 \
        || stopped_confirmations_fail injection "the link from ${sender} to ${receiver} was not slow ${when} the stops"
}

# Slows the link on which acknowledgements travel, from the emitter's node to the source's node,
# until stopped_confirmations_heal_link, and proves on the link itself that it is slow.
stopped_confirmations_slow_link() {
    local case_dir="$1"
    local link_dir="${case_dir}/link"
    local sender="nervix-${stopped_confirmations_emitter_node#node-}"
    local receiver="nervix-${stopped_confirmations_source_node#node-}"
    mkdir -p "${link_dir}"
    link_ping "${link_dir}/ping-baseline.txt" "${sender}" "${receiver}" baseline
    link_degradation_start "${link_dir}" "${sender}" "${receiver}" delay "${project_name}-slow-link" \
        "${overall_timeout}"
    link_degradation_verify "${link_dir}" "${sender}" "${receiver}" delay
    stopped_confirmations_require_slow_link "${case_dir}" before
}

stopped_confirmations_heal_link() {
    local link_dir="$1/link"
    link_degradation_heal "${link_dir}" "nervix-${stopped_confirmations_emitter_node#node-}" \
        "nervix-${stopped_confirmations_source_node#node-}" "${link_degradation_injector_id}" \
        "${link_dir}/ping-baseline.json"
}

# Produces the burst of ROUND, whose records run on from those of the rounds before it.
stopped_confirmations_produce() {
    local round="$1"
    local fixture="${artifact_dir}/fixtures/stopped-confirmations-${round}.ndjson"
    jq -nc --arg run_id "${run_id}" --argjson first "$((round * stopped_confirmations_burst))" \
        --argjson count "${stopped_confirmations_burst}" \
        -f "${script_dir}/fixtures/generate-stopped-confirmations.jq" >"${fixture}"
    burst_load_produce "${stopped_confirmations_load}" "${stopped_confirmations_input_topic}" "${fixture}"
}

# Records how far the source's topic reaches and how far its consumer group committed it into FILE,
# with a null for a group that committed nothing.
stopped_confirmations_position() {
    local file="$1"
    local end committed
    end="$(topic_end_offset "${stopped_confirmations_input_topic}")" || return 1
    committed="$(burst_load_committed "${stopped_confirmations_group}" "${stopped_confirmations_input_topic}")" \
        || return 1
    jq -nc --argjson at_ms "$(epoch_ms)" --argjson end "${end}" --argjson committed "${committed}" \
        '{at_ms: $at_ms, end: $end, committed: (if $committed < 0 then null else $committed end)}' >"${file}"
}

# The messages FAMILY counts for the domain under every LABEL pair on NODE alone, by that node's
# metrics, which DIR/NODE keeps. No series counts as none.
stopped_confirmations_node_total() {
    local dir="$1/$2"
    local host="nervix-${2#node-}"
    local family="$3"
    shift 3
    mkdir -p "${dir}"
    capture_metrics "${host}" || return 1
    cp "${artifact_dir}/public/metrics-${host}.txt" "${dir}/metrics-${host}.txt"
    local total
    total="$(metric_series_total "${dir}" "${family}" "domain=\"${stopped_confirmations_domain}\"" "$@")" || return 1
    if [[ "${total}" == absent ]]; then
        total=0
    fi
    printf '%s\n' "${total}"
}

# True once every record the source has read and not confirmed rests in the emitter: the source's node
# has sent on every payload its topic holds, and the emitter's node holds as many records as the
# source still waits for, by the position in CASE_DIR/round-ROUND-before.json. Each node is asked for
# its own part, so this also proves that the source and the emitter run where the scenario put them.
stopped_confirmations_at_rest() {
    local case_dir="$1"
    local round="$2"
    local dir="${case_dir}/metrics-round-${round}"
    local sent buffered
    sent="$(stopped_confirmations_node_total "${dir}" "${stopped_confirmations_source_node}" nervix_messages_total \
        'target_kind="INGESTOR"' "target=\"${stopped_confirmations_ingestor}\"" 'direction="sent"')" || return 1
    buffered="$(stopped_confirmations_node_total "${dir}" "${stopped_confirmations_emitter_node}" \
        nervix_emitter_work_messages "emitter=\"${stopped_confirmations_emitter}\"" 'state="buffered"')" || return 1
    jq -c --argjson round "${round}" --argjson sent "${sent}" --argjson buffered "${buffered}" '
        (.end - (.committed // 0)) as $waiting
        | {round: $round, at_ms: (now * 1000 | floor), end, committed, waiting: $waiting, sent: $sent,
           buffered: $buffered, at_rest: ($sent >= .end and $buffered == $waiting)}
    ' "${case_dir}/round-${round}-before.json" >"${case_dir}/round-${round}-rest.json"
    cat "${case_dir}/round-${round}-rest.json" >>"${case_dir}/rest.ndjson"
    jq -e '.at_rest' "${case_dir}/round-${round}-rest.json" >/dev/null
}

# Makes the statement KIND, a STOP or a START, as statement NUMBER of the run through the packaged
# CLI, and appends its record to CASE_DIR/statements.ndjson: when it was requested and answered, its
# exit status, and whether its answer says that every message in motion finished. A statement that
# failed sets stopped_confirmations_refused.
stopped_confirmations_statement() {
    local case_dir="$1"
    local number="$2"
    local kind="$3"
    local answer="${case_dir}/statement-${number}.txt"
    local status=0
    local requested_ms answered_ms
    requested_ms="$(epoch_ms)"
    (
        local compose_call_timeout="${stopped_confirmations_statement_bound}"
        stopped_confirmations_cli "${kind};"
    ) >"${answer}" 2>&1 || status=$?
    answered_ms="$(epoch_ms)"
    local finished=false
    if grep -Fq 'every message in motion finished' "${answer}"; then
        finished=true
    fi
    jq -nc --argjson statement "${number}" --arg kind "${kind}" --argjson requested_ms "${requested_ms}" \
        --argjson answered_ms "${answered_ms}" --argjson exit_code "${status}" --argjson finished "${finished}" \
        '{statement: $statement, kind: $kind, requested_ms: $requested_ms, answered_ms: $answered_ms,
          duration_ms: ($answered_ms - $requested_ms), exit_code: $exit_code, finished: $finished}' \
        >>"${case_dir}/statements.ndjson"
    printf '%s answered in %sms with exit %s: %s\n' "${kind}" "$((answered_ms - requested_ms))" \
        "${status}" "$(tr '\n' ' ' <"${answer}")"
    if ((status != 0)); then
        stopped_confirmations_refused=true
    fi
}

# Records where the source stood once the STOP that is statement NUMBER had answered. The domain is
# stopped, so nothing commits any more and the position is final.
stopped_confirmations_stopped_at() {
    local case_dir="$1"
    local number="$2"
    local position="${case_dir}/statement-${number}-position.json"
    wait_for "the source's position after statement ${number}" "${stopped_confirmations_position_bound}" \
        stopped_confirmations_position "${position}" \
        || stopped_confirmations_fail controller "the source's position after statement ${number} could not be read"
    jq -c --argjson statement "${number}" '{statement: $statement} + .' "${position}" >>"${case_dir}/positions.ndjson"
    printf 'after the STOP: %s\n' "$(tail -n 1 "${case_dir}/positions.ndjson")"
}

# Runs ROUND: a burst waits in the topic of the stopped domain, a START brings it to rest in the
# emitter, and a STOP publishes it. The round ends at a statement that was refused.
stopped_confirmations_round() {
    local case_dir="$1"
    local round="$2"
    local start=$((2 * round + 1))
    local stop=$((2 * round + 2))
    phase "stopped confirmations: round ${round}, records at rest"
    failure_category=controller
    stopped_confirmations_produce "${round}" \
        || stopped_confirmations_fail controller "the burst of round ${round} was not produced"
    wait_for "the source's position before round ${round}" "${stopped_confirmations_position_bound}" \
        stopped_confirmations_position "${case_dir}/round-${round}-before.json" \
        || stopped_confirmations_fail controller "the source's position before round ${round} could not be read"
    failure_category=product
    stopped_confirmations_statement "${case_dir}" "${start}" START
    [[ "${stopped_confirmations_refused}" == false ]] || return 0
    wait_for "round ${round}: every unconfirmed record rests in the emitter" "${stopped_confirmations_rest_bound}" \
        stopped_confirmations_at_rest "${case_dir}" "${round}" \
        || stopped_confirmations_fail product "the records of round ${round} did not come to rest in the emitter; see stopped-confirmations/rest.ndjson"
    phase "stopped confirmations: round ${round}, STOP"
    stopped_confirmations_statement "${case_dir}" "${stop}" STOP
    [[ "${stopped_confirmations_refused}" == false ]] || return 0
    stopped_confirmations_stopped_at "${case_dir}" "${stop}"
}

# Reads the negative-outcome counters from every node's public metrics into CASE_DIR, as WHEN.
stopped_confirmations_counters() {
    local case_dir="$1"
    local when="$2"
    capture_all_metrics "${case_dir}/metrics-${when}" \
        || stopped_confirmations_fail controller "the metrics ${when} the run could not be read"
    "${script_dir}/negative-outcomes.sh" snapshot --domain "${stopped_confirmations_domain}" \
        --ingestor "${stopped_confirmations_ingestor}" --emitter "${stopped_confirmations_emitter}" \
        --output "${case_dir}/negative-outcomes-${when}.json" "${case_dir}/metrics-${when}"/metrics-*.txt \
        || stopped_confirmations_fail controller "the negative-outcome counters ${when} the run could not be read"
}

# Judges the run into CASE_DIR/verdict.json and records each symptom as a finding.
stopped_confirmations_verify() {
    local case_dir="$1"
    phase 'stopped confirmations: verdict'
    failure_category=observation
    burst_load_accepted "${stopped_confirmations_load}" "${stopped_confirmations_input_topic}" \
        "${case_dir}/accepted.ndjson" \
        || stopped_confirmations_fail observation 'the accepted-input ledger could not be read'
    local end
    end="$(topic_end_offset "${stopped_confirmations_output_topic}")" \
        || stopped_confirmations_fail observation 'the output boundary could not be read'
    if ((end > 0)); then
        kcat -q -b broker:9092 -C -t "${stopped_confirmations_output_topic}" -p 0 -o beginning -c "${end}" \
            >"${case_dir}/delivered.ndjson" 2>"${case_dir}/delivered.stderr" \
            || stopped_confirmations_fail observation 'the output ledger could not be read'
    else
        : >"${case_dir}/delivered.ndjson"
    fi
    [[ "$(wc -l <"${case_dir}/delivered.ndjson")" -eq "${end}" ]] \
        || stopped_confirmations_fail observation "the output ledger does not hold its ${end} records"
    local transcripts=()
    local host
    for host in "${node_hosts[@]}"; do
        transcripts+=(--events "${case_dir}/events-${host}.log")
    done
    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${case_dir}/delivered.ndjson" \
        --source "confirm=${case_dir}/accepted.ndjson" \
        --negative-outcomes "${case_dir}/negative-outcomes-before.json" "${case_dir}/negative-outcomes-after.json" \
        --events-window "${case_dir}/events-window.json" "${transcripts[@]}" \
        --result "${case_dir}/delivery.json" >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || stopped_confirmations_fail observation 'the strict delivery evidence cannot be judged; see stopped-confirmations/delivery.txt'
    jq -n --slurpfile delivery "${case_dir}/delivery.json" --slurpfile statements "${case_dir}/statements.ndjson" \
        --slurpfile positions "${case_dir}/positions.ndjson" \
        -f "${script_dir}/verify-stopped-confirmations.jq" >"${case_dir}/verdict.json" \
        || stopped_confirmations_fail observation 'could not judge the stopped-confirmations evidence'
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    failure_category=product
    local finding
    while IFS= read -r finding; do
        recovery_finding "${case_dir}" "${finding}; see stopped-confirmations/verdict.json"
    done < <(jq -r '.symptoms[] | "\(.name): " + ({statement, statements, sources, count} | with_entries(select(.value != null)) | tojson)' \
        "${case_dir}/verdict.json")
}

run_stopped_confirmations() {
    local case_dir="${artifact_dir}/stopped-confirmations"
    mkdir -p "${case_dir}"
    : >"${case_dir}/statements.ndjson"
    : >"${case_dir}/positions.ndjson"
    recovery_traffic_startup "${case_dir}"

    phase 'stopped confirmations: error-event observers'
    failure_category=controller
    events_observer_prepare "${case_dir}" \
        || stopped_confirmations_fail controller 'the error-event observers'"'"' quiet domain could not be created; see stopped-confirmations/observer-*.txt'
    events_observer_start "${case_dir}" \
        || stopped_confirmations_fail controller 'the error-event observers did not attach'

    phase 'stopped confirmations: install and place the graph'
    failure_category=product
    stopped_confirmations_choose_nodes "${case_dir}"
    cli_command "CREATE UNPACED DOMAIN ${stopped_confirmations_domain};" >"${case_dir}/create-domain.txt" 2>&1 \
        || stopped_confirmations_fail product "the domain ${stopped_confirmations_domain} could not be created; see stopped-confirmations/create-domain.txt"
    cp "${script_dir}/fixtures/stopped-confirmations.plexus" "${artifact_dir}/fixtures/stopped-confirmations.plexus"
    stopped_confirmations_cli "$(<"${artifact_dir}/fixtures/stopped-confirmations.plexus")" \
        >"${case_dir}/configure-plexus.txt" 2>&1 \
        || stopped_confirmations_fail product 'the stopped-confirmations graph could not be installed; see stopped-confirmations/configure-plexus.txt'
    stopped_confirmations_place "${case_dir}" place-source "${stopped_confirmations_source_node}" \
        "INGESTOR ${stopped_confirmations_ingestor}, RELAY ${stopped_confirmations_relay}"
    stopped_confirmations_place "${case_dir}" place-emitter "${stopped_confirmations_emitter_node}" \
        "EMITTER ${stopped_confirmations_emitter}"
    failure_category=controller
    stopped_confirmations_counters "${case_dir}" before

    phase 'stopped confirmations: slow the way back to the source'
    failure_category=injection
    stopped_confirmations_slow_link "${case_dir}"

    local round
    for ((round = 0; round < stopped_confirmations_rounds; round++)); do
        stopped_confirmations_round "${case_dir}" "${round}"
        [[ "${stopped_confirmations_refused}" == false ]] || break
    done

    phase 'stopped confirmations: the link heals'
    failure_category=injection
    stopped_confirmations_require_slow_link "${case_dir}" after
    stopped_confirmations_heal_link "${case_dir}"
    failure_category=controller
    stopped_confirmations_counters "${case_dir}" after
    events_observer_collect "${case_dir}" \
        || stopped_confirmations_fail controller 'the error-event observers'"'"' transcripts could not be read'
    check_support_containers

    stopped_confirmations_verify "${case_dir}"
    recovery_final_boundary
    jq -n --arg domain "${stopped_confirmations_domain}" --slurpfile nodes "${case_dir}/nodes.json" \
        --slurpfile statements "${case_dir}/statements.ndjson" \
        --slurpfile positions "${case_dir}/positions.ndjson" --slurpfile verdict "${case_dir}/verdict.json" \
        '{domain: $domain, nodes: $nodes[0],
          statements: [$statements[] | {statement, kind, duration_ms, exit_code, finished}],
          positions: [$positions[] | {statement, end, committed}],
          verdict: $verdict[0].verdict, symptoms: $verdict[0].symptoms,
          evidence: {verdict: "stopped-confirmations/verdict.json", delivery: "stopped-confirmations/delivery.json",
                     symptoms: "results/symptoms.json"}}' \
        >"${artifact_dir}/results/stopped-confirmations-progress.json"
}
