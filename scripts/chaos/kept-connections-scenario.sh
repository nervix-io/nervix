#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# kept-connections scenario: WebSocket clients of a domain while statements pause it and drop some of
# its ingestors, judged by what became of every connection and frame and by a strict delivery ledger.
#
# The domain chaos_kept installs fixtures/kept-connections.plexus: a WEBSOCKETS ENDPOINT whose
# ingestors answer every frame, MODE ACK with ON QUIESCE BUFFER … RESPOND AFTER RESUME, and one whose
# ingestor answers none, MODE NO ACK with ON QUIESCE BUFFER … RESPOND IMMEDIATE. Both feed a relay
# parametrized by branch and an emitter that delivers every record in order. Six more ingestors take
# every frame of the answering endpoint and answer it too. endpoint-client.py keeps two connections to
# every node open, one to each endpoint, opens a third one there again and again, and sends every
# record once. Meanwhile the run makes thirty statements, one at a time, with a second between them.
# Most change the parametrizer's MAX BRANCHES, which pauses the domain while its execution is rebuilt:
# the rebuild stops every endpoint ingestor and starts it again once the domain resumes. Every fifth
# statement drops one of the six extra ingestors, by itself or in one transaction with such a change.
#
# The clients must not notice. The verdict (verify-kept-connections.jq) requires every connection to
# last until its client closes it, every upgrade to be accepted, every frame to be answered
# `completed`, and every record to arrive exactly once, each connection's in the order it sent them.
# A failing verdict names its symptoms in results/symptoms.json, which an expected failure
# (--expect-failure) matches.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=endpoint-statements.sh
source "${script_dir}/endpoint-statements.sh"

kept_connections_domain=chaos_kept
kept_connections_parametrizer=chaos_kept_branch
kept_connections_ingestor=chaos_kept_answered_source
kept_connections_extra_ingestor=chaos_kept_extra
kept_connections_output_topic=chaos_kept_output
# The statements, one after another, and which of them drop an extra ingestor: every fifth one, by
# itself and in a transaction that also pauses the domain in turn. The graph has one for each.
kept_connections_statements=30
kept_connections_drop_every=5
# The records the client may send: it stops on the controller's word long before its input ends.
kept_connections_records=60000
# The frames the endpoints must have taken from each kind of worker on every node before the first
# statement.
kept_connections_warmup_frames=10
# How long the domain runs between two statements and after the last one, while the frames go on.
kept_connections_gap_seconds=1
kept_connections_tail_seconds=3
# External bounds, in seconds. The client waits up to 150 s for one answer, as long as the ingestors
# may take for it, so it may need that long to end.
kept_connections_warmup_bound=60
kept_connections_statement_bound=120
kept_connections_client_bound=180
kept_connections_settle_bound=180

kept_connections_fail() {
    recovery_fail "$@"
}

kept_connections_cli() {
    run_cli "${kept_connections_domain}" "$1"
}

# Statement NUMBER. Each change of MAX BRANCHES sets a value no other statement does, so each one
# changes the parametrizer.
kept_connections_statement() {
    local number="$1"
    local change drop
    change="ALTER PARAMETRIZER ${kept_connections_parametrizer} SET MAX BRANCHES $((1024 + number));"
    drop="DROP INGESTOR ${kept_connections_extra_ingestor}_$((number / kept_connections_drop_every));"
    if ((number % kept_connections_drop_every != 0)); then
        printf '%s\n' "${change}"
    elif ((number % (2 * kept_connections_drop_every) != 0)); then
        printf '%s\n' "${drop}"
    else
        printf 'BEGIN; %s %s COMMIT;\n' "${drop}" "${change}"
    fi
}

# The client's ledger, as the runner last read it from the client's log.
kept_connections_ledger() {
    printf '%s\n' "${artifact_dir}/kept-connections/ledger.ndjson"
}

# True once every kind of worker had WARMUP frames taken on every node.
kept_connections_warmed_up() {
    local ledger
    ledger="$(kept_connections_ledger)"
    endpoint_statement_read_ledger kept-connections-load "${ledger}" || return 1
    [[ -s "${ledger}" ]] || return 1
    jq -e -s --argjson frames "${kept_connections_warmup_frames}" --argjson targets "${#node_hosts[@]}" '
        [.[] | select(.kind == "frame" and (.mode == "streamed" or .outcome == "completed"))]
        | group_by([.mode, .target])
        | length == 3 * $targets and all(.[]; length >= $frames)
    ' "${ledger}" >/dev/null
}

# Summarizes what became of every connection and frame into CASE_DIR/frames.json.
kept_connections_frames() {
    local case_dir="$1"
    jq -s --slurpfile statements "${case_dir}/statements.ndjson" \
        -f "${script_dir}/kept-connections-frames.jq" "$(kept_connections_ledger)" >"${case_dir}/frames.json"
}

# Every committed change of MAX BRANCHES must have paused the domain, every statement must have met
# frames of every kind of worker, every committed drop must have met a connection that was open before
# it and that its client went on with or the endpoint ended, and the rebuilds must have stopped the
# endpoint's ingestor, or the run did not exercise what it is for.
kept_connections_exercised() {
    local case_dir="$1"
    jq -e -s 'length > 0 and any(.[]; .exit_code == 0)
              and all(.[] | select(.exit_code == 0 and (.text | contains("ALTER PARAMETRIZER"))); .domain_pause)' \
        "${case_dir}/statements.ndjson" >/dev/null || return 1
    jq -e '.statements_without_frames == [] and .drops_without_connections == []' "${case_dir}/frames.json" >/dev/null \
        || return 1
    jq -e '.ingestor_stops > 0' "${case_dir}/restarts.json" >/dev/null
}

# Judges the run into CASE_DIR/verdict.json and records each symptom as a finding.
kept_connections_verify() {
    local case_dir="$1"
    phase 'kept connections: verdict'
    failure_category=controller
    kept_connections_frames "${case_dir}" \
        || kept_connections_fail controller 'what became of the frames could not be read from the client ledger'
    failure_category=injection
    kept_connections_exercised "${case_dir}" \
        || kept_connections_fail injection 'a change did not pause the domain, a statement met no frame, a drop met no open connection, or no rebuild stopped the endpoint ingestor; see kept-connections/statements.ndjson, frames.json and restarts.json'

    failure_category=observation
    local end
    end="$(topic_end_offset "${kept_connections_output_topic}")" \
        || kept_connections_fail observation 'the output boundary could not be read'
    if ((end > 0)); then
        kcat -q -b broker:9092 -C -t "${kept_connections_output_topic}" -p 0 -o beginning -c "${end}" \
            >"${case_dir}/delivered.ndjson" 2>"${case_dir}/delivered.stderr" \
            || kept_connections_fail observation 'the output ledger could not be read'
    else
        : >"${case_dir}/delivered.ndjson"
    fi
    [[ "$(wc -l <"${case_dir}/delivered.ndjson")" -eq "${end}" ]] \
        || kept_connections_fail observation "the output ledger does not hold its ${end} records"
    # The records the endpoints took. One that ended otherwise may or may not have arrived, which its
    # own symptom judges: when it arrived, it must have arrived once and unchanged like any other.
    jq -nc --slurpfile frames "${case_dir}/frames.json" --slurpfile delivered "${case_dir}/delivered.ndjson" '
        def keyed: map({key: tostring, value: true}) | from_entries;
        ($frames[0].taken | keyed) as $taken
        | ($frames[0] | [.failed[].sequence] + .unanswered + .uncertain | keyed) as $untaken
        | ($delivered | map(.sequence) | keyed) as $arrived
        | inputs | (.sequence | tostring) as $sequence
        | select($taken[$sequence] or ($untaken[$sequence] and $arrived[$sequence]))
    ' "${artifact_dir}/endpoints/kept-input.ndjson" >"${case_dir}/accepted.ndjson" \
        || kept_connections_fail observation 'the accepted-input ledger could not be written'
    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${case_dir}/delivered.ndjson" \
        --result "${case_dir}/delivery.json" --source "frames=${case_dir}/accepted.ndjson" \
        >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || kept_connections_fail observation 'the strict delivery evidence cannot be judged; see kept-connections/delivery.txt'
    jq -n --slurpfile delivery "${case_dir}/delivery.json" --slurpfile frames "${case_dir}/frames.json" \
        --slurpfile delivered "${case_dir}/delivered.ndjson" --slurpfile statements "${case_dir}/statements.ndjson" \
        -f "${script_dir}/verify-kept-connections.jq" >"${case_dir}/verdict.json" \
        || kept_connections_fail observation 'could not judge the kept-connections evidence'
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    failure_category=product
    local finding
    while IFS= read -r finding; do
        recovery_finding "${case_dir}" "${finding}; see kept-connections/verdict.json"
    done < <(jq -r '.symptoms[] | "\(.name): " + ({statement, count, codes, statuses, sources} | with_entries(select(.value != null)) | tojson)' \
        "${case_dir}/verdict.json")
    if [[ "$(jq -r '.verdict' "${case_dir}/verdict.json")" == pass && "${kept_connections_settled_within_bound}" != true ]]; then
        kept_connections_fail observation "the output did not settle within ${kept_connections_settle_bound}s after the frames ended; see kept-connections/settle.ndjson"
    fi
}

run_kept_connections() {
    local case_dir="${artifact_dir}/kept-connections"
    mkdir -p "${case_dir}" "${artifact_dir}/endpoints/control"
    recovery_traffic_startup "${case_dir}"
    kept_connections_settled_within_bound=false
    local since
    since="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    : >"${case_dir}/statements.ndjson"

    phase 'kept connections: install the graph'
    failure_category=product
    cli_command "CREATE UNPACED DOMAIN ${kept_connections_domain};" >"${case_dir}/create-domain.txt" 2>&1 \
        || kept_connections_fail product "the domain ${kept_connections_domain} could not be created; see kept-connections/create-domain.txt"
    cp "${script_dir}/fixtures/kept-connections.plexus" "${artifact_dir}/fixtures/kept-connections.plexus"
    kept_connections_cli "$(<"${artifact_dir}/fixtures/kept-connections.plexus")" >"${case_dir}/configure-plexus.txt" 2>&1 \
        || kept_connections_fail product 'the kept-connections graph could not be installed; see kept-connections/configure-plexus.txt'
    kept_connections_cli 'START;' >"${case_dir}/start.txt" 2>&1 \
        || kept_connections_fail product "START of ${kept_connections_domain} was not acknowledged; see kept-connections/start.txt"

    phase 'kept connections: frames through every node'
    failure_category=controller
    jq -nc --arg run_id "${run_id}" --argjson count "${kept_connections_records}" \
        -f "${script_dir}/fixtures/generate-kept-connections.jq" >"${artifact_dir}/endpoints/kept-input.ndjson"
    [[ "$(wc -l <"${artifact_dir}/endpoints/kept-input.ndjson")" -eq "${kept_connections_records}" ]] \
        || kept_connections_fail controller 'the kept-connections fixture generation was incomplete'
    rm -f "${artifact_dir}/endpoints/control/stop-endpoint"
    CHAOS_ENDPOINT_TARGETS="$(endpoint_statement_targets)" compose up --detach --no-deps kept-connections-load \
        || kept_connections_fail controller 'the kept-connections client could not be started'
    failure_category=product
    wait_for "${kept_connections_warmup_frames} frames taken from every worker" "${kept_connections_warmup_bound}" \
        kept_connections_warmed_up \
        || kept_connections_fail product "the endpoints did not take ${kept_connections_warmup_frames} frames from every worker before the first statement; see kept-connections/ledger.ndjson"

    phase "kept connections: ${kept_connections_statements} statements pause the domain or drop an ingestor"
    local number
    for ((number = 1; number <= kept_connections_statements; number++)); do
        endpoint_statement_make "${case_dir}" "${kept_connections_domain}" "${number}" \
            "$(kept_connections_statement "${number}")" "${kept_connections_statement_bound}"
        sleep "${kept_connections_gap_seconds}"
    done
    sleep "${kept_connections_tail_seconds}"

    phase 'kept connections: the clients close their connections'
    failure_category=controller
    touch "${artifact_dir}/endpoints/control/stop-endpoint"
    wait_for 'the kept-connections client stopped' "${kept_connections_client_bound}" \
        endpoint_statement_client_exited kept-connections-load \
        || kept_connections_fail controller 'the kept-connections client did not stop'
    endpoint_statement_read_ledger kept-connections-load "$(kept_connections_ledger)" \
        || kept_connections_fail controller 'the client ledger could not be read from its log'
    local client_id
    client_id="$(owned_service_container kept-connections-load)" \
        || kept_connections_fail controller 'the kept-connections client container is gone'
    run_bounded 30 docker logs "${client_id}" 1>/dev/null 2>"${case_dir}/client.stderr" || true
    jq -e -s --argjson workers "$((3 * ${#node_hosts[@]}))" \
        '[.[] | select(.kind == "connections_finished")] | length == $workers' "$(kept_connections_ledger)" >/dev/null \
        || kept_connections_fail controller 'a client worker did not record its end; see kept-connections/client.stderr'

    phase 'kept connections: the output settles'
    kept_connections_frames "${case_dir}" \
        || kept_connections_fail controller 'what became of the frames could not be read from the client ledger'
    failure_category=product
    endpoint_statement_settled_ends=()
    if wait_for 'the output settled' "${kept_connections_settle_bound}" endpoint_statement_settled \
        "${case_dir}" "${kept_connections_output_topic}" "$(jq '.taken | length' "${case_dir}/frames.json")"; then
        kept_connections_settled_within_bound=true
    fi

    failure_category=controller
    endpoint_statement_restarts "${case_dir}" "${since}" "${kept_connections_ingestor}" \
        || kept_connections_fail controller 'the node logs could not be read'
    check_support_containers

    kept_connections_verify "${case_dir}"
    recovery_final_boundary
    jq -n --arg domain "${kept_connections_domain}" --argjson settled "${kept_connections_settled_within_bound}" \
        --slurpfile frames "${case_dir}/frames.json" --slurpfile restarts "${case_dir}/restarts.json" \
        --slurpfile statements "${case_dir}/statements.ndjson" --slurpfile verdict "${case_dir}/verdict.json" \
        '{domain: $domain,
          statements: [$statements[] | {statement, text, duration_ms, exit_code, domain_pause}],
          frames: ($frames[0] | {frames, by_mode, answers, connections_opened: .connections.opened,
                                 connections_ended_by_endpoint: (.connections.ended_by_endpoint | length),
                                 refused_upgrades: (.refused_upgrades | length)}),
          ingestor_restarts: $restarts[0], settled: $settled,
          verdict: $verdict[0].verdict, symptoms: $verdict[0].symptoms,
          evidence: {verdict: "kept-connections/verdict.json", delivery: "kept-connections/delivery.json",
                     frames: "kept-connections/frames.json", symptoms: "results/symptoms.json"}}' \
        >"${artifact_dir}/results/kept-connections-progress.json"
}
