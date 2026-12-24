#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# kept-connections scenario: clients of a domain's endpoints while statements pause and replace what
# serves them, judged by what became of every connection, frame and post and by a strict delivery ledger.
#
# The domain chaos_kept installs fixtures/kept-connections.plexus. Its ingestors all keep what arrives
# while they are paused, ON QUIESCE BUFFER. One WEBSOCKETS ENDPOINT answers every frame, MODE ACK with
# RESPOND AFTER RESUME. One answers none, MODE NO ACK with RESPOND IMMEDIATE. One has an ingestor of
# either kind. An HTTP ENDPOINT answers a post 202 as soon as its ingestor has it, MODE NO ACK with RESPOND
# IMMEDIATE. Each endpoint's records go through a relay parametrized by branch and an emitter that keeps
# their order, all to one topic. Six more ingestors take every frame of the answering endpoint and
# answer it too.
#
# endpoint-client.py runs five workers for every node and sends every record once. Three of them keep
# one connection open, one to each WebSocket endpoint; the one with either kind of ingestor gets two
# frames at a time. The fourth opens a connection to the answering endpoint for every record, and the
# fifth posts.
#
# On three nodes the run first replaces the five ingestors those clients use, again and again, in one
# transaction that only names another codec for them. Such an alteration pauses what it replaces, and
# ENTITY_GATE_DEADLINE limits how long. The run chooses a limit that passes after a node stopped its
# copies and before it starts the next ones, so the pause ends while nothing there could deliver what
# it kept. The alterations go on until such pauses had kept enough posts. One node starts the next
# copies within two milliseconds, too soon to aim at.
#
# Then the run makes thirty statements, one at a time, with a second between them. Most change the
# parametrizer's MAX BRANCHES, which pauses the domain while its execution is rebuilt: the rebuild
# stops every endpoint ingestor and starts it again once the domain resumes. Every fifth statement
# drops one of the six extra ingestors, by itself or in one transaction with such a change.
#
# The clients must not notice. The verdict (verify-kept-connections.jq) requires every connection to
# last until its client closes it, every upgrade and post to be accepted, every frame to be answered
# `completed`, and every record to arrive exactly once, each client's in the order it sent them. It
# allows one thing: while every ingestor lets the first of two frames wait, the endpoint may end the
# connection on the second, if it delivers neither. A failing verdict names its symptoms in
# results/symptoms.json, which an expected failure (--expect-failure) matches.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=endpoint-statements.sh
source "${script_dir}/endpoint-statements.sh"

kept_connections_domain=chaos_kept
kept_connections_parametrizer=chaos_kept_branch
kept_connections_ingestor=chaos_kept_answered_source
kept_connections_extra_ingestor=chaos_kept_extra
kept_connections_output_topic=chaos_kept_output
# What an alteration replaces: the ingestors that deliver and answer what the clients send, by the kind
# of their endpoint. The next codec it names is always the other one of the two.
kept_connections_http_ingestor=chaos_kept_posted_source
kept_connections_websocket_ingestors=(chaos_kept_answered_source chaos_kept_streamed_source
    chaos_kept_ahead_source chaos_kept_ahead_answers)
kept_connections_codecs=(chaos_kept_json_again chaos_kept_json)
# The default of ENTITY_GATE_DEADLINE. The first alteration runs under it.
kept_connections_pause_limit_ms=30000
# How an alteration is refused when the limit passed before the domain had drained.
kept_connections_limit_passed="timed out draining domain '${kept_connections_domain}' for model alteration|failed model alteration gate in domain '${kept_connections_domain}'"
# The posts that pauses which ended without a copy must have kept in all, and the most alterations the
# run makes for them.
kept_connections_outlasting_posts=5
kept_connections_alterations=200
# The statements, one after another, and which of them drop an extra ingestor: every fifth one, by
# itself and in a transaction that also pauses the domain in turn. The graph has one for each.
kept_connections_statements=30
kept_connections_drop_every=5
# The records the client may send: it stops on the controller's word long before its input ends.
kept_connections_records=200000
# The records the endpoints must have taken from each worker before the run changes anything.
kept_connections_warmup_records=10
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

# The transaction that makes the ingestors of the clients' endpoints decode with CODEC. Both codecs
# decode alike, so it changes nothing but the copies that run.
kept_connections_alteration() {
    local codec="$1"
    local ingestor
    printf 'BEGIN; ALTER HTTP ENDPOINT INGESTOR %s SET DECODE USING %s;' \
        "${kept_connections_http_ingestor}" "${codec}"
    for ingestor in "${kept_connections_websocket_ingestors[@]}"; do
        printf ' ALTER WEBSOCKETS ENDPOINT INGESTOR %s SET DECODE USING %s;' "${ingestor}" "${codec}"
    done
    printf ' COMMIT;\n'
}

# The client's ledger, as the runner last read it from the client's log.
kept_connections_ledger() {
    printf '%s\n' "${artifact_dir}/kept-connections/ledger.ndjson"
}

# True once the endpoints had taken WARMUP records from every worker.
kept_connections_warmed_up() {
    local ledger
    ledger="$(kept_connections_ledger)"
    endpoint_statement_read_ledger kept-connections-load "${ledger}" || return 1
    [[ -s "${ledger}" ]] || return 1
    jq -e -s --argjson records "${kept_connections_warmup_records}" --argjson workers "$((5 * ${#node_hosts[@]}))" '
        [.[] | select((.kind == "frame" and (.mode == "streamed" or .outcome == "completed"))
                      or (.kind == "post" and .status == 202))]
        | group_by(.worker)
        | length == $workers and all(.[]; length >= $records)
    ' "${ledger}" >/dev/null
}

# Summarizes what became of every connection, frame and post into CASE_DIR/frames.json.
kept_connections_frames() {
    local case_dir="$1"
    jq -s --slurpfile statements "${case_dir}/statements.ndjson" \
        --slurpfile alterations "${case_dir}/alterations.ndjson" --slurpfile holds "${case_dir}/holds.ndjson" \
        -f "${script_dir}/kept-connections-frames.jq" "$(kept_connections_ledger)" >"${case_dir}/frames.json"
}

# True when the pause of alteration NUMBER ended on a node while that had no copy of the ingestor.
kept_connections_pause_outlasted() {
    local case_dir="$1"
    local number="$2"
    jq -e -s --argjson statement "${number}" 'any(.[]; .statement == $statement and .outlasted)' \
        "${case_dir}/holds.ndjson" >/dev/null
}

# True once the pauses that ended without a copy of their ingestor had kept enough posts.
kept_connections_outlasted() {
    local case_dir="$1"
    jq -e --argjson posts "${kept_connections_outlasting_posts}" \
        '([.outlasted_holds[].kept_posts] | add // 0) >= $posts' "${case_dir}/frames.json" >/dev/null
}

# Limits the pause of an alteration to MILLISECONDS from now on.
kept_connections_limit_pauses() {
    local case_dir="$1"
    local milliseconds="$2"
    cli_command "ALTER CLUSTER SET ENTITY_GATE_DEADLINE = ${milliseconds}ms;" >"${case_dir}/pause-limit.txt" 2>&1 \
        || kept_connections_fail product "ENTITY_GATE_DEADLINE could not be set to ${milliseconds}ms; see kept-connections/pause-limit.txt"
}

# The moment MILLISECONDS of the epoch, as docker logs --since takes it.
kept_connections_log_time() {
    printf '%d.%03d\n' "$(($1 / 1000))" "$(($1 % 1000))"
}

# Makes alteration NUMBER, to CODEC, while pauses are limited to LIMIT_MS. Appends its record to
# CASE_DIR/alterations.ndjson, with the limit and whether the alteration was refused because that passed,
# and the moments of its pause on every node to CASE_DIR/holds.ndjson. CASE_DIR/alterations keeps its
# answer and what every node logged about it.
kept_connections_alter() {
    local case_dir="$1"
    local number="$2"
    local codec="$3"
    local limit_ms="$4"
    local expired=false record since host container_id log
    local logs=()
    endpoint_statement_make "${case_dir}/alterations" "${kept_connections_domain}" "${number}" \
        "$(kept_connections_alteration "${codec}")" "${kept_connections_statement_bound}"
    if ((limit_ms < kept_connections_pause_limit_ms)) \
        && grep -Eq "${kept_connections_limit_passed}" "${case_dir}/alterations/statement-${number}.txt"; then
        expired=true
    fi
    record="$(tail -n 1 "${case_dir}/alterations/statements.ndjson")"
    jq -c --argjson limit_ms "${limit_ms}" --argjson expired "${expired}" \
        '. + {limit_ms: $limit_ms, expired: $expired}' <<<"${record}" >>"${case_dir}/alterations.ndjson"
    since="$(kept_connections_log_time "$(jq '.requested_ms' <<<"${record}")")"
    for host in "${node_hosts[@]}"; do
        container_id="$(owned_service_container "${host}")"
        log="${case_dir}/alterations/node-${host}-${number}.log"
        run_bounded 30 docker logs --since "${since}" "${container_id}" >"${log}" 2>&1 \
            || kept_connections_fail observation "what ${host} logged about alteration ${number} could not be read"
        logs+=("${log}")
    done
    jq -nRc --arg ingestor "${kept_connections_http_ingestor}" --argjson statement "${number}" \
        --argjson hosts "$(jq -nc '$ARGS.positional' --args "${node_hosts[@]}")" --argjson limit_ms "${limit_ms}" \
        -f "${script_dir}/kept-connections-holds.jq" "${logs[@]}" >>"${case_dir}/holds.ndjson"
}

# How long into its pause alteration NUMBER had stopped the copies and not started the next ones, in
# milliseconds: the median over the nodes. Prints nothing for one that was refused, which shows none.
kept_connections_gap_ms() {
    local case_dir="$1"
    local number="$2"
    jq -s --argjson statement "${number}" '
        [.[] | select(.statement == $statement and .entered_ms != null and .stopped_ms != null and .started_ms != null)
             | (.stopped_ms + .started_ms) / 2 - .entered_ms] | sort
        | if length == 0 then empty else [.[length / 2 | floor] | round, 1] | max end' "${case_dir}/holds.ndjson"
}

# Alters the clients' ingestors, each time under a limit that passes in the gap the alteration before
# showed, until the pauses that ended there had kept enough posts or the run made all its alterations.
kept_connections_outlast_pauses() {
    local case_dir="$1"
    local limit_ms="${kept_connections_pause_limit_ms}"
    local next_codec=0 number next_limit_ms
    mkdir -p "${case_dir}/alterations"
    for ((number = 1; number <= kept_connections_alterations; number++)); do
        kept_connections_alter "${case_dir}" "${number}" "${kept_connections_codecs[next_codec]}" "${limit_ms}"
        # A refused alteration changed no codec.
        if jq -e -s '.[-1].exit_code == 0' "${case_dir}/alterations.ndjson" >/dev/null; then
            next_codec=$((1 - next_codec))
        fi
        # Only such a pause adds to the posts, so the client's ledger is read only after one.
        if kept_connections_pause_outlasted "${case_dir}" "${number}"; then
            endpoint_statement_read_ledger kept-connections-load "$(kept_connections_ledger)" \
                && kept_connections_frames "${case_dir}" \
                || kept_connections_fail controller 'what became of the frames could not be read from the client ledger'
            if kept_connections_outlasted "${case_dir}"; then
                break
            fi
        fi
        # After a refused alteration the next one runs under the default, as the first one did, and
        # shows the gap again.
        next_limit_ms="$(kept_connections_gap_ms "${case_dir}" "${number}")"
        next_limit_ms="${next_limit_ms:-${kept_connections_pause_limit_ms}}"
        if [[ "${next_limit_ms}" != "${limit_ms}" ]]; then
            limit_ms="${next_limit_ms}"
            kept_connections_limit_pauses "${case_dir}" "${limit_ms}"
        fi
    done
    kept_connections_limit_pauses "${case_dir}" "${kept_connections_pause_limit_ms}"
}

# On three nodes, enough posts must have waited in pauses that ended without a copy of their ingestor.
# Every committed change of MAX BRANCHES must have paused the domain, every statement must have met
# records of every kind of worker, every committed drop must have met a connection that was open before
# it and that its client went on with or the endpoint ended, and the rebuilds must have stopped the
# answering ingestor since the first statement. Otherwise the run did not exercise what it is for.
kept_connections_exercised() {
    local case_dir="$1"
    if ((${#node_hosts[@]} == 3)); then
        kept_connections_outlasted "${case_dir}" || return 1
    fi
    jq -e -s 'length > 0 and any(.[]; .exit_code == 0)
              and all(.[] | select(.exit_code == 0 and (.text | contains("ALTER PARAMETRIZER"))); .domain_pause)' \
        "${case_dir}/statements.ndjson" >/dev/null || return 1
    jq -e '.statements_without_traffic == [] and .drops_without_connections == []' "${case_dir}/frames.json" >/dev/null \
        || return 1
    jq -e '.ingestor_stops > 0' "${case_dir}/restarts.json" >/dev/null
}

# Writes the records the output must hold into CASE_DIR/accepted.ndjson, out of all the client may have
# sent, INPUT: those an endpoint took, and any other the client sent that arrived. Whether such a record
# should have arrived is for its own symptom to judge; having arrived, it must be there once and
# unchanged like the rest.
kept_connections_accepted() {
    local case_dir="$1"
    local input="$2"
    jq -nc --slurpfile frames "${case_dir}/frames.json" --slurpfile delivered "${case_dir}/delivered.ndjson" '
        def keyed: map({key: tostring, value: true}) | from_entries;
        ($frames[0].taken | keyed) as $taken
        | ($frames[0].sent | add // [] | keyed) as $sent
        | ($delivered | map(.sequence) | keyed) as $arrived
        | inputs | (.sequence | tostring) as $sequence
        | select($taken[$sequence] or ($sent[$sequence] and $arrived[$sequence]))
    ' "${input}" >"${case_dir}/accepted.ndjson"
}

# Records each symptom of CASE_DIR/verdict.json as a finding. A symptom speaks for itself. A run that
# shows none passes only if it met what it is for and its output came to rest.
kept_connections_conclude() {
    local case_dir="$1"
    local finding
    failure_category=product
    while IFS= read -r finding; do
        recovery_finding "${case_dir}" "${finding}; see kept-connections/verdict.json"
    done < <(jq -r '.symptoms[] | "\(.name): " + ({statement, count, codes, statuses, sources} | with_entries(select(.value != null)) | tojson)' \
        "${case_dir}/verdict.json")
    [[ "$(jq -r '.verdict' "${case_dir}/verdict.json")" == pass ]] || return 0
    kept_connections_exercised "${case_dir}" \
        || kept_connections_fail injection 'too few posts waited in a pause that ended without a copy of their ingestor, a change did not pause the domain, a statement met a worker that sent nothing, a drop met no open connection, or no rebuild stopped the endpoint ingestor; see kept-connections/alterations.ndjson, holds.ndjson, statements.ndjson, frames.json and restarts.json'
    [[ "${kept_connections_settled_within_bound}" == true ]] \
        || kept_connections_fail observation "the output did not settle within ${kept_connections_settle_bound}s after the frames ended; see kept-connections/settle.ndjson"
}

# Judges the run into CASE_DIR/verdict.json.
kept_connections_verify() {
    local case_dir="$1"
    phase 'kept connections: verdict'
    failure_category=controller
    kept_connections_frames "${case_dir}" \
        || kept_connections_fail controller 'what became of the frames could not be read from the client ledger'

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
    kept_connections_accepted "${case_dir}" "${artifact_dir}/endpoints/kept-input.ndjson" \
        || kept_connections_fail observation 'the accepted-input ledger could not be written'
    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${case_dir}/delivered.ndjson" \
        --result "${case_dir}/delivery.json" --source "frames=${case_dir}/accepted.ndjson" \
        >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || kept_connections_fail observation 'the strict delivery evidence cannot be judged; see kept-connections/delivery.txt'
    jq -n --slurpfile delivery "${case_dir}/delivery.json" --slurpfile frames "${case_dir}/frames.json" \
        --slurpfile delivered "${case_dir}/delivered.ndjson" --slurpfile statements "${case_dir}/statements.ndjson" \
        --slurpfile alterations "${case_dir}/alterations.ndjson" \
        -f "${script_dir}/verify-kept-connections.jq" >"${case_dir}/verdict.json" \
        || kept_connections_fail observation 'could not judge the kept-connections evidence'
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    kept_connections_conclude "${case_dir}"
}

run_kept_connections() {
    local case_dir="${artifact_dir}/kept-connections"
    mkdir -p "${case_dir}" "${artifact_dir}/endpoints/control"
    recovery_traffic_startup "${case_dir}"
    kept_connections_settled_within_bound=false
    : >"${case_dir}/statements.ndjson"
    : >"${case_dir}/alterations.ndjson"
    : >"${case_dir}/holds.ndjson"

    phase 'kept connections: install the graph'
    failure_category=product
    cli_command "CREATE UNPACED DOMAIN ${kept_connections_domain};" >"${case_dir}/create-domain.txt" 2>&1 \
        || kept_connections_fail product "the domain ${kept_connections_domain} could not be created; see kept-connections/create-domain.txt"
    cp "${script_dir}/fixtures/kept-connections.plexus" "${artifact_dir}/fixtures/kept-connections.plexus"
    kept_connections_cli "$(<"${artifact_dir}/fixtures/kept-connections.plexus")" >"${case_dir}/configure-plexus.txt" 2>&1 \
        || kept_connections_fail product 'the kept-connections graph could not be installed; see kept-connections/configure-plexus.txt'
    kept_connections_cli 'START;' >"${case_dir}/start.txt" 2>&1 \
        || kept_connections_fail product "START of ${kept_connections_domain} was not acknowledged; see kept-connections/start.txt"

    phase 'kept connections: clients of every node'
    failure_category=controller
    jq -nc --arg run_id "${run_id}" --argjson count "${kept_connections_records}" \
        -f "${script_dir}/fixtures/generate-kept-connections.jq" >"${artifact_dir}/endpoints/kept-input.ndjson"
    [[ "$(wc -l <"${artifact_dir}/endpoints/kept-input.ndjson")" -eq "${kept_connections_records}" ]] \
        || kept_connections_fail controller 'the kept-connections fixture generation was incomplete'
    rm -f "${artifact_dir}/endpoints/control/stop-endpoint"
    CHAOS_ENDPOINT_TARGETS="$(endpoint_statement_targets)" compose up --detach --no-deps kept-connections-load \
        || kept_connections_fail controller 'the kept-connections client could not be started'
    failure_category=product
    wait_for "${kept_connections_warmup_records} records taken from every worker" "${kept_connections_warmup_bound}" \
        kept_connections_warmed_up \
        || kept_connections_fail product "the endpoints did not take ${kept_connections_warmup_records} records from every worker before the first statement; see kept-connections/ledger.ndjson"

    if ((${#node_hosts[@]} == 3)); then
        phase 'kept connections: alterations outlast the pause of what they replace'
        kept_connections_outlast_pauses "${case_dir}"
    fi

    phase "kept connections: ${kept_connections_statements} statements pause the domain or drop an ingestor"
    local number since
    since="$(kept_connections_log_time "$(epoch_ms)")"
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
    jq -e -s --argjson workers "$((5 * ${#node_hosts[@]}))" \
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
        --slurpfile alterations "${case_dir}/alterations.ndjson" \
        '{domain: $domain,
          alterations: [$alterations[] | {statement, limit_ms, duration_ms, exit_code, expired}],
          outlasted_pauses: $frames[0].outlasted_holds,
          statements: [$statements[] | {statement, text, duration_ms, exit_code, domain_pause}],
          frames: ($frames[0] | {frames, by_mode, answers, posts, connections_opened: .connections.opened,
                                 connections_ended_by_endpoint: (.connections.ended_by_endpoint | length),
                                 pairs_called_off: .connections.called_off,
                                 refused_upgrades: (.refused_upgrades | length),
                                 refused_posts: (.refused_posts | length)}),
          ingestor_restarts: $restarts[0], settled: $settled,
          verdict: $verdict[0].verdict, symptoms: $verdict[0].symptoms,
          evidence: {verdict: "kept-connections/verdict.json", delivery: "kept-connections/delivery.json",
                     frames: "kept-connections/frames.json", symptoms: "results/symptoms.json"}}' \
        >"${artifact_dir}/results/kept-connections-progress.json"
}
