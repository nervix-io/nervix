#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# stopped-requests scenario: a domain STOP that arrives while every node has an HTTP request in hand
# whose sender waits for its outcome, again and again, judged by the endpoint's answer to every
# request and by a strict delivery ledger.
#
# The domain chaos_requests installs fixtures/stopped-requests.plexus: an HTTP ENDPOINT ingestor in
# MODE ACK whose codec spends about two seconds on every body, a relay parametrized by branch, and an
# emitter that delivers every record to Kafka before the request is answered. endpoint-client.py
# posts records of the branches alpha and beta from three workers, one after another without a pause,
# each record once and never again. On three nodes every worker posts to a node of its own, so every
# node has a request in hand nearly all the time, and for most of that time nothing of it has reached
# the relay yet.
#
# Each round waits until every node has completed a request since the domain started, and then until
# a request has just completed. The worker of that one posts its next a tenth of a second later, so
# the STOP the round makes at once meets it while it is being decoded. The round then starts the
# domain again. The last round leaves it stopped, so once the client has ended nothing of the domain
# can publish any more.
#
# The senders must not notice more than a refusal. A request that arrives while the domain is
# stopping or stopped is refused: with 404 once the stop withdrew the endpoint's route, with 503 and
# not_admitted before that, and with a 503 that has no body while a START has published the route and
# no ingestor serves it yet. A request the endpoint admitted has one right answer, completed,
# since nothing is wrong with any record. The verdict (verify-stopped-requests.jq) requires exactly
# that, a STOP that says every message in motion finished, and exactly one delivery of every
# completed record and none of a refused one. A failing verdict names its symptoms in
# results/symptoms.json, which an expected failure (--expect-failure) matches.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"

stopped_requests_domain=chaos_requests
stopped_requests_output_topic=chaos_requests_output
# The STOPs the run makes. Each one but the last is followed by a START.
stopped_requests_stops=12
# The workers of the client's Compose service, and the records it may post: a worker posts ten
# records a second at most, while the domain refuses them, and stops on the controller's word long
# before its input ends.
stopped_requests_workers=3
stopped_requests_records=30000
# How old, in milliseconds, the newest completed request may be when a round makes its STOP. Its
# worker posts the next request a tenth of a second after the answer, that one is being decoded for
# about two seconds, and the domain begins to stop a few tenths of a second after the CLI starts.
stopped_requests_completion_age_ms=300
# External bounds, in seconds.
stopped_requests_serving_bound=60
stopped_requests_statement_bound=120
stopped_requests_client_bound=90

stopped_requests_fail() {
    recovery_fail "$@"
}

stopped_requests_cli() {
    run_cli "${stopped_requests_domain}" "$1"
}

# The HTTP listener of every node, as the client addresses them.
stopped_requests_targets() {
    local targets=()
    local host
    for host in "${node_hosts[@]}"; do
        targets+=("${host}:8080")
    done
    local IFS=,
    printf '%s\n' "${targets[*]}"
}

# The client's ledger of requests, as the runner last read it from the client's log.
stopped_requests_ledger() {
    printf '%s\n' "${artifact_dir}/stopped-requests/requests.ndjson"
}

# Reads what the client has written to standard output so far into its ledger, replacing it in one
# rename. The client writes its diagnostics to standard error, which this discards.
stopped_requests_read_ledger() {
    local ledger container_id
    ledger="$(stopped_requests_ledger)"
    container_id="$(owned_service_container stopped-requests-load)" || return 1
    run_bounded 30 docker logs "${container_id}" 2>/dev/null >"${ledger}.next" || return 1
    mv "${ledger}.next" "${ledger}"
}

# True once every node has completed a request the client posted after SINCE_MS, so the domain serves
# on every node again and every worker posts one request after another.
stopped_requests_serving() {
    local since_ms="$1"
    local ledger
    ledger="$(stopped_requests_ledger)"
    stopped_requests_read_ledger || return 1
    [[ -s "${ledger}" ]] || return 1
    jq -e -s --argjson since "${since_ms}" --argjson targets "${#node_hosts[@]}" '
        [.[] | select(.kind == "post" and .status == 200 and .started_ms >= $since) | .target]
        | unique | length == $targets
    ' "${ledger}" >/dev/null
}

# True when a request has completed within the last stopped_requests_completion_age_ms.
stopped_requests_just_completed() {
    local ledger since_ms
    ledger="$(stopped_requests_ledger)"
    stopped_requests_read_ledger || return 1
    since_ms=$(($(epoch_ms) - stopped_requests_completion_age_ms))
    jq -e -n --argjson since "${since_ms}" '
        any(inputs; .kind == "post" and .status == 200 and .at_ms >= $since)
    ' "${ledger}" >/dev/null
}

# Waits until a request has just completed. A request counts as just completed for less time than
# wait_for pauses between two looks, so this one looks again almost at once.
stopped_requests_await_completion() {
    local deadline=$((SECONDS + stopped_requests_serving_bound))
    while ((SECONDS < deadline && SECONDS < overall_deadline)); do
        if stopped_requests_just_completed; then
            return 0
        fi
        sleep 0.05
    done
    return 1
}

# True when the client container has exited with status zero.
stopped_requests_client_exited() {
    local container_id
    container_id="$(owned_service_container stopped-requests-load)" || return 1
    load_exited_cleanly "${container_id}"
}

# When the domain began to stop, in epoch milliseconds, as the answer of a STOP in FILE tells it: the
# CLI names the time the leader recorded the stop it waits for. null when the answer names none.
stopped_requests_stopping_ms() {
    jq -nRc '
        [inputs
         | capture("^STOP waits since (?<second>[0-9-]+T[0-9:]+)(\\.(?<fraction>[0-9]+))?\\+00:00 under id ")
         | (.second + "Z" | fromdateiso8601) * 1000
           + ("1" + ((.fraction // "") + "000")[0:3] | tonumber) - 1000]
        | .[0]' "$1"
}

# Makes the statement KIND, a STOP or a START, as statement NUMBER of the run through the packaged
# CLI, and appends its record to CASE_DIR/statements.ndjson: when it was requested and answered, when
# the domain began to stop for a STOP, its exit status, and whether its answer says that every
# message in motion finished.
stopped_requests_statement() {
    local case_dir="$1"
    local number="$2"
    local kind="$3"
    local answer="${case_dir}/statement-${number}.txt"
    local status=0
    local requested_ms answered_ms
    requested_ms="$(epoch_ms)"
    (
        local compose_call_timeout="${stopped_requests_statement_bound}"
        stopped_requests_cli "${kind};"
    ) >"${answer}" 2>&1 || status=$?
    answered_ms="$(epoch_ms)"
    local finished=false
    if grep -Fq 'every message in motion finished' "${answer}"; then
        finished=true
    fi
    local stopping_ms=null
    if [[ "${kind}" == STOP ]]; then
        stopping_ms="$(stopped_requests_stopping_ms "${answer}")"
    fi
    jq -nc --argjson statement "${number}" --arg kind "${kind}" --argjson requested_ms "${requested_ms}" \
        --argjson stopping_ms "${stopping_ms}" --argjson answered_ms "${answered_ms}" \
        --argjson exit_code "${status}" --argjson finished "${finished}" \
        '{statement: $statement, kind: $kind, requested_ms: $requested_ms, stopping_ms: $stopping_ms,
          answered_ms: $answered_ms, duration_ms: ($answered_ms - $requested_ms), exit_code: $exit_code,
          finished: $finished}' \
        >>"${case_dir}/statements.ndjson"
    printf '%s answered in %sms with exit %s: %s\n' "${kind}" "$((answered_ms - requested_ms))" \
        "${status}" "$(tr '\n' ' ' <"${answer}")"
}

# Summarizes the endpoint's answer to every request into CASE_DIR/answers.json, by what the answer
# says, with the requests each STOP met in hand: those the endpoint admitted, posted before the
# domain began to stop and answered after it. A STOP that failed stopped nothing, so it met none; its
# own symptom judges it. Every answer to a request the endpoint let in has a body, so a 503 without
# one is a refusal: no ingestor served the route. A record refused so that arrives all the same is an
# unexpected record of the strict verdict.
stopped_requests_answers() {
    local case_dir="$1"
    jq -s --slurpfile statements "${case_dir}/statements.ndjson" '
        def answer:
            if .status == null then "unanswered"
            elif .status == 200 and .outcome.outcome == "completed" then "completed"
            elif .status == 404 then "refused"
            elif .status == 503 and (.body_bytes == 0 or .outcome.outcome == "not_admitted") then "refused"
            elif .outcome.outcome == "processing_failed" then "failed"
            elif .outcome.outcome == "outcome_unknown" then "unknown"
            else "unexpected" end;
        [.[] | select(.kind == "post") | . + {answer: answer}] as $requests
        | def sequences($answer): [$requests[] | select(.answer == $answer) | .sequence] | sort;
        def admitted: .answer == "completed" or .answer == "failed" or .answer == "unknown";
        [$statements[] | select(.kind == "STOP" and .exit_code == 0) | . as $stop
         | [$requests[] | select(admitted and .started_ms < $stop.stopping_ms and .at_ms > $stop.stopping_ms)]
         | {statement: $stop.statement, requests: length, targets: ([.[].target] | unique | length),
            answered: (group_by(.answer) | map({key: .[0].answer, value: length}) | from_entries)}]
            as $in_hand
        | {requests: ($requests | length),
           by_answer: ($requests | group_by(.answer) | map({key: .[0].answer, value: length}) | from_entries),
           completed: sequences("completed"),
           refused: sequences("refused"),
           failed: sequences("failed"),
           unknown: sequences("unknown"),
           unanswered: sequences("unanswered"),
           unexpected: [$requests[] | select(.answer == "unexpected") | {sequence, status, outcome}],
           stops: ([$statements[] | select(.kind == "STOP")] | length),
           in_hand_at_stop: $in_hand,
           stops_without_requests: [$in_hand[] | select(.requests == 0) | .statement]}
    ' "$(stopped_requests_ledger)" >"${case_dir}/answers.json"
}

# True when every STOP that succeeded says when the domain began to stop.
stopped_requests_timed() {
    local case_dir="$1"
    jq -e -s 'all(.[]; .kind != "STOP" or .exit_code != 0 or .stopping_ms != null)' \
        "${case_dir}/statements.ndjson" >/dev/null
}

# Every STOP must have met a request in hand, or the run did not exercise what it is for.
stopped_requests_exercised() {
    local case_dir="$1"
    jq -e '.stops > 0 and .stops_without_requests == []' "${case_dir}/answers.json" >/dev/null
}

# Judges the run into CASE_DIR/verdict.json and records each symptom as a finding.
stopped_requests_verify() {
    local case_dir="$1"
    phase 'stopped requests: verdict'
    failure_category=controller
    stopped_requests_timed "${case_dir}" \
        || stopped_requests_fail controller 'the answer of a STOP does not say when the domain began to stop; see stopped-requests/statements.ndjson'
    stopped_requests_answers "${case_dir}" \
        || stopped_requests_fail controller 'the answers to the requests could not be read from the client ledger'
    failure_category=injection
    stopped_requests_exercised "${case_dir}" \
        || stopped_requests_fail injection 'a STOP met no request in hand; see stopped-requests/statements.ndjson and answers.json'

    failure_category=observation
    # The records of the completed requests, from the client's input, and what the output holds. The
    # domain is stopped, so the output has ended. The record of a request whose outcome its sender
    # does not know may or may not have arrived; its symptom judges it.
    jq -nc --slurpfile answers "${case_dir}/answers.json" '
        ($answers[0].completed | map({key: tostring, value: true}) | from_entries) as $completed
        | inputs | select($completed[.sequence | tostring] == true)
    ' "${artifact_dir}/endpoints/requests-input.ndjson" >"${case_dir}/accepted.ndjson" \
        || stopped_requests_fail observation 'the accepted-input ledger could not be written'
    local end
    end="$(topic_end_offset "${stopped_requests_output_topic}")" \
        || stopped_requests_fail observation 'the output boundary could not be read'
    if ((end > 0)); then
        kcat -q -b broker:9092 -C -t "${stopped_requests_output_topic}" -p 0 -o beginning -c "${end}" \
            >"${case_dir}/delivered.ndjson" 2>"${case_dir}/delivered.stderr" \
            || stopped_requests_fail observation 'the output ledger could not be read'
    else
        : >"${case_dir}/delivered.ndjson"
    fi
    [[ "$(wc -l <"${case_dir}/delivered.ndjson")" -eq "${end}" ]] \
        || stopped_requests_fail observation "the output ledger does not hold its ${end} records"
    jq -nc --slurpfile answers "${case_dir}/answers.json" '
        ($answers[0].unanswered + $answers[0].unknown | map({key: tostring, value: true}) | from_entries)
            as $uncertain
        | inputs | select($uncertain[.sequence | tostring] != true)
    ' "${case_dir}/delivered.ndjson" >"${case_dir}/judged.ndjson" \
        || stopped_requests_fail observation 'the judged output could not be written'
    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${case_dir}/judged.ndjson" \
        --result "${case_dir}/delivery.json" --source "requests=${case_dir}/accepted.ndjson" \
        >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || stopped_requests_fail observation 'the strict delivery evidence cannot be judged; see stopped-requests/delivery.txt'
    jq -n --slurpfile delivery "${case_dir}/delivery.json" --slurpfile answers "${case_dir}/answers.json" \
        --slurpfile statements "${case_dir}/statements.ndjson" \
        -f "${script_dir}/verify-stopped-requests.jq" >"${case_dir}/verdict.json" \
        || stopped_requests_fail observation 'could not judge the stopped-requests evidence'
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    failure_category=product
    local finding
    while IFS= read -r finding; do
        recovery_finding "${case_dir}" "${finding}; see stopped-requests/verdict.json"
    done < <(jq -r '.symptoms[] | "\(.name): " + ({statement, count, sources, statuses} | with_entries(select(.value != null)) | tojson)' \
        "${case_dir}/verdict.json")
}

run_stopped_requests() {
    local case_dir="${artifact_dir}/stopped-requests"
    mkdir -p "${case_dir}" "${artifact_dir}/endpoints/control"
    recovery_traffic_startup "${case_dir}"
    : >"${case_dir}/statements.ndjson"

    phase 'stopped requests: install the graph'
    failure_category=product
    cli_command "CREATE UNPACED DOMAIN ${stopped_requests_domain};" >"${case_dir}/create-domain.txt" 2>&1 \
        || stopped_requests_fail product "the domain ${stopped_requests_domain} could not be created; see stopped-requests/create-domain.txt"
    cp "${script_dir}/fixtures/stopped-requests.plexus" "${artifact_dir}/fixtures/stopped-requests.plexus"
    stopped_requests_cli "$(<"${artifact_dir}/fixtures/stopped-requests.plexus")" >"${case_dir}/configure-plexus.txt" 2>&1 \
        || stopped_requests_fail product 'the stopped-requests graph could not be installed; see stopped-requests/configure-plexus.txt'
    stopped_requests_cli 'START;' >"${case_dir}/start.txt" 2>&1 \
        || stopped_requests_fail product "START of ${stopped_requests_domain} was not acknowledged; see stopped-requests/start.txt"

    phase 'stopped requests: requests to every node'
    failure_category=controller
    jq -nc --arg run_id "${run_id}" --argjson count "${stopped_requests_records}" \
        -f "${script_dir}/fixtures/generate-stopped-requests.jq" >"${artifact_dir}/endpoints/requests-input.ndjson"
    [[ "$(wc -l <"${artifact_dir}/endpoints/requests-input.ndjson")" -eq "${stopped_requests_records}" ]] \
        || stopped_requests_fail controller 'the stopped-requests fixture generation was incomplete'
    rm -f "${artifact_dir}/endpoints/control/stop-endpoint"
    local serving_since
    serving_since="$(epoch_ms)"
    CHAOS_ENDPOINT_TARGETS="$(stopped_requests_targets)" compose up --detach --no-deps stopped-requests-load \
        || stopped_requests_fail controller 'the stopped-requests client could not be started'

    local round
    local statement=0
    for ((round = 1; round <= stopped_requests_stops; round++)); do
        phase "stopped requests: STOP ${round} of ${stopped_requests_stops} with requests in hand"
        failure_category=product
        wait_for 'every node completed a request' "${stopped_requests_serving_bound}" \
            stopped_requests_serving "${serving_since}" \
            || stopped_requests_fail product "a node completed no request within ${stopped_requests_serving_bound}s of the domain's start; see stopped-requests/requests.ndjson"
        stopped_requests_await_completion \
            || stopped_requests_fail product "no further request completed within ${stopped_requests_serving_bound}s; see stopped-requests/requests.ndjson"
        statement=$((statement + 1))
        stopped_requests_statement "${case_dir}" "${statement}" STOP
        if ((round < stopped_requests_stops)); then
            statement=$((statement + 1))
            stopped_requests_statement "${case_dir}" "${statement}" START
            serving_since="$(epoch_ms)"
        fi
    done

    phase 'stopped requests: the requests end'
    failure_category=controller
    touch "${artifact_dir}/endpoints/control/stop-endpoint"
    wait_for 'the stopped-requests client stopped' "${stopped_requests_client_bound}" stopped_requests_client_exited \
        || stopped_requests_fail controller 'the stopped-requests client did not stop'
    stopped_requests_read_ledger || stopped_requests_fail controller 'the client ledger could not be read from its log'
    local client_id
    client_id="$(owned_service_container stopped-requests-load)" \
        || stopped_requests_fail controller 'the stopped-requests client container is gone'
    run_bounded 30 docker logs "${client_id}" 1>/dev/null 2>"${case_dir}/client.stderr" || true
    jq -e -s --argjson workers "${stopped_requests_workers}" '[.[] | select(.kind == "posts_finished")] | length == $workers' \
        "$(stopped_requests_ledger)" >/dev/null \
        || stopped_requests_fail controller 'a client worker did not record its end; see stopped-requests/client.stderr'
    check_support_containers

    stopped_requests_verify "${case_dir}"
    recovery_final_boundary
    jq -n --arg domain "${stopped_requests_domain}" --slurpfile answers "${case_dir}/answers.json" \
        --slurpfile statements "${case_dir}/statements.ndjson" --slurpfile verdict "${case_dir}/verdict.json" \
        '{domain: $domain,
          statements: [$statements[] | {statement, kind, duration_ms, exit_code, finished}],
          requests: ($answers[0] | {requests, by_answer, in_hand_at_stop}),
          verdict: $verdict[0].verdict, symptoms: $verdict[0].symptoms,
          evidence: {verdict: "stopped-requests/verdict.json", delivery: "stopped-requests/delivery.json",
                     answers: "stopped-requests/answers.json", symptoms: "results/symptoms.json"}}' \
        >"${artifact_dir}/results/stopped-requests-progress.json"
}
