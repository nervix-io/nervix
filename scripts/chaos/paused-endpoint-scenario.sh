#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# paused-endpoint scenario: posts to an HTTP endpoint while statements pause its domain, judged by
# the endpoint's answer to every post and by a strict delivery ledger.
#
# The domain chaos_paused installs fixtures/paused-endpoint.plexus: an HTTP ENDPOINT ingestor in
# MODE NO ACK whose ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE keeps a request that arrives
# during a pause and answers it 202 at once, a relay parametrized by branch, and an emitter that
# delivers every record. Once the domain runs, endpoint-client.py posts records of the branches
# alpha and beta through every node's listener in turn, from four workers, each record once and never
# again. Meanwhile the run changes the parametrizer's MAX BRANCHES again and again, one statement at a
# time, with a second of running domain between them. Each change pauses the domain while its
# execution is rebuilt around the new shares: the rebuild stops the endpoint's ingestor and starts it
# again once the domain resumes.
#
# The endpoint must not notice. The verdict (verify-paused-endpoint.jq) requires every post to be
# answered; no answer may be 404, since the endpoint exists throughout, nor 503, since the pause
# buffer always has room; and every post answered 202 must arrive exactly once. A failing verdict
# names its symptoms in results/symptoms.json, which an expected failure (--expect-failure) matches.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"

paused_endpoint_domain=chaos_paused
paused_endpoint_parametrizer=chaos_paused_branch
paused_endpoint_ingestor=chaos_paused_source
paused_endpoint_output_topic=chaos_paused_output
# The statements that pause the domain, one after another. Each sets MAX BRANCHES to the value the
# one before did not, so each one changes the parametrizer.
paused_endpoint_statements=30
paused_endpoint_max_branches=(1024 1025)
# The workers of the client's Compose service, each posting one record every 20 ms at most, and the
# records the client may post: it stops on the controller's word long before its input ends.
paused_endpoint_workers=4
paused_endpoint_records=30000
# The posts the endpoint must have taken, through every node, before the first statement.
paused_endpoint_warmup_posts=100
# How long the domain runs between two statements and after the last one, while the posts go on.
paused_endpoint_gap_seconds=1
paused_endpoint_tail_seconds=3
# External bounds, in seconds.
paused_endpoint_warmup_bound=60
paused_endpoint_statement_bound=120
paused_endpoint_client_bound=60
paused_endpoint_settle_bound=180

paused_endpoint_fail() {
    recovery_fail "$@"
}

paused_endpoint_cli() {
    run_cli "${paused_endpoint_domain}" "$1"
}

# The HTTP listener of every node, as the client addresses them.
paused_endpoint_targets() {
    local targets=()
    local host
    for host in "${node_hosts[@]}"; do
        targets+=("${host}:8080")
    done
    local IFS=,
    printf '%s\n' "${targets[*]}"
}

# The statement that pauses the domain for the time NUMBER.
paused_endpoint_statement() {
    local number="$1"
    printf 'ALTER PARAMETRIZER %s SET MAX BRANCHES %s;\n' "${paused_endpoint_parametrizer}" \
        "${paused_endpoint_max_branches[$((number % ${#paused_endpoint_max_branches[@]}))]}"
}

# The client's ledger of posts, as the runner last read it from the client's log.
paused_endpoint_ledger() {
    printf '%s\n' "${artifact_dir}/paused-endpoint/posts.ndjson"
}

# Reads what the client has written to standard output so far into its ledger, replacing it in one
# rename. The client writes its diagnostics to standard error, which this discards.
paused_endpoint_read_ledger() {
    local ledger container_id
    ledger="$(paused_endpoint_ledger)"
    container_id="$(owned_service_container paused-endpoint-load)" || return 1
    run_bounded 30 docker logs "${container_id}" 2>/dev/null >"${ledger}.next" || return 1
    mv "${ledger}.next" "${ledger}"
}

# True once the endpoint took WARMUP posts, at least one through every node.
paused_endpoint_warmed_up() {
    local ledger
    ledger="$(paused_endpoint_ledger)"
    paused_endpoint_read_ledger || return 1
    [[ -s "${ledger}" ]] || return 1
    jq -e -s --argjson posts "${paused_endpoint_warmup_posts}" --argjson targets "${#node_hosts[@]}" '
        [.[] | select(.kind == "post" and .status == 202)] as $taken
        | ($taken | length) >= $posts and ([$taken[].target] | unique | length) == $targets
    ' "${ledger}" >/dev/null
}

# True when the client container has exited with status zero.
paused_endpoint_client_exited() {
    local container_id
    container_id="$(owned_service_container paused-endpoint-load)" || return 1
    load_exited_cleanly "${container_id}"
}

# Makes statement NUMBER through the packaged CLI and appends its record to CASE_DIR/statements.ndjson:
# when it was requested and answered, its exit status, and whether its answer reports that it paused
# the domain.
paused_endpoint_pause() {
    local case_dir="$1"
    local number="$2"
    local answer="${case_dir}/statement-${number}.txt"
    local statement requested_ms answered_ms
    statement="$(paused_endpoint_statement "${number}")"
    local status=0
    requested_ms="$(epoch_ms)"
    (
        local compose_call_timeout="${paused_endpoint_statement_bound}"
        paused_endpoint_cli "${statement}"
    ) >"${answer}" 2>&1 || status=$?
    answered_ms="$(epoch_ms)"
    local paused=false
    if grep -Fq 'quiesce level: DOMAIN_PAUSE' "${answer}"; then
        paused=true
    fi
    jq -nc --argjson statement "${number}" --arg text "${statement}" --argjson requested_ms "${requested_ms}" \
        --argjson answered_ms "${answered_ms}" --argjson exit_code "${status}" --argjson paused "${paused}" \
        '{statement: $statement, text: $text, requested_ms: $requested_ms, answered_ms: $answered_ms,
          duration_ms: ($answered_ms - $requested_ms), exit_code: $exit_code, domain_pause: $paused}' \
        >>"${case_dir}/statements.ndjson"
    printf 'statement %s answered in %sms with exit %s: %s\n' "${number}" "$((answered_ms - requested_ms))" \
        "${status}" "$(tr '\n' ' ' <"${answer}")"
}

# Summarizes the endpoint's answer to every post into CASE_DIR/answers.json, by status, with the
# posts answered during a statement counted apart.
paused_endpoint_answers() {
    local case_dir="$1"
    jq -s --slurpfile statements "${case_dir}/statements.ndjson" '
        [.[] | select(.kind == "post")] as $posts
        | def during: . as $post
            | any($statements[]; $post.started_ms <= .answered_ms and $post.at_ms >= .requested_ms);
        def sequences(f): [$posts[] | select(f) | .sequence] | sort;
        {posts: ($posts | length),
         by_status: ($posts | group_by(.status) | map({key: (.[0].status | tostring), value: length})
                     | from_entries),
         taken: sequences(.status == 202),
         not_found: sequences(.status == 404),
         unavailable: sequences(.status == 503),
         unanswered: sequences(.status == null),
         unexpected: [$posts[] | select(.status != null and .status != 202 and .status != 404
                                        and .status != 503) | {sequence, status}],
         during_statements: {
             posts: ([$posts[] | select(during)] | length),
             refused: ([$posts[] | select((.status == 404 or .status == 503) and during)] | length)},
         statements_without_posts: [$statements[] | . as $statement
             | select(any($posts[]; .started_ms <= $statement.answered_ms
                                    and .at_ms >= $statement.requested_ms) | not)
             | .statement]}
    ' "$(paused_endpoint_ledger)" >"${case_dir}/answers.json"
}

# Every committed statement must have paused the domain while posts were in motion, and the rebuild
# must have stopped the endpoint's ingestor, or the run did not exercise what it is for.
paused_endpoint_exercised() {
    local case_dir="$1"
    jq -e -s 'length > 0 and any(.[]; .exit_code == 0)
              and all(.[] | select(.exit_code == 0); .domain_pause)' \
        "${case_dir}/statements.ndjson" >/dev/null || return 1
    jq -e '.statements_without_posts == []' "${case_dir}/answers.json" >/dev/null || return 1
    jq -e '.ingestor_stops > 0' "${case_dir}/restarts.json" >/dev/null
}

# True once the output holds at least what the endpoint took and has not moved for three
# observations in a row, five seconds apart, or has not moved for six when it holds less. Appends
# every observation to CASE_DIR/settle.ndjson.
paused_endpoint_settled_ends=()
paused_endpoint_settled() {
    local case_dir="$1"
    local taken="$2"
    local end
    end="$(topic_end_offset "${paused_endpoint_output_topic}")" || return 1
    paused_endpoint_settled_ends+=("${end}")
    jq -nc --argjson at_ms "$(epoch_ms)" --argjson output_end "${end}" --argjson taken "${taken}" \
        '{at_ms: $at_ms, output_end: $output_end, taken: $taken}' >>"${case_dir}/settle.ndjson"
    local count="${#paused_endpoint_settled_ends[@]}"
    local needed=3
    ((end >= taken)) || needed=6
    local index
    for ((index = count - needed; index < count - 1; index++)); do
        if ((index < 0)) || [[ "${paused_endpoint_settled_ends[${index}]}" != "${end}" ]]; then
            sleep 4
            return 1
        fi
    done
}

# How many lines of the node log FILE report MESSAGE about the endpoint's ingestor, whether the node
# writes its fields as key="value" or as JSON.
paused_endpoint_ingestor_events() {
    local file="$1"
    local message="$2"
    grep -F "${message}" "${file}" | grep -cE "ingestor[\"=:]+${paused_endpoint_ingestor}\"" || true
}

# Keeps what every node logged since the scenario began, and counts how often the rebuilds stopped
# and started the endpoint's ingestor, into CASE_DIR/restarts.json.
paused_endpoint_node_logs() {
    local case_dir="$1"
    local host container_id
    local stops=0 starts=0 count
    for host in "${node_hosts[@]}"; do
        container_id="$(owned_service_container "${host}")" || return 1
        run_bounded 30 docker logs --since "${paused_endpoint_since}" "${container_id}" \
            >"${case_dir}/node-${host}.log" 2>&1 || return 1
        count="$(paused_endpoint_ingestor_events "${case_dir}/node-${host}.log" 'stopped ingestor instance')"
        stops=$((stops + count))
        count="$(paused_endpoint_ingestor_events "${case_dir}/node-${host}.log" 'started ingestor instance')"
        starts=$((starts + count))
    done
    jq -n --argjson stops "${stops}" --argjson starts "${starts}" \
        '{ingestor_stops: $stops, ingestor_starts: $starts}' >"${case_dir}/restarts.json"
}

# Judges the run into CASE_DIR/verdict.json and records each symptom as a finding.
paused_endpoint_verify() {
    local case_dir="$1"
    phase 'paused endpoint: verdict'
    failure_category=controller
    paused_endpoint_answers "${case_dir}" \
        || paused_endpoint_fail controller 'the answers to the posts could not be read from the client ledger'
    failure_category=injection
    paused_endpoint_exercised "${case_dir}" \
        || paused_endpoint_fail injection 'a statement did not pause the domain, met no post, or no rebuild stopped the endpoint ingestor; see paused-endpoint/statements.ndjson, answers.json and restarts.json'

    failure_category=observation
    # The records the endpoint took, from the client's input, and what the output holds of them. The
    # record of a post that ended without an answer may or may not arrive; its symptom judges it.
    jq -nc --slurpfile answers "${case_dir}/answers.json" '
        ($answers[0].taken | map({key: tostring, value: true}) | from_entries) as $taken
        | inputs | select($taken[.sequence | tostring] == true)
    ' "${artifact_dir}/endpoints/paused-input.ndjson" >"${case_dir}/accepted.ndjson" \
        || paused_endpoint_fail observation 'the accepted-input ledger could not be written'
    local end
    end="$(topic_end_offset "${paused_endpoint_output_topic}")" \
        || paused_endpoint_fail observation 'the output boundary could not be read'
    if ((end > 0)); then
        kcat -q -b broker:9092 -C -t "${paused_endpoint_output_topic}" -p 0 -o beginning -c "${end}" \
            >"${case_dir}/delivered.ndjson" 2>"${case_dir}/delivered.stderr" \
            || paused_endpoint_fail observation 'the output ledger could not be read'
    else
        : >"${case_dir}/delivered.ndjson"
    fi
    [[ "$(wc -l <"${case_dir}/delivered.ndjson")" -eq "${end}" ]] \
        || paused_endpoint_fail observation "the output ledger does not hold its ${end} records"
    jq -nc --slurpfile answers "${case_dir}/answers.json" '
        ($answers[0].unanswered | map({key: tostring, value: true}) | from_entries) as $uncertain
        | inputs | select($uncertain[.sequence | tostring] != true)
    ' "${case_dir}/delivered.ndjson" >"${case_dir}/judged.ndjson" \
        || paused_endpoint_fail observation 'the judged output could not be written'
    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${case_dir}/judged.ndjson" \
        --result "${case_dir}/delivery.json" --source "posts=${case_dir}/accepted.ndjson" \
        >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || paused_endpoint_fail observation 'the strict delivery evidence cannot be judged; see paused-endpoint/delivery.txt'
    jq -n --slurpfile delivery "${case_dir}/delivery.json" --slurpfile answers "${case_dir}/answers.json" \
        --slurpfile statements "${case_dir}/statements.ndjson" \
        -f "${script_dir}/verify-paused-endpoint.jq" >"${case_dir}/verdict.json" \
        || paused_endpoint_fail observation 'could not judge the paused-endpoint evidence'
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    failure_category=product
    local finding
    while IFS= read -r finding; do
        recovery_finding "${case_dir}" "${finding}; see paused-endpoint/verdict.json"
    done < <(jq -r '.symptoms[] | "\(.name): " + ({statement, count, sources, statuses} | with_entries(select(.value != null)) | tojson)' \
        "${case_dir}/verdict.json")
    if [[ "$(jq -r '.verdict' "${case_dir}/verdict.json")" == pass && "${paused_endpoint_settled_within_bound}" != true ]]; then
        paused_endpoint_fail observation "the output did not settle within ${paused_endpoint_settle_bound}s after the posts ended; see paused-endpoint/settle.ndjson"
    fi
}

run_paused_endpoint() {
    local case_dir="${artifact_dir}/paused-endpoint"
    mkdir -p "${case_dir}" "${artifact_dir}/endpoints/control"
    recovery_traffic_startup "${case_dir}"
    paused_endpoint_settled_within_bound=false
    paused_endpoint_since="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    : >"${case_dir}/statements.ndjson"

    phase 'paused endpoint: install the graph'
    failure_category=product
    cli_command "CREATE UNPACED DOMAIN ${paused_endpoint_domain};" >"${case_dir}/create-domain.txt" 2>&1 \
        || paused_endpoint_fail product "the domain ${paused_endpoint_domain} could not be created; see paused-endpoint/create-domain.txt"
    cp "${script_dir}/fixtures/paused-endpoint.plexus" "${artifact_dir}/fixtures/paused-endpoint.plexus"
    paused_endpoint_cli "$(<"${artifact_dir}/fixtures/paused-endpoint.plexus")" >"${case_dir}/configure-plexus.txt" 2>&1 \
        || paused_endpoint_fail product 'the paused-endpoint graph could not be installed; see paused-endpoint/configure-plexus.txt'
    paused_endpoint_cli 'START;' >"${case_dir}/start.txt" 2>&1 \
        || paused_endpoint_fail product "START of ${paused_endpoint_domain} was not acknowledged; see paused-endpoint/start.txt"

    phase 'paused endpoint: posts through every node'
    failure_category=controller
    jq -nc --arg run_id "${run_id}" --argjson count "${paused_endpoint_records}" \
        -f "${script_dir}/fixtures/generate-paused-endpoint.jq" >"${artifact_dir}/endpoints/paused-input.ndjson"
    [[ "$(wc -l <"${artifact_dir}/endpoints/paused-input.ndjson")" -eq "${paused_endpoint_records}" ]] \
        || paused_endpoint_fail controller 'the paused-endpoint fixture generation was incomplete'
    rm -f "${artifact_dir}/endpoints/control/stop-endpoint"
    CHAOS_ENDPOINT_TARGETS="$(paused_endpoint_targets)" compose up --detach --no-deps paused-endpoint-load \
        || paused_endpoint_fail controller 'the paused-endpoint client could not be started'
    failure_category=product
    wait_for "${paused_endpoint_warmup_posts} posts taken through every node" "${paused_endpoint_warmup_bound}" \
        paused_endpoint_warmed_up \
        || paused_endpoint_fail product "the endpoint did not take ${paused_endpoint_warmup_posts} posts through every node before the first statement; see paused-endpoint/posts.ndjson"

    phase "paused endpoint: ${paused_endpoint_statements} statements pause the domain"
    local number
    for ((number = 1; number <= paused_endpoint_statements; number++)); do
        paused_endpoint_pause "${case_dir}" "${number}"
        sleep "${paused_endpoint_gap_seconds}"
    done
    sleep "${paused_endpoint_tail_seconds}"

    phase 'paused endpoint: the posts end'
    failure_category=controller
    touch "${artifact_dir}/endpoints/control/stop-endpoint"
    wait_for 'the paused-endpoint client stopped' "${paused_endpoint_client_bound}" paused_endpoint_client_exited \
        || paused_endpoint_fail controller 'the paused-endpoint client did not stop'
    paused_endpoint_read_ledger || paused_endpoint_fail controller 'the client ledger could not be read from its log'
    local client_id
    client_id="$(owned_service_container paused-endpoint-load)" \
        || paused_endpoint_fail controller 'the paused-endpoint client container is gone'
    run_bounded 30 docker logs "${client_id}" 1>/dev/null 2>"${case_dir}/client.stderr" || true
    jq -e -s --argjson workers "${paused_endpoint_workers}" '[.[] | select(.kind == "posts_finished")] | length == $workers' \
        "$(paused_endpoint_ledger)" >/dev/null \
        || paused_endpoint_fail controller 'a client worker did not record its end; see paused-endpoint/client.stderr'

    phase 'paused endpoint: the output settles'
    failure_category=product
    local taken
    taken="$(jq -s '[.[] | select(.kind == "post" and .status == 202)] | length' "$(paused_endpoint_ledger)")"
    paused_endpoint_settled_ends=()
    if wait_for 'the output settled' "${paused_endpoint_settle_bound}" paused_endpoint_settled "${case_dir}" "${taken}"; then
        paused_endpoint_settled_within_bound=true
    fi

    failure_category=controller
    paused_endpoint_node_logs "${case_dir}" || paused_endpoint_fail controller 'the node logs could not be read'
    check_support_containers

    paused_endpoint_verify "${case_dir}"
    recovery_final_boundary
    jq -n --arg domain "${paused_endpoint_domain}" --argjson settled "${paused_endpoint_settled_within_bound}" \
        --slurpfile answers "${case_dir}/answers.json" --slurpfile restarts "${case_dir}/restarts.json" \
        --slurpfile statements "${case_dir}/statements.ndjson" --slurpfile verdict "${case_dir}/verdict.json" \
        '{domain: $domain,
          statements: [$statements[] | {statement, duration_ms, exit_code, domain_pause}],
          posts: ($answers[0] | {posts, by_status, during_statements}),
          ingestor_restarts: $restarts[0], settled: $settled,
          verdict: $verdict[0].verdict, symptoms: $verdict[0].symptoms,
          evidence: {verdict: "paused-endpoint/verdict.json", delivery: "paused-endpoint/delivery.json",
                     answers: "paused-endpoint/answers.json", symptoms: "results/symptoms.json"}}' \
        >"${artifact_dir}/results/paused-endpoint-progress.json"
}
