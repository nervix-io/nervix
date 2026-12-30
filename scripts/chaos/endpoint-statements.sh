#!/usr/bin/env bash
# Sourced by the scenarios whose clients keep an ingestor busy while statements change its domain,
# such as paused-endpoint, kept-connections, kept-records, stopped-requests and snowflake-appends,
# after recovery-scenario.sh. Owns what they share: the nodes' listeners, the client's ledger and the
# end of its container, one statement at a time with its record, when a STOP began, the restarts of an
# ingestor in the node logs, and an output at rest.

# The HTTP listener of every node, as an endpoint client addresses them.
endpoint_statement_targets() {
    local targets=()
    local host
    for host in "${node_hosts[@]}"; do
        targets+=("${host}:8080")
    done
    local IFS=,
    printf '%s\n' "${targets[*]}"
}

# Reads what the client SERVICE has written to standard output so far into FILE, replacing it in one
# rename. The client writes its diagnostics to standard error, which this discards.
endpoint_statement_read_ledger() {
    local service="$1"
    local file="$2"
    local container_id
    container_id="$(owned_service_container "${service}")" || return 1
    run_bounded 30 docker logs "${container_id}" 2>/dev/null >"${file}.next" || return 1
    mv "${file}.next" "${file}"
}

# True when the client container SERVICE has exited with status zero.
endpoint_statement_client_exited() {
    local container_id
    container_id="$(owned_service_container "$1")" || return 1
    load_exited_cleanly "${container_id}"
}

# Makes statement NUMBER, TEXT, on DOMAIN through the packaged CLI, within BOUND seconds, and appends
# its record to CASE_DIR/statements.ndjson: when it was requested and answered, its exit status, and
# whether its answer reports that it paused the domain. CASE_DIR keeps the answer itself.
endpoint_statement_make() {
    local case_dir="$1"
    local domain="$2"
    local number="$3"
    local text="$4"
    local bound="$5"
    local answer="${case_dir}/statement-${number}.txt"
    local requested_ms answered_ms
    local status=0
    requested_ms="$(epoch_ms)"
    (
        local compose_call_timeout="${bound}"
        run_cli "${domain}" "${text}"
    ) >"${answer}" 2>&1 || status=$?
    answered_ms="$(epoch_ms)"
    local paused=false
    if grep -Fq 'quiesce level: DOMAIN_PAUSE' "${answer}"; then
        paused=true
    fi
    jq -nc --argjson statement "${number}" --arg text "${text}" --argjson requested_ms "${requested_ms}" \
        --argjson answered_ms "${answered_ms}" --argjson exit_code "${status}" --argjson paused "${paused}" \
        '{statement: $statement, text: $text, requested_ms: $requested_ms, answered_ms: $answered_ms,
          duration_ms: ($answered_ms - $requested_ms), exit_code: $exit_code, domain_pause: $paused}' \
        >>"${case_dir}/statements.ndjson"
    printf 'statement %s answered in %sms with exit %s: %s\n' "${number}" "$((answered_ms - requested_ms))" \
        "${status}" "$(tr '\n' ' ' <"${answer}")"
}

# When the domain began to stop, in epoch milliseconds, as the answer of a STOP in FILE tells it: the
# CLI names the time the leader recorded the stop it waits for. null when the answer names none.
endpoint_statement_stopping_ms() {
    jq -nRc '
        [inputs
         | capture("^STOP waits since (?<second>[0-9-]+T[0-9:]+)(\\.(?<fraction>[0-9]+))?\\+00:00 under id ")
         | (.second + "Z" | fromdateiso8601) * 1000
           + ("1" + ((.fraction // "") + "000")[0:3] | tonumber) - 1000]
        | .[0]' "$1"
}

# True once TOPIC holds at least TAKEN records and has not moved for three observations in a row, five
# seconds apart, or has not moved for six when it holds fewer. Appends every observation to
# CASE_DIR/settle.ndjson. A scenario empties the observations before it waits.
endpoint_statement_settled_ends=()
endpoint_statement_settled() {
    local case_dir="$1"
    local topic="$2"
    local taken="$3"
    local end
    end="$(topic_end_offset "${topic}")" || return 1
    endpoint_statement_settled_ends+=("${end}")
    jq -nc --argjson at_ms "$(epoch_ms)" --argjson output_end "${end}" --argjson taken "${taken}" \
        '{at_ms: $at_ms, output_end: $output_end, taken: $taken}' >>"${case_dir}/settle.ndjson"
    local count="${#endpoint_statement_settled_ends[@]}"
    local needed=3
    ((end >= taken)) || needed=6
    local index
    for ((index = count - needed; index < count - 1; index++)); do
        if ((index < 0)) || [[ "${endpoint_statement_settled_ends[${index}]}" != "${end}" ]]; then
            sleep 4
            return 1
        fi
    done
}

# How many lines of the node log FILE report MESSAGE about INGESTOR, whether the node writes its
# fields as key="value" or as JSON.
endpoint_statement_ingestor_events() {
    local file="$1"
    local message="$2"
    local ingestor="$3"
    grep -F "${message}" "${file}" | grep -cE "ingestor[\"=:]+${ingestor}\"" || true
}

# Keeps what every node logged after SINCE as CASE_DIR/node-HOST.log, and counts how often the
# rebuilds stopped and started INGESTOR, into CASE_DIR/restarts.json.
endpoint_statement_restarts() {
    local case_dir="$1"
    local since="$2"
    local ingestor="$3"
    local host container_id
    local stops=0 starts=0 count
    for host in "${node_hosts[@]}"; do
        container_id="$(owned_service_container "${host}")" || return 1
        run_bounded 30 docker logs --since "${since}" "${container_id}" \
            >"${case_dir}/node-${host}.log" 2>&1 || return 1
        count="$(endpoint_statement_ingestor_events "${case_dir}/node-${host}.log" 'stopped ingestor instance' "${ingestor}")"
        stops=$((stops + count))
        count="$(endpoint_statement_ingestor_events "${case_dir}/node-${host}.log" 'started ingestor instance' "${ingestor}")"
        starts=$((starts + count))
    done
    jq -n --argjson stops "${stops}" --argjson starts "${starts}" \
        '{ingestor_stops: $stops, ingestor_starts: $starts}' >"${case_dir}/restarts.json"
}
