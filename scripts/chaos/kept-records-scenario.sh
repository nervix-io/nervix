#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# kept-records scenario: an ingestor that reads an MQTT broker is altered while its pause ends before
# its next copy starts, judged by a strict delivery ledger.
#
# The domain chaos_kept_records installs fixtures/kept-records.plexus. Its one ingestor subscribes to
# a topic and keeps what arrives while it is paused, ON QUIESCE BUFFER. With a persistent session
# at QoS 1, the ingestor acknowledges each record it retains. With a clean session at QoS 0, the
# broker keeps nothing for a disconnected ingestor. Both variants send the records through a relay
# parametrized by branch and an emitter that keeps their order, all to one Kafka topic.
#
# compose.kept-records.yaml starts the MQTT broker, a load that publishes one record after another
# (mqtt-load.sh), and an observer that writes down when each record reached the broker. The load is
# slower than the ingestor, which so works off what a pause left waiting. What it has not read when the
# next pause begins goes into that pause's buffer, before the records that arrive meanwhile.
#
# The run alters the ingestor again and again, each time only to name another codec that decodes alike.
# Such an alteration pauses the ingestor, stops its copy and starts the next one once every node has
# prepared the change, and ENTITY_GATE_DEADLINE limits how long the pause lasts. So a node that answers
# late keeps the ingestor without a copy, whatever that node runs itself. The run has one: a follower,
# cordoned before the domain is created, so nothing of the graph is on it, whose packets reach the other
# nodes half a second late while the ingestor is altered. pause-limits.sh chooses a limit that passes in
# the middle of that half second, so the pause ends while nothing could deliver what it kept. The
# alterations go on until enough pauses had ended like that. A pause that ended before the copy stopped
# would let that copy read again, and the broker would repeat what it had not acknowledged by its stop;
# half a second is far more than the start of a pause varies by. It takes three nodes: a single one has
# no other to wait for.
#
# Nobody may notice. The verdict (verify-kept-records.jq) requires every record the broker took to
# arrive exactly once and each branch's records in the order they were published. A failing verdict
# names its symptoms in results/symptoms.json, which an expected failure (--expect-failure) matches.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=endpoint-statements.sh
source "${script_dir}/endpoint-statements.sh"
# shellcheck source=pause-limits.sh
source "${script_dir}/pause-limits.sh"
# shellcheck source=node-faults.sh
source "${script_dir}/node-faults.sh"

kept_records_domain=chaos_kept_records
kept_records_ingestor=chaos_kept_records_source
kept_records_mqtt_topic=chaos/kept-records
kept_records_output_topic=chaos_kept_records_output
kept_records_session="${kept_records_session:-persistent}"
# The codecs an alteration names in turn, first the one the ingestor does not have yet.
kept_records_codecs=(chaos_kept_records_json_again chaos_kept_records_json)
# How late the packets of the slow node reach the others, in milliseconds. A node waits a second for the
# answer to a health probe, so the slow one stays a member.
kept_records_delay_ms=500
kept_records_slow_node=""
# How many pauses must have ended without a copy of the ingestor, and the records each must have kept.
kept_records_outlasting_pauses=3
kept_records_outlasting_records=20
# How long before its node logs the stop a copy may take its last record, in milliseconds.
kept_records_stop_margin_ms=5
# The records the load may publish: it stops on the controller's word long before its input ends.
kept_records_records=100000
# The records that must have reached the output before the first alteration.
kept_records_warmup_records=100
# External bounds, in seconds.
kept_records_place_bound=120
kept_records_broker_bound=60
kept_records_warmup_bound=60
kept_records_load_bound=60
kept_records_settle_bound=180

kept_records_fail() {
    recovery_fail "$@"
}

kept_records_cli() {
    run_cli "${kept_records_domain}" "$1"
}

# The alteration that makes the ingestor decode with CODEC. Both codecs decode alike, so it changes
# nothing but the copy that runs.
kept_records_alteration() {
    local codec="$1"
    printf 'ALTER MQTT TOPIC INGESTOR %s SET DECODE USING %s;\n' "${kept_records_ingestor}" "${codec}"
}

kept_records_write_graph() {
    if [[ "${kept_records_session}" == clean ]]; then
        sed 's/SESSION PERSISTENT QOS 1 MODE ACK SEQUENTIAL ACK TIMEOUT 2m RETRY POLICY BACKOFF 200ms MAX 5s ON QUIESCE/SESSION CLEAN QOS 0 MODE NO ACK ON QUIESCE/' \
            "${script_dir}/fixtures/kept-records.plexus" >"$1"
    else
        cp "${script_dir}/fixtures/kept-records.plexus" "$1"
    fi
}

# Chooses the node that will answer late, a follower, and keeps the graph off it. Sets
# kept_records_slow_node.
kept_records_place() {
    local case_dir="$1"
    local leader node
    mkdir -p "${case_dir}/placement"
    wait_for 'a settled cluster' "${kept_records_place_bound}" cluster_settled "${case_dir}/placement" \
        || kept_records_fail product 'the cluster did not settle before the graph was installed'
    leader="$(<"${case_dir}/placement/leader.txt")"
    for node in "${node_names[@]}"; do
        [[ "${node}" == "${leader}" ]] || kept_records_slow_node="${node}"
    done
    cli_command "CORDON NODE ${kept_records_slow_node};" >"${case_dir}/placement/cordon.txt" 2>&1 \
        || kept_records_fail product "CORDON NODE ${kept_records_slow_node} was refused; see kept-records/placement/cordon.txt"
}

# Requires that the graph runs, and no part of it on the slow node, so only the alterations wait for that.
kept_records_placed() {
    local units="$1/placement/units"
    cli_command 'SHOW CLUSTER STATUS;' >"${units}.txt" 2>&1 \
        || kept_records_fail product 'the owners of the graph could not be read; see kept-records/placement/units.txt'
    jq -L "${script_dir}" -Rs --arg domain "${kept_records_domain}" '
        include "cluster-status-units";
        [status_units[] | select(.domain == $domain and .owner != "-")]' "${units}.txt" >"${units}.json" \
        || kept_records_fail observation 'the owners of the graph could not be judged; see kept-records/placement/units.txt'
    jq -e --arg slow "${kept_records_slow_node}" 'length > 0 and all(.[]; .owner != $slow)' "${units}.json" >/dev/null \
        || kept_records_fail injection "a part of the graph runs on the cordoned ${kept_records_slow_node}, or none runs; see kept-records/placement/units.json"
}

# The service of the slow node, and the name of the injector that delays it.
kept_records_slow_host() {
    printf 'nervix-%s\n' "${kept_records_slow_node##*-}"
}

kept_records_slow_injector() {
    printf '%s-slow-node\n' "${project_name}"
}

# Delays every packet the slow node sends to the other nodes, until kept_records_slow_heal.
kept_records_slow_start() {
    local case_dir="$1"
    local slow_host host
    local addresses=()
    slow_host="$(kept_records_slow_host)"
    for host in "${node_hosts[@]}"; do
        [[ "${host}" == "${slow_host}" ]] || addresses+=("$(node_address "${host}")")
    done
    mkdir -p "${case_dir}/slow-node"
    node_fault_netem_start "${case_dir}/slow-node" "$(kept_records_slow_injector)" "${slow_host}" node \
        "${addresses[*]}" "${overall_timeout}" "delay ${kept_records_delay_ms}ms" \
        delay --time "${kept_records_delay_ms}" --jitter 0 --correlation 0
}

# Ends the delay and lets the scheduler use the node again.
kept_records_slow_heal() {
    local case_dir="$1"
    failure_category=injection
    node_fault_netem_heal "${case_dir}/slow-node" "$(kept_records_slow_injector)" "$(kept_records_slow_host)"
    failure_category=product
    cli_command "UNCORDON NODE ${kept_records_slow_node};" >"${case_dir}/placement/uncordon.txt" 2>&1 \
        || kept_records_fail product "UNCORDON NODE ${kept_records_slow_node} was refused; see kept-records/placement/uncordon.txt"
}

# True once the MQTT broker answers a client.
kept_records_broker_answers() {
    # The broker names its own topics with a dollar sign.
    # shellcheck disable=SC2016
    compose exec -T mqtt mosquitto_sub -h 127.0.0.1 -V 5 -t '$SYS/broker/version' -C 1 -W 3 </dev/null >/dev/null 2>&1
}

# True once the broker's log names the subscription of a client to FILTER.
kept_records_subscribed() {
    local case_dir="$1"
    local filter="$2"
    local qos="${3:-1}"
    local container_id
    container_id="$(owned_service_container mqtt)" || return 1
    run_bounded 20 docker logs "${container_id}" >"${case_dir}/mqtt.log" 2>&1 || return 1
    grep -Fq -- " ${qos} ${filter}" "${case_dir}/mqtt.log"
}

# True once the output holds the first records.
kept_records_warmed_up() {
    local end
    end="$(topic_end_offset "${kept_records_output_topic}")" || return 1
    ((end >= kept_records_warmup_records))
}

# Reads the observer's ledger again, and which pauses ended without a copy and what they kept by then.
kept_records_observe() {
    local case_dir="$1"
    endpoint_statement_read_ledger kept-records-observer "${case_dir}/arrivals.ndjson" \
        && jq -n --slurpfile holds "${case_dir}/holds.ndjson" --argjson stop_margin_ms "${kept_records_stop_margin_ms}" \
            -f "${script_dir}/kept-records-pauses.jq" "${case_dir}/arrivals.ndjson" >"${case_dir}/pauses.json" \
        || kept_records_fail controller 'what the pauses kept could not be read from the observer'
}

# True once enough pauses had ended without a copy of the ingestor, each with enough records.
kept_records_outlasted() {
    local case_dir="$1"
    local observed=kept
    if [[ "${kept_records_session}" == clean ]]; then
        observed=between_copies
    fi
    jq -e --argjson pauses "${kept_records_outlasting_pauses}" --argjson records "${kept_records_outlasting_records}" \
        --arg observed "${observed}" '(map(select((.[$observed] | length) >= $records)) | length) >= $pauses' \
        "${case_dir}/pauses.json" >/dev/null
}

# True once the observer has written down PUBLISHED records.
kept_records_all_arrived() {
    local case_dir="$1"
    local published="$2"
    endpoint_statement_read_ledger kept-records-observer "${case_dir}/arrivals.ndjson" || return 1
    [[ "$(wc -l <"${case_dir}/arrivals.ndjson")" -ge "${published}" ]]
}

# Records each symptom of CASE_DIR/verdict.json as a finding. A symptom speaks for itself. A run that
# shows none passes only if it met what it is for and its output came to rest.
kept_records_conclude() {
    local case_dir="$1"
    local finding
    if [[ "${kept_records_session}" == clean ]]; then
        kept_records_outlasted "${case_dir}" \
            || kept_records_fail injection 'too few records reached the broker between ingestor copies; see kept-records/pauses.json'
    fi
    failure_category=product
    while IFS= read -r finding; do
        recovery_finding "${case_dir}" "${finding}; see kept-records/verdict.json"
    done < <(jq -r '.symptoms[] | "\(.name): " + ({statement, count, sources} | with_entries(select(.value != null)) | tojson)' \
        "${case_dir}/verdict.json")
    [[ "$(jq -r '.verdict' "${case_dir}/verdict.json")" == pass ]] || return 0
    kept_records_outlasted "${case_dir}" \
        || kept_records_fail injection 'too few pauses ended without a copy of the ingestor, or they kept too little; see kept-records/alterations.ndjson, holds.ndjson and pauses.json'
    [[ "${kept_records_settled_within_bound}" == true ]] \
        || kept_records_fail observation "the output did not settle within ${kept_records_settle_bound}s after the load ended; see kept-records/settle.ndjson"
}

# Judges the run into CASE_DIR/verdict.json.
kept_records_verify() {
    local case_dir="$1"
    phase 'kept records: verdict'
    failure_category=controller
    kept_records_observe "${case_dir}"
    jq -c '.record' "${case_dir}/arrivals.ndjson" >"${case_dir}/accepted.ndjson" \
        || kept_records_fail controller 'the accepted-input ledger could not be written'
    cmp -s "${case_dir}/accepted.ndjson" \
        <(head -n "$(wc -l <"${case_dir}/accepted.ndjson")" "${artifact_dir}/fixtures/kept-records-input.ndjson") \
        || kept_records_fail controller 'the observer did not write down the records the load published, in their order; see kept-records/arrivals.ndjson'

    failure_category=observation
    local end
    end="$(topic_end_offset "${kept_records_output_topic}")" \
        || kept_records_fail observation 'the output boundary could not be read'
    if ((end > 0)); then
        kcat -q -b broker:9092 -C -t "${kept_records_output_topic}" -p 0 -o beginning -c "${end}" \
            >"${case_dir}/delivered.ndjson" 2>"${case_dir}/delivered.stderr" \
            || kept_records_fail observation 'the output ledger could not be read'
    else
        : >"${case_dir}/delivered.ndjson"
    fi
    [[ "$(wc -l <"${case_dir}/delivered.ndjson")" -eq "${end}" ]] \
        || kept_records_fail observation "the output ledger does not hold its ${end} records"
    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${case_dir}/delivered.ndjson" \
        --result "${case_dir}/delivery.json" --source "records=${case_dir}/accepted.ndjson" \
        >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || kept_records_fail observation 'the strict delivery evidence cannot be judged; see kept-records/delivery.txt'
    jq -n --slurpfile delivery "${case_dir}/delivery.json" --slurpfile delivered "${case_dir}/delivered.ndjson" \
        --slurpfile alterations "${case_dir}/alterations.ndjson" --slurpfile pauses "${case_dir}/pauses.json" \
        -f "${script_dir}/verify-kept-records.jq" >"${case_dir}/verdict.json" \
        || kept_records_fail observation 'could not judge the kept-records evidence'
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    kept_records_conclude "${case_dir}"
}

run_kept_records() {
    local case_dir="${artifact_dir}/kept-records"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"
    kept_records_settled_within_bound=false
    : >"${case_dir}/alterations.ndjson"
    : >"${case_dir}/holds.ndjson"

    phase 'kept records: a node without the graph'
    failure_category=product
    kept_records_place "${case_dir}"

    phase 'kept records: the MQTT broker'
    failure_category=controller
    compose up --detach --no-deps mqtt \
        || kept_records_fail controller 'the MQTT broker could not be started'
    wait_for 'the MQTT broker answers' "${kept_records_broker_bound}" kept_records_broker_answers \
        || kept_records_fail controller 'the MQTT broker did not answer'

    phase 'kept records: install the graph'
    failure_category=product
    cli_command "CREATE UNPACED DOMAIN ${kept_records_domain};" >"${case_dir}/create-domain.txt" 2>&1 \
        || kept_records_fail product "the domain ${kept_records_domain} could not be created; see kept-records/create-domain.txt"
    kept_records_write_graph "${artifact_dir}/fixtures/kept-records.plexus"
    kept_records_cli "$(<"${artifact_dir}/fixtures/kept-records.plexus")" >"${case_dir}/configure-plexus.txt" 2>&1 \
        || kept_records_fail product 'the kept-records graph could not be installed; see kept-records/configure-plexus.txt'
    kept_records_cli 'START;' >"${case_dir}/start.txt" 2>&1 \
        || kept_records_fail product "START of ${kept_records_domain} was not acknowledged; see kept-records/start.txt"
    # The first records exercise the ingestor only once it has subscribed.
    local qos=1
    if [[ "${kept_records_session}" == clean ]]; then
        qos=0
    fi
    wait_for 'the ingestor subscribed' "${kept_records_warmup_bound}" kept_records_subscribed "${case_dir}" \
        "\$share/${kept_records_domain}~${kept_records_ingestor}/${kept_records_mqtt_topic}" "${qos}" \
        || kept_records_fail product 'the ingestor did not subscribe to its topic; see kept-records/mqtt.log'

    phase 'kept records: the load and its observer'
    failure_category=controller
    jq -nc --arg run_id "${run_id}" --argjson count "${kept_records_records}" \
        -f "${script_dir}/fixtures/generate-kept-records.jq" >"${artifact_dir}/fixtures/kept-records-input.ndjson"
    [[ "$(wc -l <"${artifact_dir}/fixtures/kept-records-input.ndjson")" -eq "${kept_records_records}" ]] \
        || kept_records_fail controller 'the kept-records fixture generation was incomplete'
    rm -f "${artifact_dir}/traffic/stop-kept-records"
    compose up --detach --no-deps kept-records-observer \
        || kept_records_fail controller 'the observer could not be started'
    wait_for 'the observer subscribed' "${kept_records_broker_bound}" \
        kept_records_subscribed "${case_dir}" "${kept_records_mqtt_topic}" \
        || kept_records_fail controller 'the observer did not subscribe; see kept-records/mqtt.log'
    compose up --detach --no-deps kept-records-load \
        || kept_records_fail controller 'the load could not be started'
    failure_category=product
    wait_for "${kept_records_warmup_records} records delivered" "${kept_records_warmup_bound}" kept_records_warmed_up \
        || kept_records_fail product "${kept_records_warmup_records} records did not reach the output before the first alteration"
    kept_records_placed "${case_dir}"

    phase "kept records: ${kept_records_slow_node} answers late"
    kept_records_slow_start "${case_dir}"

    phase 'kept records: alterations outlast the pause of the ingestor'
    pause_limits_run "${case_dir}" "${kept_records_domain}" "${kept_records_ingestor}" \
        kept_records_alteration kept_records_observe kept_records_outlasted "${kept_records_codecs[@]}"

    phase "kept records: ${kept_records_slow_node} answers in time again"
    kept_records_slow_heal "${case_dir}"

    phase 'kept records: the load ends'
    failure_category=controller
    touch "${artifact_dir}/traffic/stop-kept-records"
    wait_for 'the load ended' "${kept_records_load_bound}" endpoint_statement_client_exited kept-records-load \
        || kept_records_fail controller 'the load did not end, or the broker did not acknowledge all it published'
    endpoint_statement_read_ledger kept-records-load "${case_dir}/load.json" \
        || kept_records_fail controller 'the log of the load could not be read'
    local published
    published="$(jq -e -s 'if length == 1 then .[0].published else empty end' "${case_dir}/load.json")" \
        || kept_records_fail controller 'the load did not say how many records it published; see kept-records/load.json'
    ((published < kept_records_records)) \
        || kept_records_fail controller "the load ran out of its ${kept_records_records} records before the alterations ended"
    wait_for "the observer saw ${published} records" "${kept_records_load_bound}" \
        kept_records_all_arrived "${case_dir}" "${published}" \
        || kept_records_fail controller 'the observer did not write down every record the load published; see kept-records/arrivals.ndjson'

    phase 'kept records: the output settles'
    failure_category=product
    endpoint_statement_settled_ends=()
    if wait_for 'the output settled' "${kept_records_settle_bound}" endpoint_statement_settled \
        "${case_dir}" "${kept_records_output_topic}" "${published}"; then
        kept_records_settled_within_bound=true
    fi

    failure_category=controller
    check_support_containers
    local mqtt_id
    mqtt_id="$(owned_service_container mqtt)" || kept_records_fail controller 'the MQTT broker container is gone'
    container_running "${mqtt_id}" || kept_records_fail setup 'the MQTT broker stopped during the run'
    run_bounded 20 docker logs "${mqtt_id}" >"${case_dir}/mqtt.log" 2>&1 || true

    kept_records_verify "${case_dir}"
    recovery_final_boundary
    jq -n --arg domain "${kept_records_domain}" --arg session "${kept_records_session}" \
        --argjson settled "${kept_records_settled_within_bound}" \
        --argjson published "${published}" --slurpfile alterations "${case_dir}/alterations.ndjson" \
        --slurpfile verdict "${case_dir}/verdict.json" --arg slow_node "${kept_records_slow_node}" \
        --argjson delay_ms "${kept_records_delay_ms}" \
        '{domain: $domain, mqtt_session: $session, published: $published, slow_node: {node: $slow_node, delay_ms: $delay_ms},
          alterations: [$alterations[] | {statement, limit_ms, duration_ms, exit_code, expired}],
          outlasted_pauses: $verdict[0].pauses, settled: $settled,
          verdict: $verdict[0].verdict, symptoms: $verdict[0].symptoms,
          evidence: {verdict: "kept-records/verdict.json", delivery: "kept-records/delivery.json",
                     pauses: "kept-records/pauses.json", symptoms: "results/symptoms.json"}}' \
        >"${artifact_dir}/results/kept-records-progress.json"
}
