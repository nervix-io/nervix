#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# altered-instances scenario: an MQTT TOPIC ingestor with SESSION CLEAN, QOS 0 and ON QUIESCE BUFFER
# changes INSTANCES down and up (3 -> 2 -> 1 -> 2 -> 3, repeated) under a steady continuous load,
# judged by a strict exact-once delivery ledger.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=endpoint-statements.sh
source "${script_dir}/endpoint-statements.sh"

altered_instances_domain=chaos_altered_instances
altered_instances_ingestor=chaos_altered_instances_source
altered_instances_mqtt_topic=chaos/kept-records
altered_instances_output_topic=chaos_altered_instances_output
altered_instances_sequence=(2 1 2 3 2 1 3)
altered_instances_records=100000
altered_instances_warmup_records=50
altered_instances_place_bound=120
altered_instances_broker_bound=60
altered_instances_warmup_bound=60
altered_instances_load_bound=60
altered_instances_settle_bound=180

altered_instances_fail() {
    recovery_fail "$@"
}

altered_instances_cli() {
    run_cli "${altered_instances_domain}" "$1"
}

altered_instances_alteration() {
    local count="$1"
    printf "ALTER MQTT TOPIC INGESTOR %s SET FROM chaos_altered_instances_mqtt TOPIC '%s' INSTANCES %s SESSION CLEAN QOS 0 MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB ON OVERFLOW DROP OLDEST;\n" \
        "${altered_instances_ingestor}" "${altered_instances_mqtt_topic}" "${count}"
}

altered_instances_broker_answers() {
    # shellcheck disable=SC2016
    compose exec -T mqtt mosquitto_sub -h 127.0.0.1 -V 5 -t '$SYS/broker/version' -C 1 -W 3 </dev/null >/dev/null 2>&1
}

altered_instances_subscribed() {
    local case_dir="$1"
    local filter="$2"
    local qos="${3:-0}"
    local container_id
    container_id="$(owned_service_container mqtt)" || return 1
    run_bounded 20 docker logs "${container_id}" >"${case_dir}/mqtt.log" 2>&1 || return 1
    grep -Fq -- " ${qos} ${filter}" "${case_dir}/mqtt.log"
}

altered_instances_warmed_up() {
    local end
    end="$(topic_end_offset "${altered_instances_output_topic}")" || return 1
    ((end >= altered_instances_warmup_records))
}

altered_instances_all_arrived() {
    local case_dir="$1"
    local published="$2"
    endpoint_statement_read_ledger kept-records-observer "${case_dir}/arrivals.ndjson" || return 1
    [[ "$(wc -l <"${case_dir}/arrivals.ndjson")" -ge "${published}" ]]
}

altered_instances_verify() {
    local case_dir="$1"
    phase 'altered instances: verdict'
    failure_category=controller
    endpoint_statement_read_ledger kept-records-observer "${case_dir}/arrivals.ndjson" \
        || altered_instances_fail controller 'the observer ledger could not be read'
    jq -c '.record' "${case_dir}/arrivals.ndjson" >"${case_dir}/accepted.ndjson" \
        || altered_instances_fail controller 'the accepted-input ledger could not be written'
    cmp -s "${case_dir}/accepted.ndjson" \
        <(head -n "$(wc -l <"${case_dir}/accepted.ndjson")" "${artifact_dir}/fixtures/kept-records-input.ndjson") \
        || altered_instances_fail controller 'the observer did not write down the records the load published, in their order; see altered-instances/arrivals.ndjson'

    failure_category=observation
    local end
    end="$(topic_end_offset "${altered_instances_output_topic}")" \
        || altered_instances_fail observation 'the output boundary could not be read'
    if ((end > 0)); then
        kcat -q -b broker:9092 -C -t "${altered_instances_output_topic}" -p 0 -o beginning -c "${end}" \
            >"${case_dir}/delivered.ndjson" 2>"${case_dir}/delivered.stderr" \
            || altered_instances_fail observation 'the output ledger could not be read'
    else
        : >"${case_dir}/delivered.ndjson"
    fi
    [[ "$(wc -l <"${case_dir}/delivered.ndjson")" -eq "${end}" ]] \
        || altered_instances_fail observation "the output ledger does not hold its ${end} records"

    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${case_dir}/delivered.ndjson" \
        --result "${case_dir}/delivery.json" --source "records=${case_dir}/accepted.ndjson" \
        >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || altered_instances_fail observation 'the strict delivery evidence cannot be judged; see altered-instances/delivery.txt'

    jq -n --slurpfile delivery "${case_dir}/delivery.json" \
        --slurpfile alterations "${case_dir}/alterations.ndjson" \
        -f "${script_dir}/verify-altered-instances.jq" >"${case_dir}/verdict.json" \
        || altered_instances_fail observation 'could not judge the altered-instances evidence'
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"

    failure_category=product
    local finding
    while IFS= read -r finding; do
        recovery_finding "${case_dir}" "${finding}; see altered-instances/verdict.json"
    done < <(jq -r '.symptoms[] | "\(.name): " + ({statement, count, sources} | with_entries(select(.value != null)) | tojson)' \
        "${case_dir}/verdict.json")
    [[ "$(jq -r '.verdict' "${case_dir}/verdict.json")" == pass ]] || return 0
    [[ "${altered_instances_settled_within_bound}" == true ]] \
        || altered_instances_fail observation "the output did not settle within ${altered_instances_settle_bound}s after the load ended; see altered-instances/settle.ndjson"
}

run_altered_instances() {
    local case_dir="${artifact_dir}/altered-instances"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"
    altered_instances_settled_within_bound=false
    : >"${case_dir}/alterations.ndjson"

    phase 'altered instances: cluster settled'
    failure_category=product
    mkdir -p "${case_dir}/placement"
    wait_for 'a settled cluster' "${altered_instances_place_bound}" cluster_settled "${case_dir}/placement" \
        || altered_instances_fail product 'the cluster did not settle before the graph was installed'

    phase 'altered instances: the MQTT broker'
    failure_category=controller
    compose up --detach --no-deps mqtt \
        || altered_instances_fail controller 'the MQTT broker could not be started'
    wait_for 'the MQTT broker answers' "${altered_instances_broker_bound}" altered_instances_broker_answers \
        || altered_instances_fail controller 'the MQTT broker did not answer'

    phase 'altered instances: install the graph'
    failure_category=product
    cli_command "CREATE UNPACED DOMAIN ${altered_instances_domain};" >"${case_dir}/create-domain.txt" 2>&1 \
        || altered_instances_fail product "the domain ${altered_instances_domain} could not be created; see altered-instances/create-domain.txt"
    cp "${script_dir}/fixtures/altered-instances.plexus" "${artifact_dir}/fixtures/altered-instances.plexus"
    altered_instances_cli "$(<"${artifact_dir}/fixtures/altered-instances.plexus")" >"${case_dir}/configure-plexus.txt" 2>&1 \
        || altered_instances_fail product 'the altered-instances graph could not be installed; see altered-instances/configure-plexus.txt'
    altered_instances_cli 'START;' >"${case_dir}/start.txt" 2>&1 \
        || altered_instances_fail product "START of ${altered_instances_domain} was not acknowledged; see altered-instances/start.txt"
    wait_for 'the ingestor subscribed' "${altered_instances_warmup_bound}" altered_instances_subscribed "${case_dir}" \
        "\$share/${altered_instances_domain}~${altered_instances_ingestor}/${altered_instances_mqtt_topic}" 0 \
        || altered_instances_fail product 'the ingestor did not subscribe to its topic; see altered-instances/mqtt.log'

    phase 'altered instances: the load and its observer'
    failure_category=controller
    jq -nc --arg run_id "${run_id}" --argjson count "${altered_instances_records}" \
        -f "${script_dir}/fixtures/generate-kept-records.jq" >"${artifact_dir}/fixtures/kept-records-input.ndjson"
    [[ "$(wc -l <"${artifact_dir}/fixtures/kept-records-input.ndjson")" -eq "${altered_instances_records}" ]] \
        || altered_instances_fail controller 'the altered-instances fixture generation was incomplete'
    rm -f "${artifact_dir}/traffic/stop-kept-records"
    compose up --detach --no-deps kept-records-observer \
        || altered_instances_fail controller 'the observer could not be started'
    wait_for 'the observer subscribed' "${altered_instances_broker_bound}" \
        altered_instances_subscribed "${case_dir}" "${altered_instances_mqtt_topic}" 1 \
        || altered_instances_fail controller 'the observer did not subscribe; see altered-instances/mqtt.log'
    compose up --detach --no-deps kept-records-load \
        || altered_instances_fail controller 'the load could not be started'
    failure_category=product
    wait_for "${altered_instances_warmup_records} records delivered" "${altered_instances_warmup_bound}" altered_instances_warmed_up \
        || altered_instances_fail product "${altered_instances_warmup_records} records did not reach the output before the first alteration"

    phase 'altered instances: changing INSTANCES under steady load'
    local step=0 count statement started_ms ended_ms duration_ms rc out_file
    for count in "${altered_instances_sequence[@]}"; do
        step=$((step + 1))
        statement="$(altered_instances_alteration "${count}")"
        out_file="${case_dir}/alter-${step}-instances-${count}.txt"
        started_ms="$(date +%s%3N)"
        rc=0
        altered_instances_cli "${statement}" >"${out_file}" 2>&1 || rc=$?
        ended_ms="$(date +%s%3N)"
        duration_ms=$((ended_ms - started_ms))
        jq -nc --argjson instances "${count}" --arg statement "${statement}" \
            --argjson duration_ms "${duration_ms}" --argjson exit_code "${rc}" \
            '{instances: $instances, statement: $statement, duration_ms: $duration_ms, exit_code: $exit_code}' \
            >>"${case_dir}/alterations.ndjson"
        sleep 1
    done

    phase 'altered instances: the load ends'
    failure_category=controller
    touch "${artifact_dir}/traffic/stop-kept-records"
    wait_for 'the load ended' "${altered_instances_load_bound}" endpoint_statement_client_exited kept-records-load \
        || altered_instances_fail controller 'the load did not end'
    endpoint_statement_read_ledger kept-records-load "${case_dir}/load.json" \
        || altered_instances_fail controller 'the log of the load could not be read'
    local published
    published="$(jq -e -s 'if length == 1 then .[0].published else empty end' "${case_dir}/load.json")" \
        || altered_instances_fail controller 'the load did not say how many records it published; see altered-instances/load.json'
    ((published < altered_instances_records)) \
        || altered_instances_fail controller "the load ran out of its ${altered_instances_records} records before the alterations ended"
    wait_for "the observer saw ${published} records" "${altered_instances_load_bound}" \
        altered_instances_all_arrived "${case_dir}" "${published}" \
        || altered_instances_fail controller 'the observer did not write down every record the load published; see altered-instances/arrivals.ndjson'

    phase 'altered instances: the output settles'
    failure_category=product
    endpoint_statement_settled_ends=()
    if wait_for 'the output settled' "${altered_instances_settle_bound}" endpoint_statement_settled \
        "${case_dir}" "${altered_instances_output_topic}" "${published}"; then
        altered_instances_settled_within_bound=true
    fi

    failure_category=controller
    check_support_containers
    local mqtt_id
    mqtt_id="$(owned_service_container mqtt)" || altered_instances_fail controller 'the MQTT broker container is gone'
    container_running "${mqtt_id}" || altered_instances_fail setup 'the MQTT broker stopped during the run'
    run_bounded 20 docker logs "${mqtt_id}" >"${case_dir}/mqtt.log" 2>&1 || true

    altered_instances_verify "${case_dir}"
    recovery_final_boundary
    jq -n --arg domain "${altered_instances_domain}" \
        --argjson settled "${altered_instances_settled_within_bound}" \
        --argjson published "${published}" \
        --slurpfile verdict "${case_dir}/verdict.json" \
        '{domain: $domain, published: $published, alterations: $verdict[0].alterations,
          settled: $settled, verdict: $verdict[0].verdict, symptoms: $verdict[0].symptoms,
          evidence: {verdict: "altered-instances/verdict.json", delivery: "altered-instances/delivery.json",
                     symptoms: "results/symptoms.json"}}' \
        >"${artifact_dir}/results/altered-instances-progress.json"
}
