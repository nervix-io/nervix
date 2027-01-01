#!/usr/bin/env bash
# Run a real secured Elasticsearch stream through a planned emitter move in the shared cluster.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=endpoint-statements.sh
source "${script_dir}/endpoint-statements.sh"

elasticsearch_domain=chaos_elasticsearch
elasticsearch_stream=chaos-elasticsearch-events

elasticsearch_operator() {
    run_bounded 35 curl --silent --show-error --fail-with-body --max-time 30 \
        --cacert "${CHAOS_ELASTICSEARCH_TLS_DIR}/ca.pem" \
        --netrc-file "${CHAOS_ELASTICSEARCH_TLS_DIR}/operator.netrc" \
        "$@" "https://localhost:${elasticsearch_port}/${elasticsearch_path}"
}

elasticsearch_load_serving() {
    local ledger="$1"
    endpoint_statement_read_ledger elasticsearch-rollover-load "${ledger}" \
        && jq -es 'any(.[]; .kind == "post" and .status == 200)' "${ledger}" >/dev/null
}

elasticsearch_emitter_placed() {
    local node="$1" evidence="$2"
    run_cli "${elasticsearch_domain}" 'DESCRIBE EMITTER archive_events;' >"${evidence}" 2>&1 \
        && grep -Fxq "owner: ${node}" "${evidence}" \
        && grep -Fxq 'status: OK' "${evidence}"
}

elasticsearch_rollover_fixture() {
    local case_dir="$1"
    phase 'elasticsearch rollover: provision the secured stream'
    failure_category=setup
    compose up --detach --no-deps elasticsearch || recovery_fail setup 'Elasticsearch did not start'
    local port
    port="$(compose port elasticsearch 9200)" || recovery_fail setup 'Elasticsearch exposes no loopback HTTPS port'
    elasticsearch_port="${port##*:}"
    local secret_dir="${CHAOS_ELASTICSEARCH_TLS_DIR}"
    (umask 077; printf 'machine localhost login elastic password %s\n' "$(<"${secret_dir}/bootstrap-password")" >"${secret_dir}/operator.netrc")
    local elasticsearch_path='_cluster/health?wait_for_status=yellow&timeout=5s'
    wait_for 'the secured Elasticsearch service answers' 120 elasticsearch_operator \
        >"${case_dir}/health.txt" 2>&1 || recovery_fail setup 'the secured Elasticsearch service did not answer'

    elasticsearch_path='_index_template/chaos-events' elasticsearch_operator --request PUT \
        --header 'Content-Type: application/json' --data-binary @- >"${case_dir}/template.json" <<'JSON'
{
  "index_patterns": ["chaos-elasticsearch-events"],
  "data_stream": {},
  "template": {
    "settings": {"number_of_replicas": 0},
    "mappings": {"dynamic": "strict", "_source": {"enabled": true},
      "properties": {"@timestamp": {"type": "date_nanos"}, "sequence": {"type": "long"}}}
  }
}
JSON
    elasticsearch_path="_data_stream/${elasticsearch_stream}" elasticsearch_operator --request PUT \
        >"${case_dir}/provision.json"
    (
        umask 077
        mkdir -p "${secret_dir}/writer"
        cp "${secret_dir}/ca.pem" "${secret_dir}/writer/ca.pem"
        elasticsearch_path='_security/api_key' elasticsearch_operator --request POST \
            --header 'Content-Type: application/json' --data-binary @- <<'JSON' \
            | jq -er '.encoded' >"${secret_dir}/writer/encoded-api-key"
{
  "name": "chaos-stream-writer", "expiration": "1h",
  "role_descriptors": {"stream-writer": {"indices": [{
    "names": ["chaos-elasticsearch-events"], "privileges": ["create_doc", "view_index_metadata"]
  }]}}
}
JSON
        chmod 0755 "${secret_dir}/writer"
        chmod 0644 "${secret_dir}/writer/"*
    )
}

elasticsearch_rollover_finish() {
    local case_dir="$1"
    local verdict="${case_dir}/verdict.json"
    jq -e '.in_flight_during_move_and_rollover > 0' "${verdict}" >/dev/null \
        || recovery_fail injection 'no producer request overlapped both the move and the rollover'
    cp "${verdict}" "${artifact_dir}/results/symptoms.json"
    cp "${verdict}" "${artifact_dir}/results/elasticsearch-rollover-progress.json"
    if ! jq -e '.passed' "${verdict}" >/dev/null; then
        recovery_finding "${case_dir}" 'elasticsearch-ledger-mismatch; see elasticsearch-rollover/verdict.json'
    fi
    recovery_final_boundary
}

run_elasticsearch_rollover() {
    local case_dir="${artifact_dir}/elasticsearch-rollover"
    mkdir -p "${case_dir}" "${CHAOS_ENDPOINT_DIR}/control"
    recovery_traffic_startup "${case_dir}"
    elasticsearch_rollover_fixture "${case_dir}"

    phase 'elasticsearch rollover: install and place the stream emitter'
    failure_category=product
    cli_command "CREATE UNPACED DOMAIN ${elasticsearch_domain};" >"${case_dir}/domain.txt" 2>&1
    run_cli "${elasticsearch_domain}" 'CREATE RESOURCE identity;' >"${case_dir}/resource.txt" 2>&1
    compose run --rm --no-deps -T -v "${CHAOS_ELASTICSEARCH_TLS_DIR}/writer:/chaos-resource:ro" admin \
        nervix-cli --server "http://${cli_host}:47391" --domain "${elasticsearch_domain}" \
        --password "${CHAOS_PASSWORD}" --command "UPLOAD RESOURCE identity VERSION '/chaos-resource';" \
        </dev/null >"${case_dir}/upload.txt" 2>&1
    grep -Fxq 'uploaded resource version 1' "${case_dir}/upload.txt" \
        || recovery_fail product 'the packaged CLI did not upload the scoped writer resource'
    cp "${script_dir}/fixtures/elasticsearch-rollover.plexus" "${artifact_dir}/fixtures/"
    run_cli "${elasticsearch_domain}" "$(<"${artifact_dir}/fixtures/elasticsearch-rollover.plexus")" \
        >"${case_dir}/configure.txt" 2>&1 || recovery_fail product 'the stream graph could not be installed'
    run_cli "${elasticsearch_domain}" 'START;' >"${case_dir}/start.txt" 2>&1
    run_cli "${elasticsearch_domain}" 'RELOCATE EMITTER archive_events ONTO NODE node-3 IGNORE PREFERENCES;' \
        >"${case_dir}/place-emitter.txt" 2>&1
    run_cli "${elasticsearch_domain}" 'RELOCATE RELAY events ONTO NODE node-2 IGNORE PREFERENCES;' \
        >"${case_dir}/place-relay.txt" 2>&1
    wait_for 'the emitter is ready on node-3' 60 elasticsearch_emitter_placed node-3 "${case_dir}/before.txt" \
        || recovery_fail product 'the stream emitter did not become ready on node-3'

    phase 'elasticsearch rollover: move the emitter while the stream rolls over under load'
    local records="${CHAOS_ENDPOINT_DIR}/elasticsearch-events.ndjson"
    jq -nc --argjson count 512 'range(0; $count) | {sequence: ., event_id: "event-\(.)", observed_at: "2026-12-27T18:00:00.123456789Z"}' >"${records}"
    compose up --detach --no-deps elasticsearch-rollover-load
    wait_for 'an upstream producer sees a successful write' 60 elasticsearch_load_serving "${case_dir}/posts.ndjson" \
        || recovery_fail product 'the stream writer acknowledged no event before rollover'

    endpoint_statement_make "${case_dir}" "${elasticsearch_domain}" 1 \
        'RELOCATE EMITTER archive_events ONTO NODE node-1 IGNORE PREFERENCES;' 90 &
    local move_pid=$!
    local rollover_start rollover_end rollover_status=0
    rollover_start="$(epoch_ms)"
    elasticsearch_path="${elasticsearch_stream}/_rollover" elasticsearch_operator --request POST \
        >"${case_dir}/rollover.json" || rollover_status=$?
    rollover_end="$(epoch_ms)"
    wait "${move_pid}"
    ((rollover_status == 0)) || recovery_fail injection 'Elasticsearch did not roll over the stream'
    jq -e '.rolled_over and (.old_index != .new_index)' "${case_dir}/rollover.json" >/dev/null \
        || recovery_fail injection 'Elasticsearch did not report a changed write index'
    jq -e '.exit_code == 0' "${case_dir}/statements.ndjson" >/dev/null \
        || recovery_fail product 'the planned emitter move failed'
    wait_for 'the emitter is ready on node-1' 60 elasticsearch_emitter_placed node-1 "${case_dir}/after.txt" \
        || recovery_fail product 'the stream emitter did not become ready on node-1'
    wait_for 'the producer finishes its independent ledger' 180 endpoint_statement_client_exited elasticsearch-rollover-load \
        || recovery_fail product 'the producer did not finish its requests'
    endpoint_statement_read_ledger elasticsearch-rollover-load "${case_dir}/posts.ndjson"
    run_cli "${elasticsearch_domain}" 'STOP;' >"${case_dir}/stop.txt" 2>&1
    check_support_containers

    phase 'elasticsearch rollover: check every acknowledgement and stored document'
    failure_category=observation
    elasticsearch_path="${elasticsearch_stream}/_refresh" elasticsearch_operator --request POST >"${case_dir}/refresh.json"
    elasticsearch_path="${elasticsearch_stream}/_search?size=513&track_total_hits=true" elasticsearch_operator >"${case_dir}/documents.json"
    jq -n --argjson rollover_start "${rollover_start}" --argjson rollover_end "${rollover_end}" \
        --slurpfile requests "${records}" --slurpfile posts "${case_dir}/posts.ndjson" \
        --slurpfile move "${case_dir}/statements.ndjson" --slurpfile rollover "${case_dir}/rollover.json" \
        --slurpfile search "${case_dir}/documents.json" -f "${script_dir}/verify-elasticsearch-rollover.jq" \
        >"${case_dir}/verdict.json"
    elasticsearch_rollover_finish "${case_dir}"
}
