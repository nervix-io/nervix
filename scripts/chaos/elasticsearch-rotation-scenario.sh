#!/usr/bin/env bash
# Sourced by run-baseline.sh. Every input is posted once, while the packaged nodes change the
# writer's mounted bearer token, relocate its emitter, and drain the node that received it.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"

elasticsearch_rotation_domain=chaos_elasticsearch
elasticsearch_rotation_workers=4

elasticsearch_rotation_cli() {
    run_cli "${elasticsearch_rotation_domain}" "$1"
}

elasticsearch_rotation_fixture() {
    run_bounded 30 python3 "${script_dir}/elasticsearch-rotation.py" "$1" \
        "${CHAOS_ELASTICSEARCH_TLS_DIR}" "${elasticsearch_rotation_port}"
}

elasticsearch_rotation_upload() {
    local version="$1"
    compose run --rm --no-deps -T \
        -v "${CHAOS_ELASTICSEARCH_TLS_DIR}/version-${version}:/chaos-resource:ro" admin \
        nervix-cli --server "http://${cli_host}:47391" --domain "${elasticsearch_rotation_domain}" \
        --command "UPLOAD RESOURCE rotation_identity VERSION '/chaos-resource';" </dev/null
}

elasticsearch_rotation_count() {
    jq -s '[.[] | select(.kind == "post" and (.status >= 200 and .status < 300))] | length' "$1"
}

elasticsearch_rotation_progress() {
    local count
    count="$(elasticsearch_rotation_count "$1")" || return 1
    ((count >= $2))
}

elasticsearch_rotation_owner() {
    elasticsearch_rotation_cli 'DESCRIBE EMITTER rotation_output;' >"$1" 2>&1 || return 1
    grep -Fxq "owner: $2" "$1" && grep -Fxq 'status: OK' "$1"
}

elasticsearch_rotation_moved_off() {
    elasticsearch_rotation_cli 'DESCRIBE EMITTER rotation_output;' >"$1" 2>&1 || return 1
    grep -Eq '^owner: node-[12]$' "$1" && grep -Fxq 'status: OK' "$1"
}

elasticsearch_rotation_readback() {
    elasticsearch_rotation_fixture read >"$1" || return 1
    jq -e --argjson count "$2" 'length >= $count' "$1" >/dev/null
}

run_elasticsearch_rotation() {
    local case_dir="${artifact_dir}/elasticsearch-rotation"
    local input="${CHAOS_ENDPOINT_DIR}/elasticsearch-rotation-input.ndjson"
    local control="${CHAOS_ENDPOINT_DIR}/control"
    local posts="${case_dir}/posts.ndjson"
    local bound_port load_pid count
    mkdir -p "${case_dir}" "${control}"

    recovery_traffic_startup "${case_dir}"

    phase 'elasticsearch rotation: start the verified HTTPS fixture'
    failure_category=controller
    compose up --detach elasticsearch >"${case_dir}/fixture-up.txt" 2>&1 \
        || recovery_fail controller 'the Elasticsearch fixture could not start'
    bound_port="$(compose port elasticsearch 9200)" \
        || recovery_fail controller 'the Elasticsearch fixture has no observation port'
    local elasticsearch_rotation_port="${bound_port##*:}"
    wait_for 'Elasticsearch verified HTTPS' 120 elasticsearch_rotation_fixture ready \
        || recovery_fail controller 'the Elasticsearch fixture did not answer over verified HTTPS'
    elasticsearch_rotation_fixture prepare \
        || recovery_fail controller 'could not provision the index and scoped identities'

    phase 'elasticsearch rotation: configure the graph and pin the first credential'
    failure_category=product
    cli_command "CREATE UNPACED DOMAIN ${elasticsearch_rotation_domain};" >"${case_dir}/domain.txt"
    elasticsearch_rotation_cli 'CREATE RESOURCE rotation_identity;' >"${case_dir}/resource.txt"
    elasticsearch_rotation_upload 1 >"${case_dir}/upload-first.txt" 2>&1
    grep -Fxq 'uploaded resource version 1' "${case_dir}/upload-first.txt"
    elasticsearch_rotation_upload 2 >"${case_dir}/upload-second.txt" 2>&1
    grep -Fxq 'uploaded resource version 2' "${case_dir}/upload-second.txt"
    elasticsearch_rotation_cli "$(<"${script_dir}/fixtures/elasticsearch-rotation.plexus")" \
        >"${case_dir}/configure.txt" 2>&1
    elasticsearch_rotation_cli 'START;' >"${case_dir}/start.txt" 2>&1
    elasticsearch_rotation_cli 'RELOCATE EMITTER rotation_output ONTO NODE node-2 IGNORE PREFERENCES;' \
        >"${case_dir}/initial-placement.txt" 2>&1
    wait_for 'the Elasticsearch emitter on node-2' 60 \
        elasticsearch_rotation_owner "${case_dir}/before.txt" node-2

    jq -nc 'range(1; 4097) | {sequence: ., reading: (. * 2)}' >"${input}"
    compose_call_timeout=300 compose run --rm -T --no-deps --entrypoint python3 endpoint-load \
        -I /opt/chaos/endpoint-client.py posts --host chaos-elasticsearch.example --path /readings \
        --targets nervix-1:8080 --workers "${elasticsearch_rotation_workers}" --interval-ms 250 \
        --attempt-timeout-seconds 120 --input /opt/chaos/endpoints/elasticsearch-rotation-input.ndjson \
        --control /opt/chaos/endpoints/control --stop-file stop-elasticsearch-rotation \
        </dev/null >"${posts}" 2>"${case_dir}/load.txt" &
    load_pid=$!
    wait_for 'writes under the first bearer token' 60 elasticsearch_rotation_progress "${posts}" 8

    phase 'elasticsearch rotation: rebind while input is running and revoke the first token'
    elasticsearch_rotation_cli 'REBIND RESOURCE rotation_identity TO VERSION 2 FOR CLIENT rotation_writer;' \
        >"${case_dir}/rotation.txt" 2>&1
    grep -Eq '^[[:space:]]*quiesce level: DYNAMIC$' "${case_dir}/rotation.txt" \
        || recovery_fail product 'credential rotation did not run while the graph stayed live'
    elasticsearch_rotation_fixture revoke
    count="$(elasticsearch_rotation_count "${posts}")"
    wait_for 'writes after the first token was revoked' 60 \
        elasticsearch_rotation_progress "${posts}" "$((count + 8))"

    phase 'elasticsearch rotation: relocate the emitter and drain its new owner under load'
    elasticsearch_rotation_cli 'RELOCATE EMITTER rotation_output ONTO NODE node-3 IGNORE PREFERENCES;' \
        >"${case_dir}/relocation.txt" 2>&1
    wait_for 'the Elasticsearch emitter on node-3' 60 \
        elasticsearch_rotation_owner "${case_dir}/on-node-3.txt" node-3
    count="$(elasticsearch_rotation_count "${posts}")"
    wait_for 'writes after relocation' 60 elasticsearch_rotation_progress "${posts}" "$((count + 8))"
    cli_command 'DRAIN NODE node-3;' >"${case_dir}/drain.txt" 2>&1
    wait_for 'the Elasticsearch emitter moved away from the drained node' 60 \
        elasticsearch_rotation_moved_off "${case_dir}/after-drain.txt"
    count="$(elasticsearch_rotation_count "${posts}")"
    wait_for 'writes after the drain' 60 elasticsearch_rotation_progress "${posts}" "$((count + 8))"

    phase 'elasticsearch rotation: compare acknowledged posts to the independent readback'
    : >"${control}/stop-elasticsearch-rotation"
    wait "${load_pid}"
    elasticsearch_rotation_cli 'STOP;' >"${case_dir}/stop.txt" 2>&1
    cli_command 'UNCORDON NODE node-3;' >"${case_dir}/uncordon.txt" 2>&1
    count="$(elasticsearch_rotation_count "${posts}")"
    wait_for 'accepted records visible in Elasticsearch' 60 \
        elasticsearch_rotation_readback "${case_dir}/readback.json" "${count}"
    jq -ne --argjson workers "${elasticsearch_rotation_workers}" \
        --slurpfile input "${input}" --slurpfile posts "${posts}" \
        --slurpfile readback "${case_dir}/readback.json" \
        -f "${script_dir}/verify-elasticsearch-rotation.jq" >"${case_dir}/delivery.json" \
        || recovery_fail product 'Elasticsearch did not store every acknowledged reading exactly once'
    cp "${case_dir}/delivery.json" "${artifact_dir}/results/elasticsearch-rotation-progress.json"
    recovery_final_boundary
}
