#!/usr/bin/env bash
set -euo pipefail

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=../fixtures/elasticsearch.sh
source "${chaos_dir}/fixtures/elasticsearch.sh"
# shellcheck source=../tool-images.sh
source "${chaos_dir}/tool-images.sh"

artifacts="$(mktemp -d)"
trap 'rm -rf -- "${artifacts}"' EXIT
export CHAOS_RUN_ID=elasticsearch-fixture-config-test
export CHAOS_PYTHON_IMAGE="${chaos_python_image}"
export CHAOS_SCRIPT_DIR="${chaos_dir}"
export CHAOS_ENDPOINT_DIR="${artifacts}/endpoints"
prepare_elasticsearch_fixture "${artifacts}"
[[ "$(stat -c '%a' "${CHAOS_ELASTICSEARCH_TLS_DIR}/bootstrap-password")" == 600 ]]
openssl verify -x509_strict -CAfile "${CHAOS_ELASTICSEARCH_TLS_DIR}/ca.pem" -verify_hostname elasticsearch \
    "${CHAOS_ELASTICSEARCH_TLS_DIR}/node.pem" >/dev/null
openssl verify -x509_strict -CAfile "${CHAOS_ELASTICSEARCH_TLS_DIR}/ca.pem" -verify_hostname localhost \
    "${CHAOS_ELASTICSEARCH_TLS_DIR}/node.pem" >/dev/null
openssl verify -x509_strict -CAfile "${CHAOS_ELASTICSEARCH_TLS_DIR}/ca.pem" -verify_ip 127.0.0.1 \
    "${CHAOS_ELASTICSEARCH_TLS_DIR}/node.pem" >/dev/null
docker compose -f "${chaos_dir}/compose.elasticsearch.yaml" --profile elasticsearch --profile elasticsearch-rollover config --format json |
    jq -e --arg image "${CHAOS_ELASTICSEARCH_IMAGE}" --arg python "${CHAOS_PYTHON_IMAGE}" --arg uid "${CHAOS_ELASTICSEARCH_UID}" '
        .services.elasticsearch as $es |
        .services["elasticsearch-rollover-load"] as $load |
        ($es.image == $image)
        and ($load.image == $python)
        and ($load.networks | keys == ["chaos"])
        and ($load.volumes | all(.read_only == true))
        and ($load.environment == null)
        and ($es.user == ($uid + ":0"))
        and (($es.mem_limit | tonumber) == 1073741824)
        and ($es.environment["discovery.type"] == "single-node")
        and ($es.environment["xpack.license.self_generated.type"] == "basic")
        and ($es.environment["xpack.security.enabled"] == "true")
        and ($es.environment["xpack.security.autoconfiguration.enabled"] == "false")
        and ($es.environment["xpack.security.http.ssl.enabled"] == "true")
        and ($es.environment["xpack.ml.enabled"] == "false")
        and ($es.environment["ingest.geoip.downloader.enabled"] == "false")
        and ($es.environment["ELASTIC_PASSWORD_FILE"] == "/usr/share/elasticsearch/config/certs/bootstrap-password")
        and ($es.environment | has("ELASTIC_PASSWORD") | not)
        and ($es.networks | keys == ["chaos", "elasticsearch-private"])
        and ($es.ports | map({host_ip, target, published}) == [
            {"host_ip":"127.0.0.1","target":9200,"published":"0"}])
        and .networks["elasticsearch-private"].internal
    ' >/dev/null

# Check the same comparison used by the packaged run, with one event on either side of rollover.
requests='[{"event_id":"before","sequence":0,"observed_at":"instant-a"},{"event_id":"after","sequence":1,"observed_at":"instant-b"}]'
posts='[{"kind":"post","sequence":0,"status":200,"started_ms":10,"ended_ms":20},{"kind":"post","sequence":1,"status":200,"started_ms":35,"ended_ms":45}]'
search='[{"hits":{"total":{"value":2},"hits":[{"_id":"before","_index":"old","_source":{"sequence":0,"@timestamp":"instant-a"}},{"_id":"after","_index":"new","_source":{"sequence":1,"@timestamp":"instant-b"}}]}}]'

verdict() {
    jq -n --argjson requests "${requests}" --argjson posts "$1" --argjson search "$2" \
        --argjson rollover_start 36 --argjson rollover_end 39 \
        --argjson move '[{"requested_ms":32,"answered_ms":46}]' \
        --argjson rollover '[{"old_index":"old","new_index":"new"}]' \
        -f "${chaos_dir}/verify-elasticsearch-rollover.jq"
}

verdict "${posts}" "${search}" | jq -e '.passed and .symptoms == []' >/dev/null
missing_document="$(jq -c 'del(.[0].hits.hits[1])' <<<"${search}")"
verdict "${posts}" "${missing_document}" | jq -e '(.passed | not) and (.document_match | not)' >/dev/null
failed_post="$(jq -c '.[1].status = 503' <<<"${posts}")"
verdict "${failed_post}" "${search}" | jq -e '(.passed | not) and (.acknowledgement_match | not)' >/dev/null
late_post="$(jq -c '.[1].started_ms = 40' <<<"${posts}")"
verdict "${late_post}" "${search}" | jq -e '(.passed | not) and .in_flight_during_move_and_rollover == 0' >/dev/null

# The shared recovery report reads the scenario's progress and the final Kafka source boundary.
script_dir="${chaos_dir}"
artifact_dir="${artifacts}"
case_dir="${artifact_dir}/elasticsearch-rollover"
mkdir -p "${case_dir}" "${artifact_dir}/results"
# shellcheck source=../elasticsearch-rollover-scenario.sh
source "${script_dir}/elasticsearch-rollover-scenario.sh"
recovery_final_boundary() {
    input_end=2
}
verdict "${posts}" "${search}" >"${case_dir}/verdict.json"
elasticsearch_rollover_finish "${case_dir}"
cmp "${case_dir}/verdict.json" "${artifact_dir}/results/elasticsearch-rollover-progress.json"
cmp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
[[ "${input_end}" -eq 2 ]]

jq -nc 'range(1; 33) | {sequence: ., reading: (. * 2)}' >"${artifacts}/input.ndjson"
jq -nc 'range(1; 33) | {kind: "post", sequence: ., status: 200}' >"${artifacts}/posts.ndjson"
jq -nc 'range(4) | {kind: "posts_finished", worker: ., posted: 8}' >>"${artifacts}/posts.ndjson"
jq -s '.' "${artifacts}/input.ndjson" >"${artifacts}/readback.json"

check_rotation() {
    jq -ne --argjson workers 4 --slurpfile input "${artifacts}/input.ndjson" \
        --slurpfile posts "${artifacts}/posts.ndjson" --slurpfile readback "$1" \
        -f "${chaos_dir}/verify-elasticsearch-rotation.jq" >/dev/null
}

check_rotation "${artifacts}/readback.json"
jq '. + [.[0]]' "${artifacts}/readback.json" >"${artifacts}/duplicate.json"
if check_rotation "${artifacts}/duplicate.json"; then
    printf 'Elasticsearch rotation accepted a duplicated reading\n' >&2
    exit 1
fi
jq '.[1:]' "${artifacts}/readback.json" >"${artifacts}/missing.json"
if check_rotation "${artifacts}/missing.json"; then
    printf 'Elasticsearch rotation accepted a missing reading\n' >&2
    exit 1
fi

mkdir -p "${CHAOS_ELASTICSEARCH_TLS_DIR}/version-1"
printf '%s\n' 'elasticsearch-fixture-token' >"${CHAOS_ELASTICSEARCH_TLS_DIR}/version-1/credential"
bootstrap_basic="$(printf 'elastic:%s' "$(<"${CHAOS_ELASTICSEARCH_TLS_DIR}/bootstrap-password")" | base64 -w 0)"
redacted="$(printf '%s\n' '{"Config":{"Env":["NERVIX_PASSWORD=fixture-controller-password"]}}' \
    'Authorization: Bearer elasticsearch-fixture-token' "Authorization: Basic ${bootstrap_basic}" | \
    CHAOS_PASSWORD=fixture-controller-password python3 "${chaos_dir}/elasticsearch-rotation.py" \
        redact "${CHAOS_ELASTICSEARCH_TLS_DIR}")"
expected_redaction=$'{"Config":{"Env":["NERVIX_PASSWORD=[redacted]"]}}\nAuthorization: Bearer [redacted]\nAuthorization: Basic [redacted]'
[[ "${redacted}" == "${expected_redaction}" ]]

retained="${artifacts}/retained"
mkdir -p "${retained}"
printf '%s\n' "${redacted}" >"${retained}/diagnostics.txt"
python3 "${chaos_dir}/elasticsearch-rotation.py" verify-evidence \
    "${CHAOS_ELASTICSEARCH_TLS_DIR}" "${retained}" >/dev/null
printf '%s\n' '{"Action":"exec_start: tool --token elasticsearch-fixture-token"}' >"${retained}/events.ndjson"
if python3 "${chaos_dir}/elasticsearch-rotation.py" verify-evidence \
    "${CHAOS_ELASTICSEARCH_TLS_DIR}" "${retained}" >"${artifacts}/audit.txt" 2>&1; then
    printf 'Elasticsearch rotation accepted an unredacted credential in the evidence\n' >&2
    exit 1
fi
grep -Fxq 'generated credential found in events.ndjson' "${artifacts}/audit.txt"
! grep -Fq 'elasticsearch-fixture-token' "${artifacts}/audit.txt"

remove_elasticsearch_fixture_secrets
[[ -f "${CHAOS_ELASTICSEARCH_TLS_DIR}/ca.pem" && ! -e "${CHAOS_ELASTICSEARCH_TLS_DIR}/bootstrap-password" \
    && ! -e "${CHAOS_ELASTICSEARCH_TLS_DIR}/node-key.pem" \
    && ! -e "${CHAOS_ELASTICSEARCH_TLS_DIR}/version-1/credential" ]]
