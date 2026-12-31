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
openssl verify -CAfile "${CHAOS_ELASTICSEARCH_TLS_DIR}/ca.pem" -verify_hostname elasticsearch \
    "${CHAOS_ELASTICSEARCH_TLS_DIR}/node.pem" >/dev/null
openssl verify -CAfile "${CHAOS_ELASTICSEARCH_TLS_DIR}/ca.pem" -verify_hostname localhost \
    "${CHAOS_ELASTICSEARCH_TLS_DIR}/node.pem" >/dev/null
openssl verify -CAfile "${CHAOS_ELASTICSEARCH_TLS_DIR}/ca.pem" -verify_ip 127.0.0.1 \
    "${CHAOS_ELASTICSEARCH_TLS_DIR}/node.pem" >/dev/null
docker compose -f "${chaos_dir}/compose.elasticsearch.yaml" --profile elasticsearch --profile elasticsearch-rollover config --format json |
    jq -e --arg image "${CHAOS_ELASTICSEARCH_IMAGE}" --arg python "${CHAOS_PYTHON_IMAGE}" '
        .services.elasticsearch as $es |
        .services["elasticsearch-rollover-load"] as $load |
        ($es.image == $image)
        and ($load.image == $python)
        and ($load.networks | keys == ["chaos"])
        and ($load.volumes | all(.read_only == true))
        and ($load.environment == null)
        and (($es.mem_limit | tonumber) == 1073741824)
        and ($es.environment["discovery.type"] == "single-node")
        and ($es.environment["xpack.license.self_generated.type"] == "basic")
        and ($es.environment["xpack.security.enabled"] == "true")
        and ($es.environment["xpack.security.autoconfiguration.enabled"] == "false")
        and ($es.environment["xpack.security.http.ssl.enabled"] == "true")
        and ($es.environment["xpack.ml.enabled"] == "false")
        and ($es.environment["ingest.geoip.downloader.enabled"] == "false")
        and (($es.environment["ELASTIC_PASSWORD"] | length) >= 24)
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
