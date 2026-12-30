#!/usr/bin/env bash
set -euo pipefail

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=../fixtures/elasticsearch.sh
source "${chaos_dir}/fixtures/elasticsearch.sh"

artifacts="$(mktemp -d)"
trap 'rm -rf -- "${artifacts}"' EXIT
export CHAOS_RUN_ID=elasticsearch-fixture-config-test
prepare_elasticsearch_fixture "${artifacts}"
openssl verify -CAfile "${CHAOS_ELASTICSEARCH_TLS_DIR}/ca.pem" -verify_hostname elasticsearch \
    "${CHAOS_ELASTICSEARCH_TLS_DIR}/node.pem" >/dev/null
openssl verify -CAfile "${CHAOS_ELASTICSEARCH_TLS_DIR}/ca.pem" -verify_hostname localhost \
    "${CHAOS_ELASTICSEARCH_TLS_DIR}/node.pem" >/dev/null
openssl verify -CAfile "${CHAOS_ELASTICSEARCH_TLS_DIR}/ca.pem" -verify_ip 127.0.0.1 \
    "${CHAOS_ELASTICSEARCH_TLS_DIR}/node.pem" >/dev/null
docker compose -f "${chaos_dir}/compose.elasticsearch.yaml" --profile elasticsearch config --format json |
    jq -e --arg image "${CHAOS_ELASTICSEARCH_IMAGE}" '
        .services.elasticsearch as $es |
        ($es.image == $image)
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
