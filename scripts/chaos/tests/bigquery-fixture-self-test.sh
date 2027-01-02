#!/usr/bin/env bash
set -euo pipefail

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=../fixtures/bigquery.sh
source "${chaos_dir}/fixtures/bigquery.sh"

artifacts="$(mktemp -d)"
trap 'rm -rf -- "${artifacts}"' EXIT
export CHAOS_RUN_ID=bigquery-fixture-config-test CHAOS_SCRIPT_DIR="${chaos_dir}" CHAOS_GRPC_CLIENT_IMAGE=grpc-client
prepare_bigquery_fixture "${artifacts}"
openssl verify -CAfile "${CHAOS_BIGQUERY_TLS_DIR}/ca.pem" -verify_hostname bigquery \
    "${CHAOS_BIGQUERY_TLS_DIR}/node.pem" >/dev/null
openssl verify -CAfile "${CHAOS_BIGQUERY_TLS_DIR}/ca.pem" -verify_ip 127.0.0.1 \
    "${CHAOS_BIGQUERY_TLS_DIR}/node.pem" >/dev/null
docker compose -f "${chaos_dir}/compose.bigquery.yaml" --profile bigquery config --format json |
    jq -e --arg emulator "${CHAOS_BIGQUERY_EMULATOR_IMAGE}" --arg proxy "${CHAOS_BIGQUERY_PROXY_IMAGE}" '
        .services["bigquery-emulator"] as $emulator_config |
        .services.bigquery as $proxy_config |
        .services["bigquery-streams"] as $streams_config |
        ($emulator_config.image == $emulator and $proxy_config.image == $proxy)
        and ($emulator_config.command == ["--project", "nervix-test",
            "--database", "/tmp/nervix-test.db?_txlock=immediate&unused="])
        and ($emulator_config.ports == null)
        and ($emulator_config.networks | keys == ["bigquery-private"])
        and ($proxy_config.networks | keys == ["bigquery-private", "chaos"])
        and ($proxy_config.ports | map({host_ip, target, published}) == [
            {"host_ip":"127.0.0.1","target":9050,"published":"0"},
            {"host_ip":"127.0.0.1","target":9060,"published":"0"}])
        and ($streams_config.image == "grpc-client" and $streams_config.ports == null)
        and ($streams_config.networks | keys == ["bigquery-private"])
        and ($streams_config.entrypoint[-2:] == ["bigquery-emulator:9060",
            "google.cloud.bigquery.storage.v1.BigQueryWrite/GetWriteStream"])
        and all($streams_config.volumes[]; .read_only)
        and .networks["bigquery-private"].internal
    ' >/dev/null
