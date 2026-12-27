#!/usr/bin/env bash
# Source this helper before adding compose.bigquery.yaml to a packaged-image run.

prepare_bigquery_fixture() {
    local artifacts="$1"
    local repository_root
    repository_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)" || return
    CHAOS_BIGQUERY_FILES="${repository_root}/docker/bigquery"
    CHAOS_BIGQUERY_EMULATOR_IMAGE="$(jq -er '.emulator | .repository + "@" + .digest' "${CHAOS_BIGQUERY_FILES}/images.json")" || return
    CHAOS_BIGQUERY_PROXY_IMAGE="$(jq -er '.proxy | .repository + "@" + .digest' "${CHAOS_BIGQUERY_FILES}/images.json")" || return
    mkdir -p "${artifacts}/bigquery-tls" || return
    CHAOS_BIGQUERY_TLS_DIR="$(cd "${artifacts}/bigquery-tls" && pwd)" || return
    (
        umask 077
        cd "${CHAOS_BIGQUERY_TLS_DIR}" || exit
        openssl req -new -x509 -newkey rsa:2048 -nodes -days 1 \
            -subj '/CN=Nervix BigQuery fixture CA' -keyout ca-key.pem -out ca.pem \
            >openssl.log 2>&1 || exit
        openssl req -new -newkey rsa:2048 -nodes -subj '/CN=bigquery' \
            -addext 'subjectAltName=DNS:bigquery,IP:127.0.0.1' \
            -addext 'extendedKeyUsage=serverAuth' -keyout node-key.pem -out node.csr \
            >>openssl.log 2>&1 || exit
        openssl x509 -req -in node.csr -CA ca.pem -CAkey ca-key.pem -CAcreateserial \
            -copy_extensions copy -days 1 -out node.pem >>openssl.log 2>&1 || exit
        rm ca-key.pem node.csr ca.srl
    ) || return
    export CHAOS_BIGQUERY_FILES CHAOS_BIGQUERY_EMULATOR_IMAGE CHAOS_BIGQUERY_PROXY_IMAGE CHAOS_BIGQUERY_TLS_DIR
}
