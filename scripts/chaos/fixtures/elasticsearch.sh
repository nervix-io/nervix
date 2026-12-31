#!/usr/bin/env bash
# Source this helper before adding compose.elasticsearch.yaml to a packaged-image run.

prepare_elasticsearch_fixture() {
    local artifacts="$1"
    local repository_root
    repository_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)" || return
    CHAOS_ELASTICSEARCH_FILES="${repository_root}/docker/elasticsearch"
    CHAOS_ELASTICSEARCH_IMAGE="$(jq -er '.server | .repository + "@" + .digest' "${CHAOS_ELASTICSEARCH_FILES}/images.json")" || return
    CHAOS_ELASTICSEARCH_PASSWORD="$(openssl rand -base64 24 | tr '+/' '-_' | tr -d '=')" || return
    mkdir -p "${artifacts}/elasticsearch-tls" || return
    CHAOS_ELASTICSEARCH_TLS_DIR="$(cd "${artifacts}/elasticsearch-tls" && pwd)" || return
    (
        umask 077
        cd "${CHAOS_ELASTICSEARCH_TLS_DIR}" || exit
        openssl req -new -x509 -newkey rsa:2048 -nodes -days 1 \
            -subj '/CN=Nervix Elasticsearch fixture CA' -keyout ca-key.pem -out ca.pem \
            >openssl.log 2>&1 || exit
        openssl req -new -newkey rsa:2048 -nodes -subj '/CN=elasticsearch' \
            -addext 'subjectAltName=DNS:elasticsearch,DNS:localhost,IP:127.0.0.1' \
            -addext 'extendedKeyUsage=serverAuth' -keyout node-key.pem -out node.csr \
            >>openssl.log 2>&1 || exit
        openssl x509 -req -in node.csr -CA ca.pem -CAkey ca-key.pem -CAcreateserial \
            -copy_extensions copy -days 1 -out node.pem >>openssl.log 2>&1 || exit
        rm ca-key.pem node.csr ca.srl
        # Elasticsearch runs as UID 1000 inside the container and reads the mounted TLS material.
        chmod 0644 ca.pem node.pem node-key.pem
    ) || return
    export CHAOS_ELASTICSEARCH_FILES CHAOS_ELASTICSEARCH_IMAGE CHAOS_ELASTICSEARCH_PASSWORD CHAOS_ELASTICSEARCH_TLS_DIR
}
