#!/usr/bin/env bash
# Source this helper before adding compose.elasticsearch.yaml to a packaged-image run.

prepare_elasticsearch_fixture() {
    local artifacts="$1"
    local repository_root
    repository_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)" || return
    CHAOS_ELASTICSEARCH_FILES="${repository_root}/docker/elasticsearch"
    CHAOS_ELASTICSEARCH_IMAGE="$(jq -er '.server | .repository + "@" + .digest' "${CHAOS_ELASTICSEARCH_FILES}/images.json")" || return
    mkdir -p "${artifacts}/elasticsearch-tls" || return
    CHAOS_ELASTICSEARCH_TLS_DIR="$(cd "${artifacts}/elasticsearch-tls" && pwd)" || return
    chmod 0700 "${CHAOS_ELASTICSEARCH_TLS_DIR}" || return
    local host_uid
    host_uid="$(id -u)" || return
    CHAOS_ELASTICSEARCH_UID="${host_uid}"
    if [[ "${host_uid}" == 0 ]]; then CHAOS_ELASTICSEARCH_UID=1000; fi
    (
        umask 077
        cd "${CHAOS_ELASTICSEARCH_TLS_DIR}" || exit
        openssl req -new -x509 -newkey rsa:2048 -nodes -days 1 \
            -subj '/CN=Nervix Elasticsearch fixture CA' \
            -addext 'basicConstraints=critical,CA:TRUE' \
            -addext 'keyUsage=critical,keyCertSign' -keyout ca-key.pem -out ca.pem \
            >openssl.log 2>&1 || exit
        openssl req -new -newkey rsa:2048 -nodes -subj '/CN=elasticsearch' \
            -addext 'subjectAltName=DNS:elasticsearch,DNS:localhost,IP:127.0.0.1' \
            -addext 'extendedKeyUsage=serverAuth' -keyout node-key.pem -out node.csr \
            >>openssl.log 2>&1 || exit
        openssl x509 -req -in node.csr -CA ca.pem -CAkey ca-key.pem -CAcreateserial \
            -copy_extensions copy -days 1 -out node.pem >>openssl.log 2>&1 || exit
        rm ca-key.pem node.csr ca.srl
        openssl rand -hex 24 >bootstrap-password || exit
        chmod 0644 ca.pem node.pem || exit
        # The image checks the password file's mode. The container runs as the file's owner.
        chmod 0600 node-key.pem bootstrap-password || exit
        if [[ "${host_uid}" == 0 ]]; then
            chown "${CHAOS_ELASTICSEARCH_UID}:0" node-key.pem bootstrap-password || exit
        fi
    ) || return
    export CHAOS_ELASTICSEARCH_FILES CHAOS_ELASTICSEARCH_IMAGE CHAOS_ELASTICSEARCH_TLS_DIR CHAOS_ELASTICSEARCH_UID
}

remove_elasticsearch_fixture_secrets() {
    local private_dir="${CHAOS_ELASTICSEARCH_TLS_DIR:?prepare the Elasticsearch fixture first}"
    rm -f -- "${private_dir}/ca-key.pem" "${private_dir}/node-key.pem" \
        "${private_dir}/bootstrap-password" "${private_dir}/reader" \
        "${private_dir}/version-1/credential" "${private_dir}/version-2/credential"
}
