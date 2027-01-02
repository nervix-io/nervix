#!/usr/bin/env bash
# Source this helper before adding compose.bigquery.yaml to a packaged-image run.

# The names under which a node on Google Cloud reaches Google's services over HTTPS.
bigquery_google_names='DNS:iamcredentials.googleapis.com,DNS:bigquery.googleapis.com,DNS:bigquerystorage.googleapis.com'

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
        # A client that checks certificates strictly wants the authority to say what it may sign.
        openssl req -new -x509 -newkey rsa:2048 -nodes -days 1 \
            -subj '/CN=Nervix BigQuery fixture CA' -addext 'keyUsage=critical,keyCertSign' \
            -keyout ca-key.pem -out ca.pem >openssl.log 2>&1 || exit
        openssl req -new -newkey rsa:2048 -nodes -subj '/CN=bigquery' \
            -addext 'subjectAltName=DNS:bigquery,IP:127.0.0.1' \
            -addext 'extendedKeyUsage=serverAuth' -keyout node-key.pem -out node.csr \
            >>openssl.log 2>&1 || exit
        openssl x509 -req -in node.csr -CA ca.pem -CAkey ca-key.pem -CAcreateserial \
            -copy_extensions copy -days 1 -out node.pem >>openssl.log 2>&1 || exit
        # A run that signs nodes in reaches Google's services by their own names.
        openssl req -new -newkey rsa:2048 -nodes -subj '/CN=googleapis.com' \
            -addext "subjectAltName=${bigquery_google_names}" \
            -addext 'extendedKeyUsage=serverAuth' -keyout google-key.pem -out google.csr \
            >>openssl.log 2>&1 || exit
        openssl x509 -req -in google.csr -CA ca.pem -CAkey ca-key.pem \
            -copy_extensions copy -days 1 -out google.pem >>openssl.log 2>&1 || exit
        rm ca-key.pem node.csr google.csr ca.srl || exit
        # The nodes run under a user of their own and read the authority.
        chmod 0644 ca.pem
    ) || return
    export CHAOS_BIGQUERY_FILES CHAOS_BIGQUERY_EMULATOR_IMAGE CHAOS_BIGQUERY_PROXY_IMAGE CHAOS_BIGQUERY_TLS_DIR
}

# Makes what google-identity.py needs beside the fixture's certificates: the secret mark every token of
# the run holds, and the directory of its control files.
prepare_google_identity() {
    local artifacts="$1"
    mkdir -p "${artifacts}/google/control" || return
    CHAOS_GOOGLE_DIR="$(cd "${artifacts}/google" && pwd)" || return
    (
        umask 077
        openssl rand -hex 24 >"${CHAOS_GOOGLE_DIR}/mark"
    ) || return
    export CHAOS_GOOGLE_DIR
}
