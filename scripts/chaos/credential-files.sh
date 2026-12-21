#!/usr/bin/env bash
# Sourced by credential-renewal-scenario.sh and by its self-test. Owns how the credential-renewal
# scenario replaces a node's interconnect files and names a certificate.
#
# Compose mounts each interconnect file of a node on its own, and a mount of a single file follows
# the inode it was made from: a file replaced through a rename or a new file under the same name
# leaves the node reading the previous content for as long as it runs. A replacement therefore
# writes the new content over the existing file, without unlinking or renaming it, and records the
# inode before and after as its proof.

# credential_file_replace SOURCE TARGET RECORD: writes SOURCE's content over the existing regular
# file TARGET in place, then appends one JSON line to RECORD: the target, its inode before and
# after, its size, and whether it now holds exactly SOURCE's content. Fails, after recording, when
# the inode changed or the content differs; fails without writing when SOURCE or TARGET is not an
# existing regular file, a symbolic link included.
credential_file_replace() {
    local source="$1"
    local target="$2"
    local record="$3"
    if [[ -L "${source}" || ! -f "${source}" || -L "${target}" || ! -f "${target}" ]]; then
        printf 'cannot replace %s in place with %s: both must be existing regular files\n' \
            "${target}" "${source}" >&2
        return 1
    fi
    local inode_before inode_after
    inode_before="$(stat -c %i "${target}")" || return 1
    cat "${source}" >"${target}" || return 1
    inode_after="$(stat -c %i "${target}")" || return 1
    local source_digest target_digest
    source_digest="$(openssl dgst -sha256 -r "${source}" | awk '{ print $1 }')" || return 1
    target_digest="$(openssl dgst -sha256 -r "${target}" | awk '{ print $1 }')" || return 1
    local holds_source=false
    if [[ "${source_digest}" =~ ^[a-f0-9]{64}$ && "${target_digest}" == "${source_digest}" ]]; then
        holds_source=true
    fi
    jq -nc \
        --arg file "${target}" \
        --argjson inode_before "${inode_before}" \
        --argjson inode_after "${inode_after}" \
        --argjson bytes "$(wc -c <"${target}")" \
        --argjson holds_source "${holds_source}" \
        '{file: $file, inode_before: $inode_before, inode_after: $inode_after, bytes: $bytes,
          in_place: ($inode_before == $inode_after), holds_source: $holds_source}' >>"${record}"
    [[ "${inode_before}" == "${inode_after}" && "${holds_source}" == true ]]
}

# credential_certificate_sha256 CERTIFICATE: the SHA-256 digest, in lowercase hex, of the DER
# encoding of the PEM certificate, as certificate-probe.py names the certificate a listener presents.
# Fails when the file holds no certificate.
credential_certificate_sha256() {
    local certificate="$1"
    local digest
    digest="$(openssl x509 -in "${certificate}" -outform DER | openssl dgst -sha256 -r | awk '{ print $1 }')" \
        || return 1
    [[ "${digest}" =~ ^[a-f0-9]{64}$ ]] || return 1
    printf '%s\n' "${digest}"
}
