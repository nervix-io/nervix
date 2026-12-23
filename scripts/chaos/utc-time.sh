#!/usr/bin/env bash
# Sourced by run-baseline.sh and by the scenarios that record or compare times. A date pads its
# nanoseconds, %N, to nine digits, while a narrower width such as %3N is zero-padded by GNU date but
# not by every date the runner accepts: one that truncates without padding prints an instant 36 ms
# into its second as 360 ms. These helpers read the nine digits and cut them instead.

# Prints the milliseconds since the epoch of the UTC time TIME, or of now when TIME is empty.
utc_epoch_ms() {
    local nanos
    if [[ -n "${1:-}" ]]; then
        nanos="$(date -u -d "$1" +%s%N)" || return 1
    else
        nanos="$(date -u +%s%N)" || return 1
    fi
    [[ "${nanos}" =~ ^[1-9][0-9]{9,}$ ]] || return 1
    printf '%s\n' "$((nanos / 1000000))"
}

# Prints now as an RFC 3339 UTC time to the millisecond.
utc_now_rfc3339_ms() {
    local now
    now="$(date -u +%Y-%m-%dT%H:%M:%S.%N)" || return 1
    [[ "${now}" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{9}$ ]] || return 1
    printf '%sZ\n' "${now:0:23}"
}
