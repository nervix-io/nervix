#!/usr/bin/env bash
# Sourced by the stateful, restore and slow-replica scenarios. Owns their read of what a WASM
# processor's owner says about the newest save of every branch; what it has to say remains with each
# scenario.

# Reads the header table of PROCESSOR into OUTPUT.json through STATEMENT, the scenario's own command
# that runs a statement and keeps the CLI's stderr in a file. Fails when the owner did not answer or
# left branches unread, so a wait samples again. Call it in the scenario's own shell.
wasm_state_records_read() {
    local statement="$1"
    local processor="$2"
    local output="$3"
    local status=0
    # Never let a failed attempt reuse an earlier successful observation.
    rm -f "${output}.json" "${output}.inspection.json" "${output}.reader-error.txt"
    "${statement}" "SHOW WASM PROCESSOR ${processor} STATE header FORMAT JSON;" "${output}.stderr" \
        >"${output}.txt" || return 1
    sed -n '/^{/,$p' "${output}.txt" >"${output}.inspection.json"
    jq -c -e -s -f "${script_dir}/wasm-state-records.jq" "${output}.inspection.json" \
        >"${output}.json" 2>"${output}.reader-error.txt" || status=$?
    ((status != 0)) || return 0
    rm -f "${output}.json"
    ((status != 1)) || return 1
    wasm_state_unreadable "the saves of ${processor}" "$(<"${output}.reader-error.txt")"
}

# Ends the run because it cannot read WHAT the server answered. A wait that tried again would turn
# that into a save the product never made.
wasm_state_unreadable() {
    failure_category=controller
    printf '%s could not be read: %s\n' "$1" "$2" >&2
    exit 1
}

# True when the saves in FILE are those of BRANCHES branches, each with its newest one on its owner's
# disk and on every one of its REPLICAS replicas.
wasm_saves_copied() {
    jq -e --argjson branches "$2" --argjson replicas "$3" '
        length == $branches
        and all(.[]; .published_revision != null and .persisted_revision == .published_revision
            and (.latest_save_failed | not)
            and .replica_count == $replicas and .confirmed_replicas == $replicas)' "$1" >/dev/null
}
