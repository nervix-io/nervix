#!/usr/bin/env bash
# Sourced by the stateful, lifetimes and surviving-copy scenarios, the last also for missing-copy and
# equal-copies.
# Owns their complete materialized-profile read through the public JSON envelope; version/absence
# predicates remain with each scenario.

# Reads every row of RELAY in DOMAIN, the baseline domain unless one is named, through HOST into
# OUTPUT.json.
materialized_profile_read() {
    local relay="$1"
    local host="$2"
    local output="$3"
    local domain="${4:-chaos_baseline}"
    local previous_host="${cli_host}"
    local status=0
    # Never let a failed attempt reuse an earlier successful observation.
    rm -f "${output}.json" "${output}.json.next" "${output}.inspection.json" "${output}.reader-error.txt"
    cli_host="${host}"
    run_cli "${domain}" "SHOW RELAY ${relay} MATERIALIZED STATE record FORMAT JSON;" "${output}.stderr" \
        >"${output}.txt" || status=$?
    cli_host="${previous_host}"
    ((status == 0)) || return 1
    # The pretty JSON document comes from the CLI's stdout alone. Its stderr, which holds Compose's
    # progress and the CLI's diagnostics in no fixed order with it, stays apart. Keep the transcripts
    # and the exact envelope so a reader refusal can be diagnosed independently of the product rows.
    sed -n '/^{/,$p' "${output}.txt" >"${output}.inspection.json"
    if ! jq -s --arg domain "${domain}" --arg relay "${relay}" -f "${script_dir}/materialized-profile.jq" \
        "${output}.inspection.json" >"${output}.json.next" 2>"${output}.reader-error.txt"; then
        rm -f "${output}.json.next"
        failure_category=controller
        printf 'materialized profile inspection could not be read: %s\n' "${output}.reader-error.txt" >&2
        # These functions are wait predicates. Returning false would turn unreadable evidence into
        # a product timeout or even a successful branch-absence assertion. End the controller here
        # so its normal exit trap retains the reader error and this exact failure category.
        exit 1
    fi
    mv -f "${output}.json.next" "${output}.json"
}
