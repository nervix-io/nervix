#!/usr/bin/env bash
# Sourced by the scenarios whose alterations outlast the limit of the pause they begin, after
# recovery-scenario.sh and endpoint-statements.sh. Owns how they get there.
#
# An alteration pauses what it replaces, and ENTITY_GATE_DEADLINE limits how long. An ingestor's next
# copy starts only once every node has prepared the change. On three nodes the limit can therefore pass
# after a node stopped its copy and before it starts the next one, so the pause ends while nothing there
# could deliver what it kept. The gap between the two is as long as the other nodes take, milliseconds
# unless one is slow, and the node logs show when it was. So the first alteration runs under the default
# limit, and each later one under a limit that passes in the middle of the gap the one before it showed.
# One node starts the next copies within two milliseconds, too soon to aim at.
#
# A scenario empties CASE_DIR/alterations.ndjson and CASE_DIR/holds.ndjson before it starts.

# The default of ENTITY_GATE_DEADLINE.
pause_limits_default_ms=30000
# The most alterations a run makes, and how long it waits for the answer to one, in seconds.
pause_limits_alterations=200
pause_limits_statement_bound=120

# Limits the pause of an alteration to MILLISECONDS from now on.
pause_limits_set() {
    local case_dir="$1"
    local milliseconds="$2"
    cli_command "ALTER CLUSTER SET ENTITY_GATE_DEADLINE = ${milliseconds}ms;" >"${case_dir}/pause-limit.txt" 2>&1 \
        || recovery_fail product "ENTITY_GATE_DEADLINE could not be set to ${milliseconds}ms; see ${case_dir##*/}/pause-limit.txt"
}

# The moment MILLISECONDS of the epoch, as docker logs --since takes it.
pause_limits_log_time() {
    printf '%d.%03d\n' "$(($1 / 1000))" "$(($1 % 1000))"
}

# Makes alteration NUMBER, TEXT, of DOMAIN while pauses are limited to LIMIT_MS. Appends its record to
# CASE_DIR/alterations.ndjson, with the limit and whether the alteration was refused because that
# passed, and the moments of INGESTOR's pause on every node to CASE_DIR/holds.ndjson.
# CASE_DIR/alterations keeps its answer and what every node logged about it.
pause_limits_alter() {
    local case_dir="$1"
    local number="$2"
    local domain="$3"
    local ingestor="$4"
    local text="$5"
    local limit_ms="$6"
    # How an alteration is refused when the limit passed before the domain had drained.
    local limit_passed="timed out draining domain '${domain}' for model alteration|failed model alteration gate in domain '${domain}'"
    local expired=false record since host container_id log
    local logs=()
    endpoint_statement_make "${case_dir}/alterations" "${domain}" "${number}" "${text}" "${pause_limits_statement_bound}"
    if ((limit_ms < pause_limits_default_ms)) \
        && grep -Eq "${limit_passed}" "${case_dir}/alterations/statement-${number}.txt"; then
        expired=true
    fi
    record="$(tail -n 1 "${case_dir}/alterations/statements.ndjson")"
    jq -c --argjson limit_ms "${limit_ms}" --argjson expired "${expired}" \
        '. + {limit_ms: $limit_ms, expired: $expired}' <<<"${record}" >>"${case_dir}/alterations.ndjson"
    since="$(pause_limits_log_time "$(jq '.requested_ms' <<<"${record}")")"
    for host in "${node_hosts[@]}"; do
        container_id="$(owned_service_container "${host}")"
        log="${case_dir}/alterations/node-${host}-${number}.log"
        run_bounded 30 docker logs --since "${since}" "${container_id}" >"${log}" 2>&1 \
            || recovery_fail observation "what ${host} logged about alteration ${number} could not be read"
        logs+=("${log}")
    done
    jq -nRc --arg ingestor "${ingestor}" --argjson statement "${number}" \
        --argjson hosts "$(jq -nc '$ARGS.positional' --args "${node_hosts[@]}")" --argjson limit_ms "${limit_ms}" \
        -f "${script_dir}/pause-limits.jq" "${logs[@]}" >>"${case_dir}/holds.ndjson"
}

# How long into its pause alteration NUMBER had stopped the copies and not started the next ones, in
# milliseconds: the median over the nodes. Prints nothing for one that was refused, which shows none.
pause_limits_gap_ms() {
    local case_dir="$1"
    local number="$2"
    jq -s --argjson statement "${number}" '
        [.[] | select(.statement == $statement and .entered_ms != null and .stopped_ms != null and .started_ms != null)
             | (.stopped_ms + .started_ms) / 2 - .entered_ms] | sort
        | if length == 0 then empty else [.[length / 2 | floor] | round, 1] | max end' "${case_dir}/holds.ndjson"
}

# True when the pause of alteration NUMBER ended on a node while that had no copy of the ingestor.
pause_limits_outlasted() {
    local case_dir="$1"
    local number="$2"
    jq -e -s --argjson statement "${number}" 'any(.[]; .statement == $statement and .outlasted)' \
        "${case_dir}/holds.ndjson" >/dev/null
}

# Alters DOMAIN, each time under a limit that passes in the gap the alteration before showed for
# INGESTOR, until the run has seen enough pauses that ended there or made all its alterations. ALTERATION
# prints the alteration to the codec it is given, of the last two arguments in turn: codecs that decode
# alike, first the one the ingestors do not have yet. After each pause that ended in the gap, OBSERVE
# reads again what CASE_DIR counts for it, and ENOUGH says whether that is enough.
pause_limits_run() {
    local case_dir="$1"
    local domain="$2"
    local ingestor="$3"
    local alteration="$4"
    local observe="$5"
    local enough="$6"
    local codecs=("$7" "$8")
    local limit_ms="${pause_limits_default_ms}"
    local next_codec=0 number next_limit_ms
    mkdir -p "${case_dir}/alterations"
    for ((number = 1; number <= pause_limits_alterations; number++)); do
        pause_limits_alter "${case_dir}" "${number}" "${domain}" "${ingestor}" \
            "$("${alteration}" "${codecs[next_codec]}")" "${limit_ms}"
        # A refused alteration changed no codec.
        if jq -e -s '.[-1].exit_code == 0' "${case_dir}/alterations.ndjson" >/dev/null; then
            next_codec=$((1 - next_codec))
        fi
        # Only such a pause adds to what the scenario counts.
        if pause_limits_outlasted "${case_dir}" "${number}"; then
            "${observe}" "${case_dir}"
            if "${enough}" "${case_dir}"; then
                break
            fi
        fi
        # After a refused alteration the next one runs under the default, as the first one did, and
        # shows the gap again.
        next_limit_ms="$(pause_limits_gap_ms "${case_dir}" "${number}")"
        next_limit_ms="${next_limit_ms:-${pause_limits_default_ms}}"
        if [[ "${next_limit_ms}" != "${limit_ms}" ]]; then
            limit_ms="${next_limit_ms}"
            pause_limits_set "${case_dir}" "${limit_ms}"
        fi
    done
    pause_limits_set "${case_dir}" "${pause_limits_default_ms}"
}
