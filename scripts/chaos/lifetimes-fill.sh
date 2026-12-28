#!/usr/bin/env bash
# Sourced by lifetimes-scenario.sh when the run fills a node (--fill-data). Owns the filled node: the
# load that fills its Data and holds it full through the crash of the state owner, the observations
# that show its sources waiting for room, and the release after which they read again.
#
# Data limits what a node's graphs hold. The deployment gives the node of the lifetimes ingestors a
# small one, and the lifetimes load alone never comes near it. The fill path does: a Kafka source, a
# relay and a table emitter, all on that node, which no owner fault touches. While a session locks the
# emitter's table, no fill record can leave the node, so the fill source ends up waiting for room.
# Room is given in the order it was asked for, so every other source of the node waits behind it, the
# life source included, until the lock ends.

# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"

lifetimes_fill_entities=('INGESTOR chaos_life_fill_ingestor' 'RELAY chaos_life_filled'
    'EMITTER chaos_life_fill_emitter')
# The fill's records, and the bytes of content each carries. Three of them stay on the node: the one
# the emitter inserts, the one behind it, and the one the source has read and cannot decode. Each is
# more than a quarter of Data, so the third finds no room to be decoded. Each is less than half of
# it, because a source holds a record as it read it while it decodes it.
lifetimes_fill_records=6
lifetimes_fill_content_bytes=327680
# The life records that must wait behind the fill while the node is full, two of each branch.
lifetimes_fill_life_records=8
# External budget, in seconds, for one observation of the filled node.
lifetimes_fill_observation_bound=60
lifetimes_fill_host=""

# Prints what METRICS, a node's metrics page, says about its held memory and its Data as one object.
# A family is under its own name without the nervix_ prefix, and one with a label holds a value for
# each of the label's values.
lifetimes_fill_memory() {
    grep -E '^nervix_(data|held_memory)_' "$1" | jq -R -n '
        reduce (inputs
                | capture("^nervix_(?<family>\\w+)([{]\\w+=\"(?<label>\\w+)\"[}])? (?<value>\\S+)$")) as $series
            ({};
             ($series.value | tonumber) as $value
             | if $series.label == null then .[$series.family] = $value
               else .[$series.family][$series.label] = $value end)
    '
}

# Appends what the filled node shows at MOMENT to CASE_DIR/fill-observations.ndjson: its memory, and
# how many records of the fill and of the life load their topics hold and their sources confirmed.
# Appends nothing, and fails, when any part could not be read or fewer than WAITING sources wait for
# room.
lifetimes_fill_record() {
    local case_dir="$1"
    local moment="$2"
    local waiting="$3"
    local metrics="${case_dir}/fill-metrics-${moment}.txt"
    local memory fill_accepted fill_confirmed life_accepted life_confirmed
    node_metrics "${lifetimes_fill_host}" "${metrics}" || return 1
    memory="$(lifetimes_fill_memory "${metrics}")" || return 1
    jq -e --argjson waiting "${waiting}" '.data_requests_waiting.source >= $waiting' \
        <<<"${memory}" >/dev/null || return 1
    fill_accepted="$(topic_end_offset chaos_life_fill_input)" || return 1
    fill_confirmed="$(burst_load_committed chaos_life_fill chaos_life_fill_input)" || return 1
    life_accepted="$(lifetimes_source_end)" || return 1
    life_confirmed="$(burst_load_committed chaos_life chaos_life_input)" || return 1
    jq -nc --arg moment "${moment}" --argjson at_ms "$(epoch_ms)" --argjson memory "${memory}" \
        --argjson fill_accepted "${fill_accepted}" --argjson fill_confirmed "${fill_confirmed}" \
        --argjson life_accepted "${life_accepted}" --argjson life_confirmed "${life_confirmed}" \
        '{moment: $moment, at_ms: $at_ms, memory: $memory,
          fill: {accepted: $fill_accepted, confirmed: $fill_confirmed},
          life: {accepted: $life_accepted, confirmed: $life_confirmed}}' \
        >>"${case_dir}/fill-observations.ndjson"
}

# Observes the filled node at MOMENT, once WAITING sources wait for room on it. A source gives up its
# place whenever a change of the schedule pauses it and asks again after the pause, so even a full
# node can be without a waiting source for an instant. A node on which they do not wait again within
# the bound is observed as it is, for the verdict to judge.
lifetimes_fill_observe() {
    local case_dir="$1"
    local moment="$2"
    local waiting="$3"
    wait_for "observation of ${lifetimes_fill_host}: ${moment}" "${lifetimes_fill_observation_bound}" \
        lifetimes_fill_record "${case_dir}" "${moment}" "${waiting}" \
        || lifetimes_fill_record "${case_dir}" "${moment}" 0 \
        || lifetimes_fail controller "${lifetimes_fill_host} could not be observed: ${moment}"
}

# Prints how many requests of sources wait for room on the filled node, as its metrics page says,
# which it writes to METRICS.
lifetimes_fill_waiting_sources() {
    local metrics="$1"
    local waiting
    node_metrics "${lifetimes_fill_host}" "${metrics}" || return 1
    waiting="$(metric_value "${metrics}" nervix_data_requests_waiting 'kind="source"')"
    [[ "${waiting}" =~ ^[0-9]+$ ]] || return 1
    printf '%s\n' "${waiting}"
}

lifetimes_fill_source_waits() {
    local waiting
    waiting="$(lifetimes_fill_waiting_sources "$1")" || return 1
    ((waiting > 0))
}

lifetimes_fill_no_source_waits() {
    local waiting
    waiting="$(lifetimes_fill_waiting_sources "$1")" || return 1
    ((waiting == 0))
}

# Fills INGEST_NODE, and lets the life load go on until its records wait there too. The table lock
# holds the node full through the fault.
lifetimes_fill() {
    local case_dir="$1"
    local ingest_node="$2"
    lifetimes_fill_host="nervix-${ingest_node##*-}"
    phase "lifetimes: ${lifetimes_fill_host} is full and its sources wait"
    lifetimes_fill_observe "${case_dir}" before 0
    local limit
    limit="$(metric_value "${case_dir}/fill-metrics-before.txt" nervix_data_limit_bytes)"
    [[ "${limit}" == "${fill_data_bytes}" ]] \
        || lifetimes_fail setup "${lifetimes_fill_host} must hold at most ${fill_data_bytes} bytes in Data, but reports ${limit:-none}"
    lifetimes_lock_tables chaos_life_fill_lock chaos_life_fill
    local fixture="${artifact_dir}/fixtures/life-fill.ndjson"
    jq -nc --arg run_id "${run_id}" --arg kind fill --argjson first 1 --argjson count "${lifetimes_fill_records}" \
        --argjson content_bytes "${lifetimes_fill_content_bytes}" \
        -f "${script_dir}/fixtures/generate-lifetimes.jq" >"${fixture}"
    burst_load_produce life-fill chaos_life_fill_input "${fixture}" \
        || lifetimes_fail setup 'the fill producer did not accept every record'
    wait_for "a source waiting for room on ${lifetimes_fill_host}" "${lifetimes_phase_bound}" \
        lifetimes_fill_source_waits "${case_dir}/fill-waiting.txt" \
        || lifetimes_fail product "no source of ${lifetimes_fill_host} waited for room while its fill could not leave"
    rm -f "${artifact_dir}/traffic/hold-life-load"
    wait_for "life records behind the full ${lifetimes_fill_host}" "${lifetimes_phase_bound}" \
        lifetimes_source_reached "$((lifetimes_milestone_records + lifetimes_fill_life_records))" \
        || lifetimes_fail setup 'the life load did not go on while the node was full'
    lifetimes_fill_observe "${case_dir}" held 1
}

# True once the life source confirmed at least COUNT records.
lifetimes_fill_life_confirmed() {
    local count="$1"
    local confirmed
    confirmed="$(burst_load_committed chaos_life chaos_life_input)" || return 1
    ((confirmed >= count))
}

# Ends the table lock once the cluster recovered from the fault, and waits until the node wrote the
# fill, no source of it waits, and the life source confirmed every record that had waited behind the
# fill.
lifetimes_fill_release() {
    local case_dir="$1"
    phase "lifetimes: ${lifetimes_fill_host} has room again"
    lifetimes_fill_observe "${case_dir}" recovered 1
    local waited_life_records
    waited_life_records="$(jq -s 'last.life.accepted' "${case_dir}/fill-observations.ndjson")"
    lifetimes_unlock_tables chaos_life_fill_lock "${case_dir}/fill-lock-released.txt"
    wait_for 'every fill record written to its table' "${lifetimes_drain_bound}" \
        lifetimes_tables_hold "${lifetimes_fill_records}" chaos_life_fill \
        || recovery_finding "${case_dir}" "${lifetimes_fill_host} did not write every fill record once the lock ended"
    wait_for 'the fill source acknowledged through its records' "${lifetimes_drain_bound}" \
        lifetimes_group_committed chaos_life_fill chaos_life_fill_input "${lifetimes_fill_records}" "${case_dir}/fill-group.txt" \
        || recovery_finding "${case_dir}" 'the fill source was not acknowledged through its records'
    wait_for "life source acknowledged through ${waited_life_records}" "${lifetimes_drain_bound}" \
        lifetimes_fill_life_confirmed "${waited_life_records}" \
        || recovery_finding "${case_dir}" "the life source did not catch up with the ${waited_life_records} records that had waited for room"
    wait_for "no source waiting for room on ${lifetimes_fill_host}" "${lifetimes_drain_bound}" \
        lifetimes_fill_no_source_waits "${case_dir}/fill-waiting.txt" \
        || recovery_finding "${case_dir}" "a source of ${lifetimes_fill_host} still waited for room once the fill had left"
    lifetimes_fill_observe "${case_dir}" released 0
}

# Reads the fill records the topic accepted and the rows their table holds into the traffic
# directory.
lifetimes_fill_ledgers() {
    burst_load_accepted life-fill chaos_life_fill_input "${artifact_dir}/traffic/life-fill-accepted-input.ndjson" \
        || lifetimes_fail controller 'the accepted fill records could not be read'
    lifetimes_sql "SELECT coalesce(json_agg(json_build_object('event_id', event_id, 'sequence', sequence, 'content', content)
        ORDER BY sequence), '[]') FROM chaos_life_fill" >"${artifact_dir}/traffic/chaos_life_fill.json" \
        || lifetimes_fail controller 'the chaos_life_fill rows could not be read'
}

# Adds what the fill verdict judges to CASE_DIR/boundaries.json.
lifetimes_fill_boundaries() {
    local case_dir="$1"
    jq --arg host "${lifetimes_fill_host}" \
        --argjson limit_bytes "${fill_data_bytes}" \
        --argjson records "${lifetimes_fill_records}" \
        --argjson content_bytes "${lifetimes_fill_content_bytes}" \
        --argjson life_records "${lifetimes_fill_life_records}" \
        --slurpfile observations "${case_dir}/fill-observations.ndjson" \
        '.fill = {host: $host, limit_bytes: $limit_bytes, records: $records, content_bytes: $content_bytes,
                  life_records: $life_records, observations: $observations}' \
        "${case_dir}/boundaries.json" >"${case_dir}/boundaries.json.next"
    mv -f "${case_dir}/boundaries.json.next" "${case_dir}/boundaries.json"
}
