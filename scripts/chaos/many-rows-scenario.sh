#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# many-rows scenario: batches with more rows than a small server can handle at once, which have to
# travel to or from it in parts, judged by a strict delivery ledger. The baseline path keeps its own
# traffic and exact ledger in its domain.
#
# A server needs memory for every row of a batch it sends to another one, twice. Before it sends the
# batch it describes every row, two times and a receipt number, in at least 48 bytes a row, and a
# server neither writes nor reads a description longer than its encoded relay limit. Then it follows
# every row until the row's outcome is reported, which takes 88 bytes and the name of the other
# server, within its Data limit. The server that takes a batch needs memory for the rows themselves,
# and takes no more of them at once than fit into its decoded relay limit. Node-3 is a small server:
# node-launch.sh gives it a 64 MiB Data limit with 11 MiB encoded, 11 MiB decoded and 5 MiB scratch
# relay operation bounds. So it can describe about 240,000 rows at once, follow about 714,000 rows
# it sent to node-1, and take about 11,200 rows that hold a list of 128 numbers each.
#
# The domain chaos_many_rows installs fixtures/many-rows.plexus, which holds three paths, one for each
# of these limits:
#
# - A source without acknowledgements on node-3 sends to a relay on node-1, so the small server has to
#   write the description and to follow the rows. Its burst load holds 800,000 records, more than
#   node-3 can follow at once.
# - An acknowledged source on node-2 sends to a relay on node-3, so the small server has to take the
#   description. Its burst load holds 260,000 records, more than node-3 can take a description of.
# - Another source without acknowledgements on node-2 sends rows with lists to a second relay on node-3,
#   so the small server has to take the lists. Its burst load holds 16,000 records, more than node-3 can
#   take the lists of at once.
#
# The bursts are produced before START, and each source collects its own into one batch. The emitter of
# each relay runs beside it, so nothing else of the domain crosses between servers.
#
# The rows of the first two paths are so small that their batches are well within every limit on the
# batch itself. A row that node-3 sends is one number, the sequence of its record, and its emitter
# writes the record's other fields from that. A row with a list is only the list, counted up from the
# sequence of its record. Its emitter writes the record from the first and the last number, so a list
# that lost a part or went to another row shows in the ledger.
#
# Such a batch only has to travel in parts, and every record arrives exactly once. The parts of a batch
# share one REMOTE_RELAY_TOTAL_TIMEOUT, the longest a delivery may stay undecided. The scenario leaves
# it at the product's five minutes, because the parts take longer than their size suggests: node-3
# follows every row it sent or took until the row's outcome is reported, and has room for the next part
# only once enough of them are.
#
# The baseline emitter runs on node-3 until its traffic is proven, and then moves to node-2, so node-3
# carries nothing but the scenario.
#
# The verdict is strict (verify-strict-delivery.sh): every record of all sources delivered exactly
# once, no duplicate of any kind, no missing record and no increase of a negative-outcome counter. A
# failing verdict names its symptoms in results/symptoms.json, which an expected failure
# (--expect-failure) matches. A run that delivered everything passes only if each source handed on a
# batch of more rows than node-3 can handle at once: follow for the source it sends for, describe for
# the acknowledged source it takes from, and take for the source of the lists.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"
# shellcheck source=planned-graph.sh
source "${script_dir}/planned-graph.sh"

many_rows_domain=chaos_many_rows
many_rows_output_topic=chaos_many_rows_output
many_rows_sources=(acked unacked lists)
# The records of each source, and how many of them one Kafka message holds.
declare -A many_rows_records=([acked]=260000 [unacked]=800000 [lists]=16000)
many_rows_payload=1000
# What a row with a list holds: the 128 numbers its source counts up, and where the list ends.
many_rows_list_bytes=$((128 * 8 + 4))
many_rows_node_host='nervix-3'
many_rows_baseline_emitter_node='node-2'
# What the small server may keep at most for Data, its encoded and decoded relay operation limits,
# the rows it can then describe at once (encoded limit at 48 bytes a row), the rows sent to node-1
# that it can then follow at once (Data at 94 bytes a row), and the rows with a list that it can then
# take at once (decoded limit at 1,028 bytes a row). A larger server could handle a whole burst, and
# the run would not exercise what it is for.
many_rows_most_memory=$((64 * 1024 * 1024))
many_rows_encoded_limit=$((11 * 1024 * 1024))
many_rows_decoded_limit=$((11 * 1024 * 1024))
many_rows_describable=$((many_rows_encoded_limit / 48))
many_rows_followable=$((many_rows_most_memory / 94))
many_rows_takeable=$((many_rows_decoded_limit / many_rows_list_bytes))
# The rows the batches of each source have to exceed.
declare -A many_rows_at_once=([acked]="${many_rows_describable}" [unacked]="${many_rows_followable}"
    [lists]="${many_rows_takeable}")
# The longest the bursts may take to arrive: each source collects for 20 seconds before it sends, and
# node-3 sends and takes the parts of a burst only as fast as it has room for their rows. The product
# gives the parts of a batch five minutes together, so a longer wait would gain next to nothing.
many_rows_settle_bound=300

many_rows_fail() {
    recovery_fail "$@"
}

many_rows_cli() {
    run_cli "${many_rows_domain}" "$1"
}

# The records of all sources together.
many_rows_expected() {
    local expected=0
    local source
    for source in "${many_rows_sources[@]}"; do
        expected=$((expected + ${many_rows_records[${source}]}))
    done
    printf '%s\n' "${expected}"
}

# Every entity of the graph with the node it must run on, one "KIND NAME NODE" a line: each source on
# another server than its relay, and each emitter beside the relay it reads.
many_rows_plan() {
    printf '%s\n' \
        'INGESTOR many_rows_unacked node-3' \
        'RELAY many_rows_from_small node-1' \
        'EMITTER many_rows_from_small_writer node-1' \
        'INGESTOR many_rows_acked node-2' \
        'RELAY many_rows_to_small node-3' \
        'EMITTER many_rows_to_small_writer node-3' \
        'INGESTOR many_rows_lists node-2' \
        'RELAY many_rows_lists_to_small node-3' \
        'EMITTER many_rows_lists_to_small_writer node-3'
}

# Writes the burst of SOURCE into the run's fixtures. The short event IDs keep the rows small.
many_rows_fixture() {
    local source="$1"
    jq -nc --arg source "${source:0:1}" --argjson records "${many_rows_records[${source}]}" \
        --argjson payload "${many_rows_payload}" \
        -f "${script_dir}/fixtures/generate-many-rows.jq" >"${artifact_dir}/fixtures/many-rows-${source}.ndjson"
}

# What the metrics FILE of the small server says about its Data memory and arriving waits, as
# {data_limit, held, waiting, waits, source_waiting, source_waits, refused}.
many_rows_memory() {
    awk '
        /^#/ || NF < 2 { next }
        /^nervix_data_limit_bytes / { data_limit += $2 }
        /^nervix_held_memory_bytes / { held += $2 }
        /^nervix_data_requests_waiting[{]/ && /kind="arriving"/ { waiting += $2 }
        /^nervix_data_waits_total[{]/ && /kind="arriving"/ { waits += $2 }
        /^nervix_data_requests_waiting[{]/ && /kind="source"/ { source_waiting += $2 }
        /^nervix_data_waits_total[{]/ && /kind="source"/ { source_waits += $2 }
        /^nervix_interconnect_relay_grant_refusals_total[{]/ && /direction="inbound"/ && /reason="memory"/ { refused += $2 }
        END {
            printf "{\"data_limit\": %d, \"held\": %d, \"waiting\": %d, \"waits\": %d, \"source_waiting\": %d, \"source_waits\": %d, \"refused\": %d}\n",
                data_limit, held, waiting, waits, source_waiting, source_waits, refused
        }
    ' "$1"
}

# True when MEMORY, a many_rows_memory reading, is that of a server small enough to cut the bursts.
many_rows_small() {
    jq -e --argjson most "${many_rows_most_memory}" '.data_limit > 0 and .data_limit <= $most' <<<"$1" >/dev/null
}

# True once the output holds as many records as the sources and its end has not moved for three
# observations in a row, about five seconds apart. Appends every observation, with the small server's
# Data memory at that moment, to CASE_DIR/settle.ndjson.
many_rows_settled_ends=()
many_rows_settled() {
    local case_dir="$1"
    local output_end
    output_end="$(topic_end_offset "${many_rows_output_topic}")" || return 1
    capture_metrics "${many_rows_node_host}" || return 1
    many_rows_settled_ends+=("${output_end}")
    jq -nc --argjson at_ms "$(epoch_ms)" --argjson output_end "${output_end}" \
        --argjson small_node "$(many_rows_memory "${artifact_dir}/public/metrics-${many_rows_node_host}.txt")" \
        '{at_ms: $at_ms, output_end: $output_end, small_node: $small_node}' >>"${case_dir}/settle.ndjson"
    local count="${#many_rows_settled_ends[@]}"
    if ((output_end < $(many_rows_expected) || count < 3)) \
        || [[ "${many_rows_settled_ends[count - 1]}" != "${many_rows_settled_ends[count - 2]}" \
            || "${many_rows_settled_ends[count - 2]}" != "${many_rows_settled_ends[count - 3]}" ]]; then
        sleep 4
        return 1
    fi
}

many_rows_counters() {
    local case_dir="$1"
    local moment="$2"
    capture_all_metrics "${case_dir}/metrics-${moment}" \
        || many_rows_fail controller "the metrics ${moment} the burst could not be read"
    "${script_dir}/negative-outcomes.sh" snapshot --domain "${many_rows_domain}" \
        --ingestor many_rows_acked --ingestor many_rows_unacked --ingestor many_rows_lists \
        --emitter many_rows_from_small_writer --emitter many_rows_to_small_writer \
        --emitter many_rows_lists_to_small_writer \
        --output "${case_dir}/negative-outcomes-${moment}.json" "${case_dir}/metrics-${moment}"/metrics-*.txt \
        || many_rows_fail controller "the negative-outcome counters ${moment} the burst could not be read"
}

# What every source handed on to its relay, by the metrics in DIR, as {SOURCE: {records, batches}}.
many_rows_handed_on() {
    local dir="$1"
    local handed_on='{}'
    local source records batches
    for source in "${many_rows_sources[@]}"; do
        local labels=('direction="sent"' "domain=\"${many_rows_domain}\"" 'target_kind="INGESTOR"' "target=\"many_rows_${source}\"")
        records="$(metric_series_total "${dir}" nervix_messages_total "${labels[@]}")"
        batches="$(metric_series_total "${dir}" nervix_batches_total "${labels[@]}")"
        handed_on="$(jq -c --arg source "${source}" --arg records "${records/absent/0}" --arg batches "${batches/absent/0}" \
            '.[$source] = {records: ($records | tonumber), batches: ($batches | tonumber)}' <<<"${handed_on}")"
    done
    printf '%s\n' "${handed_on}"
}

# The rows the batches of each source have to exceed, as {SOURCE: ROWS}.
many_rows_limits() {
    local source
    for source in "${many_rows_sources[@]}"; do
        jq -nc --arg source "${source}" --argjson rows "${many_rows_at_once[${source}]}" '{($source): $rows}'
    done | jq -sc add
}

# True when the batches of every source in HANDED_ON held more rows on average than the small server
# can handle at once, so at least one batch of each did.
many_rows_too_long() {
    jq -e --argjson most "$(many_rows_limits)" \
        '(keys == ($most | keys))
         and all(to_entries[]; .value.batches > 0 and .value.records > .value.batches * $most[.key])' \
        <<<"$1" >/dev/null
}

# Judges the scenario, whose sources handed on what HANDED_ON says, and records every symptom as a
# recovery finding.
many_rows_verify() {
    local case_dir="$1"
    local handed_on="$2"
    phase 'many rows: verdict'
    failure_category=observation
    local source accepted
    local sources=()
    for source in "${many_rows_sources[@]}"; do
        accepted="${artifact_dir}/traffic/many-rows-${source}-accepted.ndjson"
        burst_load_accepted "many-rows-${source}" "chaos_many_rows_${source}_input" "${accepted}" \
            || many_rows_fail observation "the accepted-input ledger of the ${source} source could not be read"
        sources+=(--source "${source}=${accepted}")
    done
    local delivered="${artifact_dir}/traffic/${many_rows_output_topic}.ndjson"
    local output_end
    output_end="$(topic_end_offset "${many_rows_output_topic}")" \
        || many_rows_fail observation 'the output boundary could not be read'
    if ((output_end > 0)); then
        kcat -q -b broker:9092 -C -t "${many_rows_output_topic}" -p 0 -o beginning -c "${output_end}" \
            >"${delivered}" 2>"${case_dir}/delivered.stderr" \
            || many_rows_fail observation 'the output ledger could not be read'
    else
        : >"${delivered}"
    fi
    [[ "$(wc -l <"${delivered}")" -eq "${output_end}" ]] \
        || many_rows_fail observation "the output ledger does not hold its ${output_end} records"
    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${delivered}" "${sources[@]}" \
        --negative-outcomes "${case_dir}/negative-outcomes-before.json" "${case_dir}/negative-outcomes-after.json" \
        --result "${case_dir}/delivery.json" >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) \
        || many_rows_fail observation 'the strict delivery evidence cannot be judged; see many-rows/delivery.txt'
    jq --arg scenario "${scenario}" '{scenario: $scenario, verdict_file: "many-rows/delivery.json",
            verdict: .verdict, symptoms: .symptoms}' "${case_dir}/delivery.json" \
        >"${artifact_dir}/results/symptoms.json"
    failure_category=product
    local finding
    while IFS= read -r finding; do
        recovery_finding "${case_dir}" "${finding}; see many-rows/delivery.json"
    done < <(jq -r '.symptoms[] | "\(.name): " + (del(.name) | tojson)' "${case_dir}/delivery.json")
    if ((status != 0)); then
        return
    fi
    if [[ "${many_rows_settled_within_bound}" != true ]]; then
        many_rows_fail observation "the output did not settle within ${many_rows_settle_bound}s after START; see many-rows/settle.ndjson"
    fi
    if ! many_rows_too_long "${handed_on}"; then
        many_rows_fail observation "the records arrived, but in batches that a small server can handle at once: ${handed_on}, where $(many_rows_limits) rows are the most"
    fi
}

run_many_rows() {
    local case_dir="${artifact_dir}/many-rows"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"
    many_rows_settled_within_bound=false

    phase 'many rows: leave node-3 to the scenario'
    failure_category=product
    domain_cli_command "RELOCATE EMITTER chaos_emitter ONTO NODE ${many_rows_baseline_emitter_node} IGNORE PREFERENCES;" \
        >"${case_dir}/relocate-baseline-emitter.txt" 2>&1 \
        || many_rows_fail product 'the baseline emitter could not leave node-3; see many-rows/relocate-baseline-emitter.txt'
    wait_for "baseline emitter owner ${many_rows_baseline_emitter_node}" 60 \
        describe_owner_ready 'DESCRIBE EMITTER chaos_emitter;' \
        "${many_rows_baseline_emitter_node}" "${case_dir}/describe-baseline-emitter.txt" \
        || many_rows_fail product 'the baseline emitter did not move; see many-rows/describe-baseline-emitter.txt'

    phase 'many rows: graph installation and placement'
    cli_command "CREATE UNPACED DOMAIN ${many_rows_domain};" >"${case_dir}/create-domain.txt" 2>&1 \
        || many_rows_fail product "the domain ${many_rows_domain} could not be created"
    cp "${script_dir}/fixtures/many-rows.plexus" "${artifact_dir}/fixtures/many-rows.plexus"
    many_rows_cli "$(<"${artifact_dir}/fixtures/many-rows.plexus")" >"${case_dir}/configure-plexus.txt" 2>&1 \
        || many_rows_fail product 'the many-rows graph could not be installed; see many-rows/configure-plexus.txt'
    planned_graph_place "${many_rows_domain}" many_rows_plan "${case_dir}"

    phase 'many rows: burst backlog of every source'
    failure_category=controller
    many_rows_counters "${case_dir}" before
    local before
    before="$(many_rows_memory "${case_dir}/metrics-before/metrics-${many_rows_node_host}.txt")"
    failure_category=injection
    many_rows_small "${before}" \
        || many_rows_fail injection "node-3 must keep at most ${many_rows_most_memory} bytes for Data, but reports ${before}"
    failure_category=controller
    local source
    for source in "${many_rows_sources[@]}"; do
        many_rows_fixture "${source}"
        burst_load_produce "many-rows-${source}" "chaos_many_rows_${source}_input" \
            "${artifact_dir}/fixtures/many-rows-${source}.ndjson" \
            || many_rows_fail controller "the ${source} burst was not produced at once"
    done

    phase 'many rows: START with every burst waiting'
    failure_category=product
    local started_ms
    started_ms="$(epoch_ms)"
    many_rows_cli 'START;' >"${case_dir}/start.txt" 2>&1 \
        || many_rows_fail product "START of ${many_rows_domain} was not acknowledged; see many-rows/start.txt"

    phase 'many rows: the output settles'
    many_rows_settled_ends=()
    if wait_for 'every record delivered and the output settled' "${many_rows_settle_bound}" \
        many_rows_settled "${case_dir}"; then
        many_rows_settled_within_bound=true
    fi
    failure_category=controller
    many_rows_counters "${case_dir}" after
    local after handed_on
    after="$(many_rows_memory "${case_dir}/metrics-after/metrics-${many_rows_node_host}.txt")"
    handed_on="$(many_rows_handed_on "${case_dir}/metrics-after")"
    check_support_containers

    many_rows_verify "${case_dir}" "${handed_on}"
    recovery_final_boundary
    jq -n --arg domain "${many_rows_domain}" --argjson started "${started_ms}" \
        --argjson records "$(many_rows_expected)" \
        --argjson before "${before}" --argjson after "${after}" \
        --argjson describable "${many_rows_describable}" \
        --argjson followable "${many_rows_followable}" --argjson takeable "${many_rows_takeable}" \
        --argjson handed_on "${handed_on}" --argjson settled "${many_rows_settled_within_bound}" \
        --slurpfile settle "${case_dir}/settle.ndjson" --slurpfile delivery "${case_dir}/delivery.json" \
        '{domain: $domain, records: $records,
          small_node: {before: $before, after: $after, describable_rows: $describable,
                       followable_rows: $followable, takeable_rows: $takeable},
          handed_on: $handed_on, settled: $settled,
          observations: [$settle[] | {after_ms: (.at_ms - $started), output_end, small_node}],
          verdict: $delivery[0].verdict, symptoms: $delivery[0].symptoms,
          evidence: {delivery: "many-rows/delivery.json", settle: "many-rows/settle.ndjson",
                     placement: "many-rows/placement.txt", symptoms: "results/symptoms.json"}}' \
        >"${artifact_dir}/results/many-rows-progress.json"
}
