#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# crowded-relays scenario: a small server that owns many relays takes a burst for all of them at
# once, judged by a strict delivery ledger. The baseline path keeps its own traffic and exact ledger
# in its domain.
#
# Node-3 is the small server: node-launch.sh gives it a 64 MiB Data limit with 11 MiB encoded,
# 11 MiB decoded and 5 MiB scratch relay operation bounds. A delivery reserves about 16 MiB of Data
# before its rows are sent, so three deliveries fit at a time and every other one waits.
#
# The domain chaos_crowded installs fixtures/crowded-relays.plexus. Node-3 owns its sixteen relays and
# the emitter that reads them all. An acknowledged Kafka source on node-1 and a source without
# acknowledgements on node-2 each write to every one of the relays. Both hold a burst load, a backlog
# with records for every relay that is produced before START and read at once, so 32 deliveries ask
# node-3 for memory at the same moment.
#
# Waiting for memory costs time only. The deliveries take turns, and every record arrives exactly
# once. REMOTE_RELAY_TOTAL_TIMEOUT, the longest a delivery may stay undecided, is lowered from its
# five minutes to 20 seconds, many times what the burst needs, so a server that stops taking
# deliveries loses the records of the source without acknowledgements while the run still watches.
#
# The baseline emitter runs on node-3 until its traffic is proven, and then moves to node-2, so node-3
# carries nothing but the crowd and a node-3 that stops leaves the baseline path alone.
#
# The verdict is strict (verify-strict-delivery.sh): every record of both sources delivered exactly
# once, no duplicate of any kind, no missing record and no increase of a negative-outcome counter. A
# failing verdict names its symptoms in results/symptoms.json, which an expected failure
# (--expect-failure) matches. A run that delivered everything passes only if it was crowded: node-3
# had room for three deliveries at most, and took at least one from each source for every relay.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"

crowded_relays_domain=chaos_crowded
crowded_relays_output_topic=chaos_crowded_output
crowded_relays_sources=(acked unacked)
crowded_relays_relays=16
# The records each source holds for every relay.
crowded_relays_rounds=8
# Where each part runs: the small server owns the relays and the emitter that reads them, and each
# source runs on a node of its own.
crowded_relays_node='node-3'
crowded_relays_node_host='nervix-3'
crowded_relays_baseline_emitter_node='node-2'
# What the small server may keep at most for Data. A larger limit would hold more of the burst at
# once, and the run would not exercise what it is for.
crowded_relays_most_memory=$((64 * 1024 * 1024))
crowded_relays_delivery_timeout='20s'
# The longest both bursts may take to arrive. A healthy server delivers them within a few seconds.
crowded_relays_settle_bound=120

crowded_relays_fail() {
    recovery_fail "$@"
}

crowded_relays_cli() {
    run_cli "${crowded_relays_domain}" "$1"
}

# The records both sources hold together.
crowded_relays_records() {
    printf '%d\n' $((${#crowded_relays_sources[@]} * crowded_relays_relays * crowded_relays_rounds))
}

# The node that runs the ingestor of SOURCE.
crowded_relays_source_node() {
    case "$1" in
        acked) printf 'node-1\n' ;;
        unacked) printf 'node-2\n' ;;
    esac
}

# Every entity of the graph with the node it must run on, one "KIND NAME NODE" a line.
crowded_relays_plan() {
    local source relay
    for source in "${crowded_relays_sources[@]}"; do
        printf 'INGESTOR crowded_%s %s\n' "${source}" "$(crowded_relays_source_node "${source}")"
    done
    for ((relay = 1; relay <= crowded_relays_relays; relay++)); do
        printf 'RELAY crowded_relay_%d %s\n' "${relay}" "${crowded_relays_node}"
    done
    printf 'EMITTER crowded_writer %s\n' "${crowded_relays_node}"
}

# True when every entity reports its planned node through DESCRIBE. Writes CASE_DIR/placement.json.
crowded_relays_placed() {
    local case_dir="$1"
    mkdir -p "${case_dir}/placement"
    local placements='[]'
    local kind name planned owner
    while read -r kind name planned; do
        local file="${case_dir}/placement/${kind}-${name}.txt"
        crowded_relays_cli "DESCRIBE ${kind} ${name};" >"${file}" 2>&1 || return 1
        owner="$(awk -F ': ' '$1 == "owner" { print $2; exit }' "${file}")"
        placements="$(jq -c --arg entity "${kind} ${name}" --arg owner "${owner}" --arg planned "${planned}" \
            '. + [{entity: $entity, owner: $owner, planned: $planned}]' <<<"${placements}")"
    done < <(crowded_relays_plan)
    jq '.' <<<"${placements}" >"${case_dir}/placement.json"
    jq -e 'all(.[]; .owner == .planned)' "${case_dir}/placement.json" >/dev/null
}

# Places the graph before START, one statement for each node.
crowded_relays_place() {
    local case_dir="$1"
    local node selection
    for node in node-1 node-2 node-3; do
        selection="$(crowded_relays_plan | awk -v node="${node}" '$3 == node { printf "%s%s %s", separator, $1, $2; separator = ", " }')"
        crowded_relays_cli "RELOCATE ${selection} ONTO NODE ${node} IGNORE PREFERENCES;" \
            >"${case_dir}/relocate-${node}.txt" 2>&1 \
            || crowded_relays_fail product "the graph could not be placed on ${node}; see crowded-relays/relocate-${node}.txt"
    done
    wait_for 'the crowded-relays graph on its planned nodes' 60 crowded_relays_placed "${case_dir}" \
        || crowded_relays_fail product 'the crowded-relays graph did not report its planned owners; see crowded-relays/placement.json'
}

# What the metrics FILE of one node says about its Data memory and the deliveries it takes from
# other nodes, as {data_limit, held, waiting, waits, refused, admitted}: Data limit and held memory
# in bytes, arriving deliveries currently waiting for room, arriving deliveries granted room after
# waiting, how often it turned a delivery away for want of room, and how many it took.
crowded_relays_intake() {
    awk '
        /^#/ || NF < 2 { next }
        /^nervix_data_limit_bytes / { data_limit += $2 }
        /^nervix_held_memory_bytes / { held += $2 }
        /^nervix_data_requests_waiting[{]/ && /kind="arriving"/ { waiting += $2 }
        /^nervix_data_waits_total[{]/ && /kind="arriving"/ { waits += $2 }
        /^nervix_interconnect_relay_grant_refusals_total[{]/ && /direction="inbound"/ && /reason="memory"/ { refused += $2 }
        /^nervix_interconnect_relay_admissions_total[{]/ && /outcome="admitted"/ { admitted += $2 }
        END {
            printf "{\"data_limit\": %d, \"held\": %d, \"waiting\": %d, \"waits\": %d, \"refused\": %d, \"admitted\": %d}\n",
                data_limit, held, waiting, waits, refused, admitted
        }
    ' "$1"
}

# True when INTAKE, a crowded_relays_intake reading, is that of a server small enough to be crowded.
crowded_relays_small() {
    jq -e --argjson most "${crowded_relays_most_memory}" '.data_limit > 0 and .data_limit <= $most' <<<"$1" >/dev/null
}

# True when the small server took at least one delivery from each source for every relay between the
# readings BEFORE and AFTER the burst, and arriving data actually waited for room.
crowded_relays_crowd_taken() {
    local least=$((${#crowded_relays_sources[@]} * crowded_relays_relays))
    jq -ne --argjson before "$1" --argjson after "$2" --argjson least "${least}" \
        '($after.admitted - $before.admitted >= $least)
         and (($after.waits - $before.waits >= 1) or ($after.refused - $before.refused >= 1))' >/dev/null
}

# Writes the burst of SOURCE into the run's fixtures.
crowded_relays_fixture() {
    local source="$1"
    jq -nc --arg run_id "${run_id}" --arg source "${source}" \
        --argjson relays "${crowded_relays_relays}" --argjson rounds "${crowded_relays_rounds}" \
        -f "${script_dir}/fixtures/generate-crowded-relays.jq" \
        >"${artifact_dir}/fixtures/crowded-relays-${source}.ndjson"
}

# True once the output holds as many records as the sources and its end has not moved for three
# observations in a row, about five seconds apart. Appends every observation, with the small server's
# intake at that moment, to CASE_DIR/settle.ndjson.
crowded_relays_settled_ends=()
crowded_relays_settled() {
    local case_dir="$1"
    local output_end
    output_end="$(topic_end_offset "${crowded_relays_output_topic}")" || return 1
    capture_metrics "${crowded_relays_node_host}" || return 1
    crowded_relays_settled_ends+=("${output_end}")
    jq -nc --argjson at_ms "$(epoch_ms)" --argjson output_end "${output_end}" \
        --argjson intake "$(crowded_relays_intake "${artifact_dir}/public/metrics-${crowded_relays_node_host}.txt")" \
        '{at_ms: $at_ms, output_end: $output_end, crowded_node: $intake}' >>"${case_dir}/settle.ndjson"
    local count="${#crowded_relays_settled_ends[@]}"
    if ((output_end < $(crowded_relays_records) || count < 3)) \
        || [[ "${crowded_relays_settled_ends[count - 1]}" != "${crowded_relays_settled_ends[count - 2]}" \
            || "${crowded_relays_settled_ends[count - 2]}" != "${crowded_relays_settled_ends[count - 3]}" ]]; then
        sleep 4
        return 1
    fi
}

crowded_relays_counters() {
    local case_dir="$1"
    local moment="$2"
    capture_all_metrics "${case_dir}/metrics-${moment}" \
        || crowded_relays_fail controller "the metrics ${moment} the burst could not be read"
    "${script_dir}/negative-outcomes.sh" snapshot --domain "${crowded_relays_domain}" \
        --ingestor crowded_acked --ingestor crowded_unacked --emitter crowded_writer \
        --output "${case_dir}/negative-outcomes-${moment}.json" "${case_dir}/metrics-${moment}"/metrics-*.txt \
        || crowded_relays_fail controller "the negative-outcome counters ${moment} the burst could not be read"
}

# Judges the scenario, whose small server reported BEFORE and AFTER the burst, and records every
# symptom as a recovery finding.
crowded_relays_verify() {
    local case_dir="$1"
    local before="$2"
    local after="$3"
    phase 'crowded relays: verdict'
    failure_category=observation
    local source
    for source in "${crowded_relays_sources[@]}"; do
        burst_load_accepted "crowded-relays-${source}" "chaos_crowded_${source}_input" \
            "${artifact_dir}/traffic/crowded-relays-${source}-accepted.ndjson" \
            || crowded_relays_fail observation "the accepted-input ledger of the ${source} source could not be read"
    done
    local delivered="${artifact_dir}/traffic/${crowded_relays_output_topic}.ndjson"
    local output_end
    output_end="$(topic_end_offset "${crowded_relays_output_topic}")" \
        || crowded_relays_fail observation 'the output boundary could not be read'
    if ((output_end > 0)); then
        kcat -q -b broker:9092 -C -t "${crowded_relays_output_topic}" -p 0 -o beginning -c "${output_end}" \
            >"${delivered}" 2>"${case_dir}/delivered.stderr" \
            || crowded_relays_fail observation 'the output ledger could not be read'
    else
        : >"${delivered}"
    fi
    [[ "$(wc -l <"${delivered}")" -eq "${output_end}" ]] \
        || crowded_relays_fail observation "the output ledger does not hold its ${output_end} records"
    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${delivered}" \
        --source "acked=${artifact_dir}/traffic/crowded-relays-acked-accepted.ndjson" \
        --source "unacked=${artifact_dir}/traffic/crowded-relays-unacked-accepted.ndjson" \
        --negative-outcomes "${case_dir}/negative-outcomes-before.json" "${case_dir}/negative-outcomes-after.json" \
        --result "${case_dir}/delivery.json" >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) \
        || crowded_relays_fail observation 'the strict delivery evidence cannot be judged; see crowded-relays/delivery.txt'
    jq --arg scenario "${scenario}" '{scenario: $scenario, verdict_file: "crowded-relays/delivery.json",
            verdict: .verdict, symptoms: .symptoms}' "${case_dir}/delivery.json" \
        >"${artifact_dir}/results/symptoms.json"
    failure_category=product
    local finding
    while IFS= read -r finding; do
        recovery_finding "${case_dir}" "${finding}; see crowded-relays/delivery.json"
    done < <(jq -r '.symptoms[] | "\(.name): " + (del(.name) | tojson)' "${case_dir}/delivery.json")
    if ((status != 0)); then
        return
    fi
    if [[ "${crowded_relays_settled_within_bound}" != true ]]; then
        crowded_relays_fail observation "the output did not settle within ${crowded_relays_settle_bound}s after START; see crowded-relays/settle.ndjson"
    fi
    if ! crowded_relays_crowd_taken "${before}" "${after}"; then
        crowded_relays_fail observation "the records arrived, but node-3 did not show a crowded delivery wait from ${before} to ${after}, so the run was not crowded"
    fi
}

run_crowded_relays() {
    local case_dir="${artifact_dir}/crowded-relays"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"
    crowded_relays_settled_within_bound=false

    phase 'crowded relays: leave node-3 to the crowd'
    failure_category=product
    domain_cli_command "RELOCATE EMITTER chaos_emitter ONTO NODE ${crowded_relays_baseline_emitter_node} IGNORE PREFERENCES;" \
        >"${case_dir}/relocate-baseline-emitter.txt" 2>&1 \
        || crowded_relays_fail product 'the baseline emitter could not leave node-3; see crowded-relays/relocate-baseline-emitter.txt'
    wait_for "baseline emitter owner ${crowded_relays_baseline_emitter_node}" 60 \
        describe_owner_ready 'DESCRIBE EMITTER chaos_emitter;' \
        "${crowded_relays_baseline_emitter_node}" "${case_dir}/describe-baseline-emitter.txt" \
        || crowded_relays_fail product 'the baseline emitter did not move; see crowded-relays/describe-baseline-emitter.txt'
    cli_command "ALTER CLUSTER SET REMOTE_RELAY_TOTAL_TIMEOUT = ${crowded_relays_delivery_timeout};" \
        >"${case_dir}/delivery-timeout.txt" 2>&1 \
        || crowded_relays_fail product 'the delivery timeout could not be set; see crowded-relays/delivery-timeout.txt'

    phase 'crowded relays: graph installation and placement'
    cli_command "CREATE UNPACED DOMAIN ${crowded_relays_domain};" >"${case_dir}/create-domain.txt" 2>&1 \
        || crowded_relays_fail product "the domain ${crowded_relays_domain} could not be created"
    cp "${script_dir}/fixtures/crowded-relays.plexus" "${artifact_dir}/fixtures/crowded-relays.plexus"
    crowded_relays_cli "$(<"${artifact_dir}/fixtures/crowded-relays.plexus")" >"${case_dir}/configure-plexus.txt" 2>&1 \
        || crowded_relays_fail product 'the crowded-relays graph could not be installed; see crowded-relays/configure-plexus.txt'
    crowded_relays_place "${case_dir}"

    phase 'crowded relays: burst backlog of both sources'
    failure_category=controller
    crowded_relays_counters "${case_dir}" before
    local before
    before="$(crowded_relays_intake "${case_dir}/metrics-before/metrics-${crowded_relays_node_host}.txt")"
    failure_category=injection
    crowded_relays_small "${before}" \
        || crowded_relays_fail injection "node-3 must keep at most ${crowded_relays_most_memory} bytes for Data, but reports ${before}"
    failure_category=controller
    local source
    for source in "${crowded_relays_sources[@]}"; do
        crowded_relays_fixture "${source}"
        burst_load_produce "crowded-relays-${source}" "chaos_crowded_${source}_input" \
            "${artifact_dir}/fixtures/crowded-relays-${source}.ndjson" \
            || crowded_relays_fail controller "the ${source} burst was not produced at once"
    done

    phase 'crowded relays: START with both bursts waiting'
    failure_category=product
    local started_ms
    started_ms="$(epoch_ms)"
    crowded_relays_cli 'START;' >"${case_dir}/start.txt" 2>&1 \
        || crowded_relays_fail product "START of ${crowded_relays_domain} was not acknowledged; see crowded-relays/start.txt"

    phase 'crowded relays: the output settles'
    crowded_relays_settled_ends=()
    if wait_for 'every record delivered and the output settled' "${crowded_relays_settle_bound}" \
        crowded_relays_settled "${case_dir}"; then
        crowded_relays_settled_within_bound=true
    fi
    failure_category=controller
    crowded_relays_counters "${case_dir}" after
    local after
    after="$(crowded_relays_intake "${case_dir}/metrics-after/metrics-${crowded_relays_node_host}.txt")"
    check_support_containers

    crowded_relays_verify "${case_dir}" "${before}" "${after}"
    recovery_final_boundary
    jq -n --arg domain "${crowded_relays_domain}" --argjson started "${started_ms}" \
        --argjson relays "${crowded_relays_relays}" --argjson records "$(crowded_relays_records)" \
        --argjson before "${before}" --argjson after "${after}" \
        --argjson settled "${crowded_relays_settled_within_bound}" \
        --slurpfile settle "${case_dir}/settle.ndjson" --slurpfile delivery "${case_dir}/delivery.json" \
        '{domain: $domain, relays: $relays, records: $records,
          crowded_node: {before: $before, after: $after}, settled: $settled,
          observations: [$settle[] | {after_ms: (.at_ms - $started), output_end, crowded_node}],
          verdict: $delivery[0].verdict, symptoms: $delivery[0].symptoms,
          evidence: {delivery: "crowded-relays/delivery.json", settle: "crowded-relays/settle.ndjson",
                     placement: "crowded-relays/placement.json", symptoms: "results/symptoms.json"}}' \
        >"${artifact_dir}/results/crowded-relays-progress.json"
}
