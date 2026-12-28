#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# crowded-sender scenario: a small server sends large batches to the relays of another small server,
# which has room for only a few of them at a time, judged by a strict delivery ledger. The baseline
# path keeps its own traffic and exact ledger in its domain.
#
# Node-2 is the small sender and node-3 the small receiver: node-launch.sh gives each of them a
# 64 MiB Data limit with 11 MiB encoded, 11 MiB decoded and 5 MiB scratch relay operation bounds. A
# sender takes one charge for each delivery it has on its way, its encoded body of about 9.6 MB, the
# records of its rows and its question to the receiver, and keeps it until the receiver takes the
# delivery, so node-2 can have about six of the scenario's batches on their way at a time. A receiver
# charges a delivery its body, the largest batch it decodes and the room to decode it, about 26 MB,
# from its grant until the delivery's rows are in. So node-3 has room for two deliveries at a time,
# and turns a waiting one away once it has waited as long as its sender waits at most between two
# asks, 2.5 seconds.
#
# Over a link at full speed a delivery's rows are in within milliseconds of its grant, so node-3 never
# keeps a delivery waiting that long. The scenario therefore holds the link from node-2 to node-3 to 32
# Mbit/s while the burst crosses it. Two batches on their way at once then take about 4.8 seconds to
# arrive, and every other delivery node-2 has ready is turned away and asks again.
#
# The domain chaos_sender installs fixtures/crowded-sender.plexus. Node-3 owns its sixteen relays and
# the emitter that reads them all. Node-2 runs both sources: an acknowledged Kafka source writes to
# relays 1 to 8, and a source without acknowledgements to relays 9 to 16. Each holds a burst load, a
# backlog produced before START, in which every relay has 600 records of 16,000 characters, which its
# route holds for ten seconds. So every relay gets one batch, and node-2 has sixteen deliveries to
# make at once, more than its memory for them and the receiver's together hold.
#
# Being held back costs time only. Once node-3 has room again, node-2 asks again, the deliveries take
# turns, and every record arrives exactly once. REMOTE_RELAY_TOTAL_TIMEOUT, the longest a delivery may
# stay undecided, is lowered from its five minutes to two minutes, about three times what the burst
# needs to cross the slowed link, so a sender that stops asking loses the records of the source
# without acknowledgements while the run still watches.
#
# The baseline relay and emitter run on node-1 with the baseline ingestor, so node-2 and node-3 carry
# nothing but this scenario and a node-2 that stops sending leaves the baseline path alone.
#
# The verdict is strict (verify-strict-delivery.sh): every record of both sources delivered exactly
# once, no duplicate of any kind, no missing record and no increase of a negative-outcome counter. A
# failing verdict names its symptoms in results/symptoms.json, which an expected failure
# (--expect-failure) matches. A run that delivered everything passes only if it was crowded: node-3
# turned at least one of node-2's deliveries away for want of room, while the batches node-2 had to
# send at once needed more than its memory for deliveries.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"
# shellcheck source=node-faults.sh
source "${script_dir}/node-faults.sh"

crowded_sender_domain=chaos_sender
crowded_sender_output_topic=chaos_sender_output
crowded_sender_sources=(acked unacked)
crowded_sender_relays=16
# Every relay holds the records of one source, in Kafka messages of this many records each, and gets
# this many of those messages.
crowded_sender_payload_records=40
crowded_sender_payloads=15
# The characters of a record's content. With the records of a relay, they make its batch: 600 records
# of 16,000 characters are 9.6 MB, below the 10 MiB at which a route sends what it holds before its
# ten seconds, so every relay gets one batch. A Kafka message of 40 such records is about 650 KB,
# below the 1 MB a broker and its producers take by default.
crowded_sender_content_bytes=16000
# Where each part runs: the small sender runs both sources, and the small receiver owns the relays and
# the emitter that reads them.
crowded_sender_sender='node-2'
crowded_sender_sender_host='nervix-2'
crowded_sender_receiver='node-3'
crowded_sender_receiver_host='nervix-3'
crowded_sender_baseline_node='node-1'
# What each small server may keep at most for Data. More would hold more of the burst at once, and
# the run would not exercise what it is for.
crowded_sender_most_memory=$((64 * 1024 * 1024))
# The rate the link from the sender to the receiver is held to while the burst crosses it, in megabits
# a second.
crowded_sender_link_mbit=32
# The longest a sender waits between two asks of a delivery the receiver turned away: twenty-five of
# the default REMOTE_ACK_ALIVE_INTERVAL of 100 milliseconds (interconnect.md, Held Deliveries). A
# receiver holds a waiting grant this long before it turns it away.
crowded_sender_longest_ask_wait_ms=2500
crowded_sender_delivery_timeout_seconds=120
# The longest both bursts may take to arrive. A healthy pair of servers delivers them in about a
# minute: the routes' ten seconds, then about 40 seconds for the burst to cross the slowed link, and
# the receiver's emitter writes every five seconds.
crowded_sender_settle_bound=180
# The longest the slowed link may stay slowed if the scenario never heals it itself: the settle bound
# and two minutes for the phases around it.
crowded_sender_link_lifetime=$((crowded_sender_settle_bound + 120))

crowded_sender_fail() {
    recovery_fail "$@"
}

crowded_sender_cli() {
    run_cli "${crowded_sender_domain}" "$1"
}

# The relays SOURCE writes to, as a JSON array: the acknowledged source the first half, the other
# source the second.
crowded_sender_lanes() {
    local half=$((crowded_sender_relays / 2))
    case "$1" in
        acked) jq -nc --argjson half "${half}" '[range(1; $half + 1)]' ;;
        unacked) jq -nc --argjson half "${half}" --argjson relays "${crowded_sender_relays}" \
            '[range($half + 1; $relays + 1)]' ;;
    esac
}

# The records every relay holds.
crowded_sender_relay_records() {
    printf '%d\n' $((crowded_sender_payloads * crowded_sender_payload_records))
}

# The records both sources hold together.
crowded_sender_records() {
    printf '%d\n' $((crowded_sender_relays * $(crowded_sender_relay_records)))
}

# The content bytes of the batches the sender has to send at once, one for every relay: a lower
# bound of what their encoded bodies hold.
crowded_sender_burst_bytes() {
    printf '%d\n' $((crowded_sender_relays * $(crowded_sender_relay_records) * crowded_sender_content_bytes))
}

# Every entity of the graph with the node it must run on, one "KIND NAME NODE" a line.
crowded_sender_plan() {
    local source relay
    for source in "${crowded_sender_sources[@]}"; do
        printf 'INGESTOR sender_%s %s\n' "${source}" "${crowded_sender_sender}"
    done
    for ((relay = 1; relay <= crowded_sender_relays; relay++)); do
        printf 'RELAY sender_relay_%d %s\n' "${relay}" "${crowded_sender_receiver}"
    done
    printf 'EMITTER sender_writer %s\n' "${crowded_sender_receiver}"
}

# True when every entity reports its planned node through DESCRIBE. Writes CASE_DIR/placement.json.
crowded_sender_placed() {
    local case_dir="$1"
    mkdir -p "${case_dir}/placement"
    local placements='[]'
    local kind name planned owner
    while read -r kind name planned; do
        local file="${case_dir}/placement/${kind}-${name}.txt"
        crowded_sender_cli "DESCRIBE ${kind} ${name};" >"${file}" 2>&1 || return 1
        owner="$(awk -F ': ' '$1 == "owner" { print $2; exit }' "${file}")"
        placements="$(jq -c --arg entity "${kind} ${name}" --arg owner "${owner}" --arg planned "${planned}" \
            '. + [{entity: $entity, owner: $owner, planned: $planned}]' <<<"${placements}")"
    done < <(crowded_sender_plan)
    jq '.' <<<"${placements}" >"${case_dir}/placement.json"
    jq -e 'all(.[]; .owner == .planned)' "${case_dir}/placement.json" >/dev/null
}

# Places the graph before START, one statement for each node that runs a part of it.
crowded_sender_place() {
    local case_dir="$1"
    local node selection
    for node in "${crowded_sender_sender}" "${crowded_sender_receiver}"; do
        selection="$(crowded_sender_plan | awk -v node="${node}" '$3 == node { printf "%s%s %s", separator, $1, $2; separator = ", " }')"
        crowded_sender_cli "RELOCATE ${selection} ONTO NODE ${node} IGNORE PREFERENCES;" \
            >"${case_dir}/relocate-${node}.txt" 2>&1 \
            || crowded_sender_fail product "the graph could not be placed on ${node}; see crowded-sender/relocate-${node}.txt"
    done
    wait_for 'the crowded-sender graph on its planned nodes' 60 crowded_sender_placed "${case_dir}" \
        || crowded_sender_fail product 'the crowded-sender graph did not report its planned owners; see crowded-sender/placement.json'
}

# What the metrics FILE of one node says about its Data memory and relay deliveries, as
# {data_limit, held, waiting, waits, turned_away, refused}: Data limit and held memory in bytes,
# arriving deliveries currently waiting for room, arriving deliveries granted room after waiting, how
# often another node turned one of its own deliveries away for want of room, and how often it turned
# one of another node's away.
crowded_sender_deliveries() {
    awk '
        /^#/ || NF < 2 { next }
        /^nervix_data_limit_bytes / { data_limit += $2 }
        /^nervix_held_memory_bytes / { held += $2 }
        /^nervix_data_requests_waiting[{]/ && /kind="arriving"/ { waiting += $2 }
        /^nervix_data_waits_total[{]/ && /kind="arriving"/ { waits += $2 }
        /^nervix_interconnect_relay_grant_refusals_total[{]/ && /direction="outbound"/ && /reason="memory"/ { turned_away += $2 }
        /^nervix_interconnect_relay_grant_refusals_total[{]/ && /direction="inbound"/ && /reason="memory"/ { refused += $2 }
        END {
            printf "{\"data_limit\": %d, \"held\": %d, \"waiting\": %d, \"waits\": %d, \"turned_away\": %d, \"refused\": %d}\n",
                data_limit, held, waiting, waits, turned_away, refused
        }
    ' "$1"
}

# True when DELIVERIES, a crowded_sender_deliveries reading, is that of a server small enough to be
# crowded.
crowded_sender_small() {
    jq -e --argjson most "${crowded_sender_most_memory}" '.data_limit > 0 and .data_limit <= $most' <<<"$1" >/dev/null
}

# True when the batches the sender has to send at once need more than the Data limit its reading
# DELIVERIES reports, so it cannot hold them all.
crowded_sender_oversubscribed() {
    jq -e --argjson burst "$(crowded_sender_burst_bytes)" '$burst > .data_limit' <<<"$1" >/dev/null
}

# True when the receiver turned at least one of the sender's deliveries away for want of room between
# the sender's readings BEFORE and AFTER the burst.
crowded_sender_crowd_held() {
    jq -ne --argjson before "$1" --argjson after "$2" '$after.turned_away - $before.turned_away >= 1' >/dev/null
}

# The milliseconds the slowed link takes to carry BYTES.
crowded_sender_link_ms() {
    printf '%d\n' $(($1 * 8 / (crowded_sender_link_mbit * 1000)))
}

# True when the slowed link crowds the receiver without failing a delivery: two of the burst's batches
# on their way at once take longer to arrive than a sender waits between two asks, so the receiver
# turns the other deliveries away, and the whole burst crosses in a third of a delivery's bound.
crowded_sender_link_paces_the_crowd() {
    local batch_bytes=$(($(crowded_sender_relay_records) * crowded_sender_content_bytes))
    (($(crowded_sender_link_ms $((2 * batch_bytes))) > crowded_sender_longest_ask_wait_ms)) \
        && ((3 * $(crowded_sender_link_ms "$(crowded_sender_burst_bytes)") <= crowded_sender_delivery_timeout_seconds * 1000))
}

# What tc shows for the netem stage that holds the link to its rate.
crowded_sender_link_effect() {
    printf 'rate %dMbit\n' "${crowded_sender_link_mbit}"
}

# Holds the link from the sender to the receiver to its rate until crowded_sender_heal_link, after
# the injector's dry run selected the sender alone and the installed netem showed that rate. Keeps its
# evidence under CASE_DIR/link.
crowded_sender_slow_link() {
    local link_dir="$1/link"
    mkdir -p "${link_dir}"
    local receiver_id receiver_address
    receiver_id="$(owned_service_container "${crowded_sender_receiver_host}")" \
        || crowded_sender_fail injection "the run has no ${crowded_sender_receiver_host} container"
    receiver_address="$(container_address "${receiver_id}")"
    [[ "${receiver_address}" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]] \
        || crowded_sender_fail injection "${crowded_sender_receiver_host} has no address on the run network"
    printf '%s\n' "${receiver_address}" >"${link_dir}/receiver-address.txt"
    node_fault_netem_start "${link_dir}" "${run_id}-slow-link" "${crowded_sender_sender_host}" node \
        "${receiver_address}" "${crowded_sender_link_lifetime}" "$(crowded_sender_link_effect)" \
        rate --rate "${crowded_sender_link_mbit}mbit"
}

crowded_sender_heal_link() {
    node_fault_netem_heal "$1/link" "${run_id}-slow-link" "${crowded_sender_sender_host}"
}

# Writes the burst of SOURCE into the run's fixtures.
crowded_sender_fixture() {
    local source="$1"
    jq -nc --arg run_id "${run_id}" --arg source "${source}" \
        --argjson lanes "$(crowded_sender_lanes "${source}")" \
        --argjson payloads "${crowded_sender_payloads}" \
        --argjson per_payload "${crowded_sender_payload_records}" \
        --argjson content_bytes "${crowded_sender_content_bytes}" \
        -f "${script_dir}/fixtures/generate-crowded-sender.jq" \
        >"${artifact_dir}/fixtures/crowded-sender-${source}.ndjson"
}

# True once the output holds as many records as the sources and its end has not moved for three
# observations in a row, about five seconds apart. Appends every observation, with what both small
# servers report about their deliveries at that moment, to CASE_DIR/settle.ndjson.
crowded_sender_settled_ends=()
crowded_sender_settled() {
    local case_dir="$1"
    local output_end
    output_end="$(topic_end_offset "${crowded_sender_output_topic}")" || return 1
    capture_metrics "${crowded_sender_sender_host}" || return 1
    capture_metrics "${crowded_sender_receiver_host}" || return 1
    crowded_sender_settled_ends+=("${output_end}")
    jq -nc --argjson at_ms "$(epoch_ms)" --argjson output_end "${output_end}" \
        --argjson sender "$(crowded_sender_deliveries "${artifact_dir}/public/metrics-${crowded_sender_sender_host}.txt")" \
        --argjson receiver "$(crowded_sender_deliveries "${artifact_dir}/public/metrics-${crowded_sender_receiver_host}.txt")" \
        '{at_ms: $at_ms, output_end: $output_end, sender: $sender, receiver: $receiver}' >>"${case_dir}/settle.ndjson"
    local count="${#crowded_sender_settled_ends[@]}"
    if ((output_end < $(crowded_sender_records) || count < 3)) \
        || [[ "${crowded_sender_settled_ends[count - 1]}" != "${crowded_sender_settled_ends[count - 2]}" \
            || "${crowded_sender_settled_ends[count - 2]}" != "${crowded_sender_settled_ends[count - 3]}" ]]; then
        sleep 4
        return 1
    fi
}

crowded_sender_counters() {
    local case_dir="$1"
    local moment="$2"
    capture_all_metrics "${case_dir}/metrics-${moment}" \
        || crowded_sender_fail controller "the metrics ${moment} the burst could not be read"
    "${script_dir}/negative-outcomes.sh" snapshot --domain "${crowded_sender_domain}" \
        --ingestor sender_acked --ingestor sender_unacked --emitter sender_writer \
        --output "${case_dir}/negative-outcomes-${moment}.json" "${case_dir}/metrics-${moment}"/metrics-*.txt \
        || crowded_sender_fail controller "the negative-outcome counters ${moment} the burst could not be read"
}

# Judges the scenario, whose sender reported BEFORE and AFTER the burst, and records every symptom as
# a recovery finding.
crowded_sender_verify() {
    local case_dir="$1"
    local before="$2"
    local after="$3"
    phase 'crowded sender: verdict'
    failure_category=observation
    local source
    for source in "${crowded_sender_sources[@]}"; do
        burst_load_accepted "crowded-sender-${source}" "chaos_sender_${source}_input" \
            "${artifact_dir}/traffic/crowded-sender-${source}-accepted.ndjson" \
            || crowded_sender_fail observation "the accepted-input ledger of the ${source} source could not be read"
    done
    local delivered="${artifact_dir}/traffic/${crowded_sender_output_topic}.ndjson"
    local output_end
    output_end="$(topic_end_offset "${crowded_sender_output_topic}")" \
        || crowded_sender_fail observation 'the output boundary could not be read'
    if ((output_end > 0)); then
        kcat -q -b broker:9092 -C -t "${crowded_sender_output_topic}" -p 0 -o beginning -c "${output_end}" \
            >"${delivered}" 2>"${case_dir}/delivered.stderr" \
            || crowded_sender_fail observation 'the output ledger could not be read'
    else
        : >"${delivered}"
    fi
    [[ "$(wc -l <"${delivered}")" -eq "${output_end}" ]] \
        || crowded_sender_fail observation "the output ledger does not hold its ${output_end} records"
    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${delivered}" \
        --source "acked=${artifact_dir}/traffic/crowded-sender-acked-accepted.ndjson" \
        --source "unacked=${artifact_dir}/traffic/crowded-sender-unacked-accepted.ndjson" \
        --negative-outcomes "${case_dir}/negative-outcomes-before.json" "${case_dir}/negative-outcomes-after.json" \
        --result "${case_dir}/delivery.json" >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) \
        || crowded_sender_fail observation 'the strict delivery evidence cannot be judged; see crowded-sender/delivery.txt'
    jq --arg scenario "${scenario}" '{scenario: $scenario, verdict_file: "crowded-sender/delivery.json",
            verdict: .verdict, symptoms: .symptoms}' "${case_dir}/delivery.json" \
        >"${artifact_dir}/results/symptoms.json"
    failure_category=product
    local finding
    while IFS= read -r finding; do
        recovery_finding "${case_dir}" "${finding}; see crowded-sender/delivery.json"
    done < <(jq -r '.symptoms[] | "\(.name): " + (del(.name) | tojson)' "${case_dir}/delivery.json")
    if ((status != 0)); then
        return
    fi
    if [[ "${crowded_sender_settled_within_bound}" != true ]]; then
        crowded_sender_fail observation "the output did not settle within ${crowded_sender_settle_bound}s after START; see crowded-sender/settle.ndjson"
    fi
    if ! crowded_sender_crowd_held "${before}" "${after}"; then
        crowded_sender_fail observation "the records arrived, but node-3 never turned a delivery of node-2 away for want of room, from ${before} to ${after}, so the run was not crowded"
    fi
}

run_crowded_sender() {
    local case_dir="${artifact_dir}/crowded-sender"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"
    crowded_sender_settled_within_bound=false

    phase 'crowded sender: leave node-2 and node-3 to the crowd'
    failure_category=product
    domain_cli_command "RELOCATE RELAY chaos_records, EMITTER chaos_emitter ONTO NODE ${crowded_sender_baseline_node} IGNORE PREFERENCES;" \
        >"${case_dir}/relocate-baseline.txt" 2>&1 \
        || crowded_sender_fail product 'the baseline relay and emitter could not move to node-1; see crowded-sender/relocate-baseline.txt'
    wait_for "baseline relay owner ${crowded_sender_baseline_node}" 60 \
        describe_owner_ready 'DESCRIBE RELAY chaos_records;' \
        "${crowded_sender_baseline_node}" "${case_dir}/describe-baseline-relay.txt" \
        || crowded_sender_fail product 'the baseline relay did not move; see crowded-sender/describe-baseline-relay.txt'
    wait_for "baseline emitter owner ${crowded_sender_baseline_node}" 60 \
        describe_owner_ready 'DESCRIBE EMITTER chaos_emitter;' \
        "${crowded_sender_baseline_node}" "${case_dir}/describe-baseline-emitter.txt" \
        || crowded_sender_fail product 'the baseline emitter did not move; see crowded-sender/describe-baseline-emitter.txt'
    cli_command "ALTER CLUSTER SET REMOTE_RELAY_TOTAL_TIMEOUT = ${crowded_sender_delivery_timeout_seconds}s;" \
        >"${case_dir}/delivery-timeout.txt" 2>&1 \
        || crowded_sender_fail product 'the delivery timeout could not be set; see crowded-sender/delivery-timeout.txt'

    phase 'crowded sender: graph installation and placement'
    cli_command "CREATE UNPACED DOMAIN ${crowded_sender_domain};" >"${case_dir}/create-domain.txt" 2>&1 \
        || crowded_sender_fail product "the domain ${crowded_sender_domain} could not be created"
    cp "${script_dir}/fixtures/crowded-sender.plexus" "${artifact_dir}/fixtures/crowded-sender.plexus"
    crowded_sender_cli "$(<"${artifact_dir}/fixtures/crowded-sender.plexus")" >"${case_dir}/configure-plexus.txt" 2>&1 \
        || crowded_sender_fail product 'the crowded-sender graph could not be installed; see crowded-sender/configure-plexus.txt'
    crowded_sender_place "${case_dir}"

    phase 'crowded sender: burst backlog of both sources'
    failure_category=controller
    crowded_sender_counters "${case_dir}" before
    local before receiver
    before="$(crowded_sender_deliveries "${case_dir}/metrics-before/metrics-${crowded_sender_sender_host}.txt")"
    receiver="$(crowded_sender_deliveries "${case_dir}/metrics-before/metrics-${crowded_sender_receiver_host}.txt")"
    failure_category=injection
    crowded_sender_small "${before}" \
        || crowded_sender_fail injection "node-2 must keep at most ${crowded_sender_most_memory} bytes for Data, but reports ${before}"
    crowded_sender_small "${receiver}" \
        || crowded_sender_fail injection "node-3 must keep at most ${crowded_sender_most_memory} bytes for Data, but reports ${receiver}"
    crowded_sender_oversubscribed "${before}" \
        || crowded_sender_fail injection "the burst of $(crowded_sender_burst_bytes) bytes must need more than node-2 keeps for Data, ${before}"
    crowded_sender_link_paces_the_crowd \
        || crowded_sender_fail injection "a link at ${crowded_sender_link_mbit} Mbit/s does not keep two batches on their way longer than ${crowded_sender_longest_ask_wait_ms} ms with the burst across in a third of ${crowded_sender_delivery_timeout_seconds} s"
    failure_category=controller
    local source
    for source in "${crowded_sender_sources[@]}"; do
        crowded_sender_fixture "${source}"
        burst_load_produce "crowded-sender-${source}" "chaos_sender_${source}_input" \
            "${artifact_dir}/fixtures/crowded-sender-${source}.ndjson" \
            || crowded_sender_fail controller "the ${source} burst was not produced at once"
    done

    phase 'crowded sender: slow the link from node-2 to node-3'
    crowded_sender_slow_link "${case_dir}"

    phase 'crowded sender: START with both bursts waiting'
    failure_category=product
    local started_ms
    started_ms="$(epoch_ms)"
    crowded_sender_cli 'START;' >"${case_dir}/start.txt" 2>&1 \
        || crowded_sender_fail product "START of ${crowded_sender_domain} was not acknowledged; see crowded-sender/start.txt"

    phase 'crowded sender: the output settles'
    crowded_sender_settled_ends=()
    if wait_for 'every record delivered and the output settled' "${crowded_sender_settle_bound}" \
        crowded_sender_settled "${case_dir}"; then
        crowded_sender_settled_within_bound=true
    fi

    phase 'crowded sender: heal the link from node-2 to node-3'
    crowded_sender_heal_link "${case_dir}"
    failure_category=controller
    crowded_sender_counters "${case_dir}" after
    local after receiver_after
    after="$(crowded_sender_deliveries "${case_dir}/metrics-after/metrics-${crowded_sender_sender_host}.txt")"
    receiver_after="$(crowded_sender_deliveries "${case_dir}/metrics-after/metrics-${crowded_sender_receiver_host}.txt")"
    check_support_containers

    crowded_sender_verify "${case_dir}" "${before}" "${after}"
    recovery_final_boundary
    jq -n --arg domain "${crowded_sender_domain}" --argjson started "${started_ms}" \
        --argjson relays "${crowded_sender_relays}" --argjson records "$(crowded_sender_records)" \
        --argjson burst_bytes "$(crowded_sender_burst_bytes)" \
        --argjson before "${before}" --argjson after "${after}" \
        --argjson receiver "${receiver}" --argjson receiver_after "${receiver_after}" \
        --argjson settled "${crowded_sender_settled_within_bound}" \
        --argjson link_mbit "${crowded_sender_link_mbit}" \
        --slurpfile settle "${case_dir}/settle.ndjson" --slurpfile delivery "${case_dir}/delivery.json" \
        '{domain: $domain, relays: $relays, records: $records, burst_bytes: $burst_bytes,
          link: {from: "node-2", to: "node-3", mbit: $link_mbit},
          sender: {before: $before, after: $after},
          receiver: {before: $receiver, after: $receiver_after}, settled: $settled,
          observations: [$settle[] | {after_ms: (.at_ms - $started), output_end, sender, receiver}],
          verdict: $delivery[0].verdict, symptoms: $delivery[0].symptoms,
          evidence: {delivery: "crowded-sender/delivery.json", settle: "crowded-sender/settle.ndjson",
                     placement: "crowded-sender/placement.json", link: "crowded-sender/link",
                     symptoms: "results/symptoms.json"}}' \
        >"${artifact_dir}/results/crowded-sender-progress.json"
}
