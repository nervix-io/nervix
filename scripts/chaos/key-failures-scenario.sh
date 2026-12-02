#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# key-failures scenario: a deduplicator whose key cannot be computed for a known share of the
# distinct records of a Kafka source without acknowledgements, beside an acknowledged Kafka source
# whose records all have a key, judged by a strict verdict with expected failures. The baseline path
# keeps its own traffic and exact ledger in its domain.
#
# The domain chaos_keys installs fixtures/key-failures.plexus. Each source receives one burst load, a
# backlog produced before START and read at once, whose records alternate between two branches. The
# deduplicator's key is input.sequence / input.divisor: every record of the run has a sequence of its
# own, and every third record of the source without acknowledgements has the divisor 0, so its key
# cannot be computed. The ingestors run on node-1, the relays and the deduplicator on node-3 and the
# emitter on node-2, so every record reaches the deduplicator from another node.
#
# A record whose key cannot be computed is an error of its own: the deduplicator reports it, counts
# it in nervix_message_errors_total and does not acknowledge it, which drops it for a source without
# acknowledgements, while every other record passes as if it were absent. Records whose key fails
# come only from the source without acknowledgements: an acknowledged source would read such a
# record again until the statement changes, as it does any record that fails before a route.
# An image that gives every record whose key fails the same empty key passes the first of each
# branch as if it had a key and drops every later one as its repeat, reported nowhere.
#
# The verdict is strict (verify-strict-delivery.sh with expected failures): every record of the
# deliver lanes delivered exactly once, no duplicate of any kind and no missing record; no record of
# the failing lane delivered; the deduplicator's message errors rise by exactly the failing lane; no
# negative-outcome counter rises, and no error event but the deduplicator's reports of those records.
# A failing verdict names its symptoms in results/symptoms.json, which an expected failure
# (--expect-failure) matches.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"
# shellcheck source=events-observer.sh
source "${script_dir}/events-observer.sh"

key_failures_domain=chaos_keys
key_failures_deduplicator=chaos_keys_dedup
key_failures_output_topic=chaos_keys_output
key_failures_sources=(acked unacked)
key_failures_ingestors=(chaos_keys_acked chaos_keys_unacked)
key_failures_relays=(chaos_keys_incoming chaos_keys_unique)
key_failures_emitters=(chaos_keys_output)
# The records of each source's backlog. The sources' sequences are disjoint ranges, so no record of
# one source is a repeat of another's.
key_failures_records=72
# Every third record of the source without acknowledgements fails its key: 24 records, 12 on each
# branch.
key_failures_failing_every=3
# The text of the deduplicator's report of a record whose key failed, as its error events carry it.
key_failures_report="deduplicator '${key_failures_deduplicator}' message error in domain '${key_failures_domain}': deduplicator '${key_failures_deduplicator}' DEDUPLICATE ON side error"
# Where each part runs: intake on node-1, the relays and the deduplicator on node-3, and the emitter
# on node-2.
key_failures_intake_node='node-1'
key_failures_processing_node='node-3'
key_failures_emitter_node='node-2'
# External bounds, in seconds.
key_failures_placement_bound=60
key_failures_settle_bound=300

key_failures_fail() {
    recovery_fail "$@"
}

key_failures_cli() {
    run_cli "${key_failures_domain}" "$1"
}

key_failures_topic() {
    printf 'chaos_keys_%s_input\n' "$1"
}

# The first sequence of SOURCE's backlog.
key_failures_first() {
    case "$1" in
        acked) printf '0\n' ;;
        *) printf '1000\n' ;;
    esac
}

# How many records apart SOURCE's records whose key fails are, or 0 for none.
key_failures_failing_every_of() {
    case "$1" in
        unacked) printf '%s\n' "${key_failures_failing_every}" ;;
        *) printf '0\n' ;;
    esac
}

# Writes the burst fixture of SOURCE: its backlog, one record per payload.
key_failures_fixtures() {
    local source="$1"
    local backlog="${artifact_dir}/fixtures/key-failures-${source}-backlog.ndjson"
    jq -nc --arg run_id "${run_id}" --arg source "${source}" \
        --argjson first "$(key_failures_first "${source}")" --argjson count "${key_failures_records}" \
        --argjson failing_every "$(key_failures_failing_every_of "${source}")" \
        -f "${script_dir}/fixtures/generate-key-failures.jq" >"${backlog}"
    [[ "$(wc -l <"${backlog}")" -eq "${key_failures_records}" ]] \
        || key_failures_fail controller "the ${source} backlog fixture generation was incomplete"
}

# Every entity of the graph, as DESCRIBE names its kind.
key_failures_described_entities() {
    local name
    for name in "${key_failures_ingestors[@]}"; do printf 'INGESTOR %s\n' "${name}"; done
    for name in "${key_failures_relays[@]}"; do printf 'RELAY %s\n' "${name}"; done
    printf 'DEDUPLICATOR %s\n' "${key_failures_deduplicator}"
    for name in "${key_failures_emitters[@]}"; do printf 'EMITTER %s\n' "${name}"; done
}

# The node every entity must run on.
key_failures_planned_owner() {
    case "$1" in
        INGESTOR\ *) printf '%s\n' "${key_failures_intake_node}" ;;
        EMITTER\ *) printf '%s\n' "${key_failures_emitter_node}" ;;
        *) printf '%s\n' "${key_failures_processing_node}" ;;
    esac
}

# True when every entity reports its planned owner through DESCRIBE. Writes OUTPUT_DIR.json.
key_failures_placed() {
    local output_dir="$1"
    mkdir -p "${output_dir}"
    local placements="[]"
    local entity
    while IFS= read -r entity; do
        local file="${output_dir}/describe-${entity// /_}.txt"
        key_failures_cli "DESCRIBE ${entity};" >"${file}" 2>&1 || return 1
        local owner planned
        owner="$(awk -F ': ' '$1 == "owner" { print $2; exit }' "${file}")"
        planned="$(key_failures_planned_owner "${entity}")"
        placements="$(jq -c --arg entity "${entity}" --arg owner "${owner}" --arg planned "${planned}" \
            '. + [{entity: $entity, owner: $owner, planned: $planned}]' <<<"${placements}")"
    done < <(key_failures_described_entities)
    jq '.' <<<"${placements}" >"${output_dir}.json"
    jq -e 'all(.[]; .owner == .planned)' "${output_dir}.json" >/dev/null
}

# Places the graph before START: intake, processing and the emitter on three different nodes.
key_failures_place() {
    local case_dir="$1"
    local intake=() processing=() emitters=()
    local entity
    while IFS= read -r entity; do
        case "$(key_failures_planned_owner "${entity}")" in
            "${key_failures_intake_node}") intake+=("${entity}") ;;
            "${key_failures_emitter_node}") emitters+=("${entity}") ;;
            *) processing+=("${entity}") ;;
        esac
    done < <(key_failures_described_entities)
    local selection
    selection="$(printf '%s, ' "${intake[@]}")"
    key_failures_cli "RELOCATE ${selection%, } ONTO NODE ${key_failures_intake_node} IGNORE PREFERENCES;" \
        >"${case_dir}/relocate-intake.txt" 2>&1 \
        || key_failures_fail product "the intake could not be placed on ${key_failures_intake_node}; see key-failures/relocate-intake.txt"
    selection="$(printf '%s, ' "${processing[@]}")"
    key_failures_cli "RELOCATE ${selection%, } ONTO NODE ${key_failures_processing_node} IGNORE PREFERENCES;" \
        >"${case_dir}/relocate-processing.txt" 2>&1 \
        || key_failures_fail product "the relays and the deduplicator could not be placed on ${key_failures_processing_node}; see key-failures/relocate-processing.txt"
    selection="$(printf '%s, ' "${emitters[@]}")"
    key_failures_cli "RELOCATE ${selection%, } ONTO NODE ${key_failures_emitter_node} IGNORE PREFERENCES;" \
        >"${case_dir}/relocate-emitters.txt" 2>&1 \
        || key_failures_fail product "the emitter could not be placed on ${key_failures_emitter_node}; see key-failures/relocate-emitters.txt"
    wait_for 'the key-failures graph on its planned nodes' "${key_failures_placement_bound}" \
        key_failures_placed "${case_dir}/placement" \
        || key_failures_fail product 'the key-failures graph did not report its planned owners; see key-failures/placement.json'
}

# Reads the counters a verdict takes as input from every node's public metrics into CASE_DIR, as
# WHEN: the negative outcomes of the ingestors and the emitter, and the deduplicator's message errors.
key_failures_counters() {
    local case_dir="$1"
    local when="$2"
    capture_all_metrics "${case_dir}/metrics-${when}" \
        || key_failures_fail controller "the metrics ${when} the run could not be read"
    local outcome_args=(--domain "${key_failures_domain}")
    local name
    for name in "${key_failures_ingestors[@]}"; do outcome_args+=(--ingestor "${name}"); done
    for name in "${key_failures_emitters[@]}"; do outcome_args+=(--emitter "${name}"); done
    "${script_dir}/negative-outcomes.sh" snapshot "${outcome_args[@]}" \
        --output "${case_dir}/negative-outcomes-${when}.json" "${case_dir}/metrics-${when}"/metrics-*.txt \
        || key_failures_fail controller "the negative-outcome counters ${when} the run could not be read"
    "${script_dir}/message-errors.sh" snapshot --domain "${key_failures_domain}" \
        --node "deduplicator=${key_failures_deduplicator}" \
        --output "${case_dir}/message-errors-${when}.json" "${case_dir}/metrics-${when}"/metrics-*.txt \
        || key_failures_fail controller "the message-error counters ${when} the run could not be read"
}

# True once both sources committed through their topic's end and the output has not moved for three
# observations in a row, five seconds apart. Appends every observation to CASE_DIR/settle.ndjson.
key_failures_settled_ends=()
key_failures_settled() {
    local case_dir="$1"
    local acked_end unacked_end acked_committed unacked_committed output_end
    acked_end="$(topic_end_offset chaos_keys_acked_input)" || return 1
    unacked_end="$(topic_end_offset chaos_keys_unacked_input)" || return 1
    acked_committed="$(burst_load_committed chaos_keys_acked chaos_keys_acked_input)" || return 1
    unacked_committed="$(burst_load_committed chaos_keys_unacked chaos_keys_unacked_input)" || return 1
    output_end="$(topic_end_offset "${key_failures_output_topic}")" || return 1
    key_failures_settled_ends+=("${output_end}")
    jq -nc --argjson at_ms "$(epoch_ms)" --argjson acked_end "${acked_end}" --argjson unacked_end "${unacked_end}" \
        --argjson acked_committed "${acked_committed}" --argjson unacked_committed "${unacked_committed}" \
        --argjson output_end "${output_end}" \
        '{at_ms: $at_ms, acked_end: $acked_end, acked_committed: $acked_committed,
          unacked_end: $unacked_end, unacked_committed: $unacked_committed, output_end: $output_end}' \
        >>"${case_dir}/settle.ndjson"
    local count="${#key_failures_settled_ends[@]}"
    if ((acked_committed != acked_end || unacked_committed != unacked_end || count < 3)); then
        sleep 4
        return 1
    fi
    if [[ "${key_failures_settled_ends[$((count - 1))]}" != "${key_failures_settled_ends[$((count - 2))]}" \
        || "${key_failures_settled_ends[$((count - 2))]}" != "${key_failures_settled_ends[$((count - 3))]}" ]]; then
        sleep 4
        return 1
    fi
}

# Judges the scenario and records every symptom as a recovery finding.
key_failures_verify() {
    local case_dir="$1"
    phase 'key failures: verdict'
    local source
    for source in "${key_failures_sources[@]}"; do
        burst_load_accepted "key-failures-${source}" "$(key_failures_topic "${source}")" \
            "${artifact_dir}/traffic/key-failures-${source}-accepted.ndjson" \
            || key_failures_fail controller "the accepted-input ledger of the ${source} source could not be read"
    done
    # The records of the failing lane are the ones the deduplicator must fail.
    jq -c 'select(.lane == "failing")' "${artifact_dir}/traffic/key-failures-unacked-accepted.ndjson" \
        >"${artifact_dir}/traffic/key-failures-unacked-failing.ndjson" \
        || key_failures_fail controller 'the expected failures could not be read from the accepted-input ledger'
    local output_end
    output_end="$(topic_end_offset "${key_failures_output_topic}")" \
        || key_failures_fail controller 'the key-failures output boundary could not be read'
    if ((output_end > 0)); then
        kcat -q -b broker:9092 -C -t "${key_failures_output_topic}" -p 0 -o beginning -c "${output_end}" \
            >"${artifact_dir}/traffic/${key_failures_output_topic}.ndjson" \
            2>"${artifact_dir}/traffic/${key_failures_output_topic}.stderr" \
            || key_failures_fail controller 'the key-failures output could not be read'
    else
        : >"${artifact_dir}/traffic/${key_failures_output_topic}.ndjson"
    fi
    [[ "$(wc -l <"${artifact_dir}/traffic/${key_failures_output_topic}.ndjson")" -eq "${output_end}" ]] \
        || key_failures_fail controller "the key-failures output ledger does not hold its ${output_end} records"
    local transcripts=()
    local host
    for host in "${node_hosts[@]}"; do
        transcripts+=(--events "${case_dir}/events-${host}.log")
    done
    local status=0
    "${script_dir}/verify-strict-delivery.sh" \
        --output "${artifact_dir}/traffic/${key_failures_output_topic}.ndjson" \
        --source "acked=${artifact_dir}/traffic/key-failures-acked-accepted.ndjson" \
        --source "unacked=${artifact_dir}/traffic/key-failures-unacked-accepted.ndjson" \
        --expected-failures "unacked=${artifact_dir}/traffic/key-failures-unacked-failing.ndjson" \
        --message-errors "${case_dir}/message-errors-before.json" "${case_dir}/message-errors-after.json" \
        --expected-error-event "${key_failures_report}" \
        --negative-outcomes "${case_dir}/negative-outcomes-before.json" "${case_dir}/negative-outcomes-after.json" \
        --events-window "${case_dir}/events-window.json" "${transcripts[@]}" \
        --result "${case_dir}/delivery.json" >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || key_failures_fail observation "the strict delivery evidence cannot be judged; see key-failures/delivery.txt"
    jq --arg scenario "${scenario}" '{scenario: $scenario, verdict_file: "key-failures/delivery.json",
            verdict: .verdict, symptoms: .symptoms}' "${case_dir}/delivery.json" \
        >"${artifact_dir}/results/symptoms.json"
    local finding
    while IFS= read -r finding; do
        recovery_finding "${case_dir}" "${finding}"
    done < <(jq -r '.symptoms[] | "\(.name): " + ({sources, count, expected, reported} | with_entries(select(.value != null)) | tojson)' \
        "${case_dir}/delivery.json")
    if ((status == 0)) && [[ "${key_failures_settled_within_bound}" != true ]]; then
        key_failures_fail observation "the sources did not settle within ${key_failures_settle_bound}s after START; see key-failures/settle.ndjson"
    fi
}

run_key_failures() {
    local case_dir="${artifact_dir}/key-failures"
    mkdir -p "${case_dir}"
    [[ "${node_count}" == 3 ]] || key_failures_fail setup 'key-failures requires three nodes'
    recovery_traffic_startup "${case_dir}"
    key_failures_settled_within_bound=false

    failure_category=controller
    phase 'key failures: error-event observers'
    events_observer_prepare "${case_dir}" \
        || key_failures_fail controller 'the error-event observers'"'"' quiet domain could not be created; see key-failures/observer-*.txt'
    events_observer_start "${case_dir}" \
        || key_failures_fail controller 'the error-event observers did not attach'

    failure_category=product
    phase 'key failures: graph installation and placement'
    cli_command "CREATE UNPACED DOMAIN ${key_failures_domain};" >"${case_dir}/create-domain.txt" 2>&1 \
        || key_failures_fail product "the domain ${key_failures_domain} could not be created"
    key_failures_cli "$(<"${script_dir}/fixtures/key-failures.plexus")" >"${case_dir}/configure-plexus.txt" 2>&1 \
        || key_failures_fail product 'the key-failures graph could not be installed; see key-failures/configure-plexus.txt'
    cp "${script_dir}/fixtures/key-failures.plexus" "${artifact_dir}/fixtures/key-failures.plexus"
    key_failures_place "${case_dir}"

    phase 'key failures: counters before START'
    failure_category=controller
    key_failures_counters "${case_dir}" before

    phase 'key failures: burst backlog of both sources'
    local source
    for source in "${key_failures_sources[@]}"; do
        key_failures_fixtures "${source}"
        burst_load_produce "key-failures-${source}" "$(key_failures_topic "${source}")" \
            "${artifact_dir}/fixtures/key-failures-${source}-backlog.ndjson" \
            || key_failures_fail controller "the ${source} backlog was not produced at once"
    done

    phase 'key failures: START with the backlog waiting'
    failure_category=product
    local started_ms
    started_ms="$(epoch_ms)"
    key_failures_cli 'START;' >"${case_dir}/start.txt" 2>&1 \
        || key_failures_fail product "START of ${key_failures_domain} was not acknowledged; see key-failures/start.txt"

    phase 'key failures: both ledgers settle'
    failure_category=product
    key_failures_settled_ends=()
    if wait_for 'both sources confirmed and the output settled' "${key_failures_settle_bound}" \
        key_failures_settled "${case_dir}"; then
        key_failures_settled_within_bound=true
    fi
    local settled_ms
    settled_ms="$(epoch_ms)"

    failure_category=controller
    key_failures_counters "${case_dir}" after
    events_observer_collect "${case_dir}" \
        || key_failures_fail controller 'the error-event observers'"'"' transcripts could not be read'
    check_support_containers

    failure_category=product
    key_failures_verify "${case_dir}"
    recovery_final_boundary
    jq -n --arg domain "${key_failures_domain}" --argjson records "${key_failures_records}" \
        --argjson failing_every "${key_failures_failing_every}" \
        --argjson started "${started_ms}" --argjson settled_ms "${settled_ms}" \
        --argjson settled "${key_failures_settled_within_bound}" \
        --slurpfile placement "${case_dir}/placement.json" --slurpfile verdict "${case_dir}/delivery.json" \
        '{domain: $domain, records_per_source: $records, failing_every: $failing_every,
          start_ms: $started, settled_ms: $settled_ms, settle_duration_ms: ($settled_ms - $started),
          placement: $placement[0], settled: $settled,
          expected_failures: $verdict[0].expected_failures,
          verdict: $verdict[0].verdict, symptoms: $verdict[0].symptoms,
          evidence: {delivery: "key-failures/delivery.json", symptoms: "results/symptoms.json"}}' \
        >"${artifact_dir}/results/key-failures-progress.json"
}
