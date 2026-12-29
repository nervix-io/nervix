#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# drained-expiry scenario: branches whose TTL passes several times over while they still hold records
# in motion, judged by a strict delivery verdict and by the moments at which they expire. The
# baseline path keeps its own traffic and exact ledger in its domain.
#
# The domain chaos_drained installs fixtures/drained-expiry.plexus, whose parametrizer has a TTL of 15
# seconds. An acknowledged Kafka source and one without acknowledgements each receive one burst load:
# a backlog of one payload holding every lane, read at once, and nothing after it. Every lane of
# each source has two branches of its own, so no lane's records keep another lane's branch alive,
# and each lane rests in one place for three times the TTL:
#
#   deliver    passes every stage and is delivered before the destination goes away
#   ingestor   rests in each ingestor's route buffer, on node-1
#   collector  rests in the input collector of the junction chaos_drained_collector, on node-3
#   junction   rests in the route buffer of the junction chaos_drained_forward, on node-3
#   reorderer  rests in the reorderer chaos_drained_orderer, on node-3
#   emitter    rests in the buffer of the emitter chaos_drained_holder, on node-2
#   waiting    is parked on REQUIRED WAIT by the junction chaos_drained_waiter, on node-3
#
# The destination goes away while they rest: Pumba netem on the broker drops every packet the broker
# sends to the emitters' node. Every lane but the waiting one reaches the emitters during the outage
# and waits there for longer than another TTL. The destination then returns, their branches drain and
# must expire one TTL later. Only after that does the state arrive that the waiting lane needs.
#
# A branch whose TTL counts from its last input expires while its records rest. A record a buffer,
# a collector, a reorderer or REQUIRED WAIT held for it is then dropped: the source without
# acknowledgements never sends it again, and the acknowledged one sends its whole payload again,
# the delivered lane included.
#
# The verdict is strict. Every record is delivered exactly once, with no duplicate of any kind, no
# missing record, no increase of a negative-outcome counter and no error event
# (verify-strict-delivery.sh). No branch expires before its records could be answered and one TTL
# passed, and every branch has expired one TTL after they were, plus the expiry scan
# (verify-branch-lifetimes.jq). A failing verdict names its symptoms in results/symptoms.json, which
# an expected failure (--expect-failure) matches.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=node-faults.sh
source "${script_dir}/node-faults.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"
# shellcheck source=events-observer.sh
source "${script_dir}/events-observer.sh"

drained_expiry_domain=chaos_drained
drained_expiry_output_topic=chaos_drained_output
drained_expiry_sources=(acked unacked)
drained_expiry_ingestors=(chaos_drained_acked chaos_drained_unacked chaos_drained_releaser)
drained_expiry_emitters=(chaos_drained_publisher chaos_drained_holder)
drained_expiry_lanes='["deliver", "ingestor", "collector", "junction", "reorderer", "emitter", "waiting"]'
# Records of each lane per source, half of them for each of its two branches.
drained_expiry_records=8
# The units each node runs: intake on node-1, the emitters on node-2, the one node no other Kafka
# client of the run uses, and everything between on node-3.
declare -A drained_expiry_units=(
    [node-1]='INGESTOR chaos_drained_acked, INGESTOR chaos_drained_unacked, INGESTOR chaos_drained_releaser'
    [node-2]='EMITTER chaos_drained_publisher, EMITTER chaos_drained_holder'
    [node-3]='RELAY chaos_drained_incoming, RELAY chaos_drained_held, RELAY chaos_drained_collected, RELAY chaos_drained_unordered, RELAY chaos_drained_waiting, RELAY chaos_drained_parked, RELAY chaos_drained_outgoing, RELAY chaos_drained_releases, JUNCTION chaos_drained_collector, JUNCTION chaos_drained_forward, REORDERER chaos_drained_orderer, JUNCTION chaos_drained_waiter'
)
drained_expiry_emitter_service=nervix-2
# The fixture's TTL and resting cadence, and the deployment's expiry scan, in seconds.
drained_expiry_ttl_seconds=15
drained_expiry_rest_seconds=45
drained_expiry_scan_seconds=1
# What a reading of the metrics on a busy worker may add to a branch's expiry, in seconds.
drained_expiry_slack_seconds=10
# The destination returns this long after the burst came to rest: the resting cadence, one TTL and
# its scan at the emitters, and room for the lanes to reach them.
drained_expiry_outage_seconds=$((drained_expiry_rest_seconds + drained_expiry_ttl_seconds + 10))
# The longest the gate may live if the controller never heals it.
drained_expiry_gate_lifetime=240
# External bounds, in seconds. The burst must come to rest before the first TTL passes, so that an
# image whose branches expire while they hold records shows them at rest first.
drained_expiry_rest_bound=60
drained_expiry_expiry_bound=90
drained_expiry_settle_bound=120

drained_expiry_fail() {
    recovery_fail "$@"
}

drained_expiry_cli() {
    run_cli "${drained_expiry_domain}" "$1"
}

drained_expiry_gate_name() {
    printf '%s-destination-outage\n' "${run_id}"
}

# The records of LANES lanes from both sources.
drained_expiry_records_of() {
    printf '%s\n' $(($1 * drained_expiry_records * ${#drained_expiry_sources[@]}))
}

# The branches of LANES lanes of both sources.
drained_expiry_branches_of() {
    printf '%s\n' $(($1 * 2 * ${#drained_expiry_sources[@]}))
}

# Writes the payloads of STEP of each SOURCE to FILE.
drained_expiry_fixture() {
    local step="$1"
    local file="$2"
    shift 2
    local source
    for source in "$@"; do
        jq -nc --arg run_id "${run_id}" --arg source "${source}" --arg step "${step}" \
            --argjson lanes "${drained_expiry_lanes}" --argjson records "${drained_expiry_records}" \
            -f "${script_dir}/fixtures/generate-drained-expiry.jq" || return 1
    done >"${file}"
}

# True when every unit reports the node planned for it through DESCRIBE. Writes OUTPUT_DIR.json.
drained_expiry_placed() {
    local output_dir="$1"
    mkdir -p "${output_dir}"
    local placements="[]"
    local node unit file owner
    for node in "${!drained_expiry_units[@]}"; do
        while IFS= read -r unit; do
            file="${output_dir}/describe-${unit// /_}.txt"
            drained_expiry_cli "DESCRIBE ${unit};" >"${file}" 2>&1 || return 1
            owner="$(awk -F ': ' '$1 == "owner" { print $2; exit }' "${file}")"
            placements="$(jq -c --arg entity "${unit}" --arg owner "${owner}" --arg planned "${node}" \
                '. + [{entity: $entity, owner: $owner, planned: $planned}]' <<<"${placements}")"
        done < <(sed 's/, /\n/g' <<<"${drained_expiry_units[${node}]}")
    done
    jq '.' <<<"${placements}" >"${output_dir}.json"
    jq -e 'all(.[]; .owner == .planned)' "${output_dir}.json" >/dev/null
}

# Places the graph before START.
drained_expiry_place() {
    local case_dir="$1"
    local node
    for node in "${!drained_expiry_units[@]}"; do
        drained_expiry_cli "RELOCATE ${drained_expiry_units[${node}]} ONTO NODE ${node} IGNORE PREFERENCES;" \
            >"${case_dir}/relocate-${node}.txt" 2>&1 \
            || drained_expiry_fail product "the units planned for ${node} could not be placed; see drained-expiry/relocate-${node}.txt"
    done
    wait_for 'the drained-expiry graph on its planned nodes' 60 drained_expiry_placed "${case_dir}/placement" \
        || drained_expiry_fail product 'the drained-expiry graph did not report its planned owners; see drained-expiry/placement.json'
}

# Reads the counters the strict verdict takes as input into CASE_DIR, as WHEN.
drained_expiry_counters() {
    local case_dir="$1"
    local when="$2"
    capture_all_metrics "${case_dir}/metrics-${when}" \
        || drained_expiry_fail controller "the metrics ${when} the run could not be read"
    local outcome_args=(--domain "${drained_expiry_domain}")
    local name
    for name in "${drained_expiry_ingestors[@]}"; do outcome_args+=(--ingestor "${name}"); done
    for name in "${drained_expiry_emitters[@]}"; do outcome_args+=(--emitter "${name}"); done
    "${script_dir}/negative-outcomes.sh" snapshot "${outcome_args[@]}" \
        --output "${case_dir}/negative-outcomes-${when}.json" "${case_dir}/metrics-${when}"/metrics-*.txt \
        || drained_expiry_fail controller "the negative-outcome counters ${when} the run could not be read"
}

# Reads every node's public metrics once and appends what they show to CASE_DIR/observations.ndjson:
# the parametrizer's live branches and the ones its TTL ended, the records the emitters have
# delivered, what each place that rests a lane has taken in and passed on, and, as held, the records
# that left their place and are not delivered. An emitter takes in only what it can send, so most of
# those wait in the relays before it. A series that does not exist yet reads as zero. The interval the
# reading took says when its values can have been true.
drained_expiry_observe() {
    local case_dir="$1"
    local domain="domain=\"${drained_expiry_domain}\""
    local received='nervix_messages_total direction="received"'
    local sent='nervix_messages_total direction="sent"'
    local readings=(
        "live nervix_branches parametrizer=\"chaos_drained_branch\""
        "expired nervix_branch_evictions_total parametrizer=\"chaos_drained_branch\" reason=\"ttl\""
        "holder_buffered nervix_emitter_work_messages emitter=\"chaos_drained_holder\" state=\"buffered\""
        "holder_in_flight nervix_emitter_work_messages emitter=\"chaos_drained_holder\" state=\"in_flight\""
        "publisher_delivered ${sent} target=\"chaos_drained_publisher\""
        "holder_delivered ${sent} target=\"chaos_drained_holder\""
        "acked_read ${received} target=\"chaos_drained_acked\" target_kind=\"INGESTOR\""
        "unacked_read ${received} target=\"chaos_drained_unacked\" target_kind=\"INGESTOR\""
        "ingestors_passed ${sent} relay=\"chaos_drained_held\""
        "collector_taken ${received} target=\"chaos_drained_collector\" relay=\"chaos_drained_collected\""
        "collector_passed ${sent} target=\"chaos_drained_collector\" relay=\"chaos_drained_outgoing\""
        "junction_taken ${received} target=\"chaos_drained_forward\" relay=\"chaos_drained_incoming\""
        "junction_passed ${sent} target=\"chaos_drained_forward\" relay=\"chaos_drained_parked\""
        "orderer_taken ${received} target=\"chaos_drained_orderer\" relay=\"chaos_drained_unordered\""
        "orderer_passed ${sent} target=\"chaos_drained_orderer\" relay=\"chaos_drained_outgoing\""
        "waiter_taken ${received} target=\"chaos_drained_waiter\" relay=\"chaos_drained_waiting\""
        "waiter_passed ${sent} target=\"chaos_drained_waiter\" relay=\"chaos_drained_outgoing\""
    )
    local from_ms to_ms
    from_ms="$(epoch_ms)"
    capture_all_metrics "${case_dir}/metrics-now" || return 1
    to_ms="$(epoch_ms)"
    local values="{}"
    local reading key family labels value
    for reading in "${readings[@]}"; do
        read -r key family labels <<<"${reading}"
        # The label pairs hold no spaces, so they split back into their words.
        # shellcheck disable=SC2086
        value="$(metric_series_total "${case_dir}/metrics-now" "${family}" "${domain}" ${labels})" || return 1
        values="$(jq -c --arg key "${key}" --arg value "${value}" \
            '.[$key] = (if $value == "absent" then 0 else ($value | tonumber) end)' <<<"${values}")"
    done
    # The publisher delivers the deliver lanes too, which rest in no place.
    jq -c --argjson from_ms "${from_ms}" --argjson to_ms "${to_ms}" \
        --argjson lane "$(drained_expiry_records_of 1)" \
        '{from_ms: $from_ms, to_ms: $to_ms, live, expired,
          held: (.ingestors_passed + .collector_passed + .junction_passed + .orderer_passed + .waiter_passed
                 + .holder_in_flight - ([.publisher_delivered - $lane, 0] | max)),
          delivered: (.publisher_delivered + .holder_delivered)} + del(.live, .expired)' \
        <<<"${values}" >"${case_dir}/observation.json"
    cat "${case_dir}/observation.json" >>"${case_dir}/observations.ndjson"
}

# True once a reading shows every lane where the fixture rests it: the deliver lanes delivered, and
# the others taken in by the place that holds them and not passed on. Keeps the reading in
# CASE_DIR/at-rest.json.
drained_expiry_at_rest() {
    local case_dir="$1"
    drained_expiry_observe "${case_dir}" || return 1
    jq --argjson lane "$(drained_expiry_records_of 1)" --argjson backlog "$((7 * drained_expiry_records))" '
        . + {at_rest: (.acked_read == $backlog and .unacked_read == $backlog
            and .publisher_delivered == $lane and .holder_buffered == $lane
            and .ingestors_passed == 0
            and .collector_taken == $lane and .collector_passed == 0
            and .junction_taken == 3 * $lane and .junction_passed == 0
            and .orderer_taken == $lane and .orderer_passed == 0
            and .waiter_taken == $lane and .waiter_passed == 0)}' \
        "${case_dir}/observation.json" >"${case_dir}/at-rest.json"
    jq -e '.at_rest' "${case_dir}/at-rest.json" >/dev/null
}

# Reads the metrics until the clock reaches MOMENT_MS, so the readings cover the outage.
drained_expiry_watch_until() {
    local case_dir="$1"
    local moment_ms="$2"
    while (($(epoch_ms) < moment_ms)); do
        drained_expiry_observe "${case_dir}" || true
        sleep 1
    done
}

# True once a reading shows LIVE live branches and EXPIRED branches the TTL ended.
drained_expiry_branches_are() {
    local case_dir="$1"
    local live="$2"
    local expired="$3"
    drained_expiry_observe "${case_dir}" || return 1
    jq -e --argjson live "${live}" --argjson expired "${expired}" \
        '.live == $live and .expired == $expired' "${case_dir}/observation.json" >/dev/null
}

# True once every source has confirmed everything it read, no branch is left and the output has not
# moved for three observations in a row. Appends each observation to CASE_DIR/settle.ndjson.
drained_expiry_settled_ends=()
drained_expiry_settled() {
    local case_dir="$1"
    local output_end
    output_end="$(topic_end_offset "${drained_expiry_output_topic}")" || return 1
    drained_expiry_settled_ends+=("${output_end}")
    local confirmed=true
    local positions="{}"
    local source topic end committed
    for source in "${drained_expiry_sources[@]}"; do
        topic="chaos_drained_${source}_input"
        end="$(topic_end_offset "${topic}")" || return 1
        committed="$(burst_load_committed "chaos_drained_${source}" "${topic}")" || return 1
        positions="$(jq -c --arg source "${source}" --argjson end "${end}" --argjson committed "${committed}" \
            '.[$source] = {end: $end, committed: $committed}' <<<"${positions}")"
        ((committed == end)) || confirmed=false
    done
    local branches_ended=true
    drained_expiry_branches_are "${case_dir}" 0 "$(drained_expiry_branches_of 7)" || branches_ended=false
    jq -nc --argjson at_ms "$(epoch_ms)" --argjson positions "${positions}" --argjson output_end "${output_end}" \
        --argjson branches_ended "${branches_ended}" \
        '{at_ms: $at_ms, sources: $positions, output_end: $output_end, branches_ended: $branches_ended}' \
        >>"${case_dir}/settle.ndjson"
    local count="${#drained_expiry_settled_ends[@]}"
    [[ "${confirmed}" == true && "${branches_ended}" == true ]] || return 1
    ((count >= 3)) \
        && [[ "${drained_expiry_settled_ends[$((count - 1))]}" == "${drained_expiry_settled_ends[$((count - 2))]}" \
            && "${drained_expiry_settled_ends[$((count - 2))]}" == "${drained_expiry_settled_ends[$((count - 3))]}" ]]
}

# Judges the run into CASE_DIR/verdict.json and results/symptoms.json, and records every symptom as a
# recovery finding.
drained_expiry_verify() {
    local case_dir="$1"
    phase 'drained expiry: verdict'
    local source
    local source_args=()
    for source in "${drained_expiry_sources[@]}"; do
        burst_load_accepted "drained-expiry-${source}" "chaos_drained_${source}_input" \
            "${artifact_dir}/traffic/drained-expiry-${source}-accepted.ndjson" \
            || drained_expiry_fail controller "the accepted-input ledger of the ${source} source could not be read"
        source_args+=(--source "${source}=${artifact_dir}/traffic/drained-expiry-${source}-accepted.ndjson")
    done
    local output="${artifact_dir}/traffic/${drained_expiry_output_topic}.ndjson"
    local output_end
    output_end="$(topic_end_offset "${drained_expiry_output_topic}")" \
        || drained_expiry_fail controller 'the drained-expiry output boundary could not be read'
    if ((output_end > 0)); then
        kcat -q -b broker:9092 -C -t "${drained_expiry_output_topic}" -p 0 -o beginning -c "${output_end}" \
            >"${output}" 2>"${artifact_dir}/traffic/${drained_expiry_output_topic}.stderr" \
            || drained_expiry_fail controller 'the drained-expiry output could not be read'
    else
        : >"${output}"
    fi
    [[ "$(wc -l <"${output}")" -eq "${output_end}" ]] \
        || drained_expiry_fail controller "the drained-expiry output ledger does not hold its ${output_end} records"
    local transcripts=()
    local host
    for host in "${node_hosts[@]}"; do
        transcripts+=(--events "${case_dir}/events-${host}.log")
    done
    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${output}" "${source_args[@]}" \
        --negative-outcomes "${case_dir}/negative-outcomes-before.json" "${case_dir}/negative-outcomes-after.json" \
        --events-window "${case_dir}/events-window.json" "${transcripts[@]}" \
        --result "${case_dir}/delivery.json" >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || drained_expiry_fail observation 'the strict delivery evidence cannot be judged; see drained-expiry/delivery.txt'
    jq -n --slurpfile observations "${case_dir}/observations.ndjson" --argjson plan "$(<"${case_dir}/plan.json")" \
        -f "${script_dir}/verify-branch-lifetimes.jq" >"${case_dir}/lifetimes.json" \
        || drained_expiry_fail observation 'the branch lifetimes cannot be judged; see drained-expiry/observations.ndjson'
    jq -n --arg scenario "${scenario}" --slurpfile delivery "${case_dir}/delivery.json" \
        --slurpfile lifetimes "${case_dir}/lifetimes.json" '
        ($delivery[0].symptoms + $lifetimes[0].symptoms) as $symptoms
        | {scenario: $scenario, verdict_file: "drained-expiry/verdict.json",
           verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end), symptoms: $symptoms}' \
        >"${case_dir}/verdict.json"
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    local finding
    while IFS= read -r finding; do
        recovery_finding "${case_dir}" "${finding}"
    done < <(jq -r '.symptoms[] | "\(.name): " + (del(.name) | tojson)' "${case_dir}/verdict.json")
    jq -e '.verdict == "pass"' "${case_dir}/verdict.json" >/dev/null || return 0
    [[ "${drained_expiry_settled_within_bound}" == true ]] \
        || drained_expiry_fail observation "the run did not settle within ${drained_expiry_settle_bound}s of the state's arrival; see drained-expiry/settle.ndjson"
    jq -e '.outage_held_ms >= .ttl_ms' "${case_dir}/lifetimes.json" >/dev/null \
        || drained_expiry_fail injection 'the outage did not keep the records from the destination for one TTL; see drained-expiry/lifetimes.json'
}

run_drained_expiry() {
    local case_dir="${artifact_dir}/drained-expiry"
    mkdir -p "${case_dir}"
    [[ "${node_count}" == 3 ]] || drained_expiry_fail setup 'drained-expiry requires three nodes'
    recovery_traffic_startup "${case_dir}"
    drained_expiry_settled_within_bound=false

    failure_category=controller
    phase 'drained expiry: error-event observers'
    events_observer_prepare "${case_dir}" \
        || drained_expiry_fail controller 'the error-event observers'"'"' quiet domain could not be created; see drained-expiry/observer-*.txt'
    events_observer_start "${case_dir}" \
        || drained_expiry_fail controller 'the error-event observers did not attach'

    failure_category=product
    phase 'drained expiry: graph installation and placement'
    cli_command "CREATE UNPACED DOMAIN ${drained_expiry_domain};" >"${case_dir}/create-domain.txt" 2>&1 \
        || drained_expiry_fail product "the domain ${drained_expiry_domain} could not be created"
    cp "${script_dir}/fixtures/drained-expiry.plexus" "${artifact_dir}/fixtures/drained-expiry.plexus"
    drained_expiry_cli "$(<"${artifact_dir}/fixtures/drained-expiry.plexus")" >"${case_dir}/configure-plexus.txt" 2>&1 \
        || drained_expiry_fail product 'the drained-expiry graph could not be installed; see drained-expiry/configure-plexus.txt'
    drained_expiry_place "${case_dir}"

    phase 'drained expiry: counters before START'
    failure_category=controller
    drained_expiry_counters "${case_dir}" before

    phase 'drained expiry: burst backlog of both sources'
    local source fixture
    for source in "${drained_expiry_sources[@]}"; do
        fixture="${artifact_dir}/fixtures/drained-expiry-${source}-backlog.ndjson"
        drained_expiry_fixture backlog "${fixture}" "${source}" \
            || drained_expiry_fail controller "the ${source} backlog could not be generated"
        burst_load_produce "drained-expiry-${source}" "chaos_drained_${source}_input" "${fixture}" \
            || drained_expiry_fail controller "the ${source} backlog was not produced at once"
    done

    phase 'drained expiry: START with the backlog waiting'
    failure_category=product
    local started_ms
    started_ms="$(epoch_ms)"
    drained_expiry_cli 'START;' >"${case_dir}/start.txt" 2>&1 \
        || drained_expiry_fail product "START of ${drained_expiry_domain} was not acknowledged; see drained-expiry/start.txt"

    phase 'drained expiry: records at rest in every place'
    failure_category=injection
    wait_for 'every lane at rest and the deliver lanes delivered' "${drained_expiry_rest_bound}" \
        drained_expiry_at_rest "${case_dir}" \
        || drained_expiry_fail injection 'the backlog did not come to rest in every place; see drained-expiry/at-rest.json'
    local at_rest_ms
    at_rest_ms="$(epoch_ms)"

    phase 'drained expiry: destination outage longer than the TTL'
    failure_category=controller
    local emitter_id emitter_address closed_ms
    emitter_id="$(owned_service_container "${drained_expiry_emitter_service}")" \
        || drained_expiry_fail controller 'the emitter node container could not be identified'
    emitter_address="$(container_address "${emitter_id}")"
    [[ "${emitter_address}" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]] \
        || drained_expiry_fail controller 'the emitter node has no address on the run network'
    closed_ms="$(epoch_ms)"
    node_fault_netem_start "${case_dir}" "$(drained_expiry_gate_name)" broker broker "${emitter_address}" \
        "${drained_expiry_gate_lifetime}" 'loss 100%' loss --percent 100
    drained_expiry_watch_until "${case_dir}" $((at_rest_ms + drained_expiry_outage_seconds * 1000))

    phase 'drained expiry: destination returns'
    local returned_ms
    returned_ms="$(epoch_ms)"
    node_fault_netem_heal "${case_dir}" "$(drained_expiry_gate_name)" broker
    failure_category=product
    # An image whose branches expire while they hold records never shows this: the run goes on, and the
    # verdict judges the readings.
    wait_for 'only the waiting branches alive' "${drained_expiry_expiry_bound}" \
        drained_expiry_branches_are "${case_dir}" "$(drained_expiry_branches_of 1)" "$(drained_expiry_branches_of 6)" \
        || printf '{"step":"destination","settled":false}\n' >>"${case_dir}/unsettled.ndjson"

    phase 'drained expiry: state arrives for the waiting records'
    failure_category=controller
    fixture="${artifact_dir}/fixtures/drained-expiry-release.ndjson"
    drained_expiry_fixture release "${fixture}" "${drained_expiry_sources[@]}" \
        || drained_expiry_fail controller 'the state the waiting records need could not be generated'
    local released_ms
    released_ms="$(epoch_ms)"
    burst_load_produce drained-expiry-release chaos_drained_release_input "${fixture}" \
        || drained_expiry_fail controller 'the state the waiting records need was not produced'

    phase 'drained expiry: every record delivered and every branch expired'
    failure_category=product
    drained_expiry_settled_ends=()
    if wait_for 'the sources confirmed, the output settled and no branch left' "${drained_expiry_settle_bound}" \
        drained_expiry_settled "${case_dir}"; then
        drained_expiry_settled_within_bound=true
    fi

    failure_category=controller
    drained_expiry_counters "${case_dir}" after
    events_observer_collect "${case_dir}" \
        || drained_expiry_fail controller 'the error-event observers'"'"' transcripts could not be read'
    check_support_containers
    jq -n --argjson ttl "${drained_expiry_ttl_seconds}" --argjson scan "${drained_expiry_scan_seconds}" \
        --argjson slack "${drained_expiry_slack_seconds}" \
        --argjson lane_records "$(drained_expiry_records_of 1)" --argjson lane_branches "$(drained_expiry_branches_of 1)" \
        --argjson started "${started_ms}" --argjson returned "${returned_ms}" --argjson released "${released_ms}" '
        {ttl_ms: ($ttl * 1000), scan_ms: ($scan * 1000), slack_ms: ($slack * 1000),
         outage_records: (5 * $lane_records),
         steps: [{name: "deliver", after_ms: $started, branches: $lane_branches, delivered: $lane_records},
                 {name: "destination", after_ms: $returned, branches: (5 * $lane_branches), delivered: (6 * $lane_records)},
                 {name: "state", after_ms: $released, branches: $lane_branches, delivered: (7 * $lane_records)}]}' \
        >"${case_dir}/plan.json"

    failure_category=product
    drained_expiry_verify "${case_dir}"
    recovery_final_boundary
    jq -n --arg domain "${drained_expiry_domain}" --argjson lanes "${drained_expiry_lanes}" \
        --argjson records "${drained_expiry_records}" \
        --argjson started "${started_ms}" --argjson at_rest_ms "${at_rest_ms}" --argjson closed "${closed_ms}" \
        --argjson returned "${returned_ms}" --argjson released "${released_ms}" \
        --argjson settled "${drained_expiry_settled_within_bound}" \
        --slurpfile placement "${case_dir}/placement.json" --slurpfile at_rest "${case_dir}/at-rest.json" \
        --slurpfile lifetimes "${case_dir}/lifetimes.json" --slurpfile verdict "${case_dir}/verdict.json" \
        '{domain: $domain, lanes: $lanes, records_per_lane_and_source: $records,
          start_ms: $started, at_rest_ms: $at_rest_ms, destination_lost_ms: $closed,
          destination_returned_ms: $returned, state_sent_ms: $released, settled: $settled,
          placement: $placement[0], at_rest: $at_rest[0], lifetimes: $lifetimes[0],
          verdict: $verdict[0].verdict, symptoms: $verdict[0].symptoms,
          evidence: {delivery: "drained-expiry/delivery.json", lifetimes: "drained-expiry/lifetimes.json",
                     observations: "drained-expiry/observations.ndjson", symptoms: "results/symptoms.json"}}' \
        >"${artifact_dir}/results/drained-expiry-progress.json"
}
