#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# correlator-takeover scenario, the chaos reproduction of State Replication 04: the records a
# correlator holds while they wait for a partner, when the node that holds them is killed. The
# baseline path keeps its own traffic and ledger in its domain.
#
# The domain chaos_takeover installs fixtures/correlator-takeover.plexus, on two interleaved branches.
# Orders of two Kafka sources, one that acknowledges and one without acknowledgements, wait in the
# correlator chaos_takeover_settle for their payments. Orders that no payment names wait in the
# correlator chaos_takeover_remind, whose MAX TIME of three minutes sends each on as a reminder. An
# emitter writes the pairs and another the reminders, both to one output topic.
#
# On three nodes the sources, relays and emitters run on the leader and both correlators on one
# follower, so that the fault takes the correlators' owner and nothing else. Their state has one
# replica, and the snapshot interval of ten minutes keeps every save out of the run: what survives is
# what the owner published to its replica. One node restarts from its own volume, saved every second.
#
#   hold       every order waits in its correlator, and the run holds for ten publication intervals
#   crash      the correlators' owner is killed; on three nodes it stays down until every ledger
#              settled, and a single node starts again at once
#   payments   two installments for every order arrive once another node, or the restarted one, runs
#              the correlators
#   reminders  the unpaid orders' MAX TIME passes
#   return     the former owner starts again and rejoins, and the output stays as it was
#
# The source that acknowledges hides the loss of its orders, since it sends them again. The sources
# without acknowledgements cannot, so an image that keeps the waiting records in their owner's memory
# alone never delivers their pairs and reminders. The verdict is strict (verify-correlator-takeover.sh
# over verify-strict-delivery.sh): every order meets its first installment exactly once, every unpaid
# order is reminded of exactly once, and a second installment meets nothing but an order its source
# sent again, each counted. A failing verdict names its symptoms in results/symptoms.json, which an
# expected failure (--expect-failure) matches. The crash itself fails acknowledgements and raises
# error events, so neither joins the verdict.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=node-faults.sh
source "${script_dir}/node-faults.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"

correlator_takeover_domain=chaos_takeover
correlator_takeover_output_topic=chaos_takeover_output
correlator_takeover_correlators=(chaos_takeover_settle chaos_takeover_remind)
# Everything of the graph a fault on the correlators' owner must leave in place.
correlator_takeover_surroundings=(
    'INGESTOR chaos_takeover_orders_acked' 'INGESTOR chaos_takeover_orders_unacked'
    'INGESTOR chaos_takeover_unpaid_unacked' 'INGESTOR chaos_takeover_payments_unacked'
    'RELAY chaos_takeover_orders' 'RELAY chaos_takeover_unpaid_orders' 'RELAY chaos_takeover_payments'
    'RELAY chaos_takeover_pairs' 'RELAY chaos_takeover_reminders'
    'EMITTER chaos_takeover_pairs_output' 'EMITTER chaos_takeover_reminders_output'
)
correlator_takeover_sides=(orders unacked_orders unpaid_orders payments)
# The orders of each of the two branches: those that are paid, half of them from the source that
# acknowledges, and those that never are.
correlator_takeover_orders_per_branch=100
correlator_takeover_unpaid_per_branch=10
# How long the run holds once every order waits: ten times the interval at which a changed branch
# publishes its state, one second by default. The product exposes no sign that a replica has a
# publication, so the hold is the scenario's own step.
correlator_takeover_hold_seconds=10
# The least outage of the killed node.
correlator_takeover_outage_seconds=10
# The fixture's MAX TIME of the unpaid orders, and how long after the last reminder is due the run
# still waits for it.
correlator_takeover_unpaid_max_seconds=180
correlator_takeover_reminder_grace_seconds=60
# External bounds, in seconds.
correlator_takeover_placement_bound=120
correlator_takeover_held_bound=180
correlator_takeover_takeover_bound=180
correlator_takeover_settle_bound=300

correlator_takeover_fail() {
    recovery_fail "$@"
}

correlator_takeover_cli() {
    run_cli "${correlator_takeover_domain}" "$1"
}

correlator_takeover_topic() {
    printf 'chaos_takeover_%s_input\n' "$1"
}

correlator_takeover_group() {
    printf 'chaos_takeover_%s\n' "$1"
}

correlator_takeover_accepted() {
    printf '%s\n' "${artifact_dir}/traffic/correlator-takeover-$1-accepted.ndjson"
}

# Produces the records of SIDE as one burst.
correlator_takeover_produce() {
    local side="$1"
    local fixture="${artifact_dir}/fixtures/correlator-takeover-${side}.ndjson"
    jq -nc --arg run_id "${run_id}" --arg side "${side}" \
        --argjson orders "${correlator_takeover_orders_per_branch}" \
        --argjson unpaid "${correlator_takeover_unpaid_per_branch}" \
        -f "${script_dir}/fixtures/generate-correlator-takeover.jq" >"${fixture}"
    [[ -s "${fixture}" ]] || correlator_takeover_fail controller "the ${side} fixture generation was empty"
    burst_load_produce "correlator-takeover-${side}" "$(correlator_takeover_topic "${side}")" "${fixture}" \
        || correlator_takeover_fail controller "the ${side} were not produced at once"
}

# Writes the running units of the scenario's domain, as HOST lists them in its cluster status, to
# PREFIX.json: each with its owner, its replicas and the ownership transition it last went through.
correlator_takeover_schedule() {
    local host="$1"
    local prefix="$2"
    cli_host="${host}"
    cli_command 'SHOW CLUSTER STATUS;' >"${prefix}.txt" 2>&1 || return 1
    jq -Rs -L "${script_dir}" --arg domain "${correlator_takeover_domain}" '
        include "cluster-status-units";
        [status_units[] | select(.domain == $domain)
         | select(.kind | IN("ingestor", "relay", "correlator", "emitter"))]
    ' "${prefix}.txt" >"${prefix}.json"
}

# True once the correlators run on the node OWNER and the rest of the graph on the node SURROUNDINGS.
correlator_takeover_placed() {
    local owner="$1"
    local surroundings="$2"
    local prefix="$3"
    correlator_takeover_schedule "${node_hosts[0]}" "${prefix}" || return 1
    jq -e --arg owner "${owner}" --arg surroundings "${surroundings}" \
        --argjson units "$((${#correlator_takeover_correlators[@]} + ${#correlator_takeover_surroundings[@]}))" '
        length == $units
        and all(.[]; .owner == (if .kind == "correlator" then $owner else $surroundings end))
    ' "${prefix}.json" >/dev/null
}

# Places the graph before START: the correlators on a follower, and everything else on the leader.
# Leaves the follower's node name in correlator_takeover_owner.
correlator_takeover_place() {
    local case_dir="$1"
    wait_for 'settled cluster before placement' "${correlator_takeover_placement_bound}" \
        cluster_settled "${case_dir}" \
        || correlator_takeover_fail product 'the cluster did not settle before the graph was placed'
    local leader node
    leader="$(<"${case_dir}/leader.txt")"
    for node in "${node_names[@]}"; do
        if [[ "${node}" != "${leader}" ]]; then
            correlator_takeover_owner="${node}"
            break
        fi
    done
    local selection
    selection="$(printf '%s, ' "${correlator_takeover_surroundings[@]}")"
    correlator_takeover_cli "RELOCATE ${selection%, } ONTO NODE ${leader} IGNORE PREFERENCES;" \
        >"${case_dir}/relocate-surroundings.txt" 2>&1 \
        || correlator_takeover_fail product "the sources, relays and emitters could not be placed on ${leader}; see correlator-takeover/relocate-surroundings.txt"
    selection="$(printf 'CORRELATOR %s, ' "${correlator_takeover_correlators[@]}")"
    correlator_takeover_cli "RELOCATE ${selection%, } ONTO NODE ${correlator_takeover_owner} IGNORE PREFERENCES;" \
        >"${case_dir}/relocate-correlators.txt" 2>&1 \
        || correlator_takeover_fail product "the correlators could not be placed on ${correlator_takeover_owner}; see correlator-takeover/relocate-correlators.txt"
    wait_for 'the correlators apart from the rest of their graph' "${correlator_takeover_placement_bound}" \
        correlator_takeover_placed "${correlator_takeover_owner}" "${leader}" "${case_dir}/placement" \
        || correlator_takeover_fail product 'the graph did not report its planned owners; see correlator-takeover/placement.json'
}

# True once CORRELATOR received COUNT orders from RELAY, the sources named after them confirmed
# every position they read, and nothing left the graph yet. Writes CASE_DIR/held-CORRELATOR.json.
correlator_takeover_held() {
    local case_dir="$1"
    local correlator="$2"
    local relay="$3"
    local count="$4"
    shift 4
    local dir="${case_dir}/held-${correlator}-metrics"
    capture_all_metrics "${dir}" || return 1
    local received output_end
    received="$(metric_series_total "${dir}" nervix_messages_total \
        "domain=\"${correlator_takeover_domain}\"" 'target_kind="CORRELATOR"' \
        "target=\"${correlator}\"" 'direction="received"' "relay=\"${relay}\"")" || return 1
    output_end="$(topic_end_offset "${correlator_takeover_output_topic}")" || return 1
    # A position without acknowledgements is confirmed once it is read. One that is not confirmed yet
    # would be read again by a node that starts anew, which would hide the loss of its record.
    local unconfirmed=0
    local side end committed
    for side in "$@"; do
        end="$(topic_end_offset "$(correlator_takeover_topic "${side}")")" || return 1
        committed="$(burst_load_committed "$(correlator_takeover_group "${side}")" \
            "$(correlator_takeover_topic "${side}")")" || return 1
        ((committed == end)) || unconfirmed=$((unconfirmed + 1))
    done
    jq -n --argjson at_ms "$(epoch_ms)" --arg correlator "${correlator}" --arg received "${received}" \
        --argjson orders "${count}" --argjson unconfirmed "${unconfirmed}" --argjson output_end "${output_end}" \
        '{at_ms: $at_ms, correlator: $correlator,
          received: (if $received == "absent" then null else ($received | tonumber) end),
          orders: $orders, unconfirmed_sources: $unconfirmed, output_end: $output_end}
         | .held = (.received == $orders and .unconfirmed_sources == 0)' \
        >"${case_dir}/held-${correlator}.json"
    if ! jq -e '.held' "${case_dir}/held-${correlator}.json" >/dev/null; then
        sleep 2
        return 1
    fi
}

# Keeps what the correlators report through HOST about what they hold, as LABEL. The observation is
# evidence for the verdict's reader and never judged: a refused read is kept too.
correlator_takeover_describe() {
    local case_dir="$1"
    local label="$2"
    local host="$3"
    cli_host="${host}"
    local correlator
    for correlator in "${correlator_takeover_correlators[@]}"; do
        correlator_takeover_cli "DESCRIBE CORRELATOR ${correlator};" \
            >"${case_dir}/describe-${correlator}-${label}.txt" 2>&1 || true
    done
}

# True once, read through HOST, both correlators have an owner other than FORMER that answers with what
# they hold. The schedule names a new owner only when the recovery of its state was decided, and
# takeover.json keeps how each correlator's state came through it.
correlator_takeover_taken_over() {
    local case_dir="$1"
    local former="$2"
    local host="$3"
    correlator_takeover_schedule "${host}" "${case_dir}/takeover" || return 1
    jq -e --arg former "${former}" --argjson correlators "${#correlator_takeover_correlators[@]}" '
        map(select(.kind == "correlator")) | length == $correlators
        and all(.[]; .owner != $former and .owner != "-")
    ' "${case_dir}/takeover.json" >/dev/null || return 1
    correlator_takeover_describe "${case_dir}" takeover "${host}"
    local correlator
    for correlator in "${correlator_takeover_correlators[@]}"; do
        grep -Eq '^rows: [0-9]+' "${case_dir}/describe-${correlator}-takeover.txt" || return 1
    done
}

# Appends one observation to CASE_DIR/LEDGER.ndjson: how far every source's topic reaches, how far the
# source confirmed it, and how far the output reaches.
correlator_takeover_observe() {
    local case_dir="$1"
    local ledger="$2"
    local sources='{}'
    local confirmed=true
    local side end committed
    for side in "${correlator_takeover_sides[@]}"; do
        end="$(topic_end_offset "$(correlator_takeover_topic "${side}")")" || return 1
        committed="$(burst_load_committed "$(correlator_takeover_group "${side}")" \
            "$(correlator_takeover_topic "${side}")")" || return 1
        sources="$(jq -c --arg side "${side}" --argjson end "${end}" --argjson committed "${committed}" \
            '.[$side] = {end: $end, committed: $committed}' <<<"${sources}")"
        ((committed == end)) || confirmed=false
    done
    local output_end
    output_end="$(topic_end_offset "${correlator_takeover_output_topic}")" || return 1
    jq -nc --argjson at_ms "$(epoch_ms)" --argjson sources "${sources}" --argjson confirmed "${confirmed}" \
        --argjson output_end "${output_end}" \
        '{at_ms: $at_ms, sources: $sources, confirmed: $confirmed, output_end: $output_end}' \
        >>"${case_dir}/${ledger}.ndjson"
}

# True once every source confirmed every position it read and the output has not moved for three
# observations in a row, five seconds apart, all kept in CASE_DIR/LEDGER.ndjson.
correlator_takeover_settled() {
    local case_dir="$1"
    local ledger="$2"
    correlator_takeover_observe "${case_dir}" "${ledger}" || return 1
    if ! jq -e -s '.[-3:] | length == 3 and all(.[]; .confirmed) and (map(.output_end) | unique | length) == 1' \
        "${case_dir}/${ledger}.ndjson" >/dev/null; then
        sleep 4
        return 1
    fi
}

# Waits for the correlators' ledgers to settle after a step and records in CASE_DIR/unsettled.ndjson when
# they do not: the verdict judges what the output holds.
correlator_takeover_settle() {
    local case_dir="$1"
    local ledger="$2"
    if ! wait_for "every source confirmed and the output at rest, ${ledger}" \
        "${correlator_takeover_settle_bound}" correlator_takeover_settled "${case_dir}" "${ledger}"; then
        jq -nc --arg ledger "${ledger}" --argjson bound "${correlator_takeover_settle_bound}" \
            '{ledger: $ledger, settled: false, bound_seconds: $bound}' >>"${case_dir}/unsettled.ndjson"
    fi
}

# Reads every record the output holds into traffic/.
correlator_takeover_read_output() {
    local output="${artifact_dir}/traffic/${correlator_takeover_output_topic}"
    local end
    end="$(topic_end_offset "${correlator_takeover_output_topic}")" || return 1
    [[ "${end}" =~ ^[0-9]+$ ]] || return 1
    if ((end > 0)); then
        kcat -q -b broker:9092 -C -t "${correlator_takeover_output_topic}" -p 0 -o beginning -c "${end}" \
            >"${output}.ndjson" 2>"${output}.stderr" || return 1
    else
        : >"${output}.ndjson"
    fi
    [[ "$(wc -l <"${output}.ndjson")" -eq "${end}" ]]
}

# True once the output holds a reminder of every unpaid order.
correlator_takeover_reminded() {
    correlator_takeover_read_output || return 1
    if ! jq -e -s --argjson unpaid "$((2 * correlator_takeover_unpaid_per_branch))" \
        '[.[] | select(.source == "unpaid_orders") | .event_id] | unique | length == $unpaid' \
        "${artifact_dir}/traffic/${correlator_takeover_output_topic}.ndjson" >/dev/null; then
        sleep 4
        return 1
    fi
}

# Waits until every unpaid order was reminded of, or until the last reminder is overdue. An image that
# lost the waiting orders reminds of none, so a missing reminder is the verdict's to name.
correlator_takeover_await_reminders() {
    local produced_ms="$1"
    local case_dir="$2"
    # An order whose MAX TIME passed while no node held the correlators is reminded of after the
    # takeover, so the grace starts no sooner than now.
    local due_ms=$((produced_ms + correlator_takeover_unpaid_max_seconds * 1000))
    local now_ms
    now_ms="$(epoch_ms)"
    ((due_ms >= now_ms)) || due_ms="${now_ms}"
    local remaining=$(((due_ms - now_ms) / 1000 + correlator_takeover_reminder_grace_seconds))
    local reminded=true
    wait_for 'a reminder of every unpaid order' "${remaining}" correlator_takeover_reminded || reminded=false
    jq -n --argjson produced_ms "${produced_ms}" --argjson ended_ms "$(epoch_ms)" \
        --argjson max_seconds "${correlator_takeover_unpaid_max_seconds}" --argjson reminded "${reminded}" \
        '{produced_ms: $produced_ms, max_time_seconds: $max_seconds, wait_ended_ms: $ended_ms,
          reminded_of_every_order: $reminded}' >"${case_dir}/reminders.json"
}

# How many records the source that acknowledges read, over every node's scrapes in DIR.
correlator_takeover_orders_read() {
    local read
    read="$(metric_series_total "$1" nervix_messages_total \
        "domain=\"${correlator_takeover_domain}\"" 'target_kind="INGESTOR"' \
        'target="chaos_takeover_orders_acked"' 'direction="received"')" || return 1
    [[ "${read}" =~ ^[0-9]+$ ]] || return 1
    printf '%s\n' "${read}"
}

# Prints how many records the source that acknowledges sent again: everything it read beyond the
# records its topic holds. Its node survives a crash on three nodes, and its counter with it. A single
# node counts from zero once it started again.
correlator_takeover_resent() {
    local case_dir="$1"
    local accepted read
    accepted="$(wc -l <"$(correlator_takeover_accepted orders)")"
    read="$(correlator_takeover_orders_read "${case_dir}/metrics-after")" || return 1
    if ((node_count == 1)); then
        local before
        before="$(correlator_takeover_orders_read "${case_dir}/held-chaos_takeover_settle-metrics")" || return 1
        read=$((read + before))
    fi
    ((read >= accepted)) || return 1
    printf '%s\n' "$((read - accepted))"
}

# Kills the correlators' owner and waits until its successor holds them: a survivor on three nodes, and
# the restarted process of a single one.
correlator_takeover_crash() {
    local case_dir="$1"
    local owner_host="nervix-${correlator_takeover_owner##*-}"
    phase "correlator takeover: SIGKILL ${owner_host}"
    mkdir -p "${case_dir}/crash"
    check_support_containers
    if ((node_count == 1)); then
        node_fault_kill "${case_dir}/crash" "${owner_host}" "${correlator_takeover_outage_seconds}" "" ""
        wait_for 'the restarted node serving the correlators' "${correlator_takeover_takeover_bound}" \
            correlator_takeover_taken_over "${case_dir}" none "${owner_host}" \
            || correlator_takeover_fail product 'the restarted node did not serve the correlators; see correlator-takeover/takeover.json'
        return 0
    fi
    node_fault_kill_inject "${case_dir}/crash" "${correlator_takeover_outage_seconds}" "" "${owner_host}"
    local host
    for host in "${node_hosts[@]}"; do
        if [[ "${host}" != "${owner_host}" ]]; then
            correlator_takeover_survivor="${host}"
            break
        fi
    done
    phase 'correlator takeover: a survivor takes the correlators over'
    wait_for 'the correlators on a survivor' "${correlator_takeover_takeover_bound}" \
        correlator_takeover_taken_over "${case_dir}" "${correlator_takeover_owner}" "${correlator_takeover_survivor}" \
        || correlator_takeover_fail product 'no survivor took the correlators over; see correlator-takeover/takeover.json'
}

# Starts the killed node of a three-node cluster again and waits until the cluster settled with it.
correlator_takeover_return() {
    local case_dir="$1"
    local owner_host="nervix-${correlator_takeover_owner##*-}"
    if ((node_count == 1)); then
        node_fault_check_events "${case_dir}/crash"
        return 0
    fi
    phase "correlator takeover: ${owner_host} returns"
    node_fault_hold "${correlator_takeover_outage_seconds}"
    node_fault_kill_restart "${case_dir}/crash" "${owner_host}"
    wait_for "${owner_host} listeners restored" 120 probe_node "${owner_host}" \
        || correlator_takeover_fail product "${owner_host} did not serve again after its restart"
    node_fault_expected_events=(--target "$(owned_service_container "${owner_host}")"
        --expect kill:9 --expect die:137 --expect start)
    node_fault_check_events "${case_dir}/crash"
    wait_for 'settled cluster after the return' 180 cluster_settled "${case_dir}" \
        || correlator_takeover_fail product 'the cluster did not settle after the former owner returned'
}

# Judges the scenario and records every symptom as a recovery finding.
correlator_takeover_verify() {
    local case_dir="$1"
    phase 'correlator takeover: verdict'
    failure_category=observation
    local side
    for side in "${correlator_takeover_sides[@]}"; do
        burst_load_accepted "correlator-takeover-${side}" "$(correlator_takeover_topic "${side}")" \
            "$(correlator_takeover_accepted "${side}")" \
            || correlator_takeover_fail observation "the accepted-input ledger of the ${side} source could not be read"
    done
    correlator_takeover_read_output \
        || correlator_takeover_fail observation 'the output could not be read in full'
    local resent
    resent="$(correlator_takeover_resent "${case_dir}")" \
        || correlator_takeover_fail observation 'the orders read by the source that acknowledges could not be counted'
    local status=0
    "${script_dir}/verify-correlator-takeover.sh" \
        --output "${artifact_dir}/traffic/${correlator_takeover_output_topic}.ndjson" \
        --orders "$(correlator_takeover_accepted orders)" \
        --unacked-orders "$(correlator_takeover_accepted unacked_orders)" \
        --unpaid-orders "$(correlator_takeover_accepted unpaid_orders)" \
        --payments "$(correlator_takeover_accepted payments)" --resent "${resent}" \
        --result "${case_dir}/verdict.json" >"${case_dir}/verdict.txt" 2>&1 || status=$?
    ((status <= 1)) || correlator_takeover_fail observation 'the correlator-takeover evidence cannot be judged; see correlator-takeover/verdict.txt'
    jq --arg scenario "${scenario}" '{scenario: $scenario, verdict_file: "correlator-takeover/verdict.json",
            verdict: .verdict, symptoms: .symptoms}' "${case_dir}/verdict.json" \
        >"${artifact_dir}/results/symptoms.json"
    failure_category=product
    local finding
    while IFS= read -r finding; do
        recovery_finding "${case_dir}" "${finding}"
    done < <(jq -r '.symptoms[] | "\(.name): " + ({sources, count, second_matches, resent} | with_entries(select(.value != null)) | tojson)' \
        "${case_dir}/verdict.json")
    if ((status == 0)) && [[ -s "${case_dir}/unsettled.ndjson" ]]; then
        correlator_takeover_fail observation 'the ledgers did not settle; see correlator-takeover/unsettled.ndjson'
    fi
}

run_correlator_takeover() {
    local case_dir="${artifact_dir}/correlator-takeover"
    mkdir -p "${case_dir}"
    correlator_takeover_owner="${node_names[0]}"
    correlator_takeover_survivor="${node_hosts[0]}"
    recovery_traffic_startup "${case_dir}"

    failure_category=product
    phase 'correlator takeover: graph installation'
    cli_command "CREATE UNPACED DOMAIN ${correlator_takeover_domain};" >"${case_dir}/create-domain.txt" 2>&1 \
        || correlator_takeover_fail product "the domain ${correlator_takeover_domain} could not be created"
    correlator_takeover_cli "$(<"${script_dir}/fixtures/correlator-takeover.plexus")" \
        >"${case_dir}/configure-plexus.txt" 2>&1 \
        || correlator_takeover_fail product 'the correlator-takeover graph could not be installed; see correlator-takeover/configure-plexus.txt'
    cp "${script_dir}/fixtures/correlator-takeover.plexus" "${artifact_dir}/fixtures/correlator-takeover.plexus"
    if ((node_count > 1)); then
        phase 'correlator takeover: placement'
        correlator_takeover_place "${case_dir}"
    fi

    phase 'correlator takeover: START with the orders waiting'
    failure_category=controller
    correlator_takeover_produce orders
    correlator_takeover_produce unacked_orders
    failure_category=product
    correlator_takeover_cli 'START;' >"${case_dir}/start.txt" 2>&1 \
        || correlator_takeover_fail product "START of ${correlator_takeover_domain} was not acknowledged; see correlator-takeover/start.txt"
    wait_for 'every order held by its correlator' "${correlator_takeover_held_bound}" \
        correlator_takeover_held "${case_dir}" chaos_takeover_settle chaos_takeover_orders \
        "$((2 * correlator_takeover_orders_per_branch))" unacked_orders \
        || correlator_takeover_fail product 'the correlator did not receive every order; see correlator-takeover/held-chaos_takeover_settle.json'
    # The unpaid orders come last, so that little of their MAX TIME passes before the crash.
    local unpaid_produced_ms
    unpaid_produced_ms="$(epoch_ms)"
    correlator_takeover_produce unpaid_orders
    wait_for 'every unpaid order held by its correlator' "${correlator_takeover_held_bound}" \
        correlator_takeover_held "${case_dir}" chaos_takeover_remind chaos_takeover_unpaid_orders \
        "$((2 * correlator_takeover_unpaid_per_branch))" unpaid_orders \
        || correlator_takeover_fail product 'the correlator did not receive every unpaid order; see correlator-takeover/held-chaos_takeover_remind.json'

    phase 'correlator takeover: the orders wait'
    sleep "${correlator_takeover_hold_seconds}"
    correlator_takeover_describe "${case_dir}" held "${node_hosts[0]}"
    # A pair before any payment would come from nothing the scenario produced, and a reminder now would
    # mean that the run was too slow to crash the node while the unpaid orders wait.
    local output_end
    output_end="$(topic_end_offset "${correlator_takeover_output_topic}")" \
        || correlator_takeover_fail controller 'the output boundary before the crash could not be read'
    ((output_end == 0)) \
        || correlator_takeover_fail controller "the output held ${output_end} record(s) before the crash"

    correlator_takeover_crash "${case_dir}"

    phase 'correlator takeover: payments'
    failure_category=controller
    correlator_takeover_produce payments
    failure_category=product
    correlator_takeover_settle "${case_dir}" settle-payments

    phase 'correlator takeover: reminders'
    correlator_takeover_await_reminders "${unpaid_produced_ms}" "${case_dir}"
    correlator_takeover_describe "${case_dir}" settled "${correlator_takeover_survivor}"

    correlator_takeover_return "${case_dir}"
    phase 'correlator takeover: the output stays at rest'
    correlator_takeover_settle "${case_dir}" settle-return
    check_support_containers
    check_other_nodes ""
    failure_category=controller
    capture_all_metrics "${case_dir}/metrics-after" \
        || correlator_takeover_fail controller 'the metrics after the return could not be read'

    correlator_takeover_verify "${case_dir}"
    recovery_final_boundary
    jq -n --arg domain "${correlator_takeover_domain}" --arg owner "${correlator_takeover_owner}" \
        --argjson nodes "${node_count}" \
        --argjson orders_per_branch "${correlator_takeover_orders_per_branch}" \
        --argjson unpaid_per_branch "${correlator_takeover_unpaid_per_branch}" \
        --argjson hold_seconds "${correlator_takeover_hold_seconds}" \
        --slurpfile verdict "${case_dir}/verdict.json" \
        --slurpfile reminders "${case_dir}/reminders.json" \
        '{domain: $domain, nodes: $nodes, killed: $owner, orders_per_branch: $orders_per_branch,
          unpaid_per_branch: $unpaid_per_branch, hold_seconds: $hold_seconds, reminders: $reminders[0],
          verdict: $verdict[0].verdict, symptoms: $verdict[0].symptoms, sources: $verdict[0].sources,
          records_sent_again: $verdict[0].resent, second_matches: $verdict[0].second_matches,
          evidence: {verdict: "correlator-takeover/verdict.json",
                     delivery: "correlator-takeover/verdict-delivery.json",
                     placement: "correlator-takeover/placement.json",
                     takeover: "correlator-takeover/takeover.json",
                     symptoms: "results/symptoms.json"}}' \
        >"${artifact_dir}/results/correlator-takeover-progress.json"
}
