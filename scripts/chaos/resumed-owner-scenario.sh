#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# resumed-owner scenario: a node that is taken for lost while it still runs comes back and has to
# give up a junction together with the relay the junction writes into, while the junction still holds
# everything it collected. Every collected order must leave exactly once.
#
# The domain chaos_resumed installs fixtures/resumed-owner.plexus. A Kafka source without
# acknowledgements sends orders, and a junction divides the total of each by its parts. Every order
# of the run has zero parts (fixtures/generate-resumed-owner.jq), so the division fails for each one,
# and the error arm of the junction's route collects them, a branch apart from another, for longer
# than the run. The ingestor runs on node-1, which also answers the CLI, the emitter on node-2, and
# the junction with its input and both relays it writes into on node-3:
#
#   burst   the source sends one burst, 250 branches in turn, and node-3 collects every order
#   pause   node-3 is paused until the cluster takes it for lost and has moved the junction and all
#           three relays
#   return  node-3 resumes, learns that it was replaced, and gives the four up in one change
#   stop    the domain stops, which sends whatever any node still holds
#
# What the junction collected exists on node-3 alone: no replica keeps it, and its source never sends
# it again. An image whose node closes the relay before the junction's error arm has sent what it
# collected, and then gives that relay up, refuses the rows that wait at it, and they are gone.
#
# The error arm sends a branch at a time, and the node hands the junction over a branch at a time. A
# branch holds a few orders only, so the arm's first rows reach the relay at once, and there are many
# branches, so they get there long before the node has handed over the last one. With few branches of
# many orders such an image can finish the change first, and then loses nothing.
#
# The verdict is strict (verify-strict-delivery.sh): every order delivered exactly once, no
# duplicate of any kind, and no missing, changed or unexpected record. The stop comes first, so an
# order that is missing then is lost, not late. A failing verdict names its symptoms in
# results/symptoms.json, which an expected failure (--expect-failure) matches.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=node-faults.sh
source "${script_dir}/node-faults.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"

resumed_owner_domain=chaos_resumed
resumed_owner_junction=resumed_split
resumed_owner_input_topic=chaos_resumed_input
resumed_owner_output_topic=chaos_resumed_output
# The branches the source sends to, and the orders each of them gets.
resumed_owner_branches=250
resumed_owner_per_branch=4
resumed_owner_total=$((resumed_owner_branches * resumed_owner_per_branch))
resumed_owner_intake_node='node-1'
resumed_owner_emitter_node='node-2'
resumed_owner_paused_node='node-3'
# What the paused node runs of the domain, as RELOCATE names it and as the cluster status does.
resumed_owner_parts='JUNCTION resumed_split, RELAY resumed_incoming, RELAY resumed_shares, RELAY resumed_refused'
resumed_owner_part_names='["resumed_split", "resumed_incoming", "resumed_shares", "resumed_refused"]'
# The pause outlasts the cluster's 15-second unavailability timeout, an election if node-3 led the
# cluster, and the move of its work, within the 99 seconds a finite pause can hold.
resumed_owner_pause_seconds=90
# External bounds, in seconds.
resumed_owner_placement_bound=60
resumed_owner_held_bound=60
resumed_owner_takeover_bound=75
resumed_owner_return_bound=180
resumed_owner_delivery_bound=120
# The run's case directory, which the steps held around the pause read.
resumed_owner_case_dir=''

resumed_owner_fail() {
    recovery_fail "$@"
}

resumed_owner_cli() {
    run_cli "${resumed_owner_domain}" "$1"
}

# Writes the burst to FILE, from fixtures/generate-resumed-owner.jq.
resumed_owner_fixture() {
    jq -nc --arg run_id "${run_id}" --argjson branches "${resumed_owner_branches}" \
        --argjson count "${resumed_owner_per_branch}" \
        -f "${script_dir}/fixtures/generate-resumed-owner.jq" >"$1"
}

# Reads which node runs each of the junction and its three relays into PREFIX.json, and the whole
# status into PREFIX.txt.
resumed_owner_observe_parts() {
    local prefix="$1"
    cli_command 'SHOW CLUSTER STATUS;' >"${prefix}.txt" 2>&1 || return 1
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    jq -Rs -L "${script_dir}" --arg domain "${resumed_owner_domain}" \
        --argjson parts "${resumed_owner_part_names}" --argjson at_ms "$(epoch_ms)" '
        include "cluster-status-units";
        {at_ms: $at_ms,
         owners: ([status_units[] | select(.domain == $domain and (.name | IN($parts[])))
                   | {key: .name, value: .owner}] | from_entries)}
    ' "${prefix}.txt" >"${prefix}.json" || return 1
    jq -e --argjson parts "${resumed_owner_part_names}" '(.owners | keys) == ($parts | sort)' \
        "${prefix}.json" >/dev/null
}

# True once node-3 runs the junction and its three relays.
resumed_owner_placed() {
    resumed_owner_observe_parts "$1" || return 1
    jq -e --arg owner "${resumed_owner_paused_node}" 'all(.owners[]; . == $owner)' "$1.json" >/dev/null
}

# True once node-3 runs none of the four any more.
resumed_owner_replaced() {
    resumed_owner_observe_parts "$1" || return 1
    jq -e --arg paused "${resumed_owner_paused_node}" 'all(.owners[]; . != $paused)' "$1.json" >/dev/null
}

# The orders the junction failed on node-3, by the metrics of that node in DIR. OUTPUT keeps the
# counters.
resumed_owner_refused_on() {
    local dir="$1"
    local output="$2"
    "${script_dir}/message-errors.sh" snapshot --domain "${resumed_owner_domain}" \
        --node "junction=${resumed_owner_junction}" --output "${output}" \
        "${dir}/metrics-nervix-${resumed_owner_paused_node#node-}.txt" || return 1
    jq '[.nodes[][].value] | add // 0' "${output}"
}

# True once node-3 has failed, and so collects, every order of the run, while none has left. PREFIX
# names the evidence.
resumed_owner_all_held() {
    local prefix="$1"
    local refused released
    capture_all_metrics "${prefix}-metrics" || return 1
    refused="$(resumed_owner_refused_on "${prefix}-metrics" "${prefix}-errors.json")" || return 1
    released="$(topic_end_offset "${resumed_owner_output_topic}")" || return 1
    jq -n --argjson at_ms "$(epoch_ms)" --argjson refused "${refused}" --argjson released "${released}" \
        '{at_ms: $at_ms, refused_on_paused_node: $refused, released: $released}' >"${prefix}.json"
    ((refused == resumed_owner_total && released == 0))
}

# Immediately before the pause: node-3 still runs the junction with its relays and still holds every
# order.
resumed_owner_before_pause() {
    resumed_owner_placed "${resumed_owner_case_dir}/before-pause-parts" \
        || resumed_owner_fail injection "${resumed_owner_paused_node} no longer runs the junction and its relays; see resumed-owner/before-pause-parts.json"
    resumed_owner_all_held "${resumed_owner_case_dir}/before-pause" \
        || resumed_owner_fail injection "${resumed_owner_paused_node} does not hold every order; see resumed-owner/before-pause.json"
}

# While node-3 is paused: the cluster takes it for lost and moves all four parts. Nothing has left,
# since node-3 alone holds the orders.
resumed_owner_while_paused() {
    wait_for "the junction and its relays off ${resumed_owner_paused_node}" "${resumed_owner_takeover_bound}" \
        resumed_owner_replaced "${resumed_owner_case_dir}/taken-over" \
        || resumed_owner_fail product "${resumed_owner_paused_node} was not replaced while it was paused; see resumed-owner/taken-over.txt"
    local released
    released="$(topic_end_offset "${resumed_owner_output_topic}")" \
        || resumed_owner_fail controller 'the output boundary during the pause could not be read'
    jq -n --argjson at_ms "$(epoch_ms)" --argjson released "${released}" \
        '{at_ms: $at_ms, released: $released}' >"${resumed_owner_case_dir}/while-paused.json"
    ((released == 0)) \
        || resumed_owner_fail observation "${released} orders left while ${resumed_owner_paused_node} was paused, so it did not hold them alone"
}

# True once the output holds as many records as the source sent. Appends each observation to
# CASE_DIR/settle.ndjson.
resumed_owner_delivered() {
    local case_dir="$1"
    local end
    end="$(topic_end_offset "${resumed_owner_output_topic}")" || return 1
    jq -nc --argjson at_ms "$(epoch_ms)" --argjson output_end "${end}" \
        '{at_ms: $at_ms, output_end: $output_end}' >>"${case_dir}/settle.ndjson"
    ((end >= resumed_owner_total))
}

# Judges OUTPUT against the ledger ACCEPTED into CASE_DIR/delivery.json, and writes the run's symptoms.
# Fails when the evidence cannot be judged, never for a failing verdict.
resumed_owner_judge() {
    local case_dir="$1"
    local accepted="$2"
    local output="$3"
    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${output}" --source "orders=${accepted}" \
        --result "${case_dir}/delivery.json" >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || return 1
    jq --arg scenario "${scenario}" '{scenario: $scenario, verdict_file: "resumed-owner/delivery.json",
            verdict: .verdict, symptoms: .symptoms}' "${case_dir}/delivery.json" \
        >"${artifact_dir}/results/symptoms.json" || return 1
    # Which branches the orders belong to that did not arrive: a node loses them a branch at a time.
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    jq -n --slurpfile accepted "${accepted}" --slurpfile delivery "${case_dir}/delivery.json" '
        ($delivery[0].sources.orders.missing_ids | map({key: ., value: true}) | from_entries) as $missing
        | $accepted | group_by(.branch_name)
        | {branches: length,
           incomplete: (map({branch: .[0].branch_name, sent: length,
                             missing: (map(select($missing[.event_id] == true)) | length)})
                        | map(select(.missing > 0)))}' \
        >"${case_dir}/branches.json"
}

# Judges the run and records each symptom as a finding.
resumed_owner_verify() {
    local case_dir="$1"
    phase 'resumed owner: verdict'
    failure_category=observation
    burst_load_accepted resumed-owner "${resumed_owner_input_topic}" "${case_dir}/accepted.ndjson" \
        || resumed_owner_fail observation 'the accepted-input ledger could not be read'
    local end
    end="$(topic_end_offset "${resumed_owner_output_topic}")" \
        || resumed_owner_fail observation 'the output boundary could not be read'
    if ((end > 0)); then
        kcat -q -b broker:9092 -C -t "${resumed_owner_output_topic}" -p 0 -o beginning -c "${end}" \
            >"${case_dir}/output.ndjson" 2>"${case_dir}/output.stderr" \
            || resumed_owner_fail observation 'the output could not be read'
    else
        : >"${case_dir}/output.ndjson"
    fi
    [[ "$(wc -l <"${case_dir}/output.ndjson")" -eq "${end}" ]] \
        || resumed_owner_fail observation "the output ledger does not hold its ${end} records"
    resumed_owner_judge "${case_dir}" "${case_dir}/accepted.ndjson" "${case_dir}/output.ndjson" \
        || resumed_owner_fail observation 'the strict delivery evidence cannot be judged; see resumed-owner/delivery.txt'
    failure_category=product
    local finding
    while IFS= read -r finding; do
        recovery_finding "${case_dir}" "${finding}; see resumed-owner/delivery.json"
    done < <(jq -r '.symptoms[] | "\(.name): " + (del(.name) | tojson)' "${case_dir}/delivery.json")
}

# Installs the graph and puts each part on its node before the domain starts.
resumed_owner_install() {
    local case_dir="$1"
    phase 'resumed owner: graph installation and placement'
    failure_category=product
    cli_command "CREATE UNPACED DOMAIN ${resumed_owner_domain};" >"${case_dir}/create-domain.txt" 2>&1 \
        || resumed_owner_fail product "the domain ${resumed_owner_domain} could not be created"
    cp "${script_dir}/fixtures/resumed-owner.plexus" "${artifact_dir}/fixtures/resumed-owner.plexus"
    resumed_owner_cli "$(<"${artifact_dir}/fixtures/resumed-owner.plexus")" >"${case_dir}/configure-plexus.txt" 2>&1 \
        || resumed_owner_fail product 'the resumed-owner graph could not be installed; see resumed-owner/configure-plexus.txt'
    resumed_owner_cli "RELOCATE INGESTOR resumed_orders ONTO NODE ${resumed_owner_intake_node} IGNORE PREFERENCES;" \
        >"${case_dir}/place-intake.txt" 2>&1 \
        || resumed_owner_fail product 'the ingestor could not be placed; see resumed-owner/place-intake.txt'
    resumed_owner_cli "RELOCATE EMITTER resumed_out ONTO NODE ${resumed_owner_emitter_node} IGNORE PREFERENCES;" \
        >"${case_dir}/place-emitter.txt" 2>&1 \
        || resumed_owner_fail product 'the emitter could not be placed; see resumed-owner/place-emitter.txt'
    resumed_owner_cli "RELOCATE ${resumed_owner_parts} ONTO NODE ${resumed_owner_paused_node} IGNORE PREFERENCES;" \
        >"${case_dir}/place-junction.txt" 2>&1 \
        || resumed_owner_fail product 'the junction and its relays could not be placed; see resumed-owner/place-junction.txt'
    wait_for "the junction and its relays on ${resumed_owner_paused_node}" "${resumed_owner_placement_bound}" \
        resumed_owner_placed "${case_dir}/placed" \
        || resumed_owner_fail product 'the junction and its relays did not take their planned node; see resumed-owner/placed.json'
    resumed_owner_cli 'START;' >"${case_dir}/start.txt" 2>&1 \
        || resumed_owner_fail product "START of ${resumed_owner_domain} was not acknowledged; see resumed-owner/start.txt"
}

run_resumed_owner() {
    local case_dir="${artifact_dir}/resumed-owner"
    local pause_dir="${case_dir}/pause"
    mkdir -p "${pause_dir}/settled"
    resumed_owner_case_dir="${case_dir}"
    recovery_traffic_startup "${case_dir}"
    resumed_owner_install "${case_dir}"
    local steady_host="nervix-${resumed_owner_intake_node#node-}"
    cli_host="${steady_host}"

    phase 'resumed owner: burst'
    failure_category=controller
    resumed_owner_fixture "${artifact_dir}/fixtures/resumed-owner.ndjson" \
        || resumed_owner_fail controller 'the burst could not be generated'
    burst_load_produce resumed-owner "${resumed_owner_input_topic}" "${artifact_dir}/fixtures/resumed-owner.ndjson" \
        || resumed_owner_fail controller 'the burst was not produced at once'
    failure_category=product
    wait_for "${resumed_owner_paused_node} holding ${resumed_owner_total} orders" "${resumed_owner_held_bound}" \
        resumed_owner_all_held "${case_dir}/held" \
        || resumed_owner_fail product 'the junction did not collect every order; see resumed-owner/held.json'

    phase "resumed owner: pause of ${resumed_owner_paused_node}"
    node_fault_pause "${pause_dir}" "nervix-${resumed_owner_paused_node#node-}" "${resumed_owner_pause_seconds}" \
        resumed_owner_before_pause resumed_owner_while_paused

    phase "resumed owner: ${resumed_owner_paused_node} returns"
    failure_category=product
    wait_for "the cluster with ${resumed_owner_paused_node}" "${resumed_owner_return_bound}" \
        cluster_settled_and_connected "${pause_dir}/settled" \
        || resumed_owner_fail product "the cluster did not settle once ${resumed_owner_paused_node} resumed"
    # Reading every node's status leaves the CLI on another node.
    cli_host="${steady_host}"
    node_fault_check_events "${pause_dir}"
    # An image that loses orders never delivers them all, so this wait may end without them. The stop
    # and the verdict decide.
    local delivered=false
    if wait_for "${resumed_owner_total} orders on the output" "${resumed_owner_delivery_bound}" \
        resumed_owner_delivered "${case_dir}"; then
        delivered=true
    fi
    check_support_containers

    phase 'resumed owner: stop'
    resumed_owner_cli 'STOP;' >"${case_dir}/stop.txt" 2>&1 \
        || resumed_owner_fail product "STOP of ${resumed_owner_domain} was not acknowledged; see resumed-owner/stop.txt"

    resumed_owner_verify "${case_dir}"
    recovery_final_boundary
    jq -n --arg domain "${resumed_owner_domain}" --argjson delivered_before_stop "${delivered}" \
        --slurpfile before "${case_dir}/before-pause.json" --slurpfile taken_over "${case_dir}/taken-over.json" \
        --slurpfile pause "${pause_dir}/pause-duration.json" --slurpfile branches "${case_dir}/branches.json" \
        --slurpfile symptoms "${artifact_dir}/results/symptoms.json" '
        {domain: $domain, held_before_pause: $before[0], taken_over: $taken_over[0], pause: $pause[0],
         delivered_before_stop: $delivered_before_stop, branches: $branches[0],
         verdict: $symptoms[0].verdict, symptoms: $symptoms[0].symptoms}' \
        >"${artifact_dir}/results/resumed-owner-progress.json"
}
