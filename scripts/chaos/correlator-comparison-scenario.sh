#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# correlator-comparison scenario, the chaos reproduction of Error Handling 06 and of Processor Keys
# 03: a correlator whose key cannot be computed for some of the payments it receives, while the orders
# those payments would meet wait for payments of their own. The baseline path keeps its own traffic
# and exact ledger in its domain.
#
# The domain chaos_correlate installs fixtures/correlator-comparison.plexus. Two Kafka sources of
# orders, one that acknowledges, in MODE ACK PARALLEL, and one without acknowledgements, in MODE NO
# ACK, and a Kafka source of payments without acknowledgements each read their own topic into a
# correlator that pairs an order with the payment of the same order_id in the same branch, MATCH
# EARLIEST, by a key each side builds on its own (CORRELATE BY SCHEMA chaos_correlate_key), and a
# Kafka emitter writes every pair to the output. The orders of even order numbers come
# from the source that acknowledges and the others from the source without acknowledgements. Both are
# produced as bursts before START, and the correlator holds every order before the payments are
# produced, as one burst too. In each branch, a payment of zero units comes ahead of the payment of
# every fifth order: dividing its amount by its units fails, so the payment's key cannot be computed
# and it meets no waiting order. Every order has a later payment of its own.
#
# An image whose correlator takes a failed comparison for a match pairs the first such payment of a
# branch with the branch's earliest order, and acknowledges every other waiting order of the branch
# as an extra match. The orders without acknowledgements are then lost, so their payments find no
# order: their pairs are missing. The source that acknowledges hides its own losses by reading its
# orders again, which an image that refuses the acknowledgement of every record it pairs makes it
# do. An image that fails only the payment whose comparison cannot be computed keeps every waiting
# order for its own payment, as a correlator that fails the arriving record whose key cannot be
# computed does. The payments come from a source without acknowledgements, so a payment refused is
# not read again; each is reported as an EVALUATION error of the operation correlate.
#
# The verdict is strict (verify-correlator-comparison.sh over verify-strict-delivery.sh): every
# expected pair (expected-pairs.sh) exactly once and no other pair, no increase of a negative-outcome
# counter of the orders source or the emitter, no error event but the correlator's reports of its
# comparison failures, and as many EVALUATION errors of the operation correlate as payments whose
# comparison fails. A failing verdict names its symptoms in results/symptoms.json, which an expected
# failure (--expect-failure) matches.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"
# shellcheck source=events-observer.sh
source "${script_dir}/events-observer.sh"

correlator_comparison_domain=chaos_correlate
correlator_comparison_correlator=chaos_correlate_settle
correlator_comparison_output_topic=chaos_correlate_output
correlator_comparison_sides=(orders unacked_orders payments)
correlator_comparison_order_sides=(orders unacked_orders)
# The units whose negative-outcome counters may not increase: the orders sources, which wait for
# their orders' pairs, and the emitter. The payments source refuses every payment whose comparison
# cannot be computed, which the verdict counts apart.
correlator_comparison_ingestors=(chaos_correlate_orders_acked chaos_correlate_orders_unacked)
correlator_comparison_emitters=(chaos_correlate_output)
# The orders of each of the two branches, and the payment of zero units ahead of every n-th order's
# payment.
correlator_comparison_orders_per_branch=30
correlator_comparison_failing_every=5
# The text every report of a comparison failure begins with.
correlator_comparison_report="correlator '${correlator_comparison_correlator}' message error in domain '${correlator_comparison_domain}'"
# External bounds, in seconds.
correlator_comparison_held_bound=180
correlator_comparison_settle_bound=300

correlator_comparison_fail() {
    recovery_fail "$@"
}

correlator_comparison_cli() {
    run_cli "${correlator_comparison_domain}" "$1"
}

correlator_comparison_topic() {
    printf 'chaos_correlate_%s_input\n' "$1"
}

correlator_comparison_group() {
    case "$1" in
        orders) printf 'chaos_correlate_orders_acked\n' ;;
        unacked_orders) printf 'chaos_correlate_orders_unacked\n' ;;
        payments) printf 'chaos_correlate_payments_unacked\n' ;;
    esac
}

# Writes the burst fixture of SIDE, a source of orders or payments.
correlator_comparison_fixture() {
    local side="$1"
    local fixture="${artifact_dir}/fixtures/correlator-comparison-${side}.ndjson"
    jq -nc --arg run_id "${run_id}" --arg side "${side}" \
        --argjson orders "${correlator_comparison_orders_per_branch}" \
        --argjson every "${correlator_comparison_failing_every}" \
        -f "${script_dir}/fixtures/generate-correlator-comparison.jq" >"${fixture}"
    [[ -s "${fixture}" ]] || correlator_comparison_fail controller "the ${side} fixture generation was empty"
}

# True once the correlator received every order while the output holds no pair yet. Writes
# CASE_DIR/orders-held.json.
correlator_comparison_orders_held() {
    local case_dir="$1"
    local dir="${case_dir}/orders-held-metrics"
    capture_all_metrics "${dir}" || return 1
    local received output_end
    received="$(metric_series_total "${dir}" nervix_messages_total \
        "domain=\"${correlator_comparison_domain}\"" 'target_kind="CORRELATOR"' \
        "target=\"${correlator_comparison_correlator}\"" 'direction="received"' \
        'relay="chaos_correlate_orders"')" || return 1
    output_end="$(topic_end_offset "${correlator_comparison_output_topic}")" || return 1
    jq -n --argjson at_ms "$(epoch_ms)" --arg received "${received}" --argjson output_end "${output_end}" \
        --argjson orders "$((2 * correlator_comparison_orders_per_branch))" \
        '{at_ms: $at_ms, received: (if $received == "absent" then null else ($received | tonumber) end),
          output_end: $output_end, orders: $orders}
         | .held = (.received == $orders)' >"${case_dir}/orders-held.json"
    if ! jq -e '.held' "${case_dir}/orders-held.json" >/dev/null; then
        sleep 2
        return 1
    fi
}

# True once every source committed through its topic's end and the output has not moved for three
# observations in a row, five seconds apart. Appends every observation to CASE_DIR/settle.ndjson.
correlator_comparison_settled_ends=()
correlator_comparison_settled() {
    local case_dir="$1"
    local sources='{}'
    local confirmed=true
    local side end committed
    for side in "${correlator_comparison_sides[@]}"; do
        end="$(topic_end_offset "$(correlator_comparison_topic "${side}")")" || return 1
        committed="$(burst_load_committed "$(correlator_comparison_group "${side}")" \
            "$(correlator_comparison_topic "${side}")")" || return 1
        sources="$(jq -c --arg side "${side}" --argjson end "${end}" --argjson committed "${committed}" \
            '.[$side] = {end: $end, committed: $committed}' <<<"${sources}")"
        ((committed == end)) || confirmed=false
    done
    local output_end
    output_end="$(topic_end_offset "${correlator_comparison_output_topic}")" || return 1
    correlator_comparison_settled_ends+=("${output_end}")
    jq -nc --argjson at_ms "$(epoch_ms)" --argjson sources "${sources}" --argjson output_end "${output_end}" \
        '{at_ms: $at_ms, sources: $sources, output_end: $output_end}' >>"${case_dir}/settle.ndjson"
    local count="${#correlator_comparison_settled_ends[@]}"
    if [[ "${confirmed}" != true ]] || ((count < 3)); then
        sleep 4
        return 1
    fi
    if [[ "${correlator_comparison_settled_ends[$((count - 1))]}" != "${correlator_comparison_settled_ends[$((count - 2))]}" \
        || "${correlator_comparison_settled_ends[$((count - 2))]}" != "${correlator_comparison_settled_ends[$((count - 3))]}" ]]; then
        sleep 4
        return 1
    fi
}

# Judges the scenario and records every symptom as a recovery finding.
correlator_comparison_verify() {
    local case_dir="$1"
    phase 'correlator comparison: verdict'
    local side
    for side in "${correlator_comparison_sides[@]}"; do
        burst_load_accepted "correlator-comparison-${side}" "$(correlator_comparison_topic "${side}")" \
            "${artifact_dir}/traffic/correlator-comparison-${side}-accepted.ndjson" \
            || correlator_comparison_fail controller "the accepted-input ledger of the ${side} source could not be read"
    done
    # The orders of both order sources wait on one side, under one numbering.
    for side in "${correlator_comparison_order_sides[@]}"; do
        cat "${artifact_dir}/traffic/correlator-comparison-${side}-accepted.ndjson"
    done >"${case_dir}/orders-accepted.ndjson"
    "${script_dir}/expected-pairs.sh" \
        --left "${case_dir}/orders-accepted.ndjson" \
        --right "${artifact_dir}/traffic/correlator-comparison-payments-accepted.ndjson" \
        --key order_id --fails-when units=0 \
        --output "${case_dir}/expected-pairs.ndjson" --failures "${case_dir}/failing-payments.ndjson" \
        >"${case_dir}/expected-pairs.txt" 2>&1 \
        || correlator_comparison_fail controller 'the expected pairs could not be derived; see correlator-comparison/expected-pairs.txt'
    local output_end
    output_end="$(topic_end_offset "${correlator_comparison_output_topic}")" \
        || correlator_comparison_fail controller 'the correlator-comparison output boundary could not be read'
    if ((output_end > 0)); then
        kcat -q -b broker:9092 -C -t "${correlator_comparison_output_topic}" -p 0 -o beginning -c "${output_end}" \
            >"${artifact_dir}/traffic/${correlator_comparison_output_topic}.ndjson" \
            2>"${artifact_dir}/traffic/${correlator_comparison_output_topic}.stderr" \
            || correlator_comparison_fail controller 'the correlator-comparison output could not be read'
    else
        : >"${artifact_dir}/traffic/${correlator_comparison_output_topic}.ndjson"
    fi
    [[ "$(wc -l <"${artifact_dir}/traffic/${correlator_comparison_output_topic}.ndjson")" -eq "${output_end}" ]] \
        || correlator_comparison_fail controller "the correlator-comparison output ledger does not hold its ${output_end} records"
    local transcripts=()
    local host
    for host in "${node_hosts[@]}"; do
        transcripts+=(--events "${case_dir}/events-${host}.log")
    done
    local status=0
    "${script_dir}/verify-strict-delivery.sh" \
        --output "${artifact_dir}/traffic/${correlator_comparison_output_topic}.ndjson" \
        --source "pairs=${case_dir}/expected-pairs.ndjson" \
        --negative-outcomes "${case_dir}/negative-outcomes-before.json" "${case_dir}/negative-outcomes-after.json" \
        --events-window "${case_dir}/events-window.json" "${transcripts[@]}" \
        --expected-error-event "${correlator_comparison_report}" \
        --result "${case_dir}/delivery.json" >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || correlator_comparison_fail observation "the strict delivery evidence cannot be judged; see correlator-comparison/delivery.txt"
    local reported
    reported="$(metric_series_total "${case_dir}/metrics-after" nervix_message_errors_total \
        "domain=\"${correlator_comparison_domain}\"" 'node_kind="correlator"' \
        "node=\"${correlator_comparison_correlator}\"" 'class="evaluation"' 'operation="correlate"')" \
        || correlator_comparison_fail controller 'the reported comparison failures could not be read'
    [[ "${reported}" != absent ]] || reported=0
    status=0
    "${script_dir}/verify-correlator-comparison.sh" --delivery "${case_dir}/delivery.json" \
        --failures "${case_dir}/failing-payments.ndjson" --reported "${reported}" \
        --result "${case_dir}/verdict.json" >"${case_dir}/verdict.txt" 2>&1 || status=$?
    ((status <= 1)) || correlator_comparison_fail controller "the correlator-comparison verdict cannot be judged; see correlator-comparison/verdict.txt"
    jq --arg scenario "${scenario}" '{scenario: $scenario, verdict_file: "correlator-comparison/verdict.json",
            verdict: .verdict, symptoms: .symptoms}' "${case_dir}/verdict.json" \
        >"${artifact_dir}/results/symptoms.json"
    local finding
    while IFS= read -r finding; do
        recovery_finding "${case_dir}" "${finding}"
    done < <(jq -r '.symptoms[] | "\(.name): " + ({sources, count, failing, reported} | with_entries(select(.value != null)) | tojson)' \
        "${case_dir}/verdict.json")
    if ((status == 0)) && [[ "${correlator_comparison_settled_within_bound}" != true ]]; then
        correlator_comparison_fail observation "the sources did not settle within ${correlator_comparison_settle_bound}s after the payments; see correlator-comparison/settle.ndjson"
    fi
}

run_correlator_comparison() {
    local case_dir="${artifact_dir}/correlator-comparison"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"
    correlator_comparison_settled_within_bound=false

    failure_category=controller
    phase 'correlator comparison: error-event observers'
    events_observer_prepare "${case_dir}" \
        || correlator_comparison_fail controller 'the error-event observers'"'"' quiet domain could not be created; see correlator-comparison/observer-*.txt'
    events_observer_start "${case_dir}" \
        || correlator_comparison_fail controller 'the error-event observers did not attach'

    failure_category=product
    phase 'correlator comparison: graph installation'
    cli_command "CREATE UNPACED DOMAIN ${correlator_comparison_domain};" >"${case_dir}/create-domain.txt" 2>&1 \
        || correlator_comparison_fail product "the domain ${correlator_comparison_domain} could not be created"
    correlator_comparison_cli "$(<"${script_dir}/fixtures/correlator-comparison.plexus")" >"${case_dir}/configure-plexus.txt" 2>&1 \
        || correlator_comparison_fail product 'the correlator-comparison graph could not be installed; see correlator-comparison/configure-plexus.txt'
    cp "${script_dir}/fixtures/correlator-comparison.plexus" "${artifact_dir}/fixtures/correlator-comparison.plexus"

    phase 'correlator comparison: counters before START'
    failure_category=controller
    capture_all_metrics "${case_dir}/metrics-before" \
        || correlator_comparison_fail controller 'the metrics before START could not be read'
    local outcome_args=(--domain "${correlator_comparison_domain}")
    local name
    for name in "${correlator_comparison_ingestors[@]}"; do outcome_args+=(--ingestor "${name}"); done
    for name in "${correlator_comparison_emitters[@]}"; do outcome_args+=(--emitter "${name}"); done
    "${script_dir}/negative-outcomes.sh" snapshot "${outcome_args[@]}" \
        --output "${case_dir}/negative-outcomes-before.json" "${case_dir}/metrics-before"/metrics-*.txt \
        || correlator_comparison_fail controller 'the negative-outcome counters before START could not be read'

    phase 'correlator comparison: burst of waiting orders'
    local side
    for side in "${correlator_comparison_sides[@]}"; do
        correlator_comparison_fixture "${side}"
    done
    for side in "${correlator_comparison_order_sides[@]}"; do
        burst_load_produce "correlator-comparison-${side}" "$(correlator_comparison_topic "${side}")" \
            "${artifact_dir}/fixtures/correlator-comparison-${side}.ndjson" \
            || correlator_comparison_fail controller "the ${side} were not produced at once"
    done

    phase 'correlator comparison: START with the orders waiting'
    failure_category=product
    correlator_comparison_cli 'START;' >"${case_dir}/start.txt" 2>&1 \
        || correlator_comparison_fail product "START of ${correlator_comparison_domain} was not acknowledged; see correlator-comparison/start.txt"
    wait_for 'every order held by the correlator' "${correlator_comparison_held_bound}" \
        correlator_comparison_orders_held "${case_dir}" \
        || correlator_comparison_fail product 'the correlator did not receive every order; see correlator-comparison/orders-held.json'
    # A pair before any payment would come from nothing the scenario produced.
    jq -e '.output_end == 0' "${case_dir}/orders-held.json" >/dev/null \
        || correlator_comparison_fail product 'the output held pairs before any payment was produced; see correlator-comparison/orders-held.json'

    phase 'correlator comparison: burst of payments, some of which cannot be compared'
    failure_category=controller
    burst_load_produce correlator-comparison-payments "$(correlator_comparison_topic payments)" \
        "${artifact_dir}/fixtures/correlator-comparison-payments.ndjson" \
        || correlator_comparison_fail controller 'the payments were not produced at once'

    phase 'correlator comparison: every ledger settles'
    failure_category=product
    correlator_comparison_settled_ends=()
    if wait_for 'every source confirmed and the output settled' "${correlator_comparison_settle_bound}" \
        correlator_comparison_settled "${case_dir}"; then
        correlator_comparison_settled_within_bound=true
    fi

    failure_category=controller
    capture_all_metrics "${case_dir}/metrics-after" \
        || correlator_comparison_fail controller 'the metrics after the payments could not be read'
    "${script_dir}/negative-outcomes.sh" snapshot "${outcome_args[@]}" \
        --output "${case_dir}/negative-outcomes-after.json" "${case_dir}/metrics-after"/metrics-*.txt \
        || correlator_comparison_fail controller 'the negative-outcome counters after the payments could not be read'
    events_observer_collect "${case_dir}" \
        || correlator_comparison_fail controller 'the error-event observers'"'"' transcripts could not be read'
    check_support_containers

    failure_category=product
    correlator_comparison_verify "${case_dir}"
    recovery_final_boundary
    jq -n --arg domain "${correlator_comparison_domain}" \
        --argjson orders_per_branch "${correlator_comparison_orders_per_branch}" \
        --argjson failing_every "${correlator_comparison_failing_every}" \
        --argjson settled "${correlator_comparison_settled_within_bound}" \
        --slurpfile verdict "${case_dir}/verdict.json" \
        '{domain: $domain, orders_per_branch: $orders_per_branch, failing_every: $failing_every,
          settled: $settled, comparison_failures: $verdict[0].comparison_failures,
          verdict: $verdict[0].verdict, symptoms: $verdict[0].symptoms,
          evidence: {verdict: "correlator-comparison/verdict.json",
                     delivery: "correlator-comparison/delivery.json",
                     expected_pairs: "correlator-comparison/expected-pairs.ndjson",
                     symptoms: "results/symptoms.json"}}' \
        >"${artifact_dir}/results/correlator-comparison-progress.json"
}
