#!/usr/bin/env bash
# A source reads an order whose size exceeds its remaining allowance. The verdict checks the
# recorded refusal before STOP and the exact set of admitted orders through STOP and START.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"

stopped_rate_domain=chaos_rate
stopped_rate_input=chaos_rate_input
stopped_rate_output=chaos_rate_output

stopped_rate_snapshot() {
    local dir="$1"
    capture_all_metrics "${dir}" || return 1
    local labels=("domain=\"${stopped_rate_domain}\"" 'ingestor="limited"')
    local read paused throttled
    read="$(metric_series_total "${dir}" nervix_ingestor_read_payloads_total "${labels[@]}")" || return 1
    paused="$(metric_series_total "${dir}" nervix_ingestor_rate_limit_paused_total "${labels[@]}")" || return 1
    throttled="$(metric_series_total "${dir}" nervix_ingestor_rate_limit_throttled_total "${labels[@]}")" || return 1
    jq -n --arg read "${read}" --arg paused "${paused}" --arg throttled "${throttled}" '
        def total: if . == "absent" then null else tonumber end;
        {read: ($read | total), paused: ($paused | total), throttled: ($throttled | total)}' >"${dir}/intake.json"
    jq -e '.read == 2 and ((.throttled // 0) + (.paused // 0)) > 0' "${dir}/intake.json" >/dev/null
}

stopped_rate_delivered() {
    local records="$1" positions="$2"
    local output_end committed
    output_end="$(topic_end_offset "${stopped_rate_output}")" || return 1
    committed="$(burst_load_committed "${stopped_rate_domain}" "${stopped_rate_input}")" || return 1
    ((output_end >= records && committed >= positions))
}

stopped_rate_produce() {
    local case_dir="$1" sequence="$2"
    burst_load_produce stopped-rate-limit "${stopped_rate_input}" "${case_dir}/order-${sequence}.ndjson"
}

run_stopped_rate_limit() {
    local case_dir="${artifact_dir}/stopped-rate-limit"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"
    local fixture="${script_dir}/fixtures/stopped-rate-limit.plexus"
    cp "${fixture}" "${case_dir}/graph.plexus"

    # One record fits the burst of 1,000 bytes and leaves room for a source read, but two cannot
    # fit. Refill is one byte per hour, so the second read cannot acquire enough room in this run.
    local sequence
    for sequence in 1 2 3; do
        jq -nc --argjson seq "${sequence}" '{seq: $seq, padding: ("x" * 600)}' \
            >"${case_dir}/order-${sequence}.ndjson"
    done

    phase 'stopped rate limit: install the graph and deliver the first order'
    failure_category=product
    cli_command "CREATE UNPACED DOMAIN ${stopped_rate_domain};" >"${case_dir}/create-domain.txt" 2>&1
    run_cli "${stopped_rate_domain}" "$(<"${fixture}")" >"${case_dir}/configure-plexus.txt" 2>&1
    run_cli "${stopped_rate_domain}" 'START;' >"${case_dir}/start.txt" 2>&1
    stopped_rate_produce "${case_dir}" 1 \
        || recovery_fail controller 'the first order was not produced'
    wait_for 'the first order was delivered and its position confirmed' 120 stopped_rate_delivered 1 1 \
        || recovery_fail product 'the first order did not reach the output'

    phase 'stopped rate limit: read an excess order and stop'
    stopped_rate_produce "${case_dir}" 2 \
        || recovery_fail controller 'the excess order was not produced'
    wait_for 'the ingestor read and judged the excess order' 60 stopped_rate_snapshot "${case_dir}/before-stop" \
        || recovery_fail injection 'the excess order did not reach the rate limiter'
    local stop_ok=false
    if run_cli "${stopped_rate_domain}" 'STOP;' >"${case_dir}/stop-answer.txt" 2>&1 \
        && grep -Fq "stopped domain '${stopped_rate_domain}': every message in motion finished" \
            "${case_dir}/stop-answer.txt"; then
        stop_ok=true
    fi

    phase 'stopped rate limit: restart and check the exact delivered orders'
    run_cli "${stopped_rate_domain}" 'START;' >"${case_dir}/restart.txt" 2>&1
    stopped_rate_produce "${case_dir}" 3 \
        || recovery_fail controller 'the order after restart was not produced'
    wait_for 'the restarted source delivered the last order' 120 stopped_rate_delivered 2 3 \
        || recovery_fail product 'the order after restarting did not reach the output'
    run_cli "${stopped_rate_domain}" 'STOP;' >"${case_dir}/stop-after-restart.txt" 2>&1
    local output_end
    output_end="$(topic_end_offset "${stopped_rate_output}")"
    kcat -q -b broker:9092 -C -t "${stopped_rate_output}" -p 0 -o beginning -c "${output_end}" \
        >"${case_dir}/output.ndjson" 2>"${case_dir}/output.stderr"
    jq -n --arg scenario "${scenario}" --argjson stop_ok "${stop_ok}" \
        --slurpfile before "${case_dir}/before-stop/intake.json" --slurpfile output "${case_dir}/output.ndjson" \
        --slurpfile first "${case_dir}/order-1.ndjson" --slurpfile last "${case_dir}/order-3.ndjson" '
        [$first[0], $last[0]] as $expected
        | [if $before[0].throttled == 1 and $before[0].paused == 0 then empty
           else {name: "unreported-throttle", read: $before[0].read,
                 throttled: $before[0].throttled, paused: $before[0].paused} end,
           if $stop_ok then empty else {name: "stop-not-acknowledged"} end,
           if $output == $expected then empty
           else {name: "wrong-orders", expected: ($expected | map(.seq)), observed: ($output | map(.seq))} end]
        | {scenario: $scenario, verdict: (if length == 0 then "pass" else "fail" end), symptoms: .}' \
        >"${artifact_dir}/results/symptoms.json"
    jq --slurpfile intake "${case_dir}/before-stop/intake.json" --argjson stop_ok "${stop_ok}" \
        '. + {intake: $intake[0], stop_acknowledged: $stop_ok,
              evidence: {orders: "stopped-rate-limit/output.ndjson", stop: "stopped-rate-limit/stop-answer.txt"}}' \
        "${artifact_dir}/results/symptoms.json" >"${artifact_dir}/results/stopped-rate-limit-progress.json"
    local finding
    while IFS= read -r finding; do
        recovery_finding "${case_dir}" "${finding}"
    done < <(jq -c '.symptoms[]' "${artifact_dir}/results/symptoms.json")
    recovery_final_boundary
}
