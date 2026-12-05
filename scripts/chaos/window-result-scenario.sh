#!/usr/bin/env bash
# Sourced by run-baseline.sh. Two Kafka sources fill two-record windows on distinct branches.
# The ratio route fails on the first acknowledged pair, before the total route can run.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"

window_result_domain=chaos_window
window_result_sources=(ack no_ack)
window_result_value_sequences=('[-5,5,15,5]' '[3,7,6,4]')
window_result_topics=(totals ratios failures)

window_acked_reads() {
    awk '
        /^nervix_ingestor_read_payloads_total[{]/ &&
        /[{,]domain="chaos_window"[,}]/ && /[{,]ingestor="window_ack"[,}]/ {
            reads += $2; found = 1
        }
        END { if (!found) exit 1; print reads }
    ' "$@"
}

# Wait for complete delivery or for direct evidence that the acknowledged source reread payloads.
# Both exits require the unacknowledged source to have consumed all its input.
window_result_observed() {
    local evidence="$1"
    local expected_ack="$2"
    local expected_no_ack="$3"
    local compose_call_timeout=15
    local committed reads total_offset ratio_offset failure_offset
    committed="$(burst_load_committed chaos_window_no_ack chaos_window_no_ack_input)" || return 1
    ((committed == expected_no_ack)) || return 1
    capture_all_metrics "${evidence}/metrics-progress" || return 1
    reads="$(window_acked_reads "${evidence}/metrics-progress"/metrics-*.txt)" || return 1
    if ((reads > expected_ack)); then
        return 0
    fi
    committed="$(burst_load_committed chaos_window_ack chaos_window_ack_input)" || return 1
    ((committed == expected_ack)) || return 1
    total_offset="$(topic_end_offset chaos_window_totals)" || return 1
    ratio_offset="$(topic_end_offset chaos_window_ratios)" || return 1
    failure_offset="$(topic_end_offset chaos_window_failures)" || return 1
    jq -e --argjson totals "${total_offset}" --argjson ratios "${ratio_offset}" \
        --argjson failures "${failure_offset}" '
        $totals >= (.totals | length) and $ratios >= (.ratios | length) and $failures >= .failures
    ' "${evidence}/expected.json" >/dev/null
}

window_result_read_output() {
    local topic="$1"
    local output="$2"
    local end
    end="$(topic_end_offset "${topic}")" || return 1
    if ((end == 0)); then
        : >"${output}"
        return
    fi
    kcat -q -b broker:9092 -C -t "${topic}" -p 0 -o beginning -c "${end}" \
        >"${output}" 2>"${output}.stderr" || return 1
    [[ "$(wc -l <"${output}")" -eq "${end}" ]]
}

window_result_verify() {
    local evidence="$1"
    local accepted_count="$2"
    local outcome_args=(--domain "${window_result_domain}" --ingestor window_ack --ingestor window_no_ack
        --emitter window_totals_out --emitter window_ratios_out --emitter window_failures_out)
    local topic status
    for topic in "${window_result_topics[@]}"; do
        window_result_read_output "chaos_window_${topic}" "${evidence}/${topic}.ndjson" \
            || recovery_fail observation "could not read the complete ${topic} output ledger"
    done
    for topic in totals ratios; do
        jq -c --arg output "${topic}" '.[$output][]' "${evidence}/expected.json" \
            >"${evidence}/expected-${topic}.ndjson"
        status=0
        "${script_dir}/verify-ledger.sh" "${evidence}/expected-${topic}.ndjson" \
            "${evidence}/${topic}.ndjson" "${evidence}/${topic}.json" \
            >"${evidence}/${topic}.txt" 2>&1 || status=$?
        ((status <= 1)) || recovery_fail observation "could not verify the ${topic} ledger"
    done
    capture_all_metrics "${evidence}/metrics-after" \
        || recovery_fail observation 'could not capture the final node metrics'
    "${script_dir}/negative-outcomes.sh" snapshot "${outcome_args[@]}" \
        --output "${evidence}/after.json" "${evidence}/metrics-after"/metrics-*.txt \
        || recovery_fail observation 'could not read negative-outcome counters'
    status=0
    "${script_dir}/negative-outcomes.sh" compare --before "${evidence}/before.json" \
        --after "${evidence}/after.json" --output "${evidence}/negative-outcomes.json" || status=$?
    ((status <= 1)) || recovery_fail observation 'could not compare negative-outcome counters'
    local reads
    reads="$(window_acked_reads "${evidence}/metrics-after"/metrics-*.txt)" \
        || recovery_fail observation 'the acknowledged source had no payload read counter'
    jq -n --slurpfile expected "${evidence}/expected.json" \
        --slurpfile failures "${evidence}/failures.ndjson" \
        --slurpfile totals "${evidence}/totals.json" --slurpfile ratios "${evidence}/ratios.json" \
        --slurpfile outcomes "${evidence}/negative-outcomes.json" \
        --argjson reads "${reads}" --argjson accepted "${accepted_count}" '
        [
            if $totals[0].verdict != "pass" then {name: "window-totals"} else empty end,
            if $ratios[0].verdict != "pass" then {name: "window-ratios"} else empty end,
            if (($failures | length) != $expected[0].failures)
                or (($failures | map(.error_reference) | unique | length) != ($failures | length))
                or (any($failures[];
                    .error_class != "evaluation" or .operation != "window"
                    or (.error_reference | type != "string" or length == 0)))
                then {name: "window-error-records"} else empty end,
            if $outcomes[0].negative_acknowledgements > 0 then {name: "negative-acknowledgements"} else empty end,
            if $outcomes[0].emitter_failures > 0 then {name: "emitter-failures"} else empty end,
            if $reads > $accepted then {name: "source-replay", reads: $reads, accepted: $accepted} else empty end,
            if $reads < $accepted then {name: "source-unread", reads: $reads, accepted: $accepted} else empty end
        ] as $symptoms
        | {scenario: "window-result", verdict_file: "window-result/verdict.json",
           verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
           symptoms: $symptoms}
    ' >"${evidence}/verdict.json" || recovery_fail observation 'could not read the window-result evidence'
    cp "${evidence}/verdict.json" "${artifact_dir}/results/symptoms.json"
    while IFS= read -r symptom; do
        recovery_finding "${evidence}" "${symptom}; see window-result/verdict.json"
    done < <(jq -r '.symptoms[].name' "${evidence}/verdict.json")
}

run_window_result() {
    local evidence="${artifact_dir}/window-result"
    mkdir -p "${evidence}"
    recovery_traffic_startup "${evidence}"

    phase 'window result: install graph'
    failure_category=product
    cli_command "CREATE UNPACED DOMAIN ${window_result_domain};" >"${evidence}/create-domain.txt" 2>&1
    cp "${script_dir}/fixtures/window-result.plexus" "${artifact_dir}/fixtures/window-result.plexus"
    run_cli "${window_result_domain}" "$(<"${artifact_dir}/fixtures/window-result.plexus")" \
        >"${evidence}/configure-plexus.txt" 2>&1

    phase 'window result: produce two pairs per source'
    failure_category=controller
    local index source
    for index in "${!window_result_sources[@]}"; do
        source="${window_result_sources[index]}"
        jq -nc --arg id "${run_id}-${source}" --arg branch "${source}" \
            --argjson values "${window_result_value_sequences[index]}" '
            $values | to_entries[]
            | {event_id: ($id + "-" + (.key | tostring)), branch_name: $branch, sequence: .key, value}
        ' >"${artifact_dir}/fixtures/window-${source}.ndjson"
        burst_load_produce "window-${source}" "chaos_window_${source}_input" \
            "${artifact_dir}/fixtures/window-${source}.ndjson"
        burst_load_accepted "window-${source}" "chaos_window_${source}_input" \
            "${evidence}/accepted-${source}.ndjson"
    done
    jq -n --slurpfile acked "${evidence}/accepted-ack.ndjson" \
        --slurpfile unacked "${evidence}/accepted-no_ack.ndjson" \
        -f "${script_dir}/verify-window-result.jq" >"${evidence}/expected.json"

    capture_all_metrics "${evidence}/metrics-before"
    "${script_dir}/negative-outcomes.sh" snapshot --domain "${window_result_domain}" \
        --ingestor window_ack --ingestor window_no_ack --emitter window_totals_out \
        --emitter window_ratios_out --emitter window_failures_out \
        --output "${evidence}/before.json" "${evidence}/metrics-before"/metrics-*.txt

    phase 'window result: observe outputs and source positions'
    failure_category=product
    run_cli "${window_result_domain}" 'START;' >"${evidence}/start.txt" 2>&1
    local acked_count unacked_count
    acked_count="$(wc -l <"${evidence}/accepted-ack.ndjson")"
    unacked_count="$(wc -l <"${evidence}/accepted-no_ack.ndjson")"
    local observed=true
    wait_for 'every result or a confirmed Kafka replay' 120 \
        window_result_observed "${evidence}" "${acked_count}" "${unacked_count}" || observed=false
    window_result_verify "${evidence}" "${acked_count}"
    if [[ "${observed}" == false ]] && jq -e '.verdict == "pass"' "${evidence}/verdict.json" >/dev/null; then
        recovery_fail observation 'could not confirm both input positions within the bound'
    fi
    recovery_final_boundary
    cp "${evidence}/verdict.json" "${artifact_dir}/results/window-result-progress.json"
}
