#!/usr/bin/env bash
# Sourced by run-baseline.sh. Both Kafka sources send good and invalid model inputs.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"

inferencer_domain=chaos_inferencer
inferencer_sources=(ack no_ack)
inferencer_outputs=(score audit errors)

inferencer_install_graph() {
    local evidence="$1"
    local model_dir="${artifact_dir}/fixtures/onnx"
    mkdir -p "${model_dir}/models"
    cp "${script_dir}/fixtures/onnx/models/running_sum.onnx" "${model_dir}/models/running_sum.onnx"
    chmod 0755 "${model_dir}" "${model_dir}/models"
    chmod 0644 "${model_dir}/models/running_sum.onnx"
    sha256sum "${model_dir}/models/running_sum.onnx" >"${evidence}/model.sha256"
    cp "${script_dir}/fixtures/inferencer-errors.plexus" "${evidence}/graph.plexus"
    cli_command "CREATE UNPACED DOMAIN ${inferencer_domain};" >"${evidence}/create-domain.txt" 2>&1
    run_cli "${inferencer_domain}" 'CREATE RESOURCE inference_model;' >"${evidence}/create-resource.txt" 2>&1
    compose run --rm --no-deps -v "${model_dir}:/chaos-onnx:ro" admin \
        nervix-cli --server "http://${cli_host}:47391" --domain "${inferencer_domain}" \
        --password "${CHAOS_PASSWORD}" --command "UPLOAD RESOURCE inference_model VERSION '/chaos-onnx';" \
        >"${evidence}/upload-model.txt" 2>&1
    grep -Fxq 'uploaded resource version 1' "${evidence}/upload-model.txt" \
        || recovery_fail setup 'the packaged CLI did not upload the ONNX fixture as resource version 1'
    run_cli "${inferencer_domain}" "$(<"${evidence}/graph.plexus")" >"${evidence}/configure-plexus.txt" 2>&1
}

inferencer_produce() {
    local evidence="$1"
    local source fixture
    for source in "${inferencer_sources[@]}"; do
        fixture="${artifact_dir}/fixtures/inferencer-${source}.ndjson"
        jq -nc --arg run "${run_id}" --arg source "${source}" '
            ["2", "invalid", "4", "invalid"] | to_entries[]
            | {event_id: ($run + "-" + $source + "-" + (.key | tostring)),
               branch_name: $source, sequence: .key, amount: .value, other: (.key + 10)}
        ' >"${fixture}"
        burst_load_produce "inferencer-${source}" "chaos_inferencer_${source}_input" "${fixture}"
        burst_load_accepted "inferencer-${source}" "chaos_inferencer_${source}_input" \
            "${evidence}/accepted-${source}.ndjson"
    done
    local output
    for output in "${inferencer_outputs[@]}"; do
        jq -c --arg output "${output}" '
            (try (.amount | tonumber) catch null) as $amount
            | {event_id, branch_name, sequence} as $identity
            | if $amount == null and $output == "errors" then
                $identity + {content: "inferencer", error_class: "evaluation", operation: "inferencer"}
              elif $amount != null and $output != "errors" then
                $identity + {content: $output, score: [($amount + .other)]}
              else empty end
        ' "${evidence}"/accepted-*.ndjson >"${evidence}/expected-${output}.ndjson"
    done
}

inferencer_ledgers_ready() {
    local evidence="$1"
    local compose_call_timeout=15
    local source position
    for source in "${inferencer_sources[@]}"; do
        position="$(burst_load_committed "chaos_inferencer_${source}" "chaos_inferencer_${source}_input")" || return 1
        ((position == $(wc -l <"${evidence}/accepted-${source}.ndjson"))) || return 1
    done
    local output end
    for output in "${inferencer_outputs[@]}"; do
        end="$(topic_end_offset "chaos_inferencer_${output}")" || return 1
        [[ "${end}" =~ ^[0-9]+$ ]] || return 1
        ((end >= $(wc -l <"${evidence}/expected-${output}.ndjson"))) || return 1
    done
}

inferencer_verify_topic() {
    local evidence="$1"
    local output="$2"
    local topic="chaos_inferencer_${output}"
    local observed="${evidence}/observed-${output}.ndjson"
    local end
    end="$(topic_end_offset "${topic}")" || return 1
    [[ "${end}" =~ ^[0-9]+$ ]] || return 1
    if ((end > 0)); then
        kcat -q -b broker:9092 -C -t "${topic}" -p 0 -o beginning -c "${end}" \
            >"${observed}" 2>"${observed}.stderr" || return 1
    else
        : >"${observed}"
    fi
    [[ "$(wc -l <"${observed}")" -eq "${end}" ]] || return 1
    local status=0
    "${script_dir}/verify-ledger.sh" "${evidence}/expected-${output}.ndjson" "${observed}" \
        "${evidence}/${output}.json" >"${evidence}/${output}.txt" 2>&1 || status=$?
    ((status <= 1))
}

run_inferencer_errors() {
    local evidence="${artifact_dir}/inferencer-errors"
    mkdir -p "${evidence}"
    recovery_traffic_startup "${evidence}"
    phase 'inferencer errors: install graph'
    failure_category=product
    inferencer_install_graph "${evidence}"
    phase 'inferencer errors: produce good and invalid inputs'
    failure_category=controller
    inferencer_produce "${evidence}"

    local outcome_args=(--domain "${inferencer_domain}" --ingestor inferencer_ack --ingestor inferencer_no_ack
        --emitter inferencer_score_out --emitter inferencer_audit_out --emitter inferencer_errors_out)
    capture_all_metrics "${evidence}/metrics-before"
    "${script_dir}/negative-outcomes.sh" snapshot "${outcome_args[@]}" \
        --output "${evidence}/before.json" "${evidence}/metrics-before"/metrics-*.txt

    phase 'inferencer errors: observe the broker ledgers'
    failure_category=product
    run_cli "${inferencer_domain}" 'START;' >"${evidence}/start.txt" 2>&1
    local ready=true
    wait_for 'both Kafka sources committed and every expected output reached Kafka' 120 \
        inferencer_ledgers_ready "${evidence}" || ready=false
    local output
    for output in "${inferencer_outputs[@]}"; do
        inferencer_verify_topic "${evidence}" "${output}" \
            || recovery_fail observation "could not capture and verify the complete ${output} ledger"
    done
    capture_all_metrics "${evidence}/metrics-after" \
        || recovery_fail observation 'could not capture the final node metrics'
    "${script_dir}/negative-outcomes.sh" snapshot "${outcome_args[@]}" \
        --output "${evidence}/after.json" "${evidence}/metrics-after"/metrics-*.txt \
        || recovery_fail observation 'could not read final negative-outcome counters'
    local status=0
    "${script_dir}/negative-outcomes.sh" compare --before "${evidence}/before.json" \
        --after "${evidence}/after.json" --output "${evidence}/negative-outcomes.json" || status=$?
    ((status <= 1)) || recovery_fail observation 'could not compare negative-outcome counters'
    jq -n --slurpfile score "${evidence}/score.json" --slurpfile audit "${evidence}/audit.json" \
        --slurpfile errors "${evidence}/errors.json" --slurpfile outcomes "${evidence}/negative-outcomes.json" '
        [
            if $score[0].verdict != "pass" then {name: "inferencer-scores"} else empty end,
            if $audit[0].verdict != "pass" then {name: "inferencer-audit"} else empty end,
            if $errors[0].duplicate_records > 0 then {name: "inferencer-error-duplicates"} else empty end,
            if $errors[0].verdict != "pass" then {name: "inferencer-error-records"} else empty end,
            if $outcomes[0].negative_acknowledgements > 0 then {name: "negative-acknowledgements"} else empty end,
            if $outcomes[0].emitter_failures > 0 then {name: "emitter-failures"} else empty end
        ] as $symptoms
        | {scenario: "inferencer-errors", verdict_file: "inferencer-errors/verdict.json",
           verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end), symptoms: $symptoms}
    ' >"${evidence}/verdict.json" || recovery_fail observation 'could not read the inferencer error evidence'
    cp "${evidence}/verdict.json" "${artifact_dir}/results/symptoms.json"
    if [[ "${ready}" == false ]] && jq -e '.verdict == "pass"' "${evidence}/verdict.json" >/dev/null; then
        recovery_fail observation 'could not confirm both input positions within the bound'
    fi
    while IFS= read -r symptom; do
        recovery_finding "${evidence}" "${symptom}; see inferencer-errors/verdict.json"
    done < <(jq -r '.symptoms[].name' "${evidence}/verdict.json")
    recovery_final_boundary
    cp "${evidence}/verdict.json" "${artifact_dir}/results/inferencer-errors-progress.json"
}
