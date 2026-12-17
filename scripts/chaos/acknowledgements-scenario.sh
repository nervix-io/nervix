#!/usr/bin/env bash
# Sourced by run-baseline.sh. Two Kafka sources feed one junction, so Kafka can settle
# their read batches independently. The oversized route meets a remote relay refusal;
# the healthy source must still settle once and emit its row once.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"

acknowledgements_domain=chaos_acknowledgements
acknowledgements_dir="${artifact_dir}/acknowledgements"

# Node 1 sends to the oversized relay and knows the receive bound node 2 announced, so it refuses the
# row before it asks for a grant: its log names the refusal, and no grant refusal is counted.
acknowledgements_refusal_observed() {
    local node_id
    node_id="$(owned_service_container nervix-1)" || return 1
    run_bounded 20 docker logs "${node_id}" >"${acknowledgements_dir}/node-1.log" 2>&1 \
        || return 1
    grep -q "relay=\"chaos_ack_a_oversized\".*one relay row exceeds node 'node-2' receive bounds" \
        "${acknowledgements_dir}/node-1.log"
}

acknowledgements_output_observed() {
    local end
    end="$(topic_end_offset chaos_ack_output)" || return 1
    ((end >= 1))
}

acknowledgements_inputs_observed() {
    capture_all_metrics "${acknowledgements_dir}/metrics" || return 1
    awk '
        /^nervix_messages_total[{]/ && /direction="received"/ &&
        /domain="chaos_acknowledgements"/ && /peer="chaos_ack_input"/ &&
        /target="chaos_ack_split"/ {
            inputs += $2
        }
        END { exit !(inputs >= 2) }
    ' "${acknowledgements_dir}/metrics"/metrics-*.txt
}

acknowledgements_replay_observed() {
    capture_all_metrics "${acknowledgements_dir}/metrics" || return 1
    awk '
        /^nervix_ingestor_read_payloads_total[{]/ &&
        /domain="chaos_acknowledgements"/ && /ingestor="chaos_ack_oversized_source"/ {
            reads += $2
        }
        END { exit !(reads >= 3) }
    ' "${acknowledgements_dir}/metrics"/metrics-*.txt
}

acknowledgements_healthy_ack_observed() {
    capture_all_metrics "${acknowledgements_dir}/metrics" || return 1
    awk '
        /^nervix_ingestor_ack_outcomes_total[{]/ &&
        /domain="chaos_acknowledgements"/ &&
        /ingestor="chaos_ack_healthy_source"/ && /outcome="acknowledged"/ {
            acknowledgements += $2
        }
        END { exit !(acknowledgements >= 1) }
    ' "${acknowledgements_dir}/metrics"/metrics-*.txt
}

run_acknowledgements() {
    mkdir -p "${acknowledgements_dir}"
    recovery_traffic_startup "${acknowledgements_dir}"
    phase 'acknowledgements: install and place the graph'
    failure_category=product
    cli_command "CREATE UNPACED DOMAIN ${acknowledgements_domain};" \
        >"${acknowledgements_dir}/create-domain.txt" 2>&1
    run_cli "${acknowledgements_domain}" "$(<"${script_dir}/fixtures/acknowledgements.plexus")" \
        >"${acknowledgements_dir}/configure-plexus.txt" 2>&1
    run_cli "${acknowledgements_domain}" \
        'RELOCATE INGESTOR chaos_ack_healthy_source, INGESTOR chaos_ack_oversized_source, RELAY chaos_ack_input, JUNCTION chaos_ack_split, RELAY chaos_ack_z_healthy, EMITTER chaos_ack_output ONTO NODE node-1 IGNORE PREFERENCES;' \
        >"${acknowledgements_dir}/relocate-local.txt" 2>&1
    run_cli "${acknowledgements_domain}" \
        'RELOCATE RELAY chaos_ack_a_oversized ONTO NODE node-2 IGNORE PREFERENCES;' \
        >"${acknowledgements_dir}/relocate-remote.txt" 2>&1

    phase 'acknowledgements: write independent source batches before start'
    jq -nc --arg run_id "${run_id}" '
        {event_id: ($run_id + "-oversized"), lane: "oversized", content: ("x" * 4096)}
    ' >"${acknowledgements_dir}/oversized-input.ndjson"
    kcat -b broker:9092 -P -t chaos_ack_oversized_input \
        <"${acknowledgements_dir}/oversized-input.ndjson" \
        >"${acknowledgements_dir}/oversized-producer.stdout" 2>"${acknowledgements_dir}/oversized-producer.stderr"
    jq -nc --arg run_id "${run_id}" '
        {event_id: ($run_id + "-healthy"), lane: "healthy", content: ("h" * 1024)}
    ' >"${acknowledgements_dir}/healthy-input.ndjson"
    kcat -b broker:9092 -P -t chaos_ack_healthy_input \
        <"${acknowledgements_dir}/healthy-input.ndjson" \
        >"${acknowledgements_dir}/healthy-producer.stdout" 2>"${acknowledgements_dir}/healthy-producer.stderr"
    local start_seconds=${SECONDS}
    run_cli "${acknowledgements_domain}" 'START;' \
        >"${acknowledgements_dir}/start.txt" 2>&1
    wait_for 'both source rows at the junction' 70 acknowledgements_inputs_observed \
        || recovery_fail observation 'both source rows did not reach the junction during one collection window'
    if ((SECONDS - start_seconds >= 80)); then
        recovery_fail observation 'both source rows arrived too late to share one collection window'
    fi

    phase 'acknowledgements: observe the refused grant and independent delivery'
    local refusal_observed=true output_observed=true replay_observed=true healthy_ack_observed=true
    wait_for 'the oversized relay grant refusal' 120 acknowledgements_refusal_observed \
        || refusal_observed=false
    wait_for 'source replay after the failed route' 150 acknowledgements_replay_observed \
        || replay_observed=false
    wait_for 'the healthy Kafka source acknowledgement' 210 acknowledgements_healthy_ack_observed \
        || healthy_ack_observed=false
    wait_for 'the healthy row on the Kafka output' 45 acknowledgements_output_observed \
        || output_observed=false
    local output_end=0
    output_end="$(topic_end_offset chaos_ack_output)" || recovery_fail observation 'could not read the output boundary'
    if ((output_end > 0)); then
        kcat -q -b broker:9092 -C -t chaos_ack_output -p 0 -o beginning -c "${output_end}" \
            >"${acknowledgements_dir}/output.ndjson" \
            2>"${acknowledgements_dir}/consumer.stderr"
    else
        : >"${acknowledgements_dir}/output.ndjson"
    fi
    jq -n --arg run_id "${run_id}" --argjson refusal "${refusal_observed}" \
        --argjson replay "${replay_observed}" \
        --argjson healthy_ack "${healthy_ack_observed}" \
        --argjson observed "${output_observed}" --slurpfile output "${acknowledgements_dir}/output.ndjson" '
        [
            if $refusal then empty else {name: "oversized-grant-not-refused"} end,
            if $replay then empty else {name: "source-replay-not-observed"} end,
            if $healthy_ack then empty else {name: "healthy-source-unacknowledged"} end,
            if $observed and ($output | length == 1)
                and $output[0].event_id == ($run_id + "-healthy")
                and $output[0].lane == "healthy"
                then empty else {name: "healthy-row-wrong-count"} end
        ] as $symptoms
        | {scenario: "acknowledgements", verdict_file: "acknowledgements/verdict.json",
           verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
           symptoms: $symptoms}
    ' >"${acknowledgements_dir}/verdict.json"
    cp "${acknowledgements_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    while IFS= read -r symptom; do
        recovery_finding "${acknowledgements_dir}" "${symptom}; see acknowledgements/verdict.json"
    done < <(jq -r '.symptoms[].name' "${acknowledgements_dir}/verdict.json")
    recovery_final_boundary
    cp "${acknowledgements_dir}/verdict.json" \
        "${artifact_dir}/results/acknowledgements-progress.json"
}
