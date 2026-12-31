#!/usr/bin/env bash
# Sourced after endpoints-scenario.sh. Drives the maintained Python binding against a CLIENT
# PRODUCER INGESTOR with RATE LIMIT 4 PER 1s BURST 4 PAUSE across an owner stop, a planned move
# and an owner crash. Verdict: every sent row is delivered, exactly once through planned
# operations, and repeated only where the application resent an outcome_unknown batch after crash.

# shellcheck source=utc-time.sh
source "${script_dir}/utc-time.sh"

binding_pause_domain=chaos_binding_rate_pause

binding_pause_placement() {
    endpoints_placement "${binding_pause_domain}" "$1" "$2" \
        'INGESTOR chaos_rate_pause_in' 'RELAY chaos_rate_pause_records' 'EMITTER chaos_rate_pause_out'
}

binding_pause_placed_on() {
    local owner="$1"
    local output="$2"
    binding_pause_placement "${node_hosts[0]}" "${output}" || return 1
    jq -e --arg owner "${owner}" 'all(.[]; .owner == $owner)' "${output}.json" >/dev/null
}

binding_pause_moved_off() {
    local output="${binding_pause_case_dir}/placement-during"
    binding_pause_placement "${binding_pause_survivor}" "${output}" || return 1
    jq -e --arg away "${binding_pause_target_node}" \
        'all(.[]; (.owner | test("^node-[0-9]+$")) and .owner != $away)' "${output}.json" >/dev/null
}

binding_pause_owner() {
    local host="$1"
    local output="$2"
    binding_pause_placement "${host}" "${output}" || return 1
    jq -r '.[0].owner' "${output}.json"
}

binding_pause_set_phase() {
    local limit="$1"
    local phase_name="$2"
    printf '%s %s\n' "${limit}" "${phase_name}" >"${binding_pause_case_dir}/control/phase-limit.next"
    mv "${binding_pause_case_dir}/control/phase-limit.next" "${binding_pause_case_dir}/control/phase-limit"
}

binding_pause_release() {
    rm -f "${binding_pause_case_dir}/control/phase-limit"
}

binding_pause_completed_batch() {
    local target_batch="$1"
    endpoints_read_ledger endpoint-binding-rate-limit-pause \
        "${binding_pause_case_dir}/binding-rate-limit-pause.ndjson" || return 1
    jq -e -s --argjson batch "${target_batch}" \
        'any(.[]; .kind == "batch_outcome" and .batch == $batch and .result == "completed")' \
        "${binding_pause_case_dir}/binding-rate-limit-pause.ndjson" >/dev/null
}

binding_pause_failover() {
    wait_for "paused producer work off ${binding_pause_target_node}" 120 binding_pause_moved_off \
        || recovery_finding "${binding_pause_case_dir}" \
            "paused producer work stayed on ${binding_pause_target_node} during its fault"
}

binding_pause_before_owner_stop() {
    binding_pause_set_phase 6 owner-stop
}

binding_pause_before_owner_crash() {
    binding_pause_set_phase 14 owner-crash
}

run_binding_rate_limit_pause() {
    local case_dir="${artifact_dir}/endpoints"
    mkdir -p "${case_dir}/control"
    binding_pause_case_dir="${case_dir}"
    recovery_traffic_startup "${case_dir}"

    failure_category=product
    phase 'binding rate limit pause: install domain and place on a follower'
    cli_command "CREATE UNPACED DOMAIN ${binding_pause_domain};" \
        >"${case_dir}/create-domain.txt" 2>&1
    cp "${script_dir}/fixtures/binding-rate-limit-pause.plexus" \
        "${artifact_dir}/fixtures/binding-rate-limit-pause.plexus"
    run_cli "${binding_pause_domain}" "$(<"${artifact_dir}/fixtures/binding-rate-limit-pause.plexus")" \
        >"${case_dir}/configure-plexus.txt" 2>&1
    run_cli "${binding_pause_domain}" 'START;' >"${case_dir}/start-domain.txt" 2>&1

    wait_for 'settled cluster before paused producer placement' 120 cluster_settled "${case_dir}"
    local leader
    leader="$(<"${case_dir}/leader.txt")"
    local owner="node-3"
    local other="node-2"
    local node
    for node in node-3 node-2 node-1; do
        if [[ "${node}" != "${leader}" ]]; then
            owner="${node}"
            break
        fi
    done
    for node in node-2 node-3 node-1; do
        if [[ "${node}" != "${owner}" && "${node}" != "${leader}" ]]; then
            other="${node}"
            break
        fi
    done
    local serving_host="nervix-${leader##*-}"

    endpoints_cli "${binding_pause_domain}" \
        "RELOCATE INGESTOR chaos_rate_pause_in, RELAY chaos_rate_pause_records, EMITTER chaos_rate_pause_out ONTO NODE ${owner} IGNORE PREFERENCES;" \
        >"${case_dir}/relocate-initial.txt" 2>&1
    wait_for "paused producer work on ${owner}" 120 binding_pause_placed_on "${owner}" \
        "${case_dir}/placement-initial"

    jq -nc --arg run_id "${run_id}" --argjson count 128 --arg kind binding-rate-limit-pause \
        -f "${script_dir}/fixtures/generate-endpoints.jq" \
        >"${case_dir}/binding-rate-limit-pause-input.ndjson"
    binding_pause_set_phase 2 pre-fault

    local seeds=()
    local host
    for host in "${node_hosts[@]}"; do
        seeds+=("http://${host}:47391")
    done
    local seed_list
    seed_list="$(IFS=,; printf '%s' "${seeds[*]}")"
    CHAOS_BINDING_URI="http://${serving_host}:47391" CHAOS_BINDING_SEEDS="${seed_list}" \
        compose up --detach --no-deps endpoint-binding-rate-limit-pause
    wait_for 'paused binding client finished pre-fault batches' 180 binding_pause_completed_batch 2 \
        || endpoints_fail product 'paused binding client did not finish pre-fault batches'

    # Phase 1: owner stop
    phase "binding rate limit pause: owner stop on ${owner}"
    local owner_host="nervix-${owner##*-}"
    binding_pause_target_node="${owner}"
    binding_pause_survivor="${serving_host}"
    node_fault_stop "${case_dir}" "${owner_host}" "${outage_seconds}" \
        binding_pause_before_owner_stop binding_pause_failover
    wait_for 'settled cluster after owner stop' 180 cluster_settled "${case_dir}" \
        || recovery_finding "${case_dir}" 'cluster did not settle after owner stop'
    wait_for 'paused binding client finished owner-stop batches' 180 binding_pause_completed_batch 6 \
        || endpoints_fail product 'paused binding client did not finish owner-stop batches'

    # Phase 2: planned move via RELOCATE
    local current_owner
    current_owner="$(binding_pause_owner "${serving_host}" "${case_dir}/placement-before-move")"
    local move_target="${other}"
    if [[ "${current_owner}" == "${move_target}" ]]; then
        move_target="${owner}"
    fi
    phase "binding rate limit pause: planned move from ${current_owner} to ${move_target}"
    binding_pause_set_phase 10 planned-move
    endpoints_cli "${binding_pause_domain}" \
        "RELOCATE INGESTOR chaos_rate_pause_in, RELAY chaos_rate_pause_records, EMITTER chaos_rate_pause_out ONTO NODE ${move_target} IGNORE PREFERENCES;" \
        >"${case_dir}/relocate-planned.txt" 2>&1
    wait_for "paused producer work moved to ${move_target}" 120 binding_pause_placed_on "${move_target}" \
        "${case_dir}/placement-after-move"
    wait_for 'paused binding client finished planned-move batches' 180 binding_pause_completed_batch 10 \
        || endpoints_fail product 'paused binding client did not finish planned-move batches'

    # Phase 3: owner crash
    local crash_owner="${move_target}"
    local crash_host="nervix-${crash_owner##*-}"
    phase "binding rate limit pause: owner crash on ${crash_owner}"
    binding_pause_target_node="${crash_owner}"
    binding_pause_survivor="${serving_host}"
    if [[ "${crash_host}" == "${serving_host}" ]]; then
        for host in "${node_hosts[@]}"; do
            if [[ "${host}" != "${crash_host}" ]]; then
                binding_pause_survivor="${host}"
                break
            fi
        done
    fi
    node_fault_kill "${case_dir}" "${crash_host}" "${outage_seconds}" \
        binding_pause_before_owner_crash binding_pause_failover
    wait_for 'settled cluster after owner crash' 180 cluster_settled "${case_dir}" \
        || recovery_finding "${case_dir}" 'cluster did not settle after owner crash'
    node_fault_check_events "${case_dir}"
    check_support_containers

    # Phase 4: release tail and judge evidence
    phase 'binding rate limit pause: post-recovery tail and verdict'
    binding_pause_release
    wait_for 'paused binding client finished all batches' 300 \
        endpoints_client_exited endpoint-binding-rate-limit-pause \
        || endpoints_fail product 'paused binding client did not finish after owner crash'
    endpoints_read_ledger endpoint-binding-rate-limit-pause \
        "${case_dir}/binding-rate-limit-pause.ndjson" \
        || endpoints_fail controller 'paused binding client ledger could not be read'
    local container_id
    container_id="$(endpoints_client_container endpoint-binding-rate-limit-pause)"
    run_bounded 20 docker logs "${container_id}" 1>/dev/null 2>"${case_dir}/binding-rate-limit-pause.stderr"

    capture_all_metrics "${case_dir}/metrics"
    local returned_total
    returned_total="$(metric_series_total "${case_dir}/metrics" nervix_ingestor_rate_limit_returned_total \
        "domain=\"${binding_pause_domain}\"" 'ingestor="chaos_rate_pause_in"')"
    local status=0
    run_bounded 30 python3 "${script_dir}/binding_rate_limit_pause_evidence.py" \
        --input "${case_dir}/binding-rate-limit-pause-input.ndjson" \
        --ledger "${case_dir}/binding-rate-limit-pause.ndjson" \
        --result "${case_dir}/verdict-binding-rate-limit-pause.json" \
        >"${case_dir}/verdict-binding-rate-limit-pause.txt" 2>&1 || status=$?
    if ((status == 1)); then
        recovery_finding "${case_dir}" \
            "binding-rate-limit-pause: $(jq -r '.failures | join("; ")' "${case_dir}/verdict-binding-rate-limit-pause.json")"
    elif ((status != 0)); then
        endpoints_fail controller 'paused binding verifier could not judge its evidence'
    fi
    if [[ "${returned_total}" == absent ]] || (( ${returned_total%.*} <= 0 )); then
        recovery_finding "${case_dir}" \
            "binding-rate-limit-pause: expected nervix_ingestor_rate_limit_returned_total > 0, got ${returned_total}"
    fi
    recovery_final_boundary
    jq -n --arg owner "${owner}" --arg move_target "${move_target}" --arg returned "${returned_total}" \
        --slurpfile verdict "${case_dir}/verdict-binding-rate-limit-pause.json" \
        '{domain: "chaos_binding_rate_pause", initial_owner: $owner, moved_owner: $move_target,
          returned_total: $returned, verdict: $verdict[0]}' \
        >"${artifact_dir}/results/binding-rate-limit-pause-progress.json"
}
