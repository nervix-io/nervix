#!/usr/bin/env bash
# Sourced by run-baseline.sh. Owns the wasm-state-delete scenario: a WASM guest with two branches
# (target and sibling) under steady load from a MODE NO ACK source and a MODE ACK source, with
# part of target's input parked on REQUIRED WAIT while the operator empties target's state several
# times.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"

wasm_delete_domain=chaos_wasm_delete
wasm_delete_profiles_topic=chaos_wasm_delete_profiles
wasm_delete_output_topic=chaos_wasm_delete_counted
wasm_delete_sources=(no_ack ack)
wasm_delete_settle_bound=120
wasm_delete_quiet_seconds=5
wasm_delete_produced=0

wasm_delete_fail() {
    recovery_fail "$@"
}

wasm_delete_cli() {
    run_cli "${wasm_delete_domain}" "$1"
}

wasm_delete_input_topic() {
    printf 'chaos_wasm_delete_%s_input\n' "$1"
}

wasm_delete_load_name() {
    printf 'wasm-state-delete-%s\n' "$1"
}

wasm_delete_publish_profiles() {
    local case_dir="$1"
    local label="$2"
    shift 2
    local file="${artifact_dir}/fixtures/wasm-state-delete-profiles-${label}.ndjson"
    : >"${file}"
    local branch
    for branch in "$@"; do
        jq -nc --arg branch "${branch}" --arg tier "active-${label}" \
            '{branch_name: $branch, tier: $tier}' >>"${file}"
    done
    burst_load_produce wasm-state-delete-profiles "${wasm_delete_profiles_topic}" "${file}" \
        >"${case_dir}/profiles-${label}.log" 2>&1 \
        || wasm_delete_fail controller "could not produce profiles (${label})"
}

wasm_delete_profile_present() {
    local branch="$1"
    local file="$2"
    wasm_delete_cli "SHOW RELAY wasm_delete_profiles MATERIALIZED STATE record WHERE branch.branch_name = '${branch}' FORMAT JSON;" \
        >"${file}" 2>&1 || return 1
    jq -e '.outcome == "table" and (.rows // 0) >= 1' "${file}" >/dev/null 2>&1
}

wasm_delete_install() {
    local case_dir="$1"
    phase 'wasm state delete: install graph'
    failure_category=product
    cli_command "CREATE UNPACED DOMAIN ${wasm_delete_domain};" >"${case_dir}/create-domain.txt" 2>&1
    wasm_delete_cli 'CREATE RESOURCE chaos_counter_guest;' >"${case_dir}/create-resource.txt" 2>&1
    recovery_upload_resource "${case_dir}" "${wasm_delete_domain}" chaos_counter_guest \
        wasm processors/branch-counter.wat 1
    cp "${script_dir}/fixtures/wasm-state-delete.plexus" \
        "${artifact_dir}/fixtures/wasm-state-delete.plexus"
    wasm_delete_cli "$(<"${artifact_dir}/fixtures/wasm-state-delete.plexus")" \
        >"${case_dir}/configure-plexus.txt" 2>&1 \
        || wasm_delete_fail product 'wasm-state-delete graph could not be installed; see wasm-state-delete/configure-plexus.txt'
    wasm_delete_cli 'START;' >"${case_dir}/start.txt" 2>&1
    wasm_delete_publish_profiles "${case_dir}" initial target sibling
    wait_for 'target profile materialized' 60 wasm_delete_profile_present target "${case_dir}/profile-target-initial.txt" \
        || wasm_delete_fail product 'target profile did not materialize'
    wait_for 'sibling profile materialized' 60 wasm_delete_profile_present sibling "${case_dir}/profile-sibling-initial.txt" \
        || wasm_delete_fail product 'sibling profile did not materialize'
}

wasm_delete_negative_snapshot() {
    local case_dir="$1"
    local label="$2"
    capture_all_metrics "${case_dir}/metrics-${label}" \
        || wasm_delete_fail observation "could not capture node metrics ${label}"
    "${script_dir}/negative-outcomes.sh" snapshot --domain "${wasm_delete_domain}" \
        --ingestor wasm_delete_no_ack --ingestor wasm_delete_ack \
        --emitter wasm_delete_out \
        --output "${case_dir}/negative-outcomes-${label}.json" \
        "${case_dir}/metrics-${label}"/metrics-*.txt \
        || wasm_delete_fail observation "could not read negative-outcome counters ${label}"
}

wasm_delete_produce_source_burst() {
    local source="$1"
    local label="$2"
    local first="$3"
    local count="$4"
    local arrival="${5:-at-once}"
    local file="${artifact_dir}/fixtures/wasm-state-delete-${source}-${label}.ndjson"
    jq -nc --arg run_id "${run_id}" --arg source "${source}" \
        --argjson first "${first}" --argjson count "${count}" \
        -f "${script_dir}/fixtures/generate-wasm-state-delete.jq" >"${file}"
    burst_load_produce "$(wasm_delete_load_name "${source}")" \
        "$(wasm_delete_input_topic "${source}")" "${file}" "${arrival}" \
        || wasm_delete_fail controller "could not produce ${label} to ${source}"
}

wasm_delete_produce_burst() {
    local label="$1"
    local first="$2"
    local count="$3"
    local arrival="${4:-at-once}"
    local source
    for source in "${wasm_delete_sources[@]}"; do
        wasm_delete_produce_source_burst "${source}" "${label}" "${first}" "${count}" "${arrival}"
    done
    wasm_delete_produced=$((wasm_delete_produced + count * 2))
}

wasm_delete_settled_at() {
    local expected_output="$1"
    local output_end
    output_end="$(topic_end_offset "${wasm_delete_output_topic}")" || return 1
    ((output_end >= expected_output))
}

wasm_delete_clear_target() {
    local case_dir="$1"
    local round="$2"
    wasm_delete_cli "DELETE WASM PROCESSOR wasm_delete_counter STATE counters WHERE branch.branch_name = 'target';" \
        >"${case_dir}/clear-${round}.txt" 2>&1 \
        || wasm_delete_fail product "clear round ${round} was refused; see wasm-state-delete/clear-${round}.txt"
}

wasm_delete_read_output() {
    local case_dir="$1"
    local end="$2"
    kcat -q -b broker:9092 -C -t "${wasm_delete_output_topic}" -p 0 -o beginning -c "${end}" \
        -f '%T %s\n' >"${case_dir}/output.log" 2>"${case_dir}/output.stderr" || return 1
    [[ "$(wc -l <"${case_dir}/output.log")" -eq "${end}" ]] || return 1
    jq -Rc 'capture("^(?<published_ms>[0-9]+) (?<record>.*)$")
        | {published_ms: (.published_ms | tonumber)} + (.record | fromjson)' \
        "${case_dir}/output.log" >"${case_dir}/counted.ndjson" || return 1
    jq -c 'del(.published_ms, .branch_count)' "${case_dir}/counted.ndjson" >"${case_dir}/delivered.ndjson"
}

wasm_delete_verify() {
    local case_dir="$1"
    phase 'wasm state delete: verdict'
    failure_category=observation
    local source
    local ledgers=()
    : >"${case_dir}/accepted.ndjson"
    for source in "${wasm_delete_sources[@]}"; do
        burst_load_accepted "$(wasm_delete_load_name "${source}")" "$(wasm_delete_input_topic "${source}")" \
            "${case_dir}/accepted-${source}.ndjson" \
            || wasm_delete_fail observation "could not read accepted ledger of ${source}"
        cat "${case_dir}/accepted-${source}.ndjson" >>"${case_dir}/accepted.ndjson"
        ledgers+=(--source "${source//_/-}=${case_dir}/accepted-${source}.ndjson")
    done
    local end
    end="$(topic_end_offset "${wasm_delete_output_topic}")" \
        || wasm_delete_fail observation 'could not read output boundary'
    ((end > 0)) || wasm_delete_fail product 'the output holds no record'
    wasm_delete_read_output "${case_dir}" "${end}" \
        || wasm_delete_fail observation "the output ledger does not hold its ${end} records"
    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${case_dir}/delivered.ndjson" \
        --result "${case_dir}/delivery.json" "${ledgers[@]}" \
        --negative-outcomes "${case_dir}/negative-outcomes-before.json" \
        "${case_dir}/negative-outcomes-after.json" >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || wasm_delete_fail observation 'the delivery ledger could not be verified'
    jq -n --slurpfile delivery "${case_dir}/delivery.json" \
        --slurpfile accepted "${case_dir}/accepted.ndjson" \
        --slurpfile counted "${case_dir}/counted.ndjson" \
        -f "${script_dir}/verify-wasm-state-delete.jq" >"${case_dir}/verdict.json" \
        || wasm_delete_fail observation 'could not judge the wasm-state-delete evidence'
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    local symptom
    while IFS= read -r symptom; do
        recovery_finding "${case_dir}" "${symptom}; see wasm-state-delete/verdict.json"
    done < <(jq -r '.symptoms[] | .name + (if .branch then " in branch \(.branch)" else "" end)' \
        "${case_dir}/verdict.json")
}

run_wasm_state_delete() {
    local case_dir="${artifact_dir}/wasm-state-delete"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"

    wasm_delete_install "${case_dir}"
    wasm_delete_negative_snapshot "${case_dir}" before

    phase 'wasm state delete: warmup'
    wasm_delete_produce_burst warmup 0 4
    wait_for 'warmup records delivered' "${wasm_delete_settle_bound}" \
        wasm_delete_settled_at 16 \
        || wasm_delete_fail product 'warmup records did not settle'

    phase 'wasm state delete: park target on REQUIRED WAIT and clear while parked'
    wasm_delete_cli "DELETE RELAY wasm_delete_profiles MATERIALIZED STATE record WHERE branch.branch_name = 'target';" \
        >"${case_dir}/delete-profile.txt" 2>&1 \
        || wasm_delete_fail product 'could not delete target profile'
    wasm_delete_produce_burst parked 4 4
    # Wait until sibling's 8 new records (4 no_ack + 4 ack) pass through; target's 8 records are now parked on REQUIRED WAIT.
    wait_for 'sibling records delivered while target is parked' "${wasm_delete_settle_bound}" \
        wasm_delete_settled_at 24 \
        || wasm_delete_fail product 'sibling records did not settle while target was parked'
    wasm_delete_clear_target "${case_dir}" 1

    phase 'wasm state delete: restore target profile and clear under steady load'
    wasm_delete_publish_profiles "${case_dir}" restored target
    wait_for 'target profile restored' 60 wasm_delete_profile_present target "${case_dir}/profile-target-restored.txt" \
        || wasm_delete_fail product 'target profile did not materialize again'

    # Steady load on both sources while emptying target's state two more times.
    wasm_delete_produce_source_burst no_ack load1 8 16 one-by-one &
    local load1_no_ack_pid=$!
    wasm_delete_produce_source_burst ack load1 8 16 one-by-one &
    local load1_ack_pid=$!
    wasm_delete_produced=$((wasm_delete_produced + 16 * 2))
    sleep 2
    wasm_delete_clear_target "${case_dir}" 2
    wait "${load1_no_ack_pid}" || wasm_delete_fail controller 'load1 no_ack producer failed'
    wait "${load1_ack_pid}" || wasm_delete_fail controller 'load1 ack producer failed'

    wasm_delete_produce_source_burst no_ack load2 24 16 one-by-one &
    local load2_no_ack_pid=$!
    wasm_delete_produce_source_burst ack load2 24 16 one-by-one &
    local load2_ack_pid=$!
    wasm_delete_produced=$((wasm_delete_produced + 16 * 2))
    sleep 2
    wasm_delete_clear_target "${case_dir}" 3
    wait "${load2_no_ack_pid}" || wasm_delete_fail controller 'load2 no_ack producer failed'
    wait "${load2_ack_pid}" || wasm_delete_fail controller 'load2 ack producer failed'

    wasm_delete_produce_burst tail 40 4
    local expected_total=$((wasm_delete_produced * 2))
    wait_for 'final output settled' "${wasm_delete_settle_bound}" \
        wasm_delete_settled_at "${expected_total}" || true
    sleep "${wasm_delete_quiet_seconds}"
    wasm_delete_negative_snapshot "${case_dir}" after

    wasm_delete_verify "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/wasm-state-delete-progress.json"
}
