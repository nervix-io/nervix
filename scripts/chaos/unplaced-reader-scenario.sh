#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# unplaced-reader scenario: records arrive from both an acknowledged Kafka source and a source
# without acknowledgements while no server may run the relay's emitter (the remaining nodes are
# cordoned and the emitter's node stops). Once a node is uncordoned and takes the emitter over,
# every accepted record must arrive exactly once, with no silent acknowledgement or data loss.
#
# The domain chaos_unplaced installs fixtures/unplaced-reader.plexus:
#
#   warmup    10 records per source confirm end-to-end delivery across nodes
#   unplace   cordon the leader and survivor, then stop the emitter's node until owner=-
#   paused    50 records per source arrive while published has owner=-
#   restore   uncordon the leader until published runs on it, then send 10 more records per source
#   rejoin    restart the stopped node and uncordon the survivor so the baseline cluster finishes clean
#
# The verdict is strict (verify-unplaced-reader.jq over verify-strict-delivery.sh): every warmup,
# paused and post-restore record from both sources arrives exactly once with zero negative outcomes.
# On an image without the fix, the relay owner treats the empty consumer list as success, drops all
# 100 records sent while published is unplaced, and fails with missing-records.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"

unplaced_reader_domain=chaos_unplaced
unplaced_reader_ack_topic=chaos_unplaced_ack_input
unplaced_reader_no_ack_topic=chaos_unplaced_no_ack_input
unplaced_reader_output_topic=chaos_unplaced_output
unplaced_reader_warmup_per_source=10
unplaced_reader_paused_per_source=50
unplaced_reader_after_per_source=10
unplaced_reader_total_expected=$(((unplaced_reader_warmup_per_source + unplaced_reader_paused_per_source + unplaced_reader_after_per_source) * 2))
unplaced_reader_unplace_bound=90
unplaced_reader_restore_bound=90
unplaced_reader_settle_bound=45
unplaced_reader_leader=''
unplaced_reader_owner=''
unplaced_reader_survivor=''

unplaced_reader_fail() {
    recovery_fail "$@"
}

unplaced_reader_cli() {
    run_cli "${unplaced_reader_domain}" "$1"
}

unplaced_reader_choose_nodes() {
    local case_dir="$1"
    cli_command 'SHOW CLUSTER STATUS;' >"${case_dir}/cluster-status.txt" 2>&1 \
        || unplaced_reader_fail observation 'the cluster status could not be read'
    unplaced_reader_leader="$(status_value "${case_dir}/cluster-status.txt" raft.current_leader)"
    local others=()
    local node
    for node in node-1 node-2 node-3; do
        [[ "${node}" == "${unplaced_reader_leader}" ]] || others+=("${node}")
    done
    ((${#others[@]} == 2)) \
        || unplaced_reader_fail observation "the cluster reports '${unplaced_reader_leader}' as its leader"
    unplaced_reader_owner="${others[0]}"
    unplaced_reader_survivor="${others[1]}"
    jq -n --arg leader "${unplaced_reader_leader}" \
        --arg owner "${unplaced_reader_owner}" \
        --arg survivor "${unplaced_reader_survivor}" \
        '{leader: $leader, owner: $owner, survivor: $survivor}' >"${case_dir}/nodes.json"
}

unplaced_reader_place() {
    local case_dir="$1"
    local step="$2"
    local node="$3"
    local nodes="$4"
    unplaced_reader_cli "RELOCATE ${nodes} ONTO NODE ${node} IGNORE PREFERENCES;" \
        >"${case_dir}/${step}.txt" 2>&1 \
        || unplaced_reader_fail product "the RELOCATE of ${nodes} was refused; see unplaced-reader/${step}.txt"
}

unplaced_reader_produce_phase() {
    local case_dir="$1"
    local phase_name="$2"
    local offset="$3"
    local count="$4"
    local source_name topic fixture
    for source_name in ack no-ack; do
        if [[ "${source_name}" == ack ]]; then
            topic="${unplaced_reader_ack_topic}"
        else
            topic="${unplaced_reader_no_ack_topic}"
        fi
        fixture="${artifact_dir}/fixtures/unplaced-reader-${phase_name}-${source_name}.ndjson"
        jq -nc --arg run_id "${run_id}" --arg source "${source_name}" --arg phase "${phase_name}" \
            --argjson offset "${offset}" --argjson count "${count}" \
            -f "${script_dir}/fixtures/generate-unplaced-reader.jq" >"${fixture}"
        burst_load_produce "unplaced-${source_name}" "${topic}" "${fixture}" batch \
            >"${case_dir}/produce-${phase_name}-${source_name}.txt" 2>&1 \
            || unplaced_reader_fail observation "could not produce ${phase_name}/${source_name}; see unplaced-reader/produce-${phase_name}-${source_name}.txt"
    done
}

unplaced_reader_status_matches() {
    local out_file="$1"
    local pattern="$2"
    cli_command 'SHOW CLUSTER STATUS;' >"${out_file}" 2>&1 || return 1
    grep -Fq -- "${pattern}" "${out_file}"
}

unplaced_reader_output_at_least() {
    local target="$1"
    local end
    end="$(topic_end_offset "${unplaced_reader_output_topic}")" || return 1
    ((end >= target))
}

unplaced_reader_settled_ends=()
unplaced_reader_settled() {
    local case_dir="$1"
    local expected="$2"
    local end
    end="$(topic_end_offset "${unplaced_reader_output_topic}")" || return 1
    jq -nc --argjson at_ms "$(epoch_ms)" --argjson delivered "${end}" --argjson expected "${expected}" \
        '{at_ms: $at_ms, delivered: $delivered, expected: $expected}' >>"${case_dir}/settle.ndjson"
    unplaced_reader_settled_ends+=("${end}")
    local count="${#unplaced_reader_settled_ends[@]}"
    if ((end >= expected && count >= 3)) \
        && ((unplaced_reader_settled_ends[count - 1] == unplaced_reader_settled_ends[count - 2])) \
        && ((unplaced_reader_settled_ends[count - 1] == unplaced_reader_settled_ends[count - 3])); then
        return 0
    fi
    sleep 1
    return 1
}

unplaced_reader_negative_snapshot() {
    local case_dir="$1"
    local label="$2"
    capture_all_metrics "${case_dir}/metrics-${label}" \
        || unplaced_reader_fail observation "could not capture the node metrics ${label}"
    "${script_dir}/negative-outcomes.sh" snapshot --domain "${unplaced_reader_domain}" \
        --ingestor unplaced_ack --ingestor unplaced_no_ack --emitter published \
        --output "${case_dir}/negative-outcomes-${label}.json" \
        "${case_dir}/metrics-${label}"/metrics-*.txt \
        || unplaced_reader_fail observation "could not read the negative-outcome counters ${label}"
}

unplaced_reader_verify() {
    local case_dir="$1"
    phase 'unplaced reader: verdict'
    failure_category=observation
    burst_load_accepted unplaced-ack "${unplaced_reader_ack_topic}" "${case_dir}/accepted-ack.ndjson" \
        || unplaced_reader_fail observation 'the acknowledged accepted-input ledger could not be read'
    burst_load_accepted unplaced-no-ack "${unplaced_reader_no_ack_topic}" "${case_dir}/accepted-no-ack.ndjson" \
        || unplaced_reader_fail observation 'the unacknowledged accepted-input ledger could not be read'
    local end
    end="$(topic_end_offset "${unplaced_reader_output_topic}")" \
        || unplaced_reader_fail observation 'the output topic boundary could not be read'
    if ((end > 0)); then
        kcat -q -b broker:9092 -C -t "${unplaced_reader_output_topic}" -p 0 -o beginning -c "${end}" \
            >"${case_dir}/delivered.ndjson" 2>"${case_dir}/delivered.stderr" \
            || unplaced_reader_fail observation 'the output ledger could not be read'
    else
        : >"${case_dir}/delivered.ndjson"
    fi
    [[ "$(wc -l <"${case_dir}/delivered.ndjson")" -eq "${end}" ]] \
        || unplaced_reader_fail observation "the output ledger does not hold its ${end} records"
    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${case_dir}/delivered.ndjson" \
        --result "${case_dir}/delivery.json" \
        --source "ack=${case_dir}/accepted-ack.ndjson" \
        --source "no-ack=${case_dir}/accepted-no-ack.ndjson" \
        --negative-outcomes "${case_dir}/negative-outcomes-before.json" "${case_dir}/negative-outcomes-after.json" \
        >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || unplaced_reader_fail observation 'the strict delivery ledger could not be verified'
    jq -n --slurpfile delivery "${case_dir}/delivery.json" \
        -f "${script_dir}/verify-unplaced-reader.jq" >"${case_dir}/verdict.json" \
        || unplaced_reader_fail observation 'could not judge the unplaced-reader evidence'
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    local symptom
    while IFS= read -r symptom; do
        recovery_finding "${case_dir}" "${symptom}; see unplaced-reader/verdict.json"
    done < <(jq -r '.symptoms[]
        | (.count // ([.sources[]?.count] | add)) as $count
        | .name + (if $count then " (\($count))" else "" end)' "${case_dir}/verdict.json")
}

run_unplaced_reader() {
    local case_dir="${artifact_dir}/unplaced-reader"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"

    phase 'unplaced reader: install and place the graph'
    failure_category=product
    unplaced_reader_choose_nodes "${case_dir}"
    cli_command "CREATE UNPACED DOMAIN ${unplaced_reader_domain};" >"${case_dir}/create-domain.txt" 2>&1
    cp "${script_dir}/fixtures/unplaced-reader.plexus" "${artifact_dir}/fixtures/unplaced-reader.plexus"
    unplaced_reader_cli "$(<"${script_dir}/fixtures/unplaced-reader.plexus")" \
        >"${case_dir}/configure-plexus.txt" 2>&1
    unplaced_reader_place "${case_dir}" place-leader "${unplaced_reader_leader}" \
        'INGESTOR unplaced_ack, INGESTOR unplaced_no_ack, RELAY events'
    unplaced_reader_place "${case_dir}" place-owner "${unplaced_reader_owner}" 'EMITTER published'
    unplaced_reader_cli 'START;' >"${case_dir}/start.txt" 2>&1
    unplaced_reader_negative_snapshot "${case_dir}" before

    phase 'unplaced reader: warmup delivery'
    unplaced_reader_produce_phase "${case_dir}" warmup 0 "${unplaced_reader_warmup_per_source}"
    local warmup_expected=$((unplaced_reader_warmup_per_source * 2))
    wait_for "warmup delivery (${warmup_expected} records)" 60 \
        unplaced_reader_output_at_least "${warmup_expected}" \
        || unplaced_reader_fail product 'warmup records did not reach the output topic'

    phase 'unplaced reader: cordon survivors and stop emitter owner'
    cli_command "CORDON NODE ${unplaced_reader_leader};" >"${case_dir}/cordon-leader.txt" 2>&1 \
        || unplaced_reader_fail product 'could not cordon the leader node; see unplaced-reader/cordon-leader.txt'
    cli_command "CORDON NODE ${unplaced_reader_survivor};" >"${case_dir}/cordon-survivor.txt" 2>&1 \
        || unplaced_reader_fail product 'could not cordon the survivor node; see unplaced-reader/cordon-survivor.txt'
    local owner_service="nervix-${unplaced_reader_owner#node-}"
    local owner_id
    owner_id="$(compose ps -q "${owner_service}")"
    [[ -n "${owner_id}" ]] || unplaced_reader_fail injection "could not resolve container for ${unplaced_reader_owner} (${owner_service})"
    run_bounded 60 docker stop -t 30 "${owner_id}" >"${case_dir}/stop-owner.txt" 2>&1 \
        || unplaced_reader_fail injection "could not stop ${unplaced_reader_owner}; see unplaced-reader/stop-owner.txt"
    recovery_node_stopped "${owner_id}"
    wait_for "emitter published unplaced (owner=-)" "${unplaced_reader_unplace_bound}" \
        unplaced_reader_status_matches "${case_dir}/status-unplaced.txt" \
        "- domain=${unplaced_reader_domain} kind=emitter name=published owner=- replicas=-" \
        || unplaced_reader_fail injection 'emitter published did not become unplaced; see unplaced-reader/status-unplaced.txt'

    phase 'unplaced reader: produce while emitter is unplaced'
    unplaced_reader_produce_phase "${case_dir}" paused \
        "${unplaced_reader_warmup_per_source}" "${unplaced_reader_paused_per_source}"
    sleep 5
    unplaced_reader_status_matches "${case_dir}/status-still-unplaced.txt" \
        "- domain=${unplaced_reader_domain} kind=emitter name=published owner=- replicas=-" \
        || unplaced_reader_fail injection 'emitter published did not remain unplaced during paused load'
    local end_while_unplaced
    end_while_unplaced="$(topic_end_offset "${unplaced_reader_output_topic}")" \
        || unplaced_reader_fail observation 'could not read output offset while emitter was unplaced'
    jq -nc --argjson offset "${end_while_unplaced}" --argjson warmup "${warmup_expected}" \
        '{offset_while_unplaced: $offset, warmup_expected: $warmup}' >"${case_dir}/while-unplaced.json"

    phase 'unplaced reader: uncordon leader and deliver paused records'
    cli_command "UNCORDON NODE ${unplaced_reader_leader};" >"${case_dir}/uncordon-leader.txt" 2>&1 \
        || unplaced_reader_fail product 'could not uncordon the leader; see unplaced-reader/uncordon-leader.txt'
    wait_for "emitter published placed on ${unplaced_reader_leader}" "${unplaced_reader_restore_bound}" \
        unplaced_reader_status_matches "${case_dir}/status-restored.txt" \
        "- domain=${unplaced_reader_domain} kind=emitter name=published owner=${unplaced_reader_leader}" \
        || unplaced_reader_fail product "emitter published did not move onto ${unplaced_reader_leader}; see unplaced-reader/status-restored.txt"
    unplaced_reader_produce_phase "${case_dir}" after \
        $((unplaced_reader_warmup_per_source + unplaced_reader_paused_per_source)) \
        "${unplaced_reader_after_per_source}"
    unplaced_reader_settled_ends=()
    wait_for "all ${unplaced_reader_total_expected} records delivered" "${unplaced_reader_settle_bound}" \
        unplaced_reader_settled "${case_dir}" "${unplaced_reader_total_expected}" || true

    phase 'unplaced reader: restart stopped node and uncordon survivor'
    run_bounded 30 docker start "${owner_id}" >"${case_dir}/start-owner.txt" 2>&1 \
        || unplaced_reader_fail injection "could not restart ${unplaced_reader_owner}"
    recovery_node_started "${owner_id}"
    cli_command "UNCORDON NODE ${unplaced_reader_survivor};" >"${case_dir}/uncordon-survivor.txt" 2>&1 \
        || unplaced_reader_fail product 'could not uncordon the survivor; see unplaced-reader/uncordon-survivor.txt'
    wait_for "${unplaced_reader_owner} rejoined healthy" 60 \
        unplaced_reader_status_matches "${case_dir}/status-rejoined.txt" \
        "raft member '${unplaced_reader_owner}' is available" || true

    unplaced_reader_negative_snapshot "${case_dir}" after
    unplaced_reader_verify "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/unplaced-reader-progress.json"
}
