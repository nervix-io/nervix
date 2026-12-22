#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# wasm-replica-loss scenario: the loss of the only replica of a WASM processor's state, while no
# other server can take its place, judged by a strict delivery ledger and by the guest's own count.
#
# The domain chaos_replica_loss installs fixtures/wasm-replica-loss.plexus. A source without
# acknowledgements and an acknowledged one each feed two interleaved branches of one WASM processor,
# whose guest counts the records of its branch and writes the count after each record beside it. One
# placement rule keeps the whole graph on one server, and one state replica keeps a copy of it on
# another. The node that leads the cluster is cordoned before the graph exists, so it votes and
# answers the controller while no unit of the graph may run there:
#
#   before    a burst, so every branch has a count and the replica holds it
#   loss      SIGKILL of the server that holds only the replica
#   lost      a burst while that server is down
#   waiting   another burst, which finds the first one still being processed if a step waits for the
#             lost copy
#   replan    the cluster takes the lost server out of the processor's placement, and nothing can
#             replace it
#   returned  a burst after the lost server is back
#
# The server that runs the graph is never touched, so nothing may happen to any record. The verdict
# is strict: every accepted record reaches the output once, no source sees a negative
# acknowledgement, no publish fails, the count of every branch rises by one with every record and
# ends at the records the branch accepted, and no record waits for the lost server.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=node-faults.sh
source "${script_dir}/node-faults.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"

replica_loss_domain=chaos_replica_loss
replica_loss_output_topic=chaos_replica_loss_counted
replica_loss_sources=(no_ack ack)
replica_loss_branches=(a b)
# The bursts in the order the run sends them, and the records each branch receives in each.
replica_loss_bursts=(before lost waiting returned)
replica_loss_burst_records=40
# The bursts sent while the replica's server is down.
replica_loss_outage_bursts=(lost waiting)
replica_loss_outage_seconds=45
# The longest a record sent during the outage may take to reach the output. A step that waits for the
# lost copy waits until the cluster gives the server up, after the deployment's 15 seconds.
replica_loss_delivery_bound_ms=10000
replica_loss_settle_bound=120
# How long the run waits for a late repetition after the last burst arrived.
replica_loss_quiet_seconds=10
# The records every source holds, over every burst so far.
replica_loss_produced=0
# The run's directory and the node that runs the graph, which the outage hook reads.
replica_loss_case_dir=""
replica_loss_owner=""

replica_loss_fail() {
    recovery_fail "$@"
}

replica_loss_cli() {
    run_cli "${replica_loss_domain}" "$1"
}

replica_loss_input_topic() {
    printf 'chaos_replica_loss_%s_input\n' "$1"
}

# The name of SOURCE's burst load, whose bursts traffic/NAME-bursts.ndjson records.
replica_loss_load_name() {
    printf 'wasm-replica-loss-%s\n' "$1"
}

replica_loss_fixture_file() {
    printf '%s/fixtures/wasm-replica-loss-%s-%s.ndjson\n' "${artifact_dir}" "$1" "$2"
}

# The Compose service that runs node NODE.
replica_loss_host() {
    printf 'nervix-%s\n' "${1#node-}"
}

# The node that leads the cluster, read into FILE.
replica_loss_leader() {
    local file="$1"
    cli_command 'SHOW CLUSTER STATUS;' >"${file}" 2>&1 || return 1
    local leader
    leader="$(status_value "${file}" raft.current_leader)"
    [[ "${leader}" =~ ^node-[0-9]+$ ]] || return 1
    printf '%s\n' "${leader}"
}

# Writes the records of BURST, the INDEX-th one, for SOURCE to its fixture file.
replica_loss_fixture() {
    local source="$1"
    local burst="$2"
    local index="$3"
    jq -nc --arg run_id "${run_id}" --arg source "${source}" \
        --argjson first "$((index * replica_loss_burst_records))" \
        --argjson count "${replica_loss_burst_records}" \
        -f "${script_dir}/fixtures/generate-wasm-replica-loss.jq" \
        >"$(replica_loss_fixture_file "${source}" "${burst}")"
}

# Produces BURST, the INDEX-th one, to SOURCE.
replica_loss_produce_to() {
    local source="$1"
    local burst="$2"
    local index="$3"
    replica_loss_fixture "${source}" "${burst}" "${index}" || return 1
    burst_load_produce "$(replica_loss_load_name "${source}")" \
        "$(replica_loss_input_topic "${source}")" "$(replica_loss_fixture_file "${source}" "${burst}")"
}

# Produces BURST to both sources at the same time, so each has records under way when the processor
# first misses the lost copy. The first burst goes to one source after the other, because it declares
# the source's load in the manifest, which takes one writer at a time.
replica_loss_produce() {
    local burst="$1"
    local index
    for index in "${!replica_loss_bursts[@]}"; do
        [[ "${replica_loss_bursts[index]}" != "${burst}" ]] || break
    done
    local source
    local failed=()
    if ((index == 0)); then
        for source in "${replica_loss_sources[@]}"; do
            replica_loss_produce_to "${source}" "${burst}" "${index}" || failed+=("${source}")
        done
    else
        local -A producers=()
        for source in "${replica_loss_sources[@]}"; do
            replica_loss_produce_to "${source}" "${burst}" "${index}" &
            producers["${source}"]=$!
        done
        for source in "${replica_loss_sources[@]}"; do
            wait "${producers["${source}"]}" || failed+=("${source}")
        done
    fi
    if ((${#failed[@]} > 0)); then
        replica_loss_fail controller "the ${burst} burst was not produced to: ${failed[*]}"
        return 1
    fi
    replica_loss_produced=$((replica_loss_produced + replica_loss_burst_records * ${#replica_loss_branches[@]}))
}

# True once both sources have confirmed everything they read and the output holds at least as many
# records as they do. Appends each observation to CASE_DIR/settle.ndjson.
replica_loss_settled() {
    local case_dir="$1"
    local burst="$2"
    local expected=$((replica_loss_produced * ${#replica_loss_sources[@]}))
    local output_end
    output_end="$(topic_end_offset "${replica_loss_output_topic}")" || return 1
    local source
    local confirmed=0
    for source in "${replica_loss_sources[@]}"; do
        local committed
        committed="$(burst_load_committed "chaos_replica_loss_${source}" \
            "$(replica_loss_input_topic "${source}")")" || return 1
        confirmed=$((confirmed + committed))
    done
    jq -nc --argjson at_ms "$(epoch_ms)" --arg burst "${burst}" --argjson confirmed "${confirmed}" \
        --argjson output_end "${output_end}" --argjson expected "${expected}" \
        '{at_ms: $at_ms, burst: $burst, expected: $expected, confirmed: $confirmed, output_end: $output_end}' \
        >>"${case_dir}/settle.ndjson"
    ((confirmed == expected && output_end >= expected))
}

# Waits for BURST to settle. A burst that does not is recorded and the run goes on: the verdict
# judges what the output holds.
replica_loss_settle() {
    local case_dir="$1"
    local burst="$2"
    wait_for "wasm-replica-loss ${burst} settled" "${replica_loss_settle_bound}" \
        replica_loss_settled "${case_dir}" "${burst}" \
        || printf '{"burst":"%s","settled":false}\n' "${burst}" >>"${case_dir}/unsettled.ndjson"
}

# Prints the value of KEY, owner or replicas, in the processor's DESCRIBE answer in FILE.
replica_loss_placement_value() {
    awk -F ': ' -v key="$2" '$1 == key { print $2; exit }' "$1"
}

# True once DESCRIBE reports the processor on a node that is not the cordoned one with exactly one
# replica, on the third node. FILE keeps the answer.
replica_loss_placed() {
    local spare="$1"
    local file="$2"
    replica_loss_cli 'DESCRIBE WASM PROCESSOR replica_loss_counter;' >"${file}" 2>&1 || return 1
    local owner replica
    owner="$(replica_loss_placement_value "${file}" owner)"
    replica="$(replica_loss_placement_value "${file}" replicas)"
    [[ "${owner}" =~ ^node-[0-9]+$ && "${replica}" =~ ^node-[0-9]+$ ]] || return 1
    [[ "${owner}" != "${replica}" && "${owner}" != "${spare}" && "${replica}" != "${spare}" ]]
}

# True once DESCRIBE reports the processor on OWNER without a replica. FILE keeps the answer.
replica_loss_replanned() {
    local owner="$1"
    local file="$2"
    replica_loss_cli 'DESCRIBE WASM PROCESSOR replica_loss_counter;' >"${file}" 2>&1 || return 1
    [[ "$(replica_loss_placement_value "${file}" owner)" == "${owner}" \
        && "$(replica_loss_placement_value "${file}" replicas)" == - ]]
}

# Every other unit of the graph must run on OWNER too, or the loss of the replica's server would
# take more than a copy away.
replica_loss_on_one_server() {
    local case_dir="$1"
    local owner="$2"
    local entity
    for entity in 'INGESTOR replica_loss_no_ack' 'INGESTOR replica_loss_ack' 'RELAY replica_loss_input' \
        'RELAY chaos_counted' 'EMITTER replica_loss_out'; do
        local file="${case_dir}/placed-${entity// /_}.txt"
        replica_loss_cli "DESCRIBE ${entity};" >"${file}" 2>&1 || return 1
        [[ "$(replica_loss_placement_value "${file}" owner)" == "${owner}" ]] || return 1
    done
}

# Keeps what the processor reports about its branches' state as LABEL. The observation is evidence
# for the verdict's reader and never judged: a refused read is kept too.
replica_loss_observe() {
    local case_dir="$1"
    local label="$2"
    replica_loss_cli 'SHOW WASM PROCESSOR replica_loss_counter STATE LIMIT 100 FORMAT JSONL;' \
        >"${case_dir}/state-${label}.txt" 2>&1 || true
}

replica_loss_negative_snapshot() {
    local case_dir="$1"
    local label="$2"
    capture_all_metrics "${case_dir}/metrics-${label}" \
        || replica_loss_fail observation "could not capture the node metrics ${label}"
    "${script_dir}/negative-outcomes.sh" snapshot --domain "${replica_loss_domain}" \
        --ingestor replica_loss_no_ack --ingestor replica_loss_ack --emitter replica_loss_out \
        --output "${case_dir}/negative-outcomes-${label}.json" \
        "${case_dir}/metrics-${label}"/metrics-*.txt \
        || replica_loss_fail observation "could not read the negative-outcome counters ${label}"
}

# Uploads the branch-counting guest as version 1 of the domain's resource chaos_counter_guest.
replica_loss_upload_guest() {
    local case_dir="$1"
    local fixture="${artifact_dir}/fixtures/wasm-replica-loss-guest"
    mkdir -p "${fixture}/processors"
    cp "${script_dir}/fixtures/wasm/processors/branch-counter.wat" "${fixture}/processors/branch-counter.wat"
    chmod 0755 "${fixture}" "${fixture}/processors"
    chmod 0644 "${fixture}/processors/branch-counter.wat"
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    update_manifest '.fixtures.wasm = {resource: "chaos_counter_guest", resource_version: 1,
        file: "processors/branch-counter.wat", format: "WebAssembly text", sha256: $digest,
        source: "scripts/chaos/fixtures/wasm/processors/branch-counter.wat"}' \
        --arg digest "$(openssl dgst -sha256 -r "${fixture}/processors/branch-counter.wat" | awk '{ print $1 }')"
    replica_loss_cli 'CREATE RESOURCE chaos_counter_guest;' >"${case_dir}/create-resource.txt" 2>&1
    compose run --rm --no-deps -v "${fixture}:/chaos-wasm:ro" admin \
        nervix-cli --server "http://${cli_host}:47391" --domain "${replica_loss_domain}" \
        --password "${CHAOS_PASSWORD}" \
        --command "UPLOAD RESOURCE chaos_counter_guest VERSION '/chaos-wasm';" \
        >"${case_dir}/upload-resource.txt" 2>&1
    grep -Fxq 'uploaded resource version 1' "${case_dir}/upload-resource.txt" \
        || replica_loss_fail setup 'the packaged CLI did not upload the guest as resource version 1'
}

# Sends the outage's bursts while the replica's server is down, and waits until the cluster has taken
# the server out of the processor's placement and the bursts have settled.
replica_loss_outage() {
    local case_dir="${replica_loss_case_dir}"
    local owner="${replica_loss_owner}"
    local burst
    for burst in "${replica_loss_outage_bursts[@]}"; do
        phase "wasm replica loss: ${burst}"
        replica_loss_produce "${burst}"
    done
    phase 'wasm replica loss: replan'
    wait_for 'the processor without its lost replica' 120 replica_loss_replanned "${owner}" \
        "${case_dir}/replanned.txt" \
        || replica_loss_fail product 'the cluster kept the lost server in the processor placement; see wasm-replica-loss/replanned.txt'
    replica_loss_settle "${case_dir}" outage
    replica_loss_observe "${case_dir}" outage
}

# Writes the bursts of the outage to CASE_DIR/outage.ndjson, each with its event ids and the moment
# the broker held them all.
replica_loss_outage_ledger() {
    local case_dir="$1"
    local source burst
    : >"${case_dir}/outage.ndjson"
    for source in "${replica_loss_sources[@]}"; do
        for burst in "${replica_loss_outage_bursts[@]}"; do
            local fixture
            fixture="$(replica_loss_fixture_file "${source}" "${burst}")"
            jq -c --arg burst "${burst}" --arg fixture "${fixture#"${artifact_dir}/"}" \
                --slurpfile records "${fixture}" \
                'select(.fixture == $fixture)
                 | {burst: $burst, topic, ended_ms, event_ids: ($records | map(.event_id))}' \
                "${artifact_dir}/traffic/$(replica_loss_load_name "${source}")-bursts.ndjson" \
                >>"${case_dir}/outage.ndjson" || return 1
        done
    done
    [[ "$(wc -l <"${case_dir}/outage.ndjson")" -eq $((${#replica_loss_sources[@]} * ${#replica_loss_outage_bursts[@]})) ]]
}

# Reads the output in its order into CASE_DIR/counted.ndjson, each record with the time its Kafka
# record was published, and without its count into CASE_DIR/delivered.ndjson for the delivery ledger.
replica_loss_read_output() {
    local case_dir="$1"
    local end="$2"
    kcat -q -b broker:9092 -C -t "${replica_loss_output_topic}" -p 0 -o beginning -c "${end}" \
        -f '%T %s\n' >"${case_dir}/output.log" 2>"${case_dir}/output.stderr" || return 1
    [[ "$(wc -l <"${case_dir}/output.log")" -eq "${end}" ]] || return 1
    jq -Rc 'capture("^(?<published_ms>[0-9]+) (?<record>.*)$")
        | {published_ms: (.published_ms | tonumber)} + (.record | fromjson)' \
        "${case_dir}/output.log" >"${case_dir}/counted.ndjson" || return 1
    jq -c 'del(.published_ms, .branch_count)' "${case_dir}/counted.ndjson" >"${case_dir}/delivered.ndjson"
}

# Judges the run into CASE_DIR/verdict.json and records each symptom as a finding.
replica_loss_verify() {
    local case_dir="$1"
    phase 'wasm replica loss: verdict'
    failure_category=observation
    local source
    local ledgers=()
    : >"${case_dir}/accepted.ndjson"
    for source in "${replica_loss_sources[@]}"; do
        burst_load_accepted "$(replica_loss_load_name "${source}")" "$(replica_loss_input_topic "${source}")" \
            "${case_dir}/accepted-${source}.ndjson" \
            || replica_loss_fail observation "the accepted-input ledger of the ${source} source could not be read"
        cat "${case_dir}/accepted-${source}.ndjson" >>"${case_dir}/accepted.ndjson"
        ledgers+=(--source "${source//_/-}=${case_dir}/accepted-${source}.ndjson")
    done
    replica_loss_outage_ledger "${case_dir}" \
        || replica_loss_fail observation 'the bursts of the outage could not be read'
    local end
    end="$(topic_end_offset "${replica_loss_output_topic}")" \
        || replica_loss_fail observation 'the output boundary could not be read'
    ((end > 0)) || replica_loss_fail product 'the output holds no record'
    replica_loss_read_output "${case_dir}" "${end}" \
        || replica_loss_fail observation "the output ledger does not hold its ${end} records"
    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${case_dir}/delivered.ndjson" \
        --result "${case_dir}/delivery.json" "${ledgers[@]}" \
        --negative-outcomes "${case_dir}/negative-outcomes-before.json" \
        "${case_dir}/negative-outcomes-after.json" >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || replica_loss_fail observation 'the delivery ledger could not be verified'
    jq -n --argjson bound_ms "${replica_loss_delivery_bound_ms}" \
        --slurpfile delivery "${case_dir}/delivery.json" --slurpfile accepted "${case_dir}/accepted.ndjson" \
        --slurpfile counted "${case_dir}/counted.ndjson" --slurpfile outage "${case_dir}/outage.ndjson" \
        -f "${script_dir}/verify-wasm-replica-loss.jq" >"${case_dir}/verdict.json" \
        || replica_loss_fail observation 'could not judge the wasm-replica-loss evidence'
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    local symptom
    while IFS= read -r symptom; do
        recovery_finding "${case_dir}" "${symptom}; see wasm-replica-loss/verdict.json"
    done < <(jq -r '.symptoms[] | .name + (if .branch then " in branch \(.branch)" else "" end)' \
        "${case_dir}/verdict.json")
}

run_wasm_replica_loss() {
    replica_loss_case_dir="${artifact_dir}/wasm-replica-loss"
    local case_dir="${replica_loss_case_dir}"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"

    phase 'wasm replica loss: install the graph on two servers'
    failure_category=product
    local spare
    spare="$(replica_loss_leader "${case_dir}/leader.txt")" \
        || replica_loss_fail observation 'the cluster reported no leader'
    # The leader stays up through the whole run, so it answers every command of it.
    cli_host="$(replica_loss_host "${spare}")"
    cli_command "CORDON NODE ${spare};" >"${case_dir}/cordon.txt" 2>&1 \
        || replica_loss_fail product "CORDON NODE ${spare} was refused"
    cli_command "CREATE UNPACED DOMAIN ${replica_loss_domain};" >"${case_dir}/create-domain.txt" 2>&1
    replica_loss_upload_guest "${case_dir}"
    cp "${script_dir}/fixtures/wasm-replica-loss.plexus" "${artifact_dir}/fixtures/wasm-replica-loss.plexus"
    replica_loss_cli "$(<"${artifact_dir}/fixtures/wasm-replica-loss.plexus")" \
        >"${case_dir}/configure-plexus.txt" 2>&1
    replica_loss_cli 'START;' >"${case_dir}/start.txt" 2>&1
    wait_for 'the processor on one server with its replica on another' 60 replica_loss_placed \
        "${spare}" "${case_dir}/placed.txt" \
        || replica_loss_fail product 'the processor has no replica beside its owner; see wasm-replica-loss/placed.txt'
    replica_loss_owner="$(replica_loss_placement_value "${case_dir}/placed.txt" owner)"
    local replica
    replica="$(replica_loss_placement_value "${case_dir}/placed.txt" replicas)"
    replica_loss_on_one_server "${case_dir}" "${replica_loss_owner}" \
        || replica_loss_fail product "the graph does not run on ${replica_loss_owner} alone"
    jq -n --arg owner "${replica_loss_owner}" --arg replica "${replica}" --arg cordoned "${spare}" \
        '{owner: $owner, replica: $replica, cordoned: $cordoned}' >"${case_dir}/placement.json"

    phase 'wasm replica loss: before'
    replica_loss_produce before
    replica_loss_settle "${case_dir}" before
    # The deployment publishes state at most a second apart and saves it every second.
    sleep 5
    replica_loss_observe "${case_dir}" before
    replica_loss_negative_snapshot "${case_dir}" before

    phase 'wasm replica loss: lose the only replica'
    mkdir -p "${case_dir}/loss"
    node_fault_kill "${case_dir}/loss" "$(replica_loss_host "${replica}")" \
        "${replica_loss_outage_seconds}" "" replica_loss_outage
    node_fault_check_events "${case_dir}/loss"

    phase 'wasm replica loss: returned'
    replica_loss_produce returned
    replica_loss_settle "${case_dir}" returned
    sleep "${replica_loss_quiet_seconds}"
    replica_loss_observe "${case_dir}" returned
    replica_loss_negative_snapshot "${case_dir}" after
    cli_command "UNCORDON NODE ${spare};" >"${case_dir}/uncordon.txt" 2>&1 \
        || replica_loss_fail product "UNCORDON NODE ${spare} was refused"

    replica_loss_verify "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/wasm-replica-loss-progress.json"
}
