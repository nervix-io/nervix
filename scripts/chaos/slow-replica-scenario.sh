#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# slow-replica scenario: a WASM guest keeps a row it has not decided about and lets it go while the
# replica of its state cannot store a copy. The baseline path keeps its own traffic and exact ledger
# in its domain.
#
# The domain chaos_slow_replica installs fixtures/slow-replica.plexus: an acknowledged Kafka source
# with an ACK TIMEOUT of 15 seconds, a relay, a WASM processor and an acknowledged Kafka emitter. Its
# placement rules put every part on node-1 and the one replica of the processor's state on node-3.
# The guest (fixtures/wasm/processors/row-holder.wat) decides nothing about a row in the callback
# that hands it the row. It keeps the row and lets it go in a timeout callback 200 milliseconds
# later. Each of the two callbacks ends with a save of the guest, and none waits for a copy of it.
#
# Every node's database, where a replica stores the checkpoints it receives, lies on a filesystem of
# its own (compose.slow-replica.yaml). Once each of the two branches delivered its first row, the run
# freezes node-3's (storage-faults.sh). The process of node-3 is not touched: it stays a member of
# the cluster and answers every request, but nothing it receives reaches its database. Each branch's
# second row must then arrive like the first. The database stays frozen for three times the source's
# ACK TIMEOUT. The run then thaws it and sends the rest. It sends one row for each branch while the
# database is frozen, so a guest holds every row it could wait for.
#
# node-3 only keeps copies: before the freeze the run moves the baseline's emitter off it. A node
# saves the state of what it runs from the threads that serve its network, so one that runs a part
# of a graph falls silent while its database hangs, and the cluster loses it. That is another defect
# than the one this scenario judges: https://app.clickup.com/t/1k5v1m7989v
#
# A replica that is slow to store costs nothing but the age of its copy. A processor that waited for
# it would keep its guest from letting the held rows go: they would not arrive during the freeze, and
# a source nobody tells about them would send them again.
#
# The verdict is strict (verify-strict-delivery.sh) over the one result each accepted record makes
# (slow-replica-expected.jq): each result exactly once with its row's place in its branch, no
# duplicate of any kind, no missing, changed or other record and no increase of a negative-outcome
# counter. A failing verdict names its symptoms in results/symptoms.json, which an expected failure
# (--expect-failure) matches. A run judges nothing unless the replica took no copy during the whole
# hold, both branches were ahead of it, and every node stayed a member meanwhile.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"
# shellcheck source=wasm-state-records.sh
source "${script_dir}/wasm-state-records.sh"

slow_replica_domain=chaos_slow_replica
slow_replica_group=chaos_slow_replica
slow_replica_input=chaos_slow_input
slow_replica_output=chaos_slow_output
slow_replica_processor=chaos_slow_holder
slow_replica_guest=row-holder.wat
# The node every part of the graph runs on, the one that keeps the replica of the processor's state
# and runs nothing, and the one the baseline's emitter moves to from there.
slow_replica_owner=node-1
slow_replica_keeper=node-3
slow_replica_emitter_home=node-2
# The parts of the graph, as DESCRIBE names them.
slow_replica_entities=('INGESTOR chaos_slow_reader' 'RELAY chaos_slow_records'
    "WASM PROCESSOR ${slow_replica_processor}" 'RELAY chaos_counted' 'EMITTER chaos_slow_writer')
# The run's records alternate between two branches: one of each before the replica's database is
# frozen, one of each while it is, and the rest once it is thawed.
slow_replica_records=24
slow_replica_branches=2
slow_replica_warm_records=2
slow_replica_held_records=2
# The source's ACK TIMEOUT and how long the replica's database stays frozen, in seconds.
slow_replica_ack_timeout=15
slow_replica_hold=45
# How long, in seconds, a row may take to arrive, a checkpoint to show the state the run waits for,
# and the source and the output to settle after the thaw.
slow_replica_delivery_bound=90
slow_replica_checkpoint_bound=60
slow_replica_settle_bound=180

# Runs TEXT in the scenario's domain, keeping the CLI's stderr in the optional STDERR file.
slow_replica_cli() {
    run_cli "${slow_replica_domain}" "$1" "${2:-}"
}

# Runs storage-faults.sh COMMAND for the database of HOST, recording its output in
# CASE_DIR/storage-COMMAND.txt.
slow_replica_storage() {
    local case_dir="$1"
    local command="$2"
    local host="$3"
    "${script_dir}/storage-faults.sh" "${command}" --run-id "${run_id}" \
        --image "${tool_image_ids[storage]}" --directory "${storage_dir}" --name "${host}" \
        --output "${case_dir}/storage-${command}.txt"
}

# Uploads the row-holding guest, exactly as it is checked in, and installs the graph around it.
slow_replica_install_graph() {
    local case_dir="$1"
    local guest_dir="${artifact_dir}/fixtures/slow-replica-guest"
    mkdir -p "${guest_dir}/processors"
    cp "${script_dir}/fixtures/wasm/processors/${slow_replica_guest}" "${guest_dir}/processors/${slow_replica_guest}"
    chmod 0755 "${guest_dir}" "${guest_dir}/processors"
    chmod 0644 "${guest_dir}/processors/${slow_replica_guest}"
    local digest
    digest="$(sha256sum "${guest_dir}/processors/${slow_replica_guest}" | awk '{ print $1 }')"
    # The dollars in this jq filter are jq variables, not shell expansion.
    # shellcheck disable=SC2016
    update_manifest '.fixtures.wasm = {resource: "chaos_holder_guest", resource_version: 1,
        file: $file, format: "WebAssembly text", sha256: $digest, bytes: ($bytes | tonumber),
        source: ("scripts/chaos/fixtures/wasm/" + $file)}' \
        --arg file "processors/${slow_replica_guest}" --arg digest "${digest}" \
        --arg bytes "$(wc -c <"${guest_dir}/processors/${slow_replica_guest}")"
    cli_command "CREATE UNPACED DOMAIN ${slow_replica_domain};" >"${case_dir}/create-domain.txt" 2>&1 \
        || recovery_fail product "the domain ${slow_replica_domain} could not be created; see slow-replica/create-domain.txt"
    slow_replica_cli 'CREATE RESOURCE chaos_holder_guest;' >"${case_dir}/create-resource.txt" 2>&1 \
        || recovery_fail product 'the guest resource could not be created; see slow-replica/create-resource.txt'
    compose run --rm --no-deps -v "${guest_dir}:/chaos-wasm:ro" admin \
        nervix-cli --server "http://${cli_host}:47391" --domain "${slow_replica_domain}" \
        --password "${CHAOS_PASSWORD}" --command "UPLOAD RESOURCE chaos_holder_guest VERSION '/chaos-wasm';" \
        >"${case_dir}/upload-guest.txt" 2>&1 \
        || recovery_fail setup 'the packaged CLI did not upload the guest; see slow-replica/upload-guest.txt'
    grep -Fxq 'uploaded resource version 1' "${case_dir}/upload-guest.txt" \
        || recovery_fail setup 'the guest was not uploaded as resource version 1; see slow-replica/upload-guest.txt'
    cp "${script_dir}/fixtures/slow-replica.plexus" "${artifact_dir}/fixtures/slow-replica.plexus"
    slow_replica_cli "$(<"${artifact_dir}/fixtures/slow-replica.plexus")" >"${case_dir}/configure-plexus.txt" 2>&1 \
        || recovery_fail product 'the slow-replica graph could not be installed; see slow-replica/configure-plexus.txt'
}

# Moves the baseline's emitter, the one part that runs on the replica's node, to another and waits
# until it runs there. The baseline still crosses two nodes.
slow_replica_clear_keeper() {
    local case_dir="$1"
    domain_cli_command \
        "RELOCATE EMITTER chaos_emitter ONTO NODE ${slow_replica_emitter_home} IGNORE PREFERENCES;" \
        >"${case_dir}/clear-keeper.txt" 2>&1 || return 1
    wait_for "the baseline emitter on ${slow_replica_emitter_home}" 60 \
        describe_owner_ready 'DESCRIBE EMITTER chaos_emitter;' \
        "${slow_replica_emitter_home}" "${case_dir}/baseline-emitter.txt"
}

# Writes where every part of the graph runs to CASE_DIR/placement-WHEN.json, with the node that holds
# the processor's replica. True when both are the planned ones.
slow_replica_placed() {
    local case_dir="$1"
    local when="$2"
    local answers="${case_dir}/placement-${when}"
    mkdir -p "${answers}"
    local placements='[]'
    local entity file
    for entity in "${slow_replica_entities[@]}"; do
        file="${answers}/${entity// /-}.txt"
        slow_replica_cli "DESCRIBE ${entity};" >"${file}" 2>&1 || return 1
        placements="$(jq -c --arg entity "${entity}" \
            --arg owner "$(awk -F ': ' '$1 == "owner" { print $2; exit }' "${file}")" \
            --arg replicas "$(awk -F ': ' '$1 == "replicas" { print $2; exit }' "${file}")" \
            '. + [{entity: $entity, owner: $owner, replicas: $replicas}]' <<<"${placements}")" || return 1
    done
    jq --arg processor "WASM PROCESSOR ${slow_replica_processor}" \
        '{entities: ., owners: (map(.owner) | unique),
          replica: (map(select(.entity == $processor))[0].replicas)}' \
        <<<"${placements}" >"${answers}.json"
    jq -e --arg owner "${slow_replica_owner}" --arg keeper "${slow_replica_keeper}" \
        '.owners == [$owner] and .replica == $keeper' "${answers}.json" >/dev/null
}

# Sends the records FIRST to LAST of the run, counted from 1, at once.
slow_replica_produce() {
    local first="$1"
    local last="$2"
    local fixture="${artifact_dir}/fixtures/slow-replica-${first}-${last}.ndjson"
    sed -n "${first},${last}p" "${artifact_dir}/fixtures/slow-replica.ndjson" >"${fixture}"
    burst_load_produce slow-replica "${slow_replica_input}" "${fixture}" \
        || recovery_fail controller "the records ${first} to ${last} were not produced at once"
}

# True once the output holds COUNT records.
slow_replica_delivered() {
    local count="$1"
    local end
    end="$(topic_end_offset "${slow_replica_output}")" || return 1
    [[ "${end}" =~ ^[0-9]+$ ]] || return 1
    ((end >= count))
}

# Reads what the processor's owner says about the saves of every branch into PREFIX.json, as
# {branches: [{published, copied}], replica: {node, revision}}: the revision of each branch's newest
# save and whether the replica holds it, then the replica and the newest revision it holds of any
# branch, null for none. The table tells the first, and only DESCRIBE the second. Fails unless the
# table lists every branch with its one replica.
slow_replica_checkpoints() {
    local prefix="$1"
    wasm_state_records_read slow_replica_cli "${slow_replica_processor}" "${prefix}-saves" || return 1
    jq -e --argjson branches "${slow_replica_branches}" 'length == $branches and all(.[]; .replica_count == 1)' \
        "${prefix}-saves.json" >/dev/null || return 1
    slow_replica_cli "DESCRIBE WASM PROCESSOR ${slow_replica_processor};" "${prefix}-describe.stderr" \
        >"${prefix}-describe.txt" || return 1
    local replica
    replica="$(sed -nE 's/^replica (.+) replicated revision: (.+)$/\1 \2/p' "${prefix}-describe.txt")"
    [[ "${replica}" =~ ^([^[:space:]]+)\ ([0-9]+|unavailable)$ ]] \
        || wasm_state_unreadable "the description of ${slow_replica_processor}" \
            "it does not say which revision its one replica holds; see ${prefix}-describe.txt"
    jq -c --arg node "${BASH_REMATCH[1]}" --arg revision "${BASH_REMATCH[2]}" '
        {branches: map({published: .published_revision, copied: (.confirmed_replicas == 1)}),
         replica: {node: $node, revision: (if $revision == "unavailable" then null else $revision | tonumber end)}}' \
        "${prefix}-saves.json" >"${prefix}.json"
}

# True when the replica holds the newest save of every branch in FILE.
slow_replica_complete() {
    jq -e 'all(.branches[]; .published != null and .copied)' "$1" >/dev/null
}

# True when every branch in FILE is ahead of its replica.
slow_replica_behind() {
    jq -e 'all(.branches[]; .published != null and (.copied | not))' "$1" >/dev/null
}

slow_replica_checkpoints_complete() {
    slow_replica_checkpoints "$1" && slow_replica_complete "$1.json"
}

slow_replica_checkpoints_behind() {
    slow_replica_checkpoints "$1" && slow_replica_behind "$1.json"
}

# Appends one look at the hold to CASE_DIR/held.ndjson: whether both branches are ahead of the
# replica and which revision it holds, how many records the output holds, and which offset the
# source confirmed.
slow_replica_observe_hold() {
    local case_dir="$1"
    local behind=false
    local output committed
    slow_replica_checkpoints "${case_dir}/checkpoints-held" || return 1
    if slow_replica_behind "${case_dir}/checkpoints-held.json"; then
        behind=true
    fi
    output="$(topic_end_offset "${slow_replica_output}")" || return 1
    committed="$(burst_load_committed "${slow_replica_group}" "${slow_replica_input}")" || return 1
    jq -c --argjson at_ms "$(epoch_ms)" --argjson behind "${behind}" --argjson output "${output}" \
        --argjson committed "${committed}" \
        '{at_ms: $at_ms, behind: $behind, published: [.branches[].published], replica: .replica,
          output_end: $output, committed: $committed}' \
        "${case_dir}/checkpoints-held.json" >>"${case_dir}/held.ndjson"
}

# Records what every node says about the cluster in CASE_DIR/members.ndjson. True when each of them
# answers, counts every node as live and none as lost, and the frozen node's listeners all answer.
slow_replica_all_members() {
    local case_dir="$1"
    local frozen_host="$2"
    local host answers
    : >"${case_dir}/members.ndjson"
    for host in "${node_hosts[@]}"; do
        answers="${case_dir}/members-${host}"
        admin_cli_batch "${host}" chaos_baseline "${answers}" 60 status 'SHOW CLUSTER STATUS;' || return 1
        batch_read_succeeded "${answers}" status || return 1
        status_record "${answers}/status.txt" "${host}" "$(($(epoch_ms) * 1000000))" >>"${case_dir}/members.ndjson"
    done
    probe_node "${frozen_host}" || return 1
    jq -es --argjson nodes "${#node_hosts[@]}" \
        'length == $nodes and all(.[]; .answered and (.live | length) == $nodes and .lost == [])' \
        "${case_dir}/members.ndjson" >/dev/null
}

# Reads the negative-outcome counters of the source and the emitter from every node's public metrics
# into CASE_DIR, as WHEN.
slow_replica_counters() {
    local case_dir="$1"
    local when="$2"
    capture_all_metrics "${case_dir}/metrics-${when}" \
        || recovery_fail controller "the metrics ${when} the hold could not be read"
    "${script_dir}/negative-outcomes.sh" snapshot --domain "${slow_replica_domain}" \
        --ingestor chaos_slow_reader --emitter chaos_slow_writer \
        --output "${case_dir}/negative-outcomes-${when}.json" "${case_dir}/metrics-${when}"/metrics-*.txt \
        || recovery_fail controller "the negative-outcome counters ${when} the hold could not be read"
}

# True once, for three observations in a row at least five seconds apart, the source had confirmed
# every record and the output had not moved. Appends every observation to CASE_DIR/settle.ndjson.
slow_replica_settled() {
    local case_dir="$1"
    local committed output
    committed="$(burst_load_committed "${slow_replica_group}" "${slow_replica_input}")" || return 1
    output="$(topic_end_offset "${slow_replica_output}")" || return 1
    jq -nc --argjson at_ms "$(epoch_ms)" --argjson committed "${committed}" --argjson output "${output}" \
        --argjson records "${slow_replica_records}" \
        '{at_ms: $at_ms, records: $records, committed: $committed, output_end: $output}' \
        >>"${case_dir}/settle.ndjson"
    if jq -es '.[-3:]
        | length == 3 and (map(.output_end) | unique | length) == 1 and all(.committed == .records)
        ' "${case_dir}/settle.ndjson" >/dev/null; then
        return 0
    fi
    sleep 4
    return 1
}

# Summarizes in CASE_DIR/exercise.json what the run did to the replica: the placement before and
# after, how long every look at the hold found both branches ahead of a replica that took no copy, and
# whether every node stayed a member. A replica reports the newest revision it holds of any branch. It
# held the same revision of both when the run froze it, so a copy of either would have raised that.
slow_replica_exercise() {
    local case_dir="$1"
    local members_proven="$2"
    jq -s --slurpfile before "${case_dir}/placement-before.json" \
        --slurpfile after "${case_dir}/placement-after.json" \
        --slurpfile copied "${case_dir}/checkpoints-before.json" \
        --argjson ack_timeout "${slow_replica_ack_timeout}" --argjson hold "${slow_replica_hold}" \
        --argjson members "${members_proven}" '
        {owner: $before[0].owners[0], replica: $before[0].replica,
         placement_unchanged: ($before[0].owners == $after[0].owners and $before[0].replica == $after[0].replica),
         ack_timeout_seconds: $ack_timeout, required_hold_seconds: $hold,
         looks: length, held_ms: (if length > 1 then .[-1].at_ms - .[0].at_ms else 0 end),
         always_behind: (length > 0 and all(.[]; .behind)),
         replica_stood_still: ($copied[0].replica as $replica
             | all($copied[0].branches[]; .published == $replica.revision) and all(.[]; .replica == $replica)),
         all_nodes_stayed_members: $members}' \
        "${case_dir}/held.ndjson" >"${case_dir}/exercise.json"
}

# True when the replica took no copy for as long as the run means to keep it from one, with both
# branches ahead of it, every node a member and nothing moved. An unproven freeze or thaw has ended the
# run before this.
slow_replica_exercised() {
    jq -e '.placement_unchanged and .always_behind and .replica_stood_still
           and .held_ms >= .required_hold_seconds * 1000
           and .required_hold_seconds > .ack_timeout_seconds
           and .all_nodes_stayed_members' \
        "$1/exercise.json" >/dev/null
}

# Judges the output against the results the accepted records make, and records every symptom as a
# recovery finding.
slow_replica_verify() {
    local case_dir="$1"
    phase 'slow replica: verdict'
    burst_load_accepted slow-replica "${slow_replica_input}" "${case_dir}/accepted.ndjson" \
        || recovery_fail controller 'the accepted-input ledger could not be read'
    jq -c -f "${script_dir}/slow-replica-expected.jq" "${case_dir}/accepted.ndjson" >"${case_dir}/expected.ndjson"
    local end
    end="$(topic_end_offset "${slow_replica_output}")" \
        || recovery_fail controller 'the output boundary could not be read'
    kcat -q -b broker:9092 -C -t "${slow_replica_output}" -p 0 -o beginning -c "${end}" \
        >"${case_dir}/observed.ndjson" 2>"${case_dir}/observed.stderr" \
        || recovery_fail controller 'the output could not be read'
    [[ "$(wc -l <"${case_dir}/observed.ndjson")" -eq "${end}" ]] \
        || recovery_fail controller "the output ledger does not hold its ${end} records"
    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${case_dir}/observed.ndjson" \
        --source "reader=${case_dir}/expected.ndjson" \
        --negative-outcomes "${case_dir}/negative-outcomes-before.json" "${case_dir}/negative-outcomes-after.json" \
        --result "${case_dir}/verdict.json" >"${case_dir}/verdict.txt" 2>&1 || status=$?
    ((status <= 1)) \
        || recovery_fail observation 'the strict delivery evidence cannot be judged; see slow-replica/verdict.txt'
    jq --arg scenario "${scenario}" \
        '{scenario: $scenario, verdict_file: "slow-replica/verdict.json", verdict, symptoms}' \
        "${case_dir}/verdict.json" >"${artifact_dir}/results/symptoms.json"
    local finding
    while IFS= read -r finding; do
        recovery_finding "${case_dir}" "${finding}; see slow-replica/verdict.json"
    done < <(jq -r '.symptoms[]
        | "\(.name): " + ({sources, count} | with_entries(select(.value != null)) | tojson)' \
        "${case_dir}/verdict.json")
}

run_slow_replica() {
    local case_dir="${artifact_dir}/slow-replica"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"

    failure_category=product
    phase 'slow replica: graph installation'
    slow_replica_install_graph "${case_dir}"
    slow_replica_clear_keeper "${case_dir}" \
        || recovery_fail product "the baseline emitter did not leave ${slow_replica_keeper}; see slow-replica/clear-keeper.txt"
    slow_replica_cli 'START;' >"${case_dir}/start.txt" 2>&1 \
        || recovery_fail product "START of ${slow_replica_domain} was not acknowledged; see slow-replica/start.txt"

    phase 'slow replica: first row of each branch'
    failure_category=controller
    jq -nc --arg run_id "${run_id}" --argjson count "${slow_replica_records}" \
        -f "${script_dir}/fixtures/generate-stateful.jq" >"${artifact_dir}/fixtures/slow-replica.ndjson"
    [[ "$(wc -l <"${artifact_dir}/fixtures/slow-replica.ndjson")" -eq "${slow_replica_records}" ]] \
        || recovery_fail controller 'the slow-replica fixture generation was incomplete'
    slow_replica_produce 1 "${slow_replica_warm_records}"
    failure_category=product
    wait_for 'the first row of each branch delivered' "${slow_replica_delivery_bound}" \
        slow_replica_delivered "${slow_replica_warm_records}" \
        || recovery_fail product "the first rows did not arrive within ${slow_replica_delivery_bound}s"
    wait_for "the whole graph on ${slow_replica_owner} and its replica on ${slow_replica_keeper}" 60 \
        slow_replica_placed "${case_dir}" before \
        || recovery_fail product 'the graph or its replica is not where its placement rules put it; see slow-replica/placement-before.json'
    wait_for 'a copy of every newest save on the replica' "${slow_replica_checkpoint_bound}" \
        slow_replica_checkpoints_complete "${case_dir}/checkpoints-before" \
        || recovery_fail product 'the replica did not hold the newest saves before the freeze; see slow-replica/checkpoints-before-saves.txt'
    local keeper_host="nervix-${slow_replica_keeper##*-}"
    slow_replica_counters "${case_dir}" before

    phase "slow replica: freeze the database of ${slow_replica_keeper}"
    failure_category=injection
    slow_replica_storage "${case_dir}" freeze "${keeper_host}" \
        || recovery_fail injection "the database of ${slow_replica_keeper} was not proven frozen; see slow-replica/storage-freeze.txt"

    phase 'slow replica: one row of each branch while its replica stores nothing'
    slow_replica_produce $((slow_replica_warm_records + 1)) $((slow_replica_warm_records + slow_replica_held_records))
    failure_category=product
    wait_for 'the held row of each branch delivered' "${slow_replica_delivery_bound}" \
        slow_replica_delivered $((slow_replica_warm_records + slow_replica_held_records)) \
        || recovery_fail product "the held rows did not arrive within ${slow_replica_delivery_bound}s while ${slow_replica_keeper} stored nothing"
    failure_category=injection
    wait_for 'both branches ahead of the replica' "${slow_replica_checkpoint_bound}" \
        slow_replica_checkpoints_behind "${case_dir}/checkpoints-first" \
        || recovery_fail injection "the frozen ${slow_replica_keeper} still took copies; see slow-replica/checkpoints-first-saves.txt"
    failure_category=observation
    : >"${case_dir}/held.ndjson"
    local held_ms=0
    while ((held_ms < slow_replica_hold * 1000)); do
        ((held_ms == 0)) || sleep 5
        wait_for 'a look at the branches and their replica' 30 slow_replica_observe_hold "${case_dir}" \
            || recovery_fail observation 'the saves of the branches could not be read'
        held_ms="$(jq -s '.[-1].at_ms - .[0].at_ms' "${case_dir}/held.ndjson")"
    done
    local members_proven=false
    if wait_for 'every node a member, the frozen one included' 30 slow_replica_all_members "${case_dir}" "${keeper_host}"; then
        members_proven=true
    fi

    phase "slow replica: thaw the database of ${slow_replica_keeper}"
    failure_category=injection
    slow_replica_storage "${case_dir}" thaw "${keeper_host}" \
        || recovery_fail injection "the database of ${slow_replica_keeper} was not proven thawed; see slow-replica/storage-thaw.txt"

    phase 'slow replica: the remaining rows'
    slow_replica_produce $((slow_replica_warm_records + slow_replica_held_records + 1)) "${slow_replica_records}"
    local settled=false
    if wait_for 'every record confirmed and the output settled' "${slow_replica_settle_bound}" \
        slow_replica_settled "${case_dir}"; then
        settled=true
    fi
    failure_category=observation
    wait_for 'the placement after the thaw' 60 slow_replica_placed "${case_dir}" after \
        || recovery_fail observation 'the graph moved during the run; see slow-replica/placement-after.json'
    slow_replica_counters "${case_dir}" after
    check_support_containers
    slow_replica_exercise "${case_dir}" "${members_proven}"
    slow_replica_exercised "${case_dir}" \
        || recovery_fail observation 'the run did not keep the replica from its copies as it means to, so it judges nothing; see slow-replica/exercise.json'

    failure_category=product
    slow_replica_verify "${case_dir}"
    if [[ "${settled}" != true && "$(jq -r '.verdict' "${case_dir}/verdict.json")" == pass ]]; then
        recovery_fail observation "the source did not settle within ${slow_replica_settle_bound}s after the thaw; see slow-replica/settle.ndjson"
    fi
    recovery_final_boundary
    jq --arg domain "${slow_replica_domain}" --argjson records "${slow_replica_records}" \
        --argjson settled "${settled}" --slurpfile exercise "${case_dir}/exercise.json" \
        '. + {domain: $domain, records: $records, settled: $settled, exercise: $exercise[0]}' \
        "${artifact_dir}/results/symptoms.json" >"${artifact_dir}/results/slow-replica-progress.json"
}
