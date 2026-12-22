#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# relay-holds scenario: planned operations that move or hold a full partitioned relay while an
# acknowledged and an unacknowledged Kafka source wait in front of it, judged by a strict verdict.
#
# The domain chaos_holds installs fixtures/relay-holds.plexus. Both sources feed the relay
# chaos_holds_incoming on sixteen interleaved branches, two in each of its eight partitions. Two
# readers take every record from it: a deduplicator, whose output a slow emitter publishes one record
# at a time, and a second emitter that publishes what it reads. The relay holds one batch for each
# partition and a batch holds one record, so a burst soon fills everything behind the relay and the
# rest of it waits in front. The deduplicator's state has one replica.
#
# Every cluster node has a part. The leader runs the sources, the emitters and the deduplicator's
# output relay for the whole run. The drained node runs the busy relay at first and keeps the replica
# of the deduplicator's state. The reader node runs the deduplicator, so everything the deduplicator
# reads reaches it from another cluster node. Each step has bursts of its own on their way:
#
#   relocate     RELOCATE of the busy relay onto the leader, beside its sources, and away again
#   drain        DRAIN NODE of the node that runs the busy relay, which moves one partition after another
#   maintenance  a graceful stop of the drained node, whose replica of the deduplicator's state the
#                cluster places again on a node that stays, then its start and UNCORDON NODE
#   alter        ALTER DEDUPLICATOR with a new key, which pauses the busy relay
#
# Each of these holds the relay on some node for a while, and most change where it runs. Whatever
# waits then, in front of the relay or on its way to a reader, has to wait for the change and go on.
# A node that refuses it instead tells the acknowledged source that its record failed, and the source
# sends everything it read with it again, also what the second emitter already published. The source
# without acknowledgements never learns of it, and the record is lost.
#
# The verdict is strict: every record exactly once in both outputs, no negative acknowledgement and no
# error event. It proves nothing about an operation that met an idle graph, so a run without a
# symptom also has to show that records were on their way at every operation.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=node-faults.sh
source "${script_dir}/node-faults.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"
# shellcheck source=events-observer.sh
source "${script_dir}/events-observer.sh"

relay_holds_domain=chaos_holds
relay_holds_sources=(acked unacked)
relay_holds_ingestors=(chaos_holds_acked chaos_holds_unacked)
# Every emitter publishes to the topic of its own name.
relay_holds_emitters=(chaos_holds_output chaos_holds_copy)
relay_holds_edges='INGESTOR chaos_holds_acked, INGESTOR chaos_holds_unacked, EMITTER chaos_holds_output, EMITTER chaos_holds_copy'
relay_holds_relay=chaos_holds_incoming
relay_holds_reader=chaos_holds_dedup
relay_holds_partitions=8
relay_holds_branches_per_partition=2
# The names the run's branches are chosen from: enough that every partition gets its share.
relay_holds_candidates=64
# The chosen branches as a JSON array, set by relay_holds_choose_branches.
relay_holds_branches='[]'
# The records of one source in the first burst, which only creates the branches, and in every other.
relay_holds_warm_records=32
relay_holds_burst_records=600
relay_holds_alteration="ALTER DEDUPLICATOR ${relay_holds_reader} SET DEDUPLICATE ON SCHEMA chaos_event_key SET event_id = input.content;"
relay_holds_acknowledgement="altered deduplicator '${relay_holds_reader}'"
# External bounds, in seconds.
relay_holds_move_bound=180
relay_holds_replacement_bound=120
relay_holds_settle_bound=240
relay_holds_outage_seconds=5
# Where each part runs, set by relay_holds_choose_nodes.
relay_holds_leader=''
relay_holds_drained_node=''
relay_holds_reader_node=''

relay_holds_fail() {
    recovery_fail "$@"
}

relay_holds_cli() {
    run_cli "${relay_holds_domain}" "$1"
}

# A node named node-N runs in the Compose service nervix-N.
relay_holds_host() {
    printf 'nervix-%s\n' "${1#node-}"
}

relay_holds_topic() {
    printf 'chaos_holds_%s_input\n' "$1"
}

# Runs COMMAND... with only the nodes that stay up as its nodes. An observer of the drained node
# would lose its session at the stop, and every observer hears of a failure on any node.
relay_holds_with_staying_nodes() {
    # The observers' functions read this name.
    # shellcheck disable=SC2034
    local node_hosts=("$(relay_holds_host "${relay_holds_leader}")" "$(relay_holds_host "${relay_holds_reader_node}")")
    "$@"
}

# Gives every node its part. The leader stays the leader for the whole run, so no step waits for an
# election.
relay_holds_choose_nodes() {
    local case_dir="$1"
    cli_command 'SHOW CLUSTER STATUS;' >"${case_dir}/cluster-status.txt" 2>&1 \
        || relay_holds_fail observation 'the cluster status could not be read'
    relay_holds_leader="$(status_value "${case_dir}/cluster-status.txt" raft.current_leader)"
    local others=()
    local node
    for node in node-1 node-2 node-3; do
        [[ "${node}" == "${relay_holds_leader}" ]] || others+=("${node}")
    done
    ((${#others[@]} == 2)) \
        || relay_holds_fail observation "the cluster reports '${relay_holds_leader}' as its leader"
    relay_holds_drained_node="${others[0]}"
    relay_holds_reader_node="${others[1]}"
    jq -n --arg leader "${relay_holds_leader}" --arg drained "${relay_holds_drained_node}" \
        --arg reader "${relay_holds_reader_node}" \
        '{leader: $leader, drained_node: $drained, reader_node: $reader}' >"${case_dir}/nodes.json"
    # The leader answers while the drained node is down.
    # shellcheck disable=SC2034
    cli_host="$(relay_holds_host "${relay_holds_leader}")"
}

# Keeps SHOW CLUSTER STATUS in FILE.txt and the owner and the replicas it reports for every
# scheduled unit of the domain in FILE.json.
relay_holds_units() {
    local file="$1"
    cli_command 'SHOW CLUSTER STATUS;' >"${file}.txt" 2>&1 || return 1
    jq -Rn --arg domain "domain=${relay_holds_domain}" '
        [inputs | select(startswith("- " + $domain + " ")) | ltrimstr("- ") | split(" ")
         | map(capture("^(?<key>[^=]+)=(?<value>.*)$")) | from_entries]' "${file}.txt" >"${file}.json"
}

# True when every partition of KIND NAME satisfies the jq condition CONDITION, whose $node jq expands
# and not the shell. FILE keeps what the cluster reported.
relay_holds_partitions_are() {
    local kind="$1"
    local name="$2"
    local condition="$3"
    local node="$4"
    local file="$5"
    relay_holds_units "${file}" || return 1
    jq -e --arg kind "${kind}" --arg name "${name}" --arg node "${node}" \
        --argjson partitions "${relay_holds_partitions}" \
        "[.[] | select(.kind == \$kind and .name == \$name)]
         | length == \$partitions and all(.[]; ${condition})" "${file}.json" >/dev/null
}

relay_holds_relay_on() {
    # shellcheck disable=SC2016
    relay_holds_partitions_are relay "${relay_holds_relay}" '.owner == $node' "$1" "$2"
}

relay_holds_relay_off() {
    # shellcheck disable=SC2016
    relay_holds_partitions_are relay "${relay_holds_relay}" '.owner != "-" and .owner != $node' "$1" "$2"
}

relay_holds_reader_on() {
    # shellcheck disable=SC2016
    relay_holds_partitions_are deduplicator "${relay_holds_reader}" '.owner == $node' "$1" "$2"
}

relay_holds_replicas_on() {
    # shellcheck disable=SC2016
    relay_holds_partitions_are deduplicator "${relay_holds_reader}" '.replicas == $node' "$1" "$2"
}

# Moves the graph nodes NODES names onto NODE with one RELOCATE, whose answer FILE keeps.
relay_holds_move() {
    local file="$1"
    local node="$2"
    local nodes="$3"
    relay_holds_cli "RELOCATE ${nodes} ONTO NODE ${node} IGNORE PREFERENCES;" >"${file}" 2>&1 \
        || relay_holds_fail product "the RELOCATE of ${nodes} was refused; see ${file#"${artifact_dir}/"}"
}

# Places every part before START. RELOCATE leaves a unit's replica on the node the unit comes from, so
# each part passes through the node that has to keep its replica: the deduplicator through the drained
# node, and the sources and the emitters through the reader node. The drained node then holds no
# replica but the deduplicator's, and its stop changes nothing else of this graph.
relay_holds_place() {
    local case_dir="$1"
    relay_holds_move "${case_dir}/place-edge-replicas.txt" "${relay_holds_reader_node}" "${relay_holds_edges}"
    relay_holds_move "${case_dir}/place-edges.txt" "${relay_holds_leader}" \
        "${relay_holds_edges}, RELAY chaos_holds_unique"
    relay_holds_move "${case_dir}/place-replica.txt" "${relay_holds_drained_node}" \
        "RELAY ${relay_holds_relay}, DEDUPLICATOR ${relay_holds_reader}"
    relay_holds_move "${case_dir}/place-reader.txt" "${relay_holds_reader_node}" \
        "DEDUPLICATOR ${relay_holds_reader}"
    relay_holds_relay_on "${relay_holds_drained_node}" "${case_dir}/placed" \
        || relay_holds_fail observation "the relay does not run on ${relay_holds_drained_node}; see relay-holds/placed.json"
    relay_holds_reader_on "${relay_holds_reader_node}" "${case_dir}/placed" \
        || relay_holds_fail observation "the deduplicator does not run on ${relay_holds_reader_node}; see relay-holds/placed.json"
    relay_holds_replicas_on "${relay_holds_drained_node}" "${case_dir}/placed" \
        || relay_holds_fail observation "the deduplicator's replicas are not on ${relay_holds_drained_node}; see relay-holds/placed.json"
}

# Chooses the run's branches, as many in each partition of the busy relay as in every other, so no
# partition waits for a fuller one. The cluster names the partition of every candidate.
relay_holds_choose_branches() {
    local case_dir="$1"
    local answers="${case_dir}/branches"
    mkdir -p "${answers}"
    local candidate
    local pids=()
    for ((candidate = 0; candidate < relay_holds_candidates; candidate++)); do
        relay_holds_cli "DESCRIBE RELAY ${relay_holds_relay} WHERE (branch_name = 'branch-${candidate}');" \
            >"${answers}/${candidate}.txt" 2>&1 &
        pids+=($!)
        if ((${#pids[@]} == 8)); then
            wait "${pids[@]}"
            pids=()
        fi
    done
    ((${#pids[@]} == 0)) || wait "${pids[@]}"
    for ((candidate = 0; candidate < relay_holds_candidates; candidate++)); do
        jq -Rnc --arg branch "branch-${candidate}" \
            '{branch: $branch, partition: ([inputs | capture("^partition: (?<number>[0-9]+)$").number | tonumber][0])}' \
            "${answers}/${candidate}.txt"
    done >"${case_dir}/branch-partitions.ndjson"
    relay_holds_branches="$(jq -sc --argjson partitions "${relay_holds_partitions}" \
        --argjson each "${relay_holds_branches_per_partition}" '
        map(select(.partition != null)) | group_by(.partition) | map(map(.branch)[:$each])
        | if length == $partitions and all(.[]; length == $each) then transpose | flatten
          else error("a partition has too few candidates") end' "${case_dir}/branch-partitions.ndjson")" \
        || relay_holds_fail observation 'the candidate branches do not fill every partition; see relay-holds/branch-partitions.ndjson'
}

# The records each source produced so far.
relay_holds_produced=0

# Produces the records FIRST .. FIRST + COUNT - 1 of SOURCE at once.
relay_holds_produce() {
    local source="$1"
    local first="$2"
    local count="$3"
    local fixture="${artifact_dir}/fixtures/relay-holds-${source}-${first}.ndjson"
    jq -nc --arg run_id "${run_id}" --arg source "${source}" --argjson first "${first}" \
        --argjson count "${count}" --argjson branches "${relay_holds_branches}" \
        -f "${script_dir}/fixtures/generate-relay-holds.jq" >"${fixture}"
    burst_load_produce "relay-holds-${source}" "$(relay_holds_topic "${source}")" "${fixture}"
}

# One burst of both sources at the same time, so both wait in front of the relay together.
relay_holds_burst() {
    local first="${relay_holds_produced}"
    local source pid
    local pids=()
    for source in "${relay_holds_sources[@]}"; do
        relay_holds_produce "${source}" "${first}" "${relay_holds_burst_records}" &
        pids+=($!)
    done
    for pid in "${pids[@]}"; do
        wait "${pid}" || relay_holds_fail controller "a burst from ${first} was not produced at once"
    done
    relay_holds_produced=$((first + relay_holds_burst_records))
}

# Creates every branch with a few records of each source and waits until they arrive, so no later step
# meets a branch that is being created. The first burst of a source also declares its load in the
# manifest, which has one writer at a time, so here the sources follow each other.
relay_holds_warm() {
    local case_dir="$1"
    local source
    for source in "${relay_holds_sources[@]}"; do
        relay_holds_produce "${source}" 0 "${relay_holds_warm_records}" \
            || relay_holds_fail controller "the first burst of the ${source} source was not produced"
    done
    relay_holds_produced="${relay_holds_warm_records}"
    wait_for 'the first records in both outputs' "${relay_holds_settle_bound}" \
        relay_holds_delivered "${case_dir}/warm.ndjson" \
        || relay_holds_fail product 'the graph did not deliver its first records; see relay-holds/warm.ndjson'
}

# Reads the end of every input and output topic and what each source committed, all at once, and
# appends the observation to FILE.
relay_holds_observe() {
    local file="$1"
    local reads
    reads="$(mktemp -d "${artifact_dir}/.relay-holds.XXXXXX")"
    local pids=()
    local source topic
    for source in "${relay_holds_sources[@]}"; do
        topic_end_offset "$(relay_holds_topic "${source}")" >"${reads}/${source}-end" &
        pids+=($!)
        burst_load_committed "chaos_holds_${source}" "$(relay_holds_topic "${source}")" \
            >"${reads}/${source}-committed" &
        pids+=($!)
    done
    for topic in "${relay_holds_emitters[@]}"; do
        topic_end_offset "${topic}" >"${reads}/${topic}" &
        pids+=($!)
    done
    local pid status=0
    for pid in "${pids[@]}"; do
        wait "${pid}" || status=1
    done
    if ((status == 0)); then
        jq -nc --argjson at_ms "$(epoch_ms)" --argjson produced "$((2 * relay_holds_produced))" \
            --argjson acked_end "$(<"${reads}/acked-end")" \
            --argjson acked_committed "$(<"${reads}/acked-committed")" \
            --argjson unacked_end "$(<"${reads}/unacked-end")" \
            --argjson unacked_committed "$(<"${reads}/unacked-committed")" \
            --argjson output "$(<"${reads}/chaos_holds_output")" --argjson copy "$(<"${reads}/chaos_holds_copy")" \
            '{at_ms: $at_ms, produced: $produced, acked_end: $acked_end, acked_committed: $acked_committed,
              unacked_end: $unacked_end, unacked_committed: $unacked_committed, output: $output, copy: $copy,
              confirmed: ($acked_committed == $acked_end and $unacked_committed == $unacked_end),
              delivered: ($output >= $produced and $copy >= $produced)}' >>"${file}" || status=1
    fi
    rm -rf "${reads}"
    return "${status}"
}

# True once both sources confirmed everything and both outputs hold every record. FILE holds the
# observations.
relay_holds_delivered() {
    relay_holds_observe "$1" || return 1
    jq -es '.[-1] | .confirmed and .delivered' "$1" >/dev/null
}

# True once both sources confirmed everything and both outputs hold every record, or, where a record
# is missing, once the outputs have not moved for four observations. FILE holds the observations.
relay_holds_settled() {
    local file="$1"
    relay_holds_observe "${file}" || return 1
    jq -es '.[-1] as $last
        | $last.confirmed and ($last.delivered
            or (length >= 4 and ([.[-4:][] | [.output, .copy]] | unique | length) == 1))' "${file}" >/dev/null
}

# Appends the operation NAME, requested at REQUESTED_MS and answered by now, to STEP_DIR/operations.ndjson.
# The records before END_SEQUENCE were produced before it, so the verdict counts those that arrived
# only after the request: they were on their way when the operation began.
relay_holds_record_operation() {
    local step_dir="$1"
    local name="$2"
    local requested_ms="$3"
    local end_sequence="$4"
    jq -nc --arg name "${name}" --argjson requested "${requested_ms}" --argjson answered "$(epoch_ms)" \
        --argjson end "${end_sequence}" \
        '{operation: $name, requested_ms: $requested, answered_ms: $answered, end_sequence: $end}' \
        >>"${step_dir}/operations.ndjson"
}

# Runs COMMAND... as the operation NAME of a step.
relay_holds_operation() {
    local step_dir="$1"
    local name="$2"
    shift 2
    local requested_ms
    requested_ms="$(epoch_ms)"
    "$@"
    relay_holds_record_operation "${step_dir}" "${name}" "${requested_ms}" "${relay_holds_produced}"
}

relay_holds_relocate() {
    local step_dir="$1"
    relay_holds_burst
    relay_holds_operation "${step_dir}" relocate-to-sources \
        relay_holds_move "${step_dir}/relocate-to-sources.txt" "${relay_holds_leader}" "RELAY ${relay_holds_relay}"
    relay_holds_burst
    relay_holds_operation "${step_dir}" relocate-away \
        relay_holds_move "${step_dir}/relocate-away.txt" "${relay_holds_drained_node}" "RELAY ${relay_holds_relay}"
}

relay_holds_drain_node() {
    cli_command "DRAIN NODE ${relay_holds_drained_node};" >"$1/drain.txt" 2>&1 \
        || relay_holds_fail product "DRAIN NODE ${relay_holds_drained_node} was refused; see relay-holds/drain/drain.txt"
    wait_for "the relay off ${relay_holds_drained_node}" "${relay_holds_move_bound}" \
        relay_holds_relay_off "${relay_holds_drained_node}" "$1/drained" \
        || relay_holds_fail product "DRAIN NODE ${relay_holds_drained_node} did not move the relay"
}

relay_holds_drain() {
    local step_dir="$1"
    relay_holds_burst
    relay_holds_operation "${step_dir}" drain-node relay_holds_drain_node "${step_dir}"
}

# True while fewer records than one burst holds are on their way to the slow output.
relay_holds_runs_low() {
    local output
    output="$(topic_end_offset chaos_holds_output)" || return 1
    ((2 * relay_holds_produced - output < 2 * relay_holds_burst_records))
}

# Keeps the relay full until the cluster has placed the replicas of the deduplicator's state on the
# leader, the only other node that stays.
relay_holds_await_replicas() {
    local step_dir="${relay_holds_maintenance_dir}"
    local deadline=$((SECONDS + relay_holds_replacement_bound))
    local waiting="${relay_holds_produced}"
    until relay_holds_replicas_on "${relay_holds_leader}" "${step_dir}/replaced"; do
        ((SECONDS < deadline)) \
            || relay_holds_fail product "the deduplicator's replicas were not placed again; see relay-holds/maintenance/replaced.json"
        waiting="${relay_holds_produced}"
        if relay_holds_runs_low; then
            relay_holds_burst
        fi
    done
    relay_holds_record_operation "${step_dir}" replicas-placed "$(epoch_ms)" "${waiting}"
}

# The cluster needs more than ten seconds to notice the stop and to place the replicas again. One burst
# can have passed by then, two have not.
relay_holds_bursts_before_stop() {
    relay_holds_burst
    relay_holds_burst
}

relay_holds_maintenance_dir=''
relay_holds_stop_and_start() {
    local step_dir="$1"
    relay_holds_maintenance_dir="${step_dir}"
    node_fault_stop "${step_dir}" "$(relay_holds_host "${relay_holds_drained_node}")" \
        "${relay_holds_outage_seconds}" relay_holds_bursts_before_stop relay_holds_await_replicas
}

relay_holds_maintenance() {
    local step_dir="$1"
    # The scheduler chose where the drain put the relay. Beside the deduplicator nothing it hands on
    # would reach the reader from another node.
    relay_holds_move "${step_dir}/relocate-to-sources.txt" "${relay_holds_leader}" "RELAY ${relay_holds_relay}"
    relay_holds_reader_on "${relay_holds_reader_node}" "${step_dir}/placed" \
        || relay_holds_fail observation "the deduplicator left ${relay_holds_reader_node} before the stop"
    relay_holds_replicas_on "${relay_holds_drained_node}" "${step_dir}/placed" \
        || relay_holds_fail observation "the deduplicator's replicas left ${relay_holds_drained_node} before the stop"
    relay_holds_stop_and_start "${step_dir}"
    node_fault_check_events "${step_dir}"
    cli_command "UNCORDON NODE ${relay_holds_drained_node};" >"${step_dir}/uncordon.txt" 2>&1 \
        || relay_holds_fail product "UNCORDON NODE ${relay_holds_drained_node} was refused; see relay-holds/maintenance/uncordon.txt"
}

relay_holds_alter_reader() {
    relay_holds_cli "${relay_holds_alteration}" >"$1/alter.txt" 2>&1 \
        || relay_holds_fail product "the alteration was refused; see relay-holds/alter/alter.txt"
    grep -Fq -- "${relay_holds_acknowledgement}" "$1/alter.txt" \
        || relay_holds_fail product "the alteration's answer does not acknowledge it; see relay-holds/alter/alter.txt"
}

relay_holds_alter() {
    local step_dir="$1"
    relay_holds_burst
    relay_holds_operation "${step_dir}" alter-reader relay_holds_alter_reader "${step_dir}"
}

# How a node logs that it refused what waited, by the name steps.ndjson counts it under, as an extended
# regular expression over one line: a batch of a source on the relay's own node after the relay left
# it, a delivery to the relay's node when the relay's route changed, a batch that waited for its turn
# behind such a delivery, a batch the relay handed on to the reader's node while that node changed its
# schedule, and a batch the relay's own task still held when the change ended it.
declare -A relay_holds_refusals=(
    [owner_moved]='runtime node failed a batch.*relay owner buffer is unavailable'
    [delivery_evicted]='failed to admit relay batch on its owner.*was evicted before admission'
    [channel_retired]='runtime node failed a batch.*relay channel was retired'
    [routed_delivery]='the local relay boundary rejected the batch'
    [owner_fan_out]='relay( partition)? routing changed before owner fan-out'
)

# Keeps what every node logged since SINCE in STEP_DIR, and appends STEP with its records and its
# refusals to CASE_DIR/steps.ndjson.
relay_holds_record_step() {
    local case_dir="$1"
    local step="$2"
    local since="$3"
    local first="$4"
    local refusals='{}'
    local host container_id refusal count
    for host in "${node_hosts[@]}"; do
        container_id="$(owned_service_container "${host}")" || return 1
        run_bounded 30 docker logs --since "${since}" "${container_id}" \
            >"${case_dir}/${step}/node-${host}.log" 2>&1 || return 1
        for refusal in "${!relay_holds_refusals[@]}"; do
            count="$(grep -caE -- "${relay_holds_refusals[${refusal}]}" "${case_dir}/${step}/node-${host}.log" || true)"
            refusals="$(jq -c --arg host "${host}" --arg refusal "${refusal}" --argjson count "${count}" \
                '.[$refusal][$host] = $count' <<<"${refusals}")"
        done
    done
    jq -nc --arg step "${step}" --arg since "${since}" --arg until "$(date -u +%Y-%m-%dT%H:%M:%S.%NZ)" \
        --argjson first "${first}" --argjson end "${relay_holds_produced}" --argjson refusals "${refusals}" \
        --slurpfile operations "${case_dir}/${step}/operations.ndjson" \
        '{step: $step, since: $since, until: $until, first_sequence: $first, end_sequence: $end,
          operations: $operations, refusals: $refusals}' >>"${case_dir}/steps.ndjson"
}

# Runs STEP, whose operation meets bursts of its own, and waits until those have settled, so a
# record's sequence tells the step it was in motion for.
relay_holds_step() {
    local case_dir="$1"
    local step="$2"
    phase "relay holds: ${step}"
    failure_category=product
    mkdir -p "${case_dir}/${step}"
    local since first
    since="$(date -u +%Y-%m-%dT%H:%M:%S.%NZ)"
    first="${relay_holds_produced}"
    "relay_holds_${step}" "${case_dir}/${step}"
    phase "relay holds: ${step} settles"
    failure_category=product
    wait_for "the bursts of ${step} settled" "${relay_holds_settle_bound}" \
        relay_holds_settled "${case_dir}/${step}/settle.ndjson" \
        || printf '{"step":"%s","settled":false}\n' "${step}" >>"${case_dir}/unsettled.ndjson"
    relay_holds_record_step "${case_dir}" "${step}" "${since}" "${first}" \
        || relay_holds_fail controller "the node logs of ${step} could not be read"
}

relay_holds_counters() {
    local case_dir="$1"
    local when="$2"
    capture_all_metrics "${case_dir}/metrics-${when}" \
        || relay_holds_fail controller "the metrics ${when} the run could not be read"
    local outcome_args=(--domain "${relay_holds_domain}")
    local name
    for name in "${relay_holds_ingestors[@]}"; do outcome_args+=(--ingestor "${name}"); done
    for name in "${relay_holds_emitters[@]}"; do outcome_args+=(--emitter "${name}"); done
    "${script_dir}/negative-outcomes.sh" snapshot "${outcome_args[@]}" \
        --output "${case_dir}/negative-outcomes-${when}.json" "${case_dir}/metrics-${when}"/metrics-*.txt \
        || relay_holds_fail controller "the negative-outcome counters ${when} the run could not be read"
}

# True when every operation in VERDICT_JSON met records on their way.
relay_holds_exercised() {
    jq -e 'all(.steps[].operations[].on_their_way; .acked + .unacked > 0)' "$1" >/dev/null
}

# Judges both outputs strictly and names every symptom of either once.
relay_holds_verify() {
    local case_dir="$1"
    phase 'relay holds: verdict'
    failure_category=observation
    local source topic end
    for source in "${relay_holds_sources[@]}"; do
        burst_load_accepted "relay-holds-${source}" "$(relay_holds_topic "${source}")" \
            "${artifact_dir}/traffic/relay-holds-${source}-accepted.ndjson" \
            || relay_holds_fail observation "the accepted-input ledger of the ${source} source could not be read"
    done
    local transcripts=()
    local node
    for node in "${relay_holds_leader}" "${relay_holds_reader_node}"; do
        transcripts+=(--events "${case_dir}/events-$(relay_holds_host "${node}").log")
    done
    local status
    for topic in "${relay_holds_emitters[@]}"; do
        end="$(topic_end_offset "${topic}")" \
            || relay_holds_fail observation "the output boundary of ${topic} could not be read"
        if ((end > 0)); then
            kcat -q -b broker:9092 -C -t "${topic}" -p 0 -o beginning -c "${end}" \
                >"${artifact_dir}/traffic/${topic}.ndjson" 2>"${artifact_dir}/traffic/${topic}.stderr" \
                || relay_holds_fail observation "the output ${topic} could not be read"
        else
            : >"${artifact_dir}/traffic/${topic}.ndjson"
        fi
        [[ "$(wc -l <"${artifact_dir}/traffic/${topic}.ndjson")" -eq "${end}" ]] \
            || relay_holds_fail observation "the output ledger of ${topic} does not hold its ${end} records"
        # The counters and the error events belong to the graph, so the first output's verdict has them.
        local graph_evidence=()
        if [[ "${topic}" == "${relay_holds_emitters[0]}" ]]; then
            graph_evidence=(--negative-outcomes "${case_dir}/negative-outcomes-before.json" "${case_dir}/negative-outcomes-after.json"
                --events-window "${case_dir}/events-window.json" "${transcripts[@]}")
        fi
        status=0
        "${script_dir}/verify-strict-delivery.sh" --output "${artifact_dir}/traffic/${topic}.ndjson" \
            --source "acked=${artifact_dir}/traffic/relay-holds-acked-accepted.ndjson" \
            --source "unacked=${artifact_dir}/traffic/relay-holds-unacked-accepted.ndjson" \
            ${graph_evidence[@]+"${graph_evidence[@]}"} \
            --result "${case_dir}/${topic}-delivery.json" >"${case_dir}/${topic}-delivery.txt" 2>&1 || status=$?
        ((status <= 1)) || relay_holds_fail observation "the delivery to ${topic} cannot be judged; see relay-holds/${topic}-delivery.txt"
    done
    end="$(wc -l <"${artifact_dir}/traffic/chaos_holds_output.ndjson")"
    kcat -q -b broker:9092 -C -t chaos_holds_output -p 0 -o beginning -c "${end}" -f '%T %s\n' \
        2>"${artifact_dir}/traffic/chaos_holds_output-times.stderr" \
        | jq -Rc 'index(" ") as $space | {at_ms: (.[:$space] | tonumber)} + (.[$space + 1:] | fromjson | {source, sequence})' \
            >"${case_dir}/output-times.ndjson" \
        || relay_holds_fail observation 'the times of the output could not be read'
    jq -n --slurpfile output "${case_dir}/chaos_holds_output-delivery.json" \
        --slurpfile copy "${case_dir}/chaos_holds_copy-delivery.json" --slurpfile steps "${case_dir}/steps.ndjson" \
        --slurpfile delivered "${case_dir}/output-times.ndjson" \
        -f "${script_dir}/verify-relay-holds.jq" >"${case_dir}/verdict.json" \
        || relay_holds_fail observation 'could not judge the relay-holds evidence'
    jq '{scenario, verdict_file, verdict, symptoms}' "${case_dir}/verdict.json" >"${artifact_dir}/results/symptoms.json"
    local finding
    while IFS= read -r finding; do
        recovery_finding "${case_dir}" "${finding}; see relay-holds/verdict.json"
    done < <(jq -r '.symptoms[] | "\(.name): " + ({deliveries, count} | with_entries(select(.value != null)) | tojson)' \
        "${case_dir}/verdict.json")
    if [[ "$(jq -r '.verdict' "${case_dir}/verdict.json")" == fail ]]; then
        return
    fi
    if [[ -s "${case_dir}/unsettled.ndjson" ]]; then
        relay_holds_fail observation 'a burst did not settle within its bound; see relay-holds/unsettled.ndjson'
    fi
    relay_holds_exercised "${case_dir}/verdict.json" \
        || relay_holds_fail injection 'an operation met no record on its way; see on_their_way in relay-holds/verdict.json'
}

run_relay_holds() {
    local case_dir="${artifact_dir}/relay-holds"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"

    phase 'relay holds: install and place the graph'
    failure_category=product
    relay_holds_choose_nodes "${case_dir}"
    cli_command "CREATE UNPACED DOMAIN ${relay_holds_domain};" >"${case_dir}/create-domain.txt" 2>&1 \
        || relay_holds_fail product "the domain ${relay_holds_domain} could not be created"
    cp "${script_dir}/fixtures/relay-holds.plexus" "${artifact_dir}/fixtures/relay-holds.plexus"
    relay_holds_cli "$(<"${artifact_dir}/fixtures/relay-holds.plexus")" >"${case_dir}/configure-plexus.txt" 2>&1 \
        || relay_holds_fail product 'the relay-holds graph could not be installed; see relay-holds/configure-plexus.txt'
    relay_holds_place "${case_dir}"

    phase 'relay holds: error-event observers'
    failure_category=controller
    relay_holds_with_staying_nodes events_observer_prepare "${case_dir}" \
        || relay_holds_fail controller 'the error-event observers'"'"' quiet domain could not be created; see relay-holds/observer-*.txt'
    relay_holds_with_staying_nodes events_observer_start "${case_dir}" \
        || relay_holds_fail controller 'the error-event observers did not attach'
    relay_holds_counters "${case_dir}" before
    failure_category=product
    relay_holds_cli 'START;' >"${case_dir}/start.txt" 2>&1 \
        || relay_holds_fail product "START of ${relay_holds_domain} was not acknowledged; see relay-holds/start.txt"
    relay_holds_choose_branches "${case_dir}"
    relay_holds_warm "${case_dir}"

    local step
    for step in relocate drain maintenance alter; do
        relay_holds_step "${case_dir}" "${step}"
    done

    failure_category=controller
    relay_holds_counters "${case_dir}" after
    relay_holds_with_staying_nodes events_observer_collect "${case_dir}" \
        || relay_holds_fail controller 'the error-event observers'"'"' transcripts could not be read'
    check_support_containers

    relay_holds_verify "${case_dir}"
    recovery_final_boundary
    jq --slurpfile nodes "${case_dir}/nodes.json" '{nodes: $nodes[0]} + .' "${case_dir}/verdict.json" \
        >"${artifact_dir}/results/relay-holds-progress.json"
}
