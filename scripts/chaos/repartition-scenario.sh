#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster, the baseline graph and the stateful graph
# are ready. Runs the stateful scenario's two interleaved branches, durability milestone and
# processor verdicts around a change of the stateful parametrizer's partition count. The change
# begins while the load holds, so every key it moves still lies in its previous partition; the
# fault then kills the holder or claimant and restarts it before the change retires. The fault
# after a settled claim lets one branch move before it kills the holder. Besides the processor
# verdicts the run judges each branch's order
# through a per-partition emitter, the forced recovery every unit the fault moved reports, and the
# transition's retirement once the cluster is whole.
#
# A sequential growth grows an inherited parametrizer's two Kafka sources one after the other, as an
# operator does. Growing the stateful source first opens a window in which the two disagree on their
# partition count and every reader waits; the fault kills the holder, the claimant or the leader
# inside that window and restarts it, and only once the cluster is whole does the run grow the
# profile source, so the change begins after the fault with the cluster whole.

# shellcheck source=stateful-scenario.sh
source "${script_dir}/stateful-scenario.sh"

# The partition counts, and the partition each branch lies in under each. A declared key lies in
# the first eight bytes of blake3("nervix/branch-key" followed by its canonical key JSON), read
# little-endian, modulo the count: growing four partitions to eight moves alpha from 2 to 6 and beta
# from 0 to 4. An inherited key lies in the Kafka partition its producer chose, the CRC32 of the key
# modulo the partition count under the consistent partitioner: growing twelve partitions to sixteen
# keeps alpha in 10 and moves beta from 7 to 3.
declare -A repartition_previous_unit=()
declare -A repartition_current_unit=()
if [[ "${repartition_partitioning}" == declared ]]; then
    repartition_previous=4
    repartition_current=8
    repartition_previous_unit=([alpha]=2 [beta]=0)
    repartition_current_unit=([alpha]=6 [beta]=4)
else
    repartition_previous=12
    repartition_current=16
    repartition_previous_unit=([alpha]=10 [beta]=7)
    repartition_current_unit=([alpha]=10 [beta]=3)
fi
repartition_epoch=2
repartition_branches=(alpha beta)
# The interval the settled-claim case installs once the starting checkpoints are ready.
repartition_after_claim_snapshot_interval=30s
# The profile version the materialized rows hold once the transition retired, written once the
# traffic ended. A relay owner keeps a row for the TTL after the row's last write, so this write
# keeps the rows the retirement is judged by within their TTL; an inherited relay also moves a row
# only when the row is written again.
repartition_profile_retired=$((stateful_profile_volatile + 1))
# The stateful verdicts count the units both branches use under the previous count.
# shellcheck disable=SC2034
stateful_partitions="${repartition_previous}"
# Every entity the scenario places, by the kind RELOCATE spells: the stateful graph and the emitter
# that publishes each partition of the counted relay to the same Kafka partition.
repartition_entities=("${stateful_owned_entities[@]}" 'EMITTER chaos_partitioned_emitter')
# The keyed entities that claim a key on its next record. A declared materialized relay claims every
# row when its unit of the new count starts, before any record; an inherited one on demand.
repartition_lazy_entities=('deduplicator chaos_dedup' 'window_processor chaos_window'
    'wasm_processor chaos_counter' 'inferencer chaos_running')
# The state component each keyed entity's units report when forced recovery resets them.
declare -A repartition_entity_component=(
    ['deduplicator chaos_dedup']=deduplicator
    ['window_processor chaos_window']=window_processor
    ['wasm_processor chaos_counter']=wasm_processor
    ['inferencer chaos_running']=inferencer
    ['relay chaos_profiles']=materialized_relay
)
# External budgets, in seconds. The retirement is awaited for less than the branches' 5-minute TTL
# after the last profile write, so the rows read after it are still within their TTL.
repartition_change_bound=120
repartition_claim_bound=120
repartition_describe_bound=30
repartition_retire_bound=180

repartition_fail() {
    recovery_fail "$@"
}

# The readers of the parametrizer's two co-producing Kafka sources and how many units each runs under
# the previous count, as JSON: a domain offsets reader runs one instance with each Kafka partition,
# and a consumer-group reader runs as one unit.
repartition_readers_json() {
    local units=1 entity
    [[ "${repartition_partitioning}" != inherited ]] || units="${repartition_previous}"
    for entity in "${stateful_ingestors[@]}"; do
        jq -nc --arg name "${entity##* }" --argjson units "${units}" '{name: $name, units: $units}'
    done | jq -sc .
}

# Reads DESCRIBE INGESTOR of every reader through HOST into OUTPUT.txt, one transcript after another.
repartition_readers_read() {
    local host="$1"
    local output="$2"
    local previous_host="${cli_host}"
    local status=0 entity
    : >"${output}.txt"
    cli_host="${host}"
    for entity in "${stateful_ingestors[@]}"; do
        domain_cli_command "DESCRIBE INGESTOR ${entity##* };" "${output}.stderr" >>"${output}.txt" || status=$?
        ((status == 0)) || break
        printf '\n\n' >>"${output}.txt"
    done
    cli_host="${previous_host}"
    ((status == 0))
}

# True when, read through HOST into OUTPUT.txt, every unit of every reader waits for its sources to
# agree: it is not ready, its transient error says it waits for a coherent external partition
# topology, and no instance runs on node AWAY, when one is named.
repartition_readers_waiting() {
    local host="$1"
    local output="$2"
    local away="${3:-}"
    repartition_readers_read "${host}" "${output}" || return 1
    jq -Rse -L "${script_dir}" --argjson readers "$(repartition_readers_json)" --arg away "${away}" '
        include "ingestor-units";
        readers_suspended($readers; [$away | select(length > 0)])' "${output}.txt" >/dev/null
}

# True while, read through the first node, the parametrizer keeps the previous epoch's layout, into
# OUTPUT-describe, and every reader waits for its sources to agree, into OUTPUT-readers.
repartition_window_open() {
    local output="$1"
    repartition_describe "${node_hosts[0]}" "${output}-describe" || return 1
    jq -e --argjson previous "${repartition_previous}" --argjson epoch "$((repartition_epoch - 1))" \
        '.partitions == $previous and .epoch == $epoch and .previous == null' "${output}-describe.json" >/dev/null \
        || return 1
    repartition_readers_waiting "${node_hosts[0]}" "${output}-readers"
}

# The kind SHOW CLUSTER STATUS and DESCRIBE PARAMETRIZER spell for an entity that RELOCATE names as
# ENTITY, followed by its name: `WINDOW PROCESSOR chaos_window` is `window_processor chaos_window`.
repartition_status_entity() {
    local entity="$1"
    local kind="${entity% *}"
    kind="${kind,,}"
    printf '%s %s\n' "${kind// /_}" "${entity##* }"
}

# Prints the stateful entities and both ingestors as JSON, by the kind SHOW CLUSTER STATUS spells.
repartition_entities_json() {
    local entity
    for entity in "${repartition_entities[@]}" "${stateful_ingestors[@]}"; do
        repartition_status_entity "${entity}"
    done | jq -Rcn '[inputs | split(" ") | {kind: .[0], name: .[1]}]'
}

# Prints, one per line, the units RELOCATE names to move partition PARTITION of the stateful graph:
# its unit of every entity divided into the parametrizer's partitions, and the instances that run
# with it: the per-partition emitter's and each domain offsets reader's of inherited partitions.
repartition_partition_units() {
    local partition="$1"
    local entity
    for entity in "${repartition_entities[@]}"; do
        case "${entity}" in
            'EMITTER chaos_partitioned_emitter') printf '%s INSTANCE %s\n' "${entity}" "${partition}" ;;
            EMITTER\ *) ;;
            *) printf '%s PARTITION %s\n' "${entity}" "${partition}" ;;
        esac
    done
    if [[ "${repartition_partitioning}" == inherited ]]; then
        for entity in "${stateful_ingestors[@]}"; do
            printf '%s INSTANCE %s\n' "${entity}" "${partition}"
        done
    fi
}

# Writes SHOW CLUSTER STATUS, read through HOST, to OUTPUT.txt and the units of the stateful
# entities and ingestors to OUTPUT.json.
repartition_status() {
    local host="$1"
    local output="$2"
    local previous_host="${cli_host}"
    local status=0
    rm -f "${output}.json"
    cli_host="${host}"
    cli_command 'SHOW CLUSTER STATUS;' "${output}.stderr" >"${output}.txt" || status=$?
    cli_host="${previous_host}"
    ((status == 0)) || return 1
    jq -Rs -L "${script_dir}" --argjson entities "$(repartition_entities_json)" '
        include "cluster-status-units";
        [status_units[] | select(.domain == "chaos_baseline")
         | . as $unit | select(any($entities[]; .kind == $unit.kind and .name == $unit.name))]
    ' "${output}.txt" >"${output}.json"
}

# True when, read through the first node, the stateful entities are divided into COUNT partitions and
# every unit lies on OWNER, except the units of the partitions CLAIMANT_UNITS names, which lie on
# CLAIMANT, and the units of partitions at or above PREVIOUS that the change created, which may lie
# anywhere. Ingestors lie on INGEST_NODE; a domain offsets reader of inherited partitions runs one
# instance with each partition instead.
repartition_placed() {
    local owner="$1"
    local claimant="$2"
    local claimant_units="$3"
    local ingest_node="$4"
    local count="$5"
    local previous="$6"
    local output="$7"
    repartition_status "${node_hosts[0]}" "${output}" || return 1
    local readers_follow=false
    [[ "${repartition_partitioning}" != inherited ]] || readers_follow=true
    jq -e --arg owner "${owner}" --arg claimant "${claimant}" --argjson claimant_units "${claimant_units}" \
        --arg ingest "${ingest_node}" --argjson count "${count}" --argjson previous "${previous}" \
        --argjson readers_follow "${readers_follow}" '
        def index_of: .unit | split(":")[1] | tonumber;
        . as $units
        | ($units | map(select(.kind == "relay" and .name == "chaos_state_records")
                           | {key: (index_of | tostring), value: .owner}) | from_entries) as $partition_owner
        | ($units | map(select(.kind != "ingestor" and .kind != "emitter")) | group_by([.kind, .name])
           | all(.[]; (map(.unit) | sort) == ([range(0; $count) | "partition:\(.)"] | sort)))
        and ($units | map(select(.kind == "emitter" and .name == "chaos_partitioned_emitter") | .unit) | sort)
            == ([range(0; $count) | "instance:\(.)"] | sort)
        and all($units[]; if .kind == "ingestor" then
                              (if $readers_follow then .owner == $partition_owner[index_of | tostring]
                               else .owner == $ingest end)
                          elif .unit == "single" then .owner == $owner
                          else (index_of as $index
                                | if any($claimant_units[]; . == $index) then .owner == $claimant
                                  elif $index >= $previous then (.owner | test("^node-[0-9]+$"))
                                  else .owner == $owner end) end)
    ' "${output}.json" >/dev/null
}

# Reads DESCRIBE PARAMETRIZER chaos_state_branch through HOST into OUTPUT.txt and parses it into
# OUTPUT.json. The command waits for every unit's owner without a limit of its own, so the read is
# bounded and fails when an owner does not answer in time.
repartition_describe() {
    local host="$1"
    local output="$2"
    local previous_host="${cli_host}"
    local status=0
    rm -f "${output}.json"
    cli_host="${host}"
    local compose_call_timeout="${repartition_describe_bound}"
    domain_cli_command 'DESCRIBE PARAMETRIZER chaos_state_branch;' "${output}.stderr" >"${output}.txt" || status=$?
    cli_host="${previous_host}"
    ((status == 0)) || return 1
    jq -Rs -L "${script_dir}" 'include "parametrizer-description"; parametrizer_description' \
        "${output}.txt" >"${output}.json"
}

# True once an inherited parametrizer has published the topology it observed first: DESCRIBE
# PARAMETRIZER shows the sources' partition count, and every entity it divides runs that many units.
# Until then it starts no partition unit, so nothing can be placed.
repartition_topology_published() {
    local output="$1"
    repartition_describe "${node_hosts[0]}" "${output}-describe" || return 1
    jq -e --argjson count "${repartition_previous}" \
        '.partitions == $count and .external_partitions == $count and .epoch == 1' \
        "${output}-describe.json" >/dev/null || return 1
    repartition_status "${node_hosts[0]}" "${output}-status" || return 1
    jq -e --argjson count "${repartition_previous}" '
        map(select(.kind != "ingestor" and .kind != "emitter")) | group_by([.kind, .name])
        | length > 0 and all(.[]; length == $count)' "${output}-status.json" >/dev/null
}

# True once DESCRIBE PARAMETRIZER shows the current count's epoch with the previous count still
# moving keys.
repartition_opened() {
    local output="$1"
    repartition_describe "${node_hosts[0]}" "${output}" || return 1
    jq -e --argjson previous "${repartition_previous}" --argjson current "${repartition_current}" \
        --argjson epoch "${repartition_epoch}" \
        '.partitions == $current and .epoch == $epoch and .previous == $previous' "${output}.json" >/dev/null
}

# The keys each lazily claimed entity still holds in its previous partition, one object each, as
# JSON: the moving branches, whose current partition differs from their previous one.
repartition_held_keys() {
    local entity branch claimed_branch="${1:-}"
    local entities=("${repartition_lazy_entities[@]}")
    if [[ "${repartition_partitioning}" != declared ]]; then
        entities+=('relay chaos_profiles')
    fi
    for entity in "${entities[@]}"; do
        for branch in "${repartition_branches[@]}"; do
            [[ "${branch}" != "${claimed_branch}" ]] || continue
            # An inherited holder cannot tell where a key's next record will place it, so it holds
            # every key until that record arrives, a key that stays in its partition included.
            if [[ "${repartition_partitioning}" == declared \
                && "${repartition_previous_unit[${branch}]}" == "${repartition_current_unit[${branch}]}" ]]; then
                continue
            fi
            jq -nc --arg kind "${entity% *}" --arg name "${entity##* }" --arg branch "${branch}" \
                --argjson unit "${repartition_previous_unit[${branch}]}" \
                '{kind: $kind, name: $name, unit: $unit, branch_name: $branch}'
        done
    done | jq -sc .
}

# True once every moving key is still held by each lazily claimed entity's previous unit, no unit
# claims one, and, for a declared change, the materialized relay has claimed every row: none of its
# units holds or claims a key.
repartition_keys_in_place() {
    local output="$1"
    repartition_describe "${node_hosts[0]}" "${output}" || return 1
    jq -e --argjson held "$(repartition_held_keys)" --arg partitioning "${repartition_partitioning}" '
        . as $describe
        | all($held[]; . as $key
              | any($describe.units[]; .kind == $key.kind and .name == $key.name and .unit == $key.unit
                                       and (.held // 0) >= 1))
        and all(.units[]; .unavailable == null)
        and ($partitioning != "declared"
             or all(.units[] | select(.kind == "relay" and .name == "chaos_profiles");
                    .held == 0 and .claiming == 0))
    ' "${output}.json" >/dev/null
}

# True once no unit of the materialized relay holds or claims a row outside its partition: every
# row of a declared change has moved to the unit of the new count that claims it eagerly.
repartition_rows_claimed() {
    local output="$1"
    repartition_describe "${node_hosts[0]}" "${output}" || return 1
    jq -e '[.units[] | select(.kind == "relay" and .name == "chaos_profiles")] as $units
           | ($units | length) > 0 and all($units[]; .held == 0 and .claiming == 0)' "${output}.json" >/dev/null
}

# Checks the holder of the branch moved before the fault. Before the fault the claimant also
# reports the claim. After promotion the elected holder reports its recovered holdings.
repartition_claimed_branch_forgotten() {
    local input="$1"
    local require_claim="$2"
    local branch="${repartition_claimed_branch}"
    local entities
    entities="$(printf '%s\n' "${repartition_lazy_entities[@]}" | jq -Rsc 'split("\n")[:-1]')"
    jq -e --argjson entities "${entities}" --argjson require_claim "${require_claim}" \
        --argjson holder "${repartition_previous_unit[${branch}]}" \
        --argjson claimant "${repartition_current_unit[${branch}]}" '
        . as $status
        | .previous != null
          and all($entities[]; split(" ") as $entity
              | any($status.units[]; .kind == $entity[0] and .name == $entity[1]
                    and .unit == $holder and .held == 0)
                and (($require_claim | not) or any($status.units[];
                    .kind == $entity[0] and .name == $entity[1] and .unit == $claimant
                    and .claimed > 0 and .claiming == 0)))
          and ([.units[] | select(.kind == "relay" and .name == "chaos_profiles")]
               | length > 0 and all(.[]; .held == 0 and .claiming == 0))
    ' "${input}" >/dev/null
}

repartition_wait_for_claim() {
    local output="$1"
    repartition_describe "${node_hosts[0]}" "${output}" || return 1
    repartition_claimed_branch_forgotten "${output}.json" true
}

repartition_recovered_holdings() {
    local output="$1"
    repartition_describe "${stateful_survivor}" "${output}" || return 1
    jq -e '.previous != null and (.units | length > 0) and all(.units[]; .unavailable == null)' \
        "${output}.json" >/dev/null
}

# True once DESCRIBE PARAMETRIZER shows the current count's epoch with no previous count.
repartition_retired() {
    local output="$1"
    repartition_describe "${node_hosts[0]}" "${output}" || return 1
    jq -e --argjson current "${repartition_current}" --argjson epoch "${repartition_epoch}" \
        '.partitions == $current and .epoch == $epoch and .previous == null' "${output}.json" >/dev/null
}

# The partitions a moving branch's state lies in under the current count, as JSON: the units its
# claimant runs on.
repartition_claimant_units() {
    local branch
    for branch in "${repartition_branches[@]}"; do
        if [[ "${repartition_previous_unit[${branch}]}" != "${repartition_current_unit[${branch}]}" ]]; then
            printf '%s\n' "${repartition_current_unit[${branch}]}"
        fi
    done | jq -Rcn '[inputs | tonumber] | unique'
}

# Publishes one profile version for both branches. An inherited run keys each profile by its branch,
# so the row lies in the partition the branch's records lie in.
repartition_publish_profiles() {
    local version="$1"
    local output="$2"
    if [[ "${repartition_partitioning}" == declared ]]; then
        stateful_publish_profiles "${version}" "${output}"
        return
    fi
    jq -rn --argjson version "${version}" \
        '"alpha", "beta" | . + "\t" + ({branch_name: ., profile_version: $version} | tojson)' \
        >"${output}.keyed"
    kcat -b broker:9092 -P -t chaos_profile_input -K '\t' -X topic.partitioner=consistent \
        <"${output}.keyed" >"${output}.producer.txt" 2>&1 \
        || repartition_fail setup "the profile producer did not accept version ${version}"
}

# The stateful source's end: the end offsets of all its partitions, summed.
repartition_source_end() {
    if [[ "${repartition_partitioning}" == declared ]]; then
        stateful_source_end
        return
    fi
    repartition_topic_offsets chaos_state_input | jq 'add'
}

# True once the stateful source holds at least COUNT records.
repartition_source_reached() {
    local count="$1"
    local current
    current="$(repartition_source_end)" || return 1
    [[ "${current}" =~ ^[0-9]+$ ]] && ((current >= count))
}

# True when consumer group GROUP has committed every partition of TOPIC to its end with no lag, and
# the committed offsets sum to EXPECTED. A partition no record reached has nothing to commit.
repartition_group_committed() {
    local group="$1"
    local topic="$2"
    local expected="$3"
    local output="$4"
    broker_admin /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server broker:9092 \
        --group "${group}" --describe >"${output}" 2>&1 || return 1
    awk -v topic="${topic}" -v expected="${expected}" '
        $2 == topic && $3 ~ /^[0-9]+$/ {
            found = 1
            if ($5 == "0" && ($4 == "-" || $4 == "0")) { next }
            if ($4 != $5 || $6 != "0") { behind = 1 }
            committed += $4
        }
        END { exit !(found && !behind && committed == expected) }
    ' "${output}"
}

# True when every record the stateful source holds up to COUNT has been acknowledged. Domain offsets
# stay inside Nervix, so that source counts as acknowledged once the counted output, which the
# source waits for, holds one row for each of its records; a consumer group must commit them.
repartition_source_acknowledged() {
    local count="$1"
    local output="$2"
    case "${repartition_partitioning}" in
        declared) stateful_group_committed chaos_stateful chaos_state_input "${count}" "${output}" ;;
        inherited-group) repartition_group_committed chaos_stateful chaos_state_input "${count}" "${output}" ;;
        inherited)
            local counted
            counted="$(topic_end_offset chaos_counted_output)" || return 1
            printf 'counted output end: %s\n' "${counted}" >"${output}"
            [[ "${counted}" == "${count}" ]]
            ;;
    esac
}

# The level the open change needs before its fault. The fault kills one node, whose units are
# promoted from the copies of nodes that keep running, so nothing has to be forced to a disk. A
# cluster without replicas has no such copy, and only the owner's own can be asked for.
repartition_change_level() {
    if ((${CHAOS_REPLICA_COUNT:-0} > 0)); then
        printf 'IN MEMORY TO ALL REPLICAS\n'
    else
        printf 'DURABLE TO OWNER\n'
    fi
}

# The stateful milestone. A declared run's sources hold one partition, so it is the stateful
# scenario's own; an inherited run reads every partition of both sources and acknowledges the domain
# offsets reader's records through its counted output.
repartition_milestone() {
    local case_dir="$1"
    if [[ "${repartition_partitioning}" == declared ]]; then
        stateful_milestone "${case_dir}"
        return
    fi
    local milestone_dir="${case_dir}/milestone"
    mkdir -p "${milestone_dir}"
    phase 'repartition: durability milestone'
    wait_for "stateful source past ${stateful_hold_requested_at} records" "${stateful_phase_bound}" \
        repartition_source_reached "${stateful_hold_requested_at}"
    stateful_hold_after "${stateful_milestone_records}"
    wait_for "stateful source holding at ${stateful_milestone_records} records" 60 \
        repartition_source_reached "${stateful_milestone_records}"
    local held_end="" previous="" stable=0
    local deadline=$((SECONDS + 30))
    while ((SECONDS < deadline)); do
        held_end="$(repartition_source_end)" || held_end=""
        if [[ "${held_end}" == "${previous}" && -n "${held_end}" ]]; then
            stable=$((stable + 1))
        else
            stable=0
        fi
        ((stable >= 3)) && break
        previous="${held_end}"
        sleep 1
    done
    [[ "${held_end}" == "${stateful_milestone_records}" ]] \
        || repartition_fail controller "the stateful load held at ${held_end:-no} records instead of ${stateful_milestone_records}"
    stateful_load_running
    wait_for 'stateful source acknowledged through the milestone' "${stateful_drain_bound}" \
        repartition_source_acknowledged "${held_end}" "${milestone_dir}/state-acknowledged.txt" \
        || repartition_fail product 'the stateful source was not acknowledged through the milestone'
    if [[ "${repartition_partitioning}" == inherited-group ]]; then
        local profile_end
        profile_end="$(repartition_topic_offsets chaos_profile_input | jq 'add')"
        wait_for 'profile source committed through its end' "${stateful_drain_bound}" \
            repartition_group_committed chaos_profiles chaos_profile_input "${profile_end}" \
            "${milestone_dir}/profile-group.txt" \
            || repartition_fail product 'the profile source was not acknowledged through its end'
    fi
    wait_for 'stateful outputs stable' 60 stateful_outputs_stable "${milestone_dir}/outputs.json" \
        || repartition_fail product 'stateful outputs kept changing after the source drained'
    local reader="${node_hosts[0]}"
    wait_for "materialized profile version ${stateful_profile_milestone} for both branches" 60 \
        stateful_profiles_at "${stateful_profile_milestone}" "${reader}" "${milestone_dir}/profiles" \
        || repartition_fail product 'the materialized relay did not hold the milestone profile version'
    # As in stateful_milestone, the answer covers all state the verdicts call durable. An inherited
    # run's domain offsets belong to it, which nothing outside Nervix shows.
    local sync_level sync_started_ms sync_answered_ms
    sync_level="$(stateful_milestone_level)"
    sync_started_ms="$(epoch_ms)"
    stateful_sync "${sync_level}" "${milestone_dir}/sync.txt" \
        || repartition_fail product "SYNC ${sync_level} did not reach its level at the milestone; see repartition/milestone/sync.txt"
    sync_answered_ms="$(epoch_ms)"
    # The guest's own state page shows what the answer said of the guest. It counts a copy once the
    # replica's report has reached the owner, which can be a moment after the answer.
    wait_for "the newest guest saves on the owner's disk and every replica" 60 \
        stateful_guest_saves_copied "${reader}" "${milestone_dir}/wasm-saves.json" \
        || repartition_fail product "the WASM processor did not report its newest saves on the owner's disk and every replica at the milestone"
    stateful_outputs_stable "${milestone_dir}/outputs-after-sync.json" \
        && cmp -s "${milestone_dir}/outputs.json" "${milestone_dir}/outputs-after-sync.json" \
        || repartition_fail product 'stateful outputs changed while the milestone was saved'
    stateful_milestone_records_observed="${held_end}"
    jq -n \
        --argjson records "${held_end}" \
        --arg partitioning "${repartition_partitioning}" \
        --arg sync_level "${sync_level}" \
        --argjson sync_ms "$((sync_answered_ms - sync_started_ms))" \
        --slurpfile outputs "${milestone_dir}/outputs-after-sync.json" \
        --slurpfile saves "${milestone_dir}/wasm-saves.json" \
        --slurpfile profiles "${milestone_dir}/profiles.json" \
        '{source_records: $records,
          committed: (if $partitioning == "inherited-group" then {chaos_stateful: $records} else null end),
          acknowledged: (if $partitioning == "inherited" then "the counted output held one row for each source record" else "committed by the consumer group" end),
          outputs: $outputs[0],
          sync: {level: $sync_level, answered_after_ms: $sync_ms},
          wasm_saves: [$saves[0].units[].wasm | {checkpoints, branches: [.branches[].checkpoint]}],
          materialized_profiles: $profiles[0],
          evidence: ["milestone/state-acknowledged.txt", "milestone/outputs.json",
                     "milestone/profiles.txt", "milestone/sync.txt", "milestone/wasm-saves.txt",
                     "milestone/outputs-after-sync.json"]}' \
        >"${case_dir}/milestone.json"
}

# Writes the load's pacing across every partition of the stateful source: its records in create-time
# order, numbered as one sequence, for the pacing verdict.
repartition_record_load_pacing() {
    local count="$1"
    local timestamps="${artifact_dir}/traffic/state-load-timestamps.txt"
    local scenario_category="${failure_category}"
    failure_category=controller
    kcat -q -b broker:9092 -C -t chaos_state_input -o beginning -c "${count}" -f '%T\n' \
        2>"${artifact_dir}/traffic/state-load-timestamps.stderr" \
        | sort -n | awk '{ print $1, NR - 1 }' >"${timestamps}"
    [[ "$(wc -l <"${timestamps}")" -eq "${count}" ]] || return 1
    failure_category="${scenario_category}"
    "${script_dir}/verify-load-pacing.sh" "${timestamps}" "${CHAOS_STATE_LOAD_INTERVAL_MS}" \
        "${artifact_dir}/results/state-load-pacing.json" \
        >"${artifact_dir}/results/state-load-pacing.txt" 2>&1 \
        || load_pacing_failures+=(state-load)
}

# The stateful final boundary. A declared run's is the stateful scenario's own; an inherited run
# reads its source's every partition into the accepted-input ledger, in source order.
repartition_final_boundary() {
    local case_dir="$1"
    if [[ "${repartition_partitioning}" == declared ]]; then
        stateful_final_boundary "${case_dir}"
        return
    fi
    phase 'repartition: final traffic boundary'
    local target=$((stateful_milestone_records_observed + stateful_records_after_milestone))
    if ((stateful_recovered_source + stateful_records_after_recovery > target)); then
        target=$((stateful_recovered_source + stateful_records_after_recovery))
    fi
    ((target <= stateful_fixture_records)) \
        || repartition_fail setup "the stateful fixture of ${stateful_fixture_records} records cannot reach ${target} records"
    stateful_load_running
    wait_for "stateful source reached ${target} records" "${stateful_phase_bound}" \
        repartition_source_reached "${target}" \
        || repartition_fail setup 'the stateful load did not reach its final boundary'
    touch "${artifact_dir}/traffic/stop-state-load"
    local load_id
    load_id="$(owned_service_container state-load)" || return 1
    wait_for 'stateful load flushed and exited' 40 load_exited_cleanly "${load_id}"
    run_bounded 20 docker logs "${load_id}" >"${artifact_dir}/traffic/state-producer.log" 2>&1
    local state_end
    state_end="$(repartition_source_end)"
    [[ "${state_end}" =~ ^[0-9]+$ && "${state_end}" -le "${stateful_fixture_records}" ]] \
        || repartition_fail product 'the stateful source boundary exceeded the bounded fixture'
    kcat -q -b broker:9092 -C -t chaos_state_input -o beginning -c "${state_end}" \
        2>"${case_dir}/state-source.stderr" \
        | jq -c -s 'sort_by(.sequence)[]' >"${artifact_dir}/traffic/state-accepted-input.ndjson"
    [[ "$(wc -l <"${artifact_dir}/traffic/state-accepted-input.ndjson")" -eq "${state_end}" ]] \
        || repartition_fail product 'the stateful accepted-input ledger did not cover the source boundary'
    repartition_record_load_pacing "${state_end}"
    wait_for "stateful source acknowledged through ${state_end}" "${stateful_drain_bound}" \
        repartition_source_acknowledged_at_end "${state_end}" "${case_dir}/final-state-acknowledged.txt" \
        || recovery_finding "${case_dir}" "the stateful source was not acknowledged through its final boundary ${state_end}"
    wait_for 'stateful outputs stable' 90 stateful_outputs_stable "${case_dir}/final-outputs.json" \
        || repartition_fail product 'stateful outputs did not settle after the source drained'
    local topic count
    for topic in "${stateful_output_topics[@]}"; do
        count="$(jq -r --arg topic "${topic}" '.[$topic]' "${case_dir}/final-outputs.json")"
        if ((count > 0)); then
            kcat -q -b broker:9092 -C -t "${topic}" -p 0 -o beginning -c "${count}" \
                >"${artifact_dir}/traffic/${topic}.ndjson" 2>"${case_dir}/${topic}.stderr"
        else
            : >"${artifact_dir}/traffic/${topic}.ndjson"
        fi
        [[ "$(wc -l <"${artifact_dir}/traffic/${topic}.ndjson")" -eq "${count}" ]] \
            || repartition_fail product "the ${topic} ledger did not cover its final boundary"
    done
    stateful_final_source="${state_end}"
}

# At the final boundary every record must be acknowledged: a consumer group commits the end of every
# partition, and the domain offsets reader's counted output holds at least one row for each record.
repartition_source_acknowledged_at_end() {
    local count="$1"
    local output="$2"
    if [[ "${repartition_partitioning}" == inherited-group ]]; then
        repartition_group_committed chaos_stateful chaos_state_input "${count}" "${output}"
        return
    fi
    local counted
    counted="$(topic_end_offset chaos_counted_output)" || return 1
    printf 'counted output end: %s\n' "${counted}" >"${output}"
    [[ "${counted}" =~ ^[0-9]+$ ]] && ((counted >= count))
}

# Prints the end offset of each partition of TOPIC as one JSON object keyed by partition.
repartition_topic_offsets() {
    local topic="$1"
    local listing
    listing="$(broker_offset_query /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server broker:9092 \
        --topic "${topic}" 2>/dev/null)" || return 1
    awk -F: -v topic="${topic}" '$1 == topic && $2 ~ /^[0-9]+$/ && $3 ~ /^[0-9]+$/ { print $2, $3 }' \
        <<<"${listing}" \
        | jq -Rcn '[inputs | split(" ") | {key: .[0], value: (.[1] | tonumber)}]
                   | if length == 0 then error("no partition offsets") else from_entries end'
}

# Changes the partition count: a declared parametrizer through ALTER PARAMETRIZER, an inherited one
# by growing both of its Kafka sources in one administration request, so the leader never observes
# the two with different counts. A sequential growth grows only the stateful source here, which
# opens the window in which the two disagree; repartition_close_window grows the other.
repartition_change() {
    local case_dir="$1"
    local change_ms
    change_ms="$(epoch_ms)"
    if [[ "${repartition_partitioning}" == declared ]]; then
        domain_cli_command "ALTER PARAMETRIZER chaos_state_branch SET PARTITIONS ${repartition_current};" \
            >"${case_dir}/change/alter.txt" 2>&1 \
            || repartition_fail product 'ALTER PARAMETRIZER did not change the partition count'
    elif [[ "${repartition_growth}" == sequential ]]; then
        repartition_window_opened_at="$(date -u +%Y-%m-%dT%H:%M:%S.%NZ)"
        repartition_grow_source chaos_state_input "${case_dir}/change/grow-state-topic.txt"
    else
        broker_admin /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker:9092 --alter \
            --topic '^chaos_(state|profile)_input$' --partitions "${repartition_current}" \
            >"${case_dir}/change/grow-topics.txt" 2>&1 \
            || repartition_fail setup 'the broker did not grow the stateful Kafka sources'
    fi
    repartition_change_ms="${change_ms}"
}

# Grows the Kafka topic TOPIC alone to the current count, writing the broker's answer to OUTPUT.
repartition_grow_source() {
    local topic="$1"
    local output="$2"
    broker_admin /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker:9092 --alter \
        --topic "^${topic}\$" --partitions "${repartition_current}" >"${output}" 2>&1 \
        || repartition_fail setup "the broker did not grow ${topic} to ${repartition_current} partitions"
}

# Closes the window of a sequential growth: grows the profile source to the count the stateful source
# already has, so the two agree again.
repartition_close_window() {
    local case_dir="$1"
    repartition_window_closed_at="$(date -u +%Y-%m-%dT%H:%M:%S.%NZ)"
    repartition_window_closed_ms="$(epoch_ms)"
    repartition_grow_source chaos_profile_input "${case_dir}/change/grow-profile-topic.txt"
}

# Records the end offsets of the stateful source and outputs and the committed source at the moment
# the fault starts, counting every partition of the source.
repartition_record_fault_start() {
    local case_dir="$1"
    if [[ "${repartition_partitioning}" == declared ]]; then
        stateful_record_fault_start "${case_dir}"
        return
    fi
    stateful_fault_committed=""
    if [[ "${repartition_partitioning}" == inherited-group ]]; then
        broker_admin /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server broker:9092 \
            --group chaos_stateful --describe >"${case_dir}/fault-state-group.txt" 2>&1 || true
        stateful_fault_committed="$(awk '$2 == "chaos_state_input" && $4 ~ /^[0-9]+$/ { sum += $4; found = 1 }
            END { if (found) print sum }' "${case_dir}/fault-state-group.txt")"
    fi
    stateful_pre_fault_outputs="$(stateful_output_offsets)" \
        || repartition_fail setup 'stateful output offsets were unavailable before the fault'
    stateful_fault_source="$(repartition_source_end)"
    [[ "${stateful_fault_source}" =~ ^[0-9]+$ ]] \
        || repartition_fail setup 'the stateful source offset was unavailable before the fault'
}

# True when, read through the first node, every stateful unit and ingestor instance has a live owner.
repartition_all_owned() {
    local output="$1"
    repartition_status "${node_hosts[0]}" "${output}" || return 1
    jq -e 'length > 0 and all(.[]; .owner | test("^node-[0-9]+$"))' "${output}.json" >/dev/null
}

# Waits until the cluster has settled after the fault, every stateful unit has a live owner and the
# stateful outputs advance again, then records where the source stood and the cluster status the
# recovery verdict reads.
repartition_recover() {
    local case_dir="$1"
    phase 'repartition: public recovery'
    failure_category=product
    mkdir -p "${case_dir}/recovered"
    wait_for 'every node caught up, connected and executing' "${stateful_settle_bound}" \
        cluster_settled_and_connected "${case_dir}/recovered" \
        || repartition_fail product "the cluster did not settle within ${stateful_settle_bound}s after the fault"
    stateful_settled_ms="$(( $(epoch_ms) - node_fault_started_ms ))"
    wait_for 'every stateful unit owned by a live node' 60 \
        repartition_all_owned "${case_dir}/recovered/placement" \
        || repartition_fail product 'stateful units were left without an owner after recovery'
    local before
    before="$(topic_end_offset chaos_counted_output)"
    wait_for 'stateful outputs advanced after recovery' "${stateful_delivery_bound}" \
        topic_progressed chaos_counted_output "${before}" \
        || repartition_fail product 'stateful outputs did not advance after recovery'
    stateful_recovered_source="$(repartition_source_end)"
    [[ "${stateful_recovered_source}" =~ ^[0-9]+$ ]] \
        || repartition_fail setup 'the stateful source offset was unavailable after recovery'
    stateful_recovered_ms="$(( $(epoch_ms) - node_fault_started_ms ))"
    cp "${case_dir}/recovered/placement.txt" "${case_dir}/recovered/cluster-status.txt"
}

# Releases the held stateful load. Each moving key's next record then reaches its claimant, which
# claims the key from its holder.
repartition_release_load() {
    rm -f "${artifact_dir}/traffic/hold-state-load"
    repartition_released_ms="$(epoch_ms)"
}

# Runs as the fault's BEFORE hook, immediately before anything is injected: reads the transition and
# every unit's owner and records where the source and outputs stood. A run without a fault releases
# the load here. Holder-crash-after-claim releases one record before the fault. The other node
# faults release the load once the node is down, so their claims wait for the killed node's units.
repartition_before_fault() {
    local case_dir="${stateful_case_dir}"
    repartition_describe "${node_hosts[0]}" "${case_dir}/fault/at-fault" \
        || repartition_fail injection 'DESCRIBE PARAMETRIZER was unavailable immediately before the fault'
    if [[ "${fault}" == holder-crash-after-claim ]]; then
        repartition_claimed_branch_forgotten "${case_dir}/fault/at-fault.json" true \
            || repartition_fail injection 'the holder still has the claimed key at the fault boundary'
    fi
    repartition_status "${node_hosts[0]}" "${case_dir}/fault/status-before" \
        || repartition_fail injection 'SHOW CLUSTER STATUS was unavailable immediately before the fault'
    repartition_record_fault_start "${case_dir}"
    repartition_partitioned_at_fault="$(repartition_topic_offsets chaos_partitioned_output)" \
        || repartition_fail setup 'the partitioned output offsets were unavailable before the fault'
    # A sequential growth's fault lands while the sources disagree, which every reader shows.
    if [[ "${repartition_growth}" == sequential ]]; then
        repartition_readers_read "${node_hosts[0]}" "${case_dir}/fault/readers-at-fault" \
            || repartition_fail injection 'DESCRIBE INGESTOR was unavailable immediately before the fault'
    fi
    if [[ "${fault}" == none ]]; then
        repartition_release_load
    fi
}

# True when TARGET owned a stateful unit or reader immediately before the fault.
repartition_target_owned() {
    local target="$1"
    jq -e --arg target "${target}" 'any(.[]; .owner == $target)' \
        "${stateful_case_dir}/fault/status-before.json" >/dev/null
}

# True when, read through HOST, every stateful unit TARGET owned before the fault has another live
# owner and reports its forced recovery from TARGET.
repartition_moved_off() {
    local target="$1"
    local host="$2"
    local output="$3"
    repartition_status "${host}" "${output}" || return 1
    jq -e --arg target "${target}" --slurpfile before "${stateful_case_dir}/fault/status-before.json" '
        . as $after
        | [$before[0][] | select(.owner == $target)] as $moved
        | ($moved | length) > 0
          and all($moved[]; . as $unit
                  | any($after[]; .kind == $unit.kind and .name == $unit.name and .unit == $unit.unit
                                  and .owner != $target and (.owner | test("^node-[0-9]+$"))
                                  and .transition_from == $target))
    ' "${output}.json" >/dev/null
}

# Runs as the fault's DURING hook, once the kill is proven: releases the load, so the moving keys'
# next records reach their claimants while the target is down; then the survivors settle, every unit
# of the target fails over and reports it, and the stateful outputs advance on the survivors. Under
# a sequential growth the sources still disagree, so the released records wait in their source and
# every reader, on whichever live node now runs it, keeps waiting instead. A killed leader need not
# have owned a stateful unit.
repartition_failover() {
    local case_dir="${stateful_case_dir}"
    local target_node="${stateful_target_node}"
    local survivor="${stateful_survivor}"
    if [[ "${fault}" != holder-crash-after-claim ]]; then
        repartition_release_load
    fi
    wait_for 'survivors agree on a caught-up leader' 90 \
        survivors_settled "nervix-${target_node##*-}" "${case_dir}" \
        || repartition_fail product "the survivors did not settle while ${target_node} was down"
    if [[ "${fault}" != leader-crash ]] || repartition_target_owned "${target_node}"; then
        wait_for "stateful units moved off ${target_node} with their recovery reported" "${stateful_failover_bound}" \
            repartition_moved_off "${target_node}" "${survivor}" "${case_dir}/fault/status-during" \
            || repartition_fail product "the stateful units did not fail over from ${target_node}"
    fi
    stateful_failover_ms="$(( $(epoch_ms) - node_fault_started_ms ))"
    if [[ "${fault}" == holder-crash-after-claim ]]; then
        wait_for 'promoted holders report their holdings' "${repartition_claim_bound}" \
            repartition_recovered_holdings "${case_dir}/fault/recovered-holdings" \
            || repartition_fail product 'the promoted holders did not report their holdings'
        repartition_claimed_branch_forgotten "${case_dir}/fault/recovered-holdings.json" false \
            || recovery_finding "${case_dir}" "a promoted holder kept the claimed ${repartition_claimed_branch} branch"
        repartition_release_load
    fi
    if [[ "${repartition_growth}" == sequential ]]; then
        wait_for "every reader waiting on a live node while ${target_node} is down" "${stateful_failover_bound}" \
            repartition_readers_waiting "${survivor}" "${case_dir}/fault/readers-during" "${target_node}" \
            || recovery_finding "${case_dir}" "a reader did not keep waiting for its sources to agree while ${target_node} was down"
        return 0
    fi
    local counted_before
    counted_before="$(topic_end_offset chaos_counted_output)"
    wait_for 'stateful outputs advanced on the survivors' "${stateful_delivery_bound}" \
        topic_progressed chaos_counted_output "${counted_before}" \
        || recovery_finding "${case_dir}" 'stateful outputs did not advance on the survivors during the fault'
}

# Waits, under a sequential growth, until the cluster is whole again while the sources still
# disagree: every node settled and connected after a node fault, and every stateful unit and reader
# owned by a live node, whose status the recovery verdict reads. The load must have offered records
# since the fault began, and nothing may have reached the stateful outputs: every reader still waits.
# The run then reads, immediately before the second source grows, the parametrizer and every reader
# the transition verdict judges.
repartition_window_whole() {
    local case_dir="$1"
    phase 'repartition: whole cluster while the sources disagree'
    failure_category=product
    mkdir -p "${case_dir}/recovered"
    if [[ "${fault}" != none ]]; then
        wait_for 'every node caught up, connected and executing' "${stateful_settle_bound}" \
            cluster_settled_and_connected "${case_dir}/recovered" \
            || repartition_fail product "the cluster did not settle within ${stateful_settle_bound}s after the fault"
        stateful_settled_ms="$(( $(epoch_ms) - node_fault_started_ms ))"
    fi
    wait_for 'every stateful unit owned by a live node' 60 \
        repartition_all_owned "${case_dir}/recovered/placement" \
        || repartition_fail product 'stateful units were left without an owner after recovery'
    cp "${case_dir}/recovered/placement.txt" "${case_dir}/recovered/cluster-status.txt"
    wait_for 'records offered while the sources disagree' 60 \
        repartition_source_reached "$((stateful_fault_source + 1))" \
        || repartition_fail controller 'the load offered no record while the sources disagreed'
    # The transition verdict judges the last read, so a reader that does not wait is not a second
    # finding here.
    wait_for 'every reader waiting for its sources to agree' "${stateful_settle_bound}" \
        repartition_readers_waiting "${node_hosts[0]}" "${case_dir}/change/readers-before-close" || true
    repartition_describe "${node_hosts[0]}" "${case_dir}/change/before-close" \
        || repartition_fail product 'DESCRIBE PARAMETRIZER was unavailable before the second source grew'
    local outputs
    outputs="$(stateful_output_offsets)" \
        || repartition_fail setup 'stateful output offsets were unavailable before the second source grew'
    [[ "${outputs}" == "${stateful_pre_fault_outputs}" ]] \
        || recovery_finding "${case_dir}" 'a stateful output advanced while the sources disagreed'
    local window_end
    window_end="$(repartition_source_end)"
    [[ "${window_end}" =~ ^[0-9]+$ ]] \
        || repartition_fail setup 'the stateful source offset was unavailable before the second source grew'
    repartition_window_records=$((window_end - stateful_fault_source))
}

# Waits, once a sequential growth's sources agree, for the readers to resume: the stateful outputs
# advance with the records the load offered while the sources disagreed. Records where the source
# then stood.
repartition_resumed() {
    local case_dir="$1"
    phase 'repartition: readers resumed'
    local counted_at_fault
    counted_at_fault="$(jq -r '.chaos_counted_output' <<<"${stateful_pre_fault_outputs}")"
    wait_for 'stateful outputs advanced once the sources agreed' "${stateful_delivery_bound}" \
        topic_progressed chaos_counted_output "${counted_at_fault}" \
        || repartition_fail product 'stateful outputs did not advance once the sources agreed'
    stateful_recovered_source="$(repartition_source_end)"
    [[ "${stateful_recovered_source}" =~ ^[0-9]+$ ]] \
        || repartition_fail setup 'the stateful source offset was unavailable once the sources agreed'
    stateful_recovered_ms="$(( $(epoch_ms) - node_fault_started_ms ))"
}

# Reads every record of the partitioned output, with its partition and offset, once the output's
# offsets stayed equal across two reads.
repartition_partitioned_ledger() {
    local case_dir="$1"
    local ledger="${artifact_dir}/traffic/chaos_partitioned_output.ndjson"
    local first second
    first="$(repartition_topic_offsets chaos_partitioned_output)" || return 1
    sleep 2
    second="$(repartition_topic_offsets chaos_partitioned_output)" || return 1
    [[ "${first}" == "${second}" ]] || return 1
    printf '%s\n' "${second}" >"${case_dir}/final-partitioned-offsets.json"
    local total
    total="$(jq 'add' <<<"${second}")"
    if ((total > 0)); then
        kcat -q -b broker:9092 -C -t chaos_partitioned_output -o beginning -c "${total}" \
            -f '{"partition":%p,"offset":%o,"record":%s}\n' \
            >"${ledger}" 2>"${case_dir}/chaos_partitioned_output.stderr" || return 1
    else
        : >"${ledger}"
    fi
    [[ "$(wc -l <"${ledger}")" -eq "${total}" ]] && jq -e -s 'all(.[]; .record | type == "object")' \
        "${ledger}" >/dev/null 2>&1
}

# Waits for the transition to retire once the traffic ended and the cluster is whole, then keeps
# every node's metrics and log.
repartition_retirement() {
    local case_dir="$1"
    phase 'repartition: transition retirement'
    wait_for 'the partition transition retired' "${repartition_retire_bound}" \
        repartition_retired "${case_dir}/change/retired" \
        || recovery_finding "${case_dir}" 'the partition transition did not retire once the cluster was whole'
    # Both branches' profile rows must have moved with their keys, not merely left their holders,
    # and hold the version written once the traffic ended.
    wait_for "materialized profile version ${repartition_profile_retired} for both branches" 90 \
        stateful_profiles_at "${repartition_profile_retired}" "${node_hosts[0]}" "${case_dir}/change/profiles-retired" \
        || recovery_finding "${case_dir}" "the materialized relay did not show profile version ${repartition_profile_retired} after the transition"
    [[ -s "${case_dir}/change/profiles-retired.json" ]] || printf '[]\n' >"${case_dir}/change/profiles-retired.json"
    capture_all_metrics "${case_dir}/retired"
    mkdir -p "${case_dir}/logs"
    local host container_id
    for host in "${node_hosts[@]}"; do
        container_id="$(owned_service_container "${host}")" || continue
        run_bounded 30 docker logs "${container_id}" >"${case_dir}/logs/${host}.log" 2>&1 || true
    done
}

# Runs every verdict: the forced recovery report, which names the branches whose state the fault's
# target reported reset, then the processor verdicts with those resets, the partitioned emitter's
# order and the transition. Each failure is a product finding.
repartition_verify() {
    local case_dir="$1"
    local target="$2"
    phase 'repartition: verdicts'
    local holdings target_role
    holdings="$(repartition_holdings_json)"
    case "${fault}" in
        holder-crash | holder-crash-after-claim) target_role=holder ;;
        claimant-crash) target_role=claimant ;;
        leader-crash) target_role=leader ;;
        *) target_role=none ;;
    esac
    jq -n --arg fault "${fault}" --arg target "${target}" --arg target_role "${target_role}" \
        --argjson replicas "${CHAOS_REPLICA_COUNT:-0}" \
        --argjson entities "$(repartition_entities_json)" --argjson holdings "${holdings}" \
        '{fault: $fault, target: $target, target_role: $target_role, replicas: $replicas, domain: "chaos_baseline",
          entities: [$entities[] | select(.kind != "ingestor")], holdings: $holdings}' \
        >"${case_dir}/recovery-layout.json"
    local after="${case_dir}/recovered/cluster-status.txt"
    [[ "${fault}" != none ]] || after="${case_dir}/fault/status-before.txt"
    repartition_verdict recovery "${case_dir}" --layout "${case_dir}/recovery-layout.json" \
        --before "${case_dir}/fault/status-before.txt" --after "${after}"
    local resets='{}'
    if [[ -s "${case_dir}/verdict-recovery.json" ]]; then
        resets="$(jq -c '.resets // {}' "${case_dir}/verdict-recovery.json")"
    fi
    jq -n \
        --arg fault "${fault}" \
        --argjson milestone "${stateful_milestone_records_observed}" \
        --argjson fault_records "${stateful_fault_source}" \
        --argjson recovered "${stateful_recovered_source}" \
        --argjson pre "${stateful_pre_fault_outputs}" \
        --argjson partitioned_pre "${repartition_partitioned_at_fault}" \
        --argjson resets "${resets}" \
        --argjson loaded "${stateful_profile_loaded}" \
        --argjson milestone_version "${stateful_profile_milestone}" \
        --argjson volatile_version "${stateful_profile_volatile}" \
        --argjson destinations "$(repartition_destinations_json)" \
        '{fault: $fault, milestone_records: $milestone, fault_records: $fault_records,
          recovered_records: $recovered, pre_fault_outputs: $pre, resets: $resets,
          profiles: {loaded: $loaded, milestone: $milestone_version, volatile: $volatile_version},
          partitioned_output: {pre_fault_offsets: $partitioned_pre, destinations: $destinations}}' \
        >"${case_dir}/boundaries.json"
    local mode topic
    for mode in dedup window enrich counter inferencer partitioned; do
        case "${mode}" in
            dedup) topic=chaos_unique_output ;;
            window) topic=chaos_window_output ;;
            enrich) topic=chaos_enriched_output ;;
            counter) topic=chaos_counted_output ;;
            inferencer) topic=chaos_inferred_output ;;
            partitioned) topic=chaos_partitioned_output ;;
        esac
        local status=0
        "${script_dir}/verify-state-evidence.sh" "${mode}" \
            --input "${artifact_dir}/traffic/state-accepted-input.ndjson" \
            --output "${artifact_dir}/traffic/${topic}.ndjson" \
            --boundaries "${case_dir}/boundaries.json" \
            --result "${case_dir}/verdict-${mode}.json" \
            >"${case_dir}/verdict-${mode}.txt" 2>&1 || status=$?
        if ((status == 1)); then
            recovery_finding "${case_dir}" "$(jq -r '.processor + ": " + (.failures | join("; "))' "${case_dir}/verdict-${mode}.json")"
        elif ((status != 0)); then
            repartition_fail controller "the ${mode} verifier could not judge its evidence; see repartition/verdict-${mode}.txt"
        fi
    done
    # A sequential growth's fault lands before the change begins, so no key is held in a transition
    # then; the window the fault landed in is judged instead.
    local held='[]' window_arguments=()
    if [[ "${repartition_growth}" == sequential ]]; then
        window_arguments=(--readers-at-fault "${case_dir}/fault/readers-at-fault.txt"
            --readers-before-close "${case_dir}/change/readers-before-close.txt"
            --before-close "${case_dir}/change/before-close.txt")
    else
        held="$(repartition_held_keys "${repartition_claimed_branch:-}")"
    fi
    jq -n --arg fault "${fault}" --arg fault_started_at "${node_fault_since}" \
        --argjson previous "${repartition_previous}" --argjson current "${repartition_current}" \
        --argjson epoch "${repartition_epoch}" --argjson held "${held}" \
        --argjson profile_version "${repartition_profile_retired}" --arg growth "${repartition_growth}" \
        --arg window_opened_at "${repartition_window_opened_at}" \
        --arg window_closed_at "${repartition_window_closed_at}" \
        --argjson readers "$(repartition_readers_json)" \
        '{parametrizer: "chaos_state_branch", domain: "chaos_baseline", previous: $previous,
          current: $current, epoch: $epoch, fault: $fault, fault_started_at: $fault_started_at,
          held: $held, branches: ["alpha", "beta"], profile_version: $profile_version, growth: $growth}
         + (if $growth == "sequential"
            then {window_opened_at: $window_opened_at, window_closed_at: $window_closed_at, readers: $readers}
            else {} end)' \
        >"${case_dir}/transition-layout.json"
    repartition_verdict transition "${case_dir}" --layout "${case_dir}/transition-layout.json" \
        --opened "${case_dir}/change/opened.txt" --at-fault "${case_dir}/fault/at-fault.txt" \
        --retired "${case_dir}/change/retired.txt" --profiles "${case_dir}/change/profiles-retired.json" \
        --metrics "${case_dir}/retired" --logs "${case_dir}/logs" ${window_arguments[@]+"${window_arguments[@]}"}
}

# Runs one mode of verify-repartition-evidence.sh into CASE_DIR/verdict-MODE.json.
repartition_verdict() {
    local mode="$1"
    local case_dir="$2"
    shift 2
    local status=0
    "${script_dir}/verify-repartition-evidence.sh" "${mode}" "$@" --result "${case_dir}/verdict-${mode}.json" \
        >"${case_dir}/verdict-${mode}.txt" 2>&1 || status=$?
    if ((status == 1)); then
        recovery_finding "${case_dir}" "$(jq -r '.check + ": " + (.failures | join("; "))' "${case_dir}/verdict-${mode}.json")"
    elif ((status != 0)); then
        repartition_fail controller "the ${mode} verifier could not judge its evidence; see repartition/verdict-${mode}.txt"
    fi
}

# Where each state component held each branch's state when the fault began, as SHOW CLUSTER STATUS
# names the unit: the lazily claimed entities in the branch's previous unit, and a declared
# materialized relay, which claimed its rows before the fault, in the branch's current one.
repartition_holdings_json() {
    local entity branch unit
    for entity in "${repartition_lazy_entities[@]}" 'relay chaos_profiles'; do
        for branch in "${repartition_branches[@]}"; do
            unit="${repartition_previous_unit[${branch}]}"
            if [[ "${branch}" == "${repartition_claimed_branch:-}" \
                || ( "${entity}" == 'relay chaos_profiles' && "${repartition_partitioning}" == declared ) ]]; then
                unit="${repartition_current_unit[${branch}]}"
            fi
            jq -nc --arg component "${repartition_entity_component[${entity}]}" --arg kind "${entity% *}" \
                --arg name "${entity##* }" --arg branch "${branch}" --arg unit "partition:${unit}" \
                '{component: $component, kind: $kind, name: $name, branch: $branch, unit: $unit}'
        done
    done | jq -sc 'group_by(.component)
                   | map({key: .[0].component,
                          value: {kind: .[0].kind, name: .[0].name,
                                  units: (map({key: .branch, value: .unit}) | from_entries)}})
                   | from_entries'
}

# Each branch's destination partitions in the partitioned output, previous first: a branch whose
# partition does not change has one.
repartition_destinations_json() {
    local branch
    for branch in "${repartition_branches[@]}"; do
        jq -nc --arg branch "${branch}" --argjson previous "${repartition_previous_unit[${branch}]}" \
            --argjson current "${repartition_current_unit[${branch}]}" \
            '{key: $branch, value: ([$previous, $current] | unique_by(.) | if length == 2 then [$previous, $current] else . end)}'
    done | jq -sc from_entries
}

run_repartition() {
    local case_dir="${artifact_dir}/repartition"
    mkdir -p "${case_dir}/change" "${case_dir}/fault"
    recovery_traffic_startup "${case_dir}"
    stateful_failover_ms=null
    stateful_settled_ms=0
    repartition_change_ms=null
    repartition_released_ms=null
    repartition_partitioned_at_fault='{}'
    repartition_window_opened_at=""
    repartition_window_closed_at=""
    repartition_window_closed_ms=null
    repartition_window_records=null
    repartition_claimed_branch=""

    failure_category=product
    phase 'repartition: placement'
    wait_for 'settled cluster before placement' 120 cluster_settled "${case_dir}"
    local leader holder_node="" claimant_node="" node
    leader="$(<"${case_dir}/leader.txt")"
    for node in node-3 node-2 node-1; do
        if [[ "${node}" != "${leader}" ]]; then
            holder_node="${node}"
            break
        fi
    done
    for node in node-1 node-2 node-3; do
        if [[ "${node}" != "${leader}" && "${node}" != "${holder_node}" ]]; then
            claimant_node="${node}"
            break
        fi
    done
    if [[ "${repartition_partitioning}" != declared ]]; then
        wait_for "inherited topology of ${repartition_previous} partitions published" \
            "${repartition_change_bound}" repartition_topology_published "${case_dir}/topology" \
            || repartition_fail product "the inherited parametrizer never published its ${repartition_previous} partitions"
    fi
    local selection claimant_units='[]' partition
    local holder_entities=("${repartition_entities[@]}")
    # A domain offsets reader of inherited partitions runs each instance with its partition, so its
    # instances move with the stateful units; a consumer-group reader moves onto the leader.
    if [[ "${repartition_partitioning}" == inherited ]]; then
        holder_entities+=("${stateful_ingestors[@]}")
    fi
    selection="$(printf '%s, ' "${holder_entities[@]}")"
    domain_cli_command "RELOCATE ${selection%, } ONTO NODE ${holder_node} IGNORE PREFERENCES;" \
        >"${case_dir}/relocate-state.txt" 2>&1
    if [[ "${repartition_partitioning}" != inherited ]]; then
        selection="$(printf '%s, ' "${stateful_ingestors[@]}")"
        domain_cli_command "RELOCATE ${selection%, } ONTO NODE ${leader} IGNORE PREFERENCES;" \
            >"${case_dir}/relocate-ingestors.txt" 2>&1
    fi
    # Inherited partitions exist before the change, so the claimant partition moves first.
    if [[ "${repartition_partitioning}" != declared ]]; then
        claimant_units="$(repartition_claimant_units)"
        local claimant_selection=()
        for partition in $(jq -r '.[]' <<<"${claimant_units}"); do
            mapfile -t -O "${#claimant_selection[@]}" claimant_selection \
                < <(repartition_partition_units "${partition}")
        done
        selection="$(printf '%s, ' "${claimant_selection[@]}")"
        domain_cli_command "RELOCATE ${selection%, } ONTO NODE ${claimant_node} IGNORE PREFERENCES;" \
            >"${case_dir}/relocate-claimants.txt" 2>&1
    fi
    wait_for "stateful work on ${holder_node}, ingestion on ${leader}" "${stateful_placement_bound}" \
        repartition_placed "${holder_node}" "${claimant_node}" "${claimant_units}" "${leader}" \
        "${repartition_previous}" "${repartition_previous}" "${case_dir}/placement-before" \
        || repartition_fail product "the stateful work did not move onto ${holder_node}"

    phase 'repartition: traffic startup'
    repartition_publish_profiles "${stateful_profile_loaded}" "${case_dir}/profiles-loaded"
    wait_for "materialized profile version ${stateful_profile_loaded} for both branches" 90 \
        stateful_profiles_at "${stateful_profile_loaded}" "${node_hosts[0]}" "${case_dir}/profiles-loaded" \
        || repartition_fail product 'the materialized relay never held the loaded profiles'
    rm -f "${artifact_dir}/traffic/hold-state-load" "${artifact_dir}/traffic/stop-state-load"
    # An inherited run's load keys every record by its branch.
    jq -nc --arg run_id "${run_id}" --argjson count "${stateful_fixture_records}" \
        -f "${script_dir}/fixtures/generate-stateful.jq" \
        | if [[ "${repartition_partitioning}" == declared ]]; then cat; else jq -r '.branch_name + "\t" + tojson'; fi \
        >"${CHAOS_STATE_LOAD_FILE}"
    [[ "$(wc -l <"${CHAOS_STATE_LOAD_FILE}")" -eq "${stateful_fixture_records}" ]] \
        || repartition_fail controller 'the stateful fixture generation was incomplete'
    compose up --detach --no-deps state-load
    # A keyed inherited load reaches only its branches' partitions, so the source counts all of them.
    wait_for 'stateful source started' 30 repartition_source_reached 1
    wait_for 'stateful outputs started' 90 topic_progressed chaos_counted_output 0 \
        || repartition_fail product 'the stateful graph produced no output'
    wait_for "stateful source past ${stateful_profile_milestone_at} records" "${stateful_phase_bound}" \
        repartition_source_reached "${stateful_profile_milestone_at}"
    repartition_publish_profiles "${stateful_profile_milestone}" "${case_dir}/profiles-milestone"

    repartition_milestone "${case_dir}"

    phase 'repartition: volatile interval'
    local volatile_end=$((stateful_milestone_records_observed + stateful_volatile_records))
    stateful_hold_after "${volatile_end}"
    repartition_publish_profiles "${stateful_profile_volatile}" "${case_dir}/profiles-volatile"
    wait_for "stateful source holding ${stateful_volatile_records} records past the milestone" 60 \
        repartition_source_reached "${volatile_end}"
    check_support_containers
    stateful_load_running
    # The change drains whatever the processors still hold, so every record before it has been
    # acknowledged and none of them can reach a claimant again.
    wait_for 'stateful source acknowledged through the volatile records' "${stateful_drain_bound}" \
        repartition_source_acknowledged "${volatile_end}" "${case_dir}/change/state-acknowledged.txt" \
        || repartition_fail product 'the stateful source was not acknowledged through the volatile records'
    wait_for 'stateful outputs stable' 60 stateful_outputs_stable "${case_dir}/change/outputs-before.json" \
        || repartition_fail product 'stateful outputs kept changing after the source drained'

    if [[ "${repartition_growth}" == sequential ]]; then
        # Only the stateful source grows: the sources disagree, the parametrizer keeps its previous
        # layout and every reader waits until the run grows the other once the fault is over.
        phase "repartition: chaos_state_input grows to ${repartition_current} partitions, chaos_profile_input keeps ${repartition_previous}"
        repartition_change "${case_dir}"
        wait_for 'every reader waiting while the sources disagree' "${repartition_change_bound}" \
            repartition_window_open "${case_dir}/change/window-opened" \
            || repartition_fail product 'the readers did not wait for their sources to agree once chaos_state_input grew'
    else
        repartition_open_transition "${case_dir}" "${holder_node}" "${claimant_node}" "${leader}"
    fi
    # A claimed row persists on its claimant before its holder forgets it, and the units of waiting
    # readers keep what they had when their readers stopped. The replicas must hold both before the
    # fault.
    local sync_level
    sync_level="$(repartition_change_level)"
    stateful_sync "${sync_level}" "${case_dir}/change/sync.txt" \
        || repartition_fail product "SYNC ${sync_level} did not reach its level before the fault; see repartition/change/sync.txt"

    if [[ "${fault}" == holder-crash-after-claim ]]; then
        # Use the product's ordinary interval at the fault. The shorter setup interval lets the
        # replicas take the test's starting checkpoints without a long wait.
        local setting_dir="${case_dir}/change/snapshot-interval"
        admin_cli_batch "${node_hosts[0]}" chaos_baseline "${setting_dir}" "${repartition_change_bound}" \
            alter "ALTER CLUSTER SET RUNTIME_STATE_SNAPSHOT_INTERVAL = ${repartition_after_claim_snapshot_interval};" \
            || repartition_fail product 'the ordinary snapshot interval could not be applied'
        batch_read_succeeded "${setting_dir}" alter \
            || repartition_fail product 'the snapshot interval change did not succeed'
        # The fixture alternates the branches by sequence. Admit just the next record so the
        # other key keeps the transition open through the fault.
        repartition_claimed_branch="${repartition_branches[$((volatile_end % 2))]}"
        stateful_hold_after "$((volatile_end + 1))"
        wait_for "holders forget the claimed ${repartition_claimed_branch} branch" "${repartition_claim_bound}" \
            repartition_wait_for_claim "${case_dir}/change/one-branch-claimed" \
            || repartition_fail product 'the holder did not settle the claim before the fault'
    fi

    local fault_seconds target_node="" target_host=""
    fault_seconds="$(stateful_fault_seconds)"
    case "${fault}" in
        holder-crash | holder-crash-after-claim) target_node="${holder_node}" ;;
        claimant-crash) target_node="${claimant_node}" ;;
        leader-crash) target_node="${leader}" ;;
    esac
    stateful_case_dir="${case_dir}"
    stateful_target_node="${target_node}"
    # Every read while the target is down goes through a survivor: the leader, unless the leader is
    # the target.
    stateful_survivor="nervix-${leader##*-}"
    if [[ "${fault}" == leader-crash ]]; then
        stateful_survivor="nervix-${holder_node##*-}"
    fi
    case "${fault}" in
        none)
            phase 'repartition: no fault'
            node_fault_begin repartition_before_fault
            ;;
        holder-crash | holder-crash-after-claim | claimant-crash | leader-crash)
            target_host="nervix-${target_node##*-}"
            if [[ "${fault}" == holder-crash-after-claim ]]; then
                phase "repartition: SIGKILL of holder node ${target_host} after ${repartition_claimed_branch} moved"
            else
                phase "repartition: SIGKILL of ${fault%-crash} node ${target_host}"
            fi
            node_fault_kill "${case_dir}" "${target_host}" "${fault_seconds}" repartition_before_fault \
                repartition_failover
            ;;
    esac
    if [[ "${repartition_growth}" == sequential ]]; then
        jq -e --argjson epoch "$((repartition_epoch - 1))" '.previous == null and .epoch == $epoch' \
            "${case_dir}/fault/at-fault.json" >/dev/null \
            || repartition_fail injection 'the sources agreed before the fault began'
        repartition_window_whole "${case_dir}"
        phase "repartition: chaos_profile_input grows to ${repartition_current} partitions"
        repartition_close_window "${case_dir}"
        wait_for "partition epoch ${repartition_epoch} with ${repartition_current} partitions begun" \
            "${repartition_change_bound}" repartition_opened "${case_dir}/change/opened" \
            || repartition_fail product "the parametrizer did not begin its epoch of ${repartition_current} partitions once its sources agreed"
        repartition_resumed "${case_dir}"
        [[ "${fault}" == none ]] || node_fault_check_events "${case_dir}"
    else
        jq -e '.previous != null' "${case_dir}/fault/at-fault.json" >/dev/null \
            || repartition_fail injection 'the transition had retired before the fault began'
        if [[ "${fault}" == none ]]; then
            stateful_recovered_source="${stateful_fault_source}"
            stateful_recovered_ms=0
        else
            repartition_recover "${case_dir}"
            node_fault_check_events "${case_dir}"
        fi
    fi
    check_support_containers

    repartition_final_boundary "${case_dir}"
    wait_for 'partitioned output stable and read' 90 repartition_partitioned_ledger "${case_dir}" \
        || repartition_fail product 'the partitioned output ledger did not cover its final boundary'
    # Every key's records have reached the partition the current count places it in. An inherited
    # profile row moves there with this write.
    repartition_publish_profiles "${repartition_profile_retired}" "${case_dir}/change/profiles-retired-write"
    repartition_retirement "${case_dir}"
    repartition_verify "${case_dir}" "${target_node:-none}"
    capture_all_metrics "${case_dir}"
    repartition_progress "${case_dir}" "${leader}" "${holder_node}" "${claimant_node}" "${target_node:-none}" \
        "${fault_seconds}"
    recovery_final_boundary
}

# Begins the change while the load holds and the cluster is whole, and waits until every key it moves
# still lies in its previous partition: the epoch of the current count begins, a declared change's
# new partitions claim the profile rows and its claimant partitions move onto CLAIMANT, the
# claimant partitions settle there, and every lazily claimed entity still holds each moving key in
# its previous unit.
repartition_open_transition() {
    local case_dir="$1"
    local holder_node="$2"
    local claimant_node="$3"
    local leader="$4"
    local claimant_units selection
    phase "repartition: ${repartition_previous} to ${repartition_current} partitions"
    repartition_change "${case_dir}"
    wait_for "partition epoch ${repartition_epoch} with ${repartition_current} partitions begun" \
        "${repartition_change_bound}" repartition_opened "${case_dir}/change/opened" \
        || repartition_fail product "the parametrizer did not begin its epoch of ${repartition_current} partitions"
    claimant_units="$(repartition_claimant_units)"
    if [[ "${repartition_partitioning}" == declared ]]; then
        # The new partitions start where the scheduler places them and claim the profile rows at
        # once. Once they have, the claimants of both keys move onto the claimant node together,
        # while the load still holds.
        wait_for 'profile rows claimed by the new partitions' "${repartition_claim_bound}" \
            repartition_rows_claimed "${case_dir}/change/rows-claimed" \
            || repartition_fail product 'the materialized relay did not claim its rows for the new partitions'
        wait_for "claimed profile rows at version ${stateful_profile_volatile}" 30 \
            stateful_profiles_at "${stateful_profile_volatile}" "${node_hosts[0]}" "${case_dir}/change/profiles-claimed" \
            || repartition_fail product 'a profile row the new partitions claimed lost its version'
        local partition claimant_selection=()
        for partition in $(jq -r '.[]' <<<"${claimant_units}"); do
            mapfile -t -O "${#claimant_selection[@]}" claimant_selection \
                < <(repartition_partition_units "${partition}")
        done
        selection="$(printf '%s, ' "${claimant_selection[@]}")"
        domain_cli_command "RELOCATE ${selection%, } ONTO NODE ${claimant_node} IGNORE PREFERENCES;" \
            >"${case_dir}/change/relocate-claimants.txt" 2>&1 \
            || repartition_fail product "the claimant partitions did not move onto ${claimant_node} during the transition"
    fi
    wait_for "claimant partitions on ${claimant_node}" "${stateful_placement_bound}" \
        repartition_placed "${holder_node}" "${claimant_node}" "${claimant_units}" "${leader}" \
        "${repartition_current}" "${repartition_previous}" "${case_dir}/change/placement" \
        || repartition_fail product "the claimant partitions did not settle on ${claimant_node}"
    wait_for 'moving keys held in their previous partitions' "${repartition_claim_bound}" \
        repartition_keys_in_place "${case_dir}/change/keys-in-place" \
        || repartition_fail product 'the moving keys did not stay in their previous partitions while the load held'
}

# Writes results/repartition-progress.json: the deployment, the roles, the boundaries, the timings
# and every verdict.
repartition_progress() {
    local case_dir="$1"
    local leader="$2"
    local holder_node="$3"
    local claimant_node="$4"
    local target_node="$5"
    local fault_seconds="$6"
    local verdict_files=() mode
    for mode in dedup window enrich counter inferencer partitioned recovery transition; do
        [[ -s "${case_dir}/verdict-${mode}.json" ]] || jq -n '{verdict: "not judged"}' >"${case_dir}/verdict-${mode}.json"
        verdict_files+=(--slurpfile "${mode}" "${case_dir}/verdict-${mode}.json")
    done
    jq -n \
        --arg fault "${fault}" \
        --arg partitioning "${repartition_partitioning}" \
        --arg growth "${repartition_growth}" \
        --arg claimed_before_fault "${repartition_claimed_branch}" \
        --arg after_claim_snapshot_interval "${repartition_after_claim_snapshot_interval}" \
        --argjson previous "${repartition_previous}" \
        --argjson current "${repartition_current}" \
        --argjson replicas "${CHAOS_REPLICA_COUNT:-0}" \
        --arg snapshot_interval "${CHAOS_STATE_SNAPSHOT_INTERVAL:-30s}" \
        --arg leader "${leader}" \
        --arg holder_node "${holder_node}" \
        --arg claimant_node "${claimant_node}" \
        --arg target_node "${target_node}" \
        --argjson fault_seconds "${fault_seconds}" \
        --argjson milestone_records "${stateful_milestone_records_observed}" \
        --argjson fault_records "${stateful_fault_source}" \
        --argjson recovered_records "${stateful_recovered_source}" \
        --argjson final_records "${stateful_final_source}" \
        --argjson failover_ms "${stateful_failover_ms}" \
        --argjson settled_ms "${stateful_settled_ms}" \
        --argjson recovered_ms "${stateful_recovered_ms}" \
        --argjson change_ms "${repartition_change_ms}" \
        --argjson released_ms "${repartition_released_ms}" \
        --argjson fault_ms "${node_fault_started_ms}" \
        --argjson window_closed_ms "${repartition_window_closed_ms}" \
        --argjson window_records "${repartition_window_records}" \
        --slurpfile milestone "${case_dir}/milestone.json" \
        --slurpfile boundaries "${case_dir}/boundaries.json" \
        "${verdict_files[@]}" \
        '{fault: $fault, partitioning: $partitioning, growth: $growth, topology_nodes: 3,
          fault_seconds: (if $fault == "none" then null else $fault_seconds end),
          partitions: {previous: $previous, current: $current},
          deployment: {replica_count: $replicas, state_snapshot_interval: $snapshot_interval,
                       leader_and_ingestion: $leader, holder_node: $holder_node,
                       claimant_node: $claimant_node, fault_target: $target_node},
          claim_before_fault: (if $claimed_before_fault == "" then null
                               else {branch: $claimed_before_fault,
                                     state_snapshot_interval: $after_claim_snapshot_interval}
                               end),
          boundaries: {milestone_records: $milestone_records, fault_records: $fault_records,
                       recovered_records: $recovered_records, final_records: $final_records,
                       pre_fault_outputs: $boundaries[0].pre_fault_outputs,
                       partitioned_output: $boundaries[0].partitioned_output,
                       resets: $boundaries[0].resets},
          timings_ms: {change_to_fault: ($fault_ms - $change_ms), load_released_after_fault: ($released_ms - $fault_ms),
                       failover: $failover_ms, settled: $settled_ms, recovered: $recovered_ms,
                       sources_disagreed: (if $window_closed_ms == null then null else $window_closed_ms - $change_ms end),
                       fault_to_agreement: (if $window_closed_ms == null then null else $window_closed_ms - $fault_ms end)},
          window: (if $growth == "sequential"
                   then {records_offered_while_disagreeing: $window_records,
                         transition: $transition[0].window}
                   else null end),
          milestone: $milestone[0],
          verdicts: {deduplicator: ($dedup[0] | {verdict, checks, state_loss, reported_reset, failures}),
                     window: ($window[0] | {verdict, checks, state_loss, reported_reset, failures}),
                     materialized_relay: ($enrich[0] | {verdict, checks, state_loss, reported_reset, failures}),
                     wasm_processor: ($counter[0] | {verdict, checks, state_loss, reported_reset, failures}),
                     inferencer: ($inferencer[0] | {verdict, checks, state_loss, reported_reset, failures}),
                     partitioned_emitter: ($partitioned[0] | {verdict, checks, branches, failures}),
                     recovery_report: ($recovery[0] | {verdict, moved_units, outcomes, resets, failures}),
                     transition: ($transition[0] | {verdict, opened, at_fault, retired, held_at_fault, failures})},
          evidence_class: (if $fault == "none" then "healthy partition count change"
                           elif $growth == "sequential" then "process faults on one host while co-partitioned sources disagree on their partition count; host power loss and storage corruption are not established"
                           else "process faults on one host inside a partition transition; host power loss and storage corruption are not established" end)}' \
        >"${artifact_dir}/results/repartition-progress.json"
}
