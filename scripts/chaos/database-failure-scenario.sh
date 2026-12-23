#!/usr/bin/env bash
# Sourced by run-baseline.sh for the database-failure scenario, after stateful-scenario.sh, whose
# graph, placement, durability milestone, recovery and processor verdicts the run keeps. Owns the
# storage fault the stateful run composes with them. The deployment overlay puts one of nervix-3's
# local databases alone on a size-limited tmpfs volume that the volume-holder container keeps
# mounted; the fault fills that volume from the holder until the kernel refuses another byte, so
# the next write the state owner makes to that database fails, while every other node and store
# keeps working.
#
# A node whose local database cannot write must end its process at once and recover from what
# reached the volume. The run waits a bounded time for the node to end by itself. A node that is
# still running then is the defect: the run observes its durable progress for a fixed window while
# it stays up, then ends it with a planned SIGKILL, so either way it empties the volume, starts the
# same container again and judges the recovery through the stateful verdicts.
#
# --fault node-volume fills the volume of the node database, where the state owner writes its
# checkpoints, and observes durable progress through the stateful source's committed offset and the
# WASM processor's persisted checkpoint revisions. --fault consensus-volume fills the volume of the
# consensus database instead, commits control-plane changes so the node must append to its Raft
# log, and observes durable progress through the node's own Raft log and applied indexes.

# The stateful driver and the node faults this file is sourced with read the cli_host,
# failure_category and node_fault_expected_events it sets.
# shellcheck disable=SC2034

# The node whose database the fault fills. The deployment overlay fixes it, so the run places the
# stateful work there too.
database_failure_node='node-3'
database_failure_host='nervix-3'
# The holder's mount of the filled volume, and the file that fills it.
case "${fault}" in
    consensus-volume)
        database_failure_database=consensus
        database_failure_mount=/held/consensus
        ;;
    *)
        database_failure_database=node
        database_failure_mount=/held/database
        ;;
esac
database_failure_fill_file="${database_failure_mount}/.chaos-fill"
# The fatal report a node that ends because of this fault writes.
database_failure_report="fatal failure requires immediate process exit: cause=local ${database_failure_database} database"
# External bounds, in seconds. The node writes runtime state checkpoints every second while the
# stateful load produces a record every second, and appends to its Raft log for each control-plane
# change the run commits, so a failed write follows the fill within a few seconds; the write that
# fails first may be a few after it, because the partly written last page of a file still takes
# bytes once the volume is full. Thirty seconds leaves room for a loaded worker. A node still
# running then is observed for twenty more seconds, in which twenty records arrive.
database_failure_exit_bound=30
database_failure_stall_seconds=20
database_failure_progress_bound=60

database_failure_fail() {
    recovery_fail "$@"
}

# The first node other than the fault node, through which the run reads while the fault node fails.
database_failure_survivor() {
    local host
    for host in "${node_hosts[@]}"; do
        if [[ "${host}" != "${database_failure_host}" ]]; then
            printf '%s\n' "${host}"
            return 0
        fi
    done
    return 1
}

# Prints the free blocks of the filled volume, as the holder's filesystem statistics report them.
database_failure_free_blocks() {
    local holder="$1"
    local blocks
    blocks="$(run_bounded 20 docker exec "${holder}" stat -f -c '%a' "${database_failure_mount}")" || return 1
    [[ "${blocks}" =~ ^[0-9]+$ ]] || return 1
    printf '%s\n' "${blocks}"
}

# Fills the held volume with one file until the kernel refuses another byte, and proves the effect:
# dd must end on a full device, and the volume must then report no free block.
database_failure_fill() {
    local fault_dir="$1"
    local holder="$2"
    local status=0
    run_bounded 120 docker exec "${holder}" dd if=/dev/zero of="${database_failure_fill_file}" bs=1M \
        >"${fault_dir}/fill.txt" 2>&1 || status=$?
    if ((status == 0)) || ! grep -Fq 'No space left on device' "${fault_dir}/fill.txt"; then
        database_failure_fail injection "filling the ${database_failure_database} database volume did not end on a full device: $(tail -n 3 "${fault_dir}/fill.txt")"
    fi
    local free
    free="$(database_failure_free_blocks "${holder}")" \
        || database_failure_fail injection 'the filled volume reported no filesystem statistics'
    ((free == 0)) \
        || database_failure_fail injection "the filled volume still reports ${free} free block(s)"
    printf '%s\n' "${free}" >"${fault_dir}/fill-free-blocks.txt"
}

# Removes the file that filled the volume and proves the volume has room again.
database_failure_heal() {
    local fault_dir="$1"
    local holder="$2"
    run_bounded 30 docker exec "${holder}" rm -f "${database_failure_fill_file}" \
        >"${fault_dir}/heal.txt" 2>&1 \
        || database_failure_fail injection 'the file that filled the volume could not be removed'
    if run_bounded 20 docker exec "${holder}" test -e "${database_failure_fill_file}"; then
        database_failure_fail injection 'the file that filled the volume is still present after healing'
    fi
    local free
    free="$(database_failure_free_blocks "${holder}")" \
        || database_failure_fail injection 'the healed volume reported no filesystem statistics'
    ((free > 0)) || database_failure_fail injection 'the healed volume still reports no free block'
    printf '%s\n' "${free}" >"${fault_dir}/heal-free-blocks.txt"
}

database_failure_container_ended() {
    [[ "$(run_bounded 20 docker inspect --format '{{.State.Running}}' "$1")" == false ]]
}

# One observation of the stateful work's durable progress, read through HOST into PREFIX.*: the
# stateful source's end, the stateful group's committed offset, the WASM processor's owner from the
# schedule, and the revision of every branch's newest save in the owner's memory and of the newest
# one on its disk. The owner answers the checkpoint read itself, and an owner whose runtime no
# longer answers leaves the checkpoints unknown rather than the observation missing. PREFIX.json
# holds the observation.
database_failure_node_progress() {
    local host="$1"
    local prefix="$2"
    local source committed
    source="$(stateful_source_end)" || return 1
    [[ "${source}" =~ ^[0-9]+$ ]] || return 1
    committed="$(stateful_group_offset chaos_stateful chaos_state_input "${prefix}-group.txt")" || return 1
    [[ "${committed}" =~ ^[0-9]+$ ]] || return 1
    cli_host="${host}"
    domain_cli_command 'DESCRIBE WASM PROCESSOR chaos_counter;' "${prefix}-describe.stderr" \
        >"${prefix}-describe.txt" || return 1
    stateful_entity_placement "${prefix}-describe.txt" >"${prefix}-owner.json" || return 1
    if compose_call_timeout=30 domain_cli_command 'SHOW WASM PROCESSOR chaos_counter STATE FORMAT JSONL;' \
        "${prefix}-wasm.stderr" >"${prefix}-wasm.txt" \
        && sed -n '/^{.*}$/p' "${prefix}-wasm.txt" \
            | jq -cs -L "${script_dir}" 'include "wasm-state-records"; wasm_state_page' >"${prefix}-wasm.json" \
        && jq -e '.outcome == "page" and .continuation == null' "${prefix}-wasm.json" >/dev/null; then
        :
    else
        printf 'null\n' >"${prefix}-wasm.json"
    fi
    jq -n --argjson source "${source}" --argjson committed "${committed}" \
        --argjson observed_ms "$(epoch_ms)" \
        --slurpfile wasm "${prefix}-wasm.json" --slurpfile owner "${prefix}-owner.json" '
        {observed_ms: $observed_ms, source_end: $source, committed_offset: $committed,
         owner: $owner[0].owner,
         checkpoints_awaiting_storage: (if $wasm[0] == null then null
                                        else [$wasm[0].units[].wasm.checkpoints.awaiting_storage // 0 | tonumber]
                                             | add // 0 end),
         checkpoints: (if $wasm[0] == null then null
                       else [$wasm[0].units[] | .wasm.branches[]
                             | {branch: (.branch // null | tostring),
                                published_revision: (.checkpoint.published_revision // null),
                                persisted_revision: (.checkpoint.persisted_revision // null)}] end)}' >"${prefix}.json"
}

# One observation of Raft progress, read into PREFIX.*: the fault node's own log and applied
# indexes, through its own status route, and the furthest log index any other node reports.
database_failure_consensus_progress() {
    local prefix="$1"
    local host statuses=()
    for host in "${node_hosts[@]}"; do
        partition_node_status "${host}" "${prefix}-${host}.txt" || {
            # The fault node may refuse its own status while its consensus has stopped; the others
            # must answer.
            [[ "${host}" == "${database_failure_host}" ]] || return 1
            continue
        }
        statuses+=("${prefix}-${host}.json")
    done
    jq -s --arg node "${database_failure_node}" --argjson observed_ms "$(epoch_ms)" '
        (map(select(.node == $node)) | first) as $own
        | (map(select(.node != $node))) as $others
        | {observed_ms: $observed_ms,
           node: (if $own == null then null
                  else {last_log_index: $own.last_log_index, last_applied: $own.last_applied,
                        state: $own.state, leader: $own.leader} end),
           cluster: {leader: ($others | map(.leader) | unique | if length == 1 then .[0] else null end),
                     last_log_index: ($others | map(.last_log_index) | max)}}' \
        "${statuses[@]}" >"${prefix}.json"
}

database_failure_progress() {
    local prefix="$1"
    if [[ "${database_failure_database}" == consensus ]]; then
        database_failure_consensus_progress "${prefix}"
    else
        database_failure_node_progress "$(database_failure_survivor)" "${prefix}"
    fi
}

# For the consensus volume, commits one control-plane change through a node the fault leaves
# running, at most every few seconds, so every voter, the fault node included, keeps having to
# append to its Raft log while the run waits. Each change is a resource canary, bounded to a few
# seconds, whose outcome the run keeps: a voter whose consensus stopped can leave the canary
# unanswered, and only the appends matter here.
database_failure_consensus_dir=""
database_failure_consensus_label=""
database_failure_consensus_count=0
database_failure_consensus_last_ms=0
database_failure_consensus_tick() {
    [[ "${database_failure_database}" == consensus ]] || return 0
    (($(epoch_ms) - database_failure_consensus_last_ms >= 5000)) || return 0
    database_failure_consensus_count=$((database_failure_consensus_count + 1))
    mkdir -p "${database_failure_consensus_dir}"
    partition_canary "chaos_storage_${database_failure_consensus_count}" "$(database_failure_survivor)" \
        "${database_failure_consensus_dir}" 5 "${database_failure_consensus_label}" true || true
    database_failure_consensus_last_ms="$(epoch_ms)"
}

# True once CONTAINER_ID's process has ended; until then it keeps the consensus appends coming.
database_failure_exit_check() {
    database_failure_container_ended "$1" && return 0
    database_failure_consensus_tick
    return 1
}

# Holds until END_MS, keeping the consensus appends coming.
database_failure_hold_until() {
    local end_ms="$1"
    local remaining_ms
    while :; do
        remaining_ms=$((end_ms - $(epoch_ms)))
        ((remaining_ms > 0)) || return 0
        if [[ "${database_failure_database}" == consensus ]]; then
            database_failure_consensus_tick
            sleep 1
        else
            sleep "$((remaining_ms / 1000)).$(printf '%03d' $((remaining_ms % 1000)))"
        fi
    done
}

# Ends HOST with the stateful fault's planned SIGKILL, keeping the moment the fill began as the
# fault's start: the kill only ends a node that kept running.
database_failure_planned_kill() {
    local fault_dir="$1"
    local host="$2"
    local since="${node_fault_since}"
    local since_ns="${node_fault_since_ns}"
    local started_ms="${node_fault_started_ms}"
    mkdir -p "${fault_dir}/planned-kill"
    node_fault_kill_inject "${fault_dir}/planned-kill" 0 "" "${host}"
    node_fault_since="${since}"
    node_fault_since_ns="${since_ns}"
    node_fault_started_ms="${started_ms}"
}

# Starts the same container of HOST again after it ended by itself, and verifies that it kept its
# image and volumes.
database_failure_restart() {
    local fault_dir="$1"
    local host="$2"
    local container_id="$3"
    failure_category=injection
    inspect_target "${container_id}" "${fault_dir}/held-${host}.json"
    jq -e '.[0].State.Running == false' "${fault_dir}/held-${host}.json" >/dev/null \
        || database_failure_fail injection "${host} was running again before the run started it"
    run_bounded 60 docker start "${container_id}" >"${fault_dir}/docker-start.txt"
    recovery_node_started "${container_id}"
    inspect_target "${container_id}" "${fault_dir}/started-${host}.json"
    "${script_dir}/verify-crash-evidence.sh" started "${run_id}" "${project_name}" \
        "${host}" "${image_id}" "${fault_dir}/selected-${host}.json" "${fault_dir}/started-${host}.json"
    node_volumes_unchanged "${fault_dir}/volumes-before.json" "${fault_dir}/volumes-after.json"
    failure_category=product
}

# The storage fault: fills HOST's database volume after the BEFORE hook, waits for the node to end
# by itself, observes a node that does not, runs DURING while it is down, holds the outage for
# SECONDS, empties the volume and starts the same container again.
database_failure_fault() {
    local case_dir="$1"
    local host="$2"
    local seconds="$3"
    local before_hook="$4"
    local during_hook="$5"
    local fault_dir="${case_dir}/database-failure"
    mkdir -p "${fault_dir}"
    [[ "${host}" == "${database_failure_host}" ]] \
        || database_failure_fail setup "the stateful work is on ${host}, not on ${database_failure_host}, whose volume the deployment isolates"
    failure_category=injection
    local container_id holder
    container_id="$(owned_service_container "${host}")" || return 1
    holder="$(owned_service_container volume-holder)" || return 1
    container_running "${holder}" || database_failure_fail injection 'the volume-holder is not running before the fill'
    inspect_target "${holder}" "${fault_dir}/holder.json"
    inspect_target "${container_id}" "${fault_dir}/selected-${host}.json"
    "${script_dir}/verify-crash-evidence.sh" before "${run_id}" "${project_name}" \
        "${host}" "${image_id}" "${fault_dir}/selected-${host}.json" "${fault_dir}/selected-${host}.json"
    jq -e --arg volume "${project_name}_node-3-${database_failure_mount#/held/}" --arg mount "${database_failure_mount}" '
        .[0].Mounts | any(.Type == "volume" and .Name == $volume and .Destination == $mount)' \
        "${fault_dir}/holder.json" >/dev/null \
        || database_failure_fail injection "the volume-holder does not hold the ${database_failure_database} database volume"
    record_node_volumes "${fault_dir}/volumes-before.json"
    local free
    free="$(database_failure_free_blocks "${holder}")" \
        || database_failure_fail injection 'the database volume reported no filesystem statistics'
    ((free > 0)) || database_failure_fail injection 'the database volume was full before the fault'
    wait_for 'durable progress observed before the fill' "${database_failure_progress_bound}" \
        database_failure_progress "${fault_dir}/progress-before" \
        || database_failure_fail observation 'durable progress could not be observed before the fill'

    node_fault_begin "${before_hook}"
    database_failure_fill "${fault_dir}" "${holder}"
    local filled_ms filled_at
    filled_ms="$(epoch_ms)"
    filled_at="$(date -u +%Y-%m-%dT%H:%M:%S.%3NZ)"
    jq -n --arg holder "${holder}" --arg target "${container_id}" --arg file "${database_failure_fill_file}" \
        --arg database "${database_failure_database}" --arg since "${node_fault_since}" --arg filled_at "${filled_at}" \
        --arg probe "${CHAOS_PROBE_IMAGE}" \
        '{fault: "fill", database: $database, holder_container_id: $holder, holder_image: $probe,
          target_container_id: $target,
          command: ["docker", "exec", $holder, "dd", "if=/dev/zero", "of=" + $file, "bs=1M"],
          fault_since: $since, filled_at: $filled_at, free_blocks_after_fill: 0}' \
        >"${fault_dir}/fault-command.json"
    database_failure_consensus_dir="${fault_dir}/canaries"
    database_failure_consensus_label=exit-bound

    failure_category=product
    local ended=false
    if wait_for "${host} ended by itself after its ${database_failure_database} database volume filled" \
        "${database_failure_exit_bound}" database_failure_exit_check "${container_id}"; then
        ended=true
    fi
    local stall_start=null stall_end=null free_at_end=null exit_progress=null
    if [[ "${ended}" == true ]]; then
        recovery_node_stopped "${container_id}"
        inspect_target "${container_id}" "${fault_dir}/ended-${host}.json"
        node_event_window "${node_fault_since_ns}" "${container_id}" "${fault_dir}/exit-events.ndjson"
        if wait_for 'durable progress observed after the exit' "${database_failure_progress_bound}" \
            database_failure_progress "${fault_dir}/progress-exit"; then
            exit_progress="$(jq -c . "${fault_dir}/progress-exit.json")"
        fi
        node_fault_expected_events=(--target "${container_id}"
            --expect "die:$(jq -r '.[0].State.ExitCode' "${fault_dir}/ended-${host}.json")" --expect start)
    else
        # The node kept running on a database that refuses writes. Observe its durable progress for
        # the stall window, while the fill still holds, then end it as planned.
        wait_for 'durable progress observed at the start of the stall window' "${database_failure_progress_bound}" \
            database_failure_progress "${fault_dir}/progress-stall-start" \
            || database_failure_fail observation 'durable progress could not be observed while the node kept running'
        database_failure_consensus_label=stall
        local stall_started_ms
        stall_started_ms="$(jq -r '.observed_ms' "${fault_dir}/progress-stall-start.json")"
        database_failure_hold_until $((stall_started_ms + database_failure_stall_seconds * 1000))
        wait_for 'durable progress observed at the end of the stall window' "${database_failure_progress_bound}" \
            database_failure_progress "${fault_dir}/progress-stall-end" \
            || database_failure_fail observation 'durable progress could not be observed at the end of the stall window'
        stall_start="$(jq -c . "${fault_dir}/progress-stall-start.json")"
        stall_end="$(jq -c . "${fault_dir}/progress-stall-end.json")"
        free_at_end="$(database_failure_free_blocks "${holder}")" \
            || database_failure_fail injection 'the filled volume reported no filesystem statistics at the end of the stall window'
        container_running "${container_id}" \
            || database_failure_fail observation "${host} ended during the stall window, after the exit bound"
        phase "${scenario}: planned SIGKILL of ${host}, which kept running"
        database_failure_planned_kill "${fault_dir}" "${host}"
        recovery_node_stopped "${container_id}"
        node_fault_expected_events=(--target "${container_id}" --expect kill:9 --expect die:137 --expect start)
    fi
    run_bounded 20 docker logs --since "${node_fault_since}" "${container_id}" >"${fault_dir}/node.log" 2>&1 || true
    trim_file "${fault_dir}/node.log" 4194304
    jq -n --arg mode "${fault}" --arg node "${database_failure_node}" --arg database "${database_failure_database}" \
        --arg report "${database_failure_report}" \
        --argjson exit_bound "${database_failure_exit_bound}" --argjson stall_seconds "${database_failure_stall_seconds}" \
        --argjson fault_ms "${node_fault_started_ms}" --argjson filled_ms "${filled_ms}" \
        --argjson ended "${ended}" \
        --slurpfile before "${fault_dir}/progress-before.json" \
        --argjson exit_progress "${exit_progress}" \
        --argjson stall_start "${stall_start}" --argjson stall_end "${stall_end}" \
        --argjson free_at_end "${free_at_end}" \
        --slurpfile ended_inspection <(if [[ -s "${fault_dir}/ended-${host}.json" ]]; then cat "${fault_dir}/ended-${host}.json"; else printf '[]'; fi) \
        --slurpfile exit_events <(if [[ -s "${fault_dir}/exit-events.ndjson" ]]; then cat "${fault_dir}/exit-events.ndjson"; fi) '
        ($ended_inspection[0][0] // null) as $inspection
        | {mode: $mode, node: $node, database: $database, expected_report: $report,
           exit_bound_seconds: $exit_bound, stall_seconds: $stall_seconds,
           fault_started_ms: $fault_ms, filled_ms: $filled_ms,
           ended_by_itself: $ended,
           exit: (if $ended then
                    {code: $inspection.State.ExitCode, oom_killed: $inspection.State.OOMKilled,
                     finished_at: $inspection.State.FinishedAt,
                     die_events: [$exit_events[] | select(.Action == "die")
                                  | {time_ns: .timeNano, exit_code: (.Actor.Attributes.exitCode // null)}],
                     kill_events: [$exit_events[] | select(.Action == "kill")
                                   | {time_ns: .timeNano, signal: (.Actor.Attributes.signal // null)}]}
                  else null end),
           progress_before: $before[0], progress_at_exit: $exit_progress,
           stall: (if $ended then null
                   else {start: $stall_start, end: $stall_end, free_blocks_at_end: $free_at_end} end)}' \
        >"${fault_dir}/observation.json"
    # The verdict needs only the observation and the log, so it is judged before recovery: a recovery
    # that fails later still leaves the fault's symptoms on record.
    database_failure_verify "${case_dir}"

    if [[ -n "${during_hook}" ]]; then
        "${during_hook}"
    fi
    node_fault_hold "${seconds}"
    database_failure_heal "${fault_dir}" "${holder}"
    if [[ "${ended}" == true ]]; then
        database_failure_restart "${fault_dir}" "${host}" "${container_id}"
    else
        node_fault_kill_restart "${fault_dir}/planned-kill" "${host}"
    fi
    wait_for "${host} listeners restored" 120 probe_node "${host}" \
        || database_failure_fail product "${host} did not serve again after the volume was emptied and it was started"
}

# Judges the storage fault from its observation and the failed node's log, records every symptom as
# a product finding, and names them in results/symptoms.json for an expected failure.
database_failure_verify() {
    local case_dir="$1"
    local fault_dir="${case_dir}/database-failure"
    local status=0
    "${script_dir}/verify-database-failure.sh" \
        --observation "${fault_dir}/observation.json" \
        --log "${fault_dir}/node.log" \
        --result "${case_dir}/verdict-database-failure.json" \
        >"${case_dir}/verdict-database-failure.txt" 2>&1 || status=$?
    ((status <= 1)) \
        || database_failure_fail observation "the database-failure evidence cannot be judged; see stateful/verdict-database-failure.txt"
    jq --arg scenario "${scenario}" '{scenario: $scenario, verdict_file: "stateful/verdict-database-failure.json",
            verdict: .verdict, symptoms: .symptoms}' "${case_dir}/verdict-database-failure.json" \
        >"${artifact_dir}/results/symptoms.json"
    local finding
    while IFS= read -r finding; do
        recovery_finding "${case_dir}" "${finding}"
    done < <(jq -r '.symptoms[] | "\(.name): \(.detail)"' "${case_dir}/verdict-database-failure.json")
}
