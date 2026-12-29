#!/usr/bin/env bash
# Sourced by the scenarios that disturb nodes or the links between them. Owns the node faults they
# compose with their fixtures: an abrupt kill with an explicit restart, a graceful stop and restart,
# a finite pause, a peer-side network isolation, a kill of every node, one netem effect on a
# container's egress toward chosen addresses, and one delay on every link between nodes. Each fault
# proves its own effect through Docker inspection, Pumba's own report and the run's live Docker event
# recording.
# Every fault that a mixed-instability step can hold together with another one comes as an inject
# half and a heal half; the whole faults the other scenarios hold compose those halves, run the
# caller's BEFORE hook immediately before they inject anything and its DURING hook while they hold,
# and leave in node_fault_expected_events the node lifecycle events they are responsible for.

# The moment the latest fault began, in each form a caller reads.
node_fault_since=""
node_fault_since_ns=""
node_fault_started_ms=""
node_fault_expected_events=()
node_fault_restarted_ids=()
# The latest graceful stop's duration, the status its node ended with, and the controller process
# waiting for the latest pause.
node_fault_stop_ms=""
node_fault_stop_exit_code=""
node_fault_pause_pid=""

node_fault_fail() {
    recovery_fail "$@"
}

node_fault_begin() {
    local before_hook="$1"
    if [[ -n "${before_hook}" ]]; then
        "${before_hook}"
    fi
    node_fault_since="$(date -u +%Y-%m-%dT%H:%M:%S.%NZ)"
    node_fault_since_ns="$(date -d "${node_fault_since}" +%s%N)"
    node_fault_started_ms="$(epoch_ms)"
}

# Holds the fault until SECONDS have passed since it began.
node_fault_hold() {
    local seconds="$1"
    local remaining_ms=$((node_fault_started_ms + seconds * 1000 - $(epoch_ms)))
    if ((remaining_ms > 0)); then
        sleep "$((remaining_ms / 1000)).$(printf '%03d' $((remaining_ms % 1000)))"
    fi
}

# Runs a Pumba dry run of COMMAND... among the run's containers whose chaos role is ROLE and requires
# it to select exactly CONTAINER_ID with MESSAGE.
node_fault_dry_run() {
    local output="$1"
    local container_id="$2"
    local role="$3"
    local message="$4"
    shift 4
    run_bounded 20 docker run --rm \
        --label "io.nervix.chaos.run=${run_id}" --label io.nervix.chaos.role=fault \
        --mount type=bind,src=/var/run/docker.sock,dst=/var/run/docker.sock \
        "${pumba_image_id}" --dry-run --log-level info \
        --label "io.nervix.chaos.run=${run_id}" --label "io.nervix.chaos.role=${role}" \
        "$@" >"${output}" 2>&1
    [[ "$(grep -Fc "msg=\"${message}\"" "${output}")" -eq 1 ]] \
        && grep -Fq "dryrun=true id=${container_id}" "${output}" \
        || node_fault_fail injection "the Pumba dry run did not select exactly ${container_id:0:12}"
}

node_fault_pumba() {
    local limit="$1"
    local output="$2"
    shift 2
    run_bounded "${limit}" docker run --rm \
        --label "io.nervix.chaos.run=${run_id}" --label io.nervix.chaos.role=fault \
        --mount type=bind,src=/var/run/docker.sock,dst=/var/run/docker.sock \
        "${pumba_image_id}" --log-level info \
        --label "io.nervix.chaos.run=${run_id}" --label io.nervix.chaos.role=node \
        "$@" >"${output}" 2>&1
}

node_fault_paused_is() {
    [[ "$(run_bounded 20 docker inspect --format '{{.State.Paused}}' "$1")" == "$2" ]]
}

# True once Docker reports CONTAINER_ID paused, or not paused with false, within LIMIT_MS. The state
# is polled every 50 ms, so a pause of a second cannot pass unobserved.
node_fault_wait_paused() {
    local container_id="$1"
    local expected="$2"
    local limit_ms="$3"
    local deadline_ms=$(($(epoch_ms) + limit_ms))
    while (($(epoch_ms) < deadline_ms)); do
        if [[ "$(run_bounded 10 docker inspect --format '{{.State.Paused}}' "${container_id}" 2>/dev/null)" == "${expected}" ]]; then
            return 0
        fi
        sleep 0.05
    done
    return 1
}

# SIGKILLs HOSTS with one Pumba call whose dry run selects exactly their containers, after the
# BEFORE hook, and verifies each kill through Docker inspection and the live event recording. The
# evidence keeps one file per host, and SECONDS is the outage the caller holds at least.
node_fault_kill_inject() {
    local case_dir="$1"
    local seconds="$2"
    local before_hook="$3"
    shift 3
    local hosts=("$@")
    failure_category=injection
    local container_ids=()
    local container_names=()
    local host
    for host in "${hosts[@]}"; do
        local container_id
        container_id="$(owned_service_container "${host}")" || return 1
        inspect_target "${container_id}" "${case_dir}/selected-${host}.json"
        "${script_dir}/verify-crash-evidence.sh" before "${run_id}" "${project_name}" \
            "${host}" "${image_id}" "${case_dir}/selected-${host}.json" "${case_dir}/selected-${host}.json"
        container_ids+=("${container_id}")
        container_names+=("$(jq -r '.[0].Name | ltrimstr("/")' "${case_dir}/selected-${host}.json")")
    done
    run_bounded 20 docker run --rm \
        --label "io.nervix.chaos.run=${run_id}" --label io.nervix.chaos.role=fault \
        --mount type=bind,src=/var/run/docker.sock,dst=/var/run/docker.sock \
        "${pumba_image_id}" --dry-run --log-level info \
        --label "io.nervix.chaos.run=${run_id}" --label io.nervix.chaos.role=node \
        kill --signal SIGKILL "${container_names[@]}" >"${case_dir}/pumba-dry-run.txt" 2>&1
    [[ "$(grep -Fc 'msg="killing container"' "${case_dir}/pumba-dry-run.txt")" -eq "${#hosts[@]}" ]] \
        || node_fault_fail injection "the Pumba dry run did not select exactly the ${#hosts[@]} node container(s)"
    local index
    for index in "${!container_ids[@]}"; do
        grep -Fq "dryrun=true id=${container_ids[${index}]}" "${case_dir}/pumba-dry-run.txt" \
            || node_fault_fail injection "the Pumba dry run did not select ${hosts[${index}]}"
    done
    record_node_volumes "${case_dir}/volumes-before.json"
    node_fault_begin "${before_hook}"
    jq -n --arg image "${pumba_image_id}" --arg run_id "${run_id}" --arg since "${node_fault_since}" \
        --argjson targets "$(printf '%s\n' "${container_names[@]}" | jq -R . | jq -s .)" \
        --argjson ids "$(printf '%s\n' "${container_ids[@]}" | jq -R . | jq -s .)" \
        --argjson seconds "${seconds}" \
        '{pumba_image_id:$image,command:(["pumba","--label","io.nervix.chaos.run="+$run_id,"--label","io.nervix.chaos.role=node","kill","--signal","SIGKILL"] + $targets),targets:$targets,container_ids:$ids,fault_since:$since,outage_seconds:$seconds}' \
        >"${case_dir}/fault-command.json"
    for index in "${!container_ids[@]}"; do
        recovery_node_stopped "${container_ids[${index}]}"
    done
    node_fault_pumba 30 "${case_dir}/pumba.txt" kill --signal SIGKILL "${container_names[@]}"
    for index in "${!container_ids[@]}"; do
        host="${hosts[${index}]}"
        grep -Fq "dryrun=false id=${container_ids[${index}]}" "${case_dir}/pumba.txt" \
            || node_fault_fail injection "Pumba did not report ${host} killed"
        inspect_target "${container_ids[${index}]}" "${case_dir}/killed-${host}.json"
        node_event_window "${node_fault_since_ns}" "${container_ids[${index}]}" \
            "${case_dir}/kill-events-${host}.ndjson"
        "${script_dir}/verify-crash-evidence.sh" killed "${run_id}" "${project_name}" \
            "${host}" "${image_id}" "${case_dir}/selected-${host}.json" \
            "${case_dir}/killed-${host}.json" "${case_dir}/kill-events-${host}.ndjson"
    done
    failure_category=product
}

# Requires HOSTS still killed, starts each original container with one Docker call, and verifies
# that each kept its image and volume. A run with its own name server starts the last of its nodes
# late when all of them were killed. Waiting for the hosts to serve again is the caller's.
node_fault_kill_restart() {
    local case_dir="$1"
    shift
    local hosts=("$@")
    failure_category=injection
    local container_ids=()
    local host
    for host in "${hosts[@]}"; do
        local container_id
        container_id="$(owned_service_container "${host}")" || return 1
        inspect_target "${container_id}" "${case_dir}/held-${host}.json"
        "${script_dir}/verify-crash-evidence.sh" killed "${run_id}" "${project_name}" \
            "${host}" "${image_id}" "${case_dir}/selected-${host}.json" \
            "${case_dir}/held-${host}.json" "${case_dir}/kill-events-${host}.ndjson"
        container_ids+=("${container_id}")
    done
    if [[ "${own_name_server}" == true && "${#hosts[@]}" -eq "${node_count}" ]]; then
        name_server_start_last_late "${case_dir}" "${container_ids[@]}"
    else
        run_bounded 60 docker start "${container_ids[@]}" >"${case_dir}/docker-start.txt"
    fi
    local index
    for index in "${!container_ids[@]}"; do
        host="${hosts[${index}]}"
        recovery_node_started "${container_ids[${index}]}"
        inspect_target "${container_ids[${index}]}" "${case_dir}/started-${host}.json"
        "${script_dir}/verify-crash-evidence.sh" started "${run_id}" "${project_name}" \
            "${host}" "${image_id}" "${case_dir}/selected-${host}.json" "${case_dir}/started-${host}.json"
    done
    node_volumes_unchanged "${case_dir}/volumes-before.json" "${case_dir}/volumes-after.json"
    failure_category=product
}

# Stops HOST with Pumba and a 720-second grace after the BEFORE hook and requires a completed
# shutdown: a node that ended any other way is a finding, and the run goes on to show what that
# cost. When REPLACEMENTS_LIVE says every other node was a live replacement, the stopped node must
# also have moved every unit to another node through the leader; a unit it did not move stays saved
# on it and stops until it restarts, a cluster disruption, so it is a finding too. A caller that
# judges itself how the node's moves ended passes ended as EVIDENCE: the node must then have gone
# through its whole shutdown, but may report that its moves were disrupted. The status the process
# ended with is left in node_fault_stop_exit_code.
node_fault_stop_inject() {
    local case_dir="$1"
    local host="$2"
    local seconds="$3"
    local before_hook="$4"
    local replacements_live="$5"
    local evidence="${6:-stopped}"
    failure_category=injection
    local container_id container_name
    container_id="$(owned_service_container "${host}")" || return 1
    inspect_target "${container_id}" "${case_dir}/selected.json"
    "${script_dir}/verify-restart-evidence.sh" before "${run_id}" "${project_name}" \
        "${host}" "${image_id}" "${case_dir}/selected.json" "${case_dir}/selected.json"
    container_name="$(jq -r '.[0].Name | ltrimstr("/")' "${case_dir}/selected.json")"
    node_fault_dry_run "${case_dir}/pumba-dry-run.txt" "${container_id}" node 'stopping container' \
        stop --time 720 --limit 1 "${container_name}"
    record_node_volumes "${case_dir}/volumes-before.json"
    node_fault_begin "${before_hook}"
    jq -n --arg image "${pumba_image_id}" --arg target "${container_name}" --arg id "${container_id}" \
        --arg run_id "${run_id}" --arg since "${node_fault_since}" --argjson seconds "${seconds}" \
        '{pumba_image_id:$image,command:["pumba","--label","io.nervix.chaos.run="+$run_id,"--label","io.nervix.chaos.role=node","stop","--time","720","--limit","1",$target],target:$target,container_id:$id,fault_since:$since,grace_seconds:720,outage_seconds:$seconds}' \
        >"${case_dir}/fault-command.json"
    recovery_node_stopped "${container_id}"
    local stop_started_ms
    stop_started_ms="$(epoch_ms)"
    node_fault_pumba 735 "${case_dir}/pumba.txt" stop --time 720 --limit 1 "${container_name}"
    node_fault_stop_ms="$(( $(epoch_ms) - stop_started_ms ))"
    inspect_target "${container_id}" "${case_dir}/stopped.json"
    run_bounded 20 docker logs --since "${node_fault_since}" "${container_id}" \
        >"${case_dir}/shutdown.log" 2>&1
    trim_file "${case_dir}/shutdown.log" 2097152
    local stop_status=0
    "${script_dir}/verify-restart-evidence.sh" "${evidence}" "${run_id}" "${project_name}" \
        "${host}" "${image_id}" "${case_dir}/selected.json" "${case_dir}/stopped.json" \
        "${case_dir}/shutdown.log" 2>"${case_dir}/stop-verdict.txt" || stop_status=$?
    if ((stop_status != 0 && stop_status != 3)); then
        node_fault_fail injection "the stop of ${host} did not take effect: $(head -n 1 "${case_dir}/stop-verdict.txt")"
        return 1
    fi
    node_fault_stop_exit_code="$(jq -r '.[0].State.ExitCode' "${case_dir}/stopped.json")"
    grep -E 'shutdown (admission|save|move|terminal-teardown) phase finished' \
        "${case_dir}/shutdown.log" >"${case_dir}/phase-outcomes.txt" || true
    failure_category=product
    if ((stop_status == 3)); then
        recovery_finding "${case_dir}" \
            "the stop did not end in order: $(head -n 1 "${case_dir}/stop-verdict.txt")"
    fi
    if [[ "${replacements_live}" == true ]] && ! "${script_dir}/verify-drain-evidence.sh" "${host}" \
        "${case_dir}/shutdown.log" 2>"${case_dir}/drain-verdict.txt"; then
        recovery_finding "${case_dir}" \
            "${host} did not move all of its units while live replacement nodes existed: $(head -n 1 "${case_dir}/drain-verdict.txt")"
    fi
}

# Starts the stopped HOST's original container and verifies that it kept its image and volume.
# Waiting for the host to serve again is the caller's.
node_fault_stop_restart() {
    local case_dir="$1"
    local host="$2"
    failure_category=injection
    local container_id
    container_id="$(owned_service_container "${host}")" || return 1
    run_bounded 30 docker start "${container_id}" >"${case_dir}/docker-start.txt"
    recovery_node_started "${container_id}"
    inspect_target "${container_id}" "${case_dir}/started.json"
    "${script_dir}/verify-restart-evidence.sh" started "${run_id}" "${project_name}" \
        "${host}" "${image_id}" "${case_dir}/selected.json" "${case_dir}/started.json"
    node_volumes_unchanged "${case_dir}/volumes-before.json" "${case_dir}/volumes-after.json"
    failure_category=product
}

# Pauses HOST with a finite Pumba pause of SECONDS after the BEFORE hook and verifies that it took
# effect. A mixed step can supply the policy it observed before any of its faults. The waiting
# Pumba process is left in node_fault_pause_pid for the resume.
node_fault_pause_inject() {
    local case_dir="$1"
    local host="$2"
    local seconds="$3"
    local before_hook="$4"
    local policy_source="${5:-}"
    failure_category=injection
    local container_id container_name
    container_id="$(owned_service_container "${host}")" || return 1
    inspect_target "${container_id}" "${case_dir}/selected.json"
    local parameters="${case_dir}/pause-cluster-parameters"
    if [[ -n "${policy_source}" ]]; then
        cp "${policy_source}.txt" "${parameters}.txt"
        cp "${policy_source}.json" "${parameters}.json"
    else
        capture_cluster_parameters "${parameters}" "${node_names[@]}" \
            || node_fault_fail product 'the nodes did not publish one installed cluster policy before the pause'
    fi
    "${script_dir}/verify-pause-evidence.sh" before "${run_id}" "${project_name}" \
        "${host}" "${image_id}" "${case_dir}/selected.json" "${case_dir}/selected.json" \
        "${parameters}.json"
    container_name="$(jq -r '.[0].Name | ltrimstr("/")' "${case_dir}/selected.json")"
    node_fault_dry_run "${case_dir}/pumba-dry-run.txt" "${container_id}" node 'pausing container' \
        pause --duration 1ms --limit 1 "${container_name}"
    node_fault_begin "${before_hook}"
    jq -n --arg image "${pumba_image_id}" --arg target "${container_name}" --arg id "${container_id}" \
        --arg run_id "${run_id}" --arg since "${node_fault_since}" --argjson seconds "${seconds}" \
        '{pumba_image_id:$image,command:["pumba","--label","io.nervix.chaos.run="+$run_id,"--label","io.nervix.chaos.role=node","pause","--duration",($seconds|tostring)+"s","--limit","1",$target],target:$target,container_id:$id,fault_since:$since,intended_pause_seconds:$seconds}' \
        >"${case_dir}/fault-command.json"
    node_fault_pumba "$((seconds + 20))" "${case_dir}/pumba.txt" \
        pause --duration "${seconds}s" --limit 1 "${container_name}" &
    node_fault_pause_pid=$!
    node_fault_wait_paused "${container_id}" true 15000 \
        || node_fault_fail injection "Pumba never paused ${host}"
    inspect_target "${container_id}" "${case_dir}/paused.json"
    if jq -e '.[0].State.Paused' "${case_dir}/paused.json" >/dev/null; then
        "${script_dir}/verify-pause-evidence.sh" paused "${run_id}" "${project_name}" \
            "${host}" "${image_id}" "${case_dir}/selected.json" "${case_dir}/paused.json" \
            "${parameters}.json"
    else
        # A pause of a second or two can end before its inspection; its recorded pause and unpause
        # events prove it when it resumes.
        printf '%s\n' 'resumed before the paused inspection' >"${case_dir}/paused-inspection.txt"
    fi
    failure_category=product
}

# Waits for the Pumba process PID that holds HOST's finite pause, requires the node running again,
# and requires the pause interval its live event recording holds to lie within MIN_MS..MAX_MS.
node_fault_pause_resume() {
    local case_dir="$1"
    local host="$2"
    local pid="$3"
    local min_ms="$4"
    local max_ms="$5"
    failure_category=injection
    local container_id
    container_id="$(owned_service_container "${host}")" || return 1
    wait "${pid}" || node_fault_fail injection "the Pumba pause of ${host} failed"
    grep -Fq "dryrun=false id=${container_id}" "${case_dir}/pumba.txt" \
        || node_fault_fail injection "Pumba did not report ${host} paused"
    node_fault_wait_paused "${container_id}" false 15000 \
        || node_fault_fail injection "the finite Pumba pause did not unpause ${host}"
    inspect_target "${container_id}" "${case_dir}/resumed.json"
    local since_ns
    since_ns="$(date -d "$(jq -r '.fault_since' "${case_dir}/fault-command.json")" +%s%N)"
    docker_event_window "${since_ns}" "${case_dir}/pause-events.ndjson" --container "${container_id}" \
        || node_fault_fail controller 'the live Docker event recording does not cover the pause'
    "${script_dir}/verify-pause-evidence.sh" resumed "${run_id}" "${project_name}" \
        "${host}" "${image_id}" "${case_dir}/selected.json" "${case_dir}/resumed.json" \
        "${case_dir}/pause-cluster-parameters.json" "${case_dir}/pause-events.ndjson" "${min_ms}" \
        "${max_ms}" "${case_dir}/pause-duration.json" \
        || node_fault_fail injection 'the actual Docker pause interval missed the declared fault window'
    failure_category=product
}

# SIGKILLs HOST, runs DURING while it is down, holds the outage for SECONDS and starts the same
# container again from its image and volume.
node_fault_kill() {
    local case_dir="$1"
    local host="$2"
    local seconds="$3"
    local before_hook="$4"
    local during_hook="$5"
    node_fault_kill_inject "${case_dir}" "${seconds}" "${before_hook}" "${host}"
    if [[ -n "${during_hook}" ]]; then
        "${during_hook}"
    fi
    node_fault_hold "${seconds}"
    node_fault_kill_restart "${case_dir}" "${host}"
    wait_for "${host} listeners restored" 120 probe_node "${host}"
    node_fault_expected_events=(--target "$(owned_service_container "${host}")"
        --expect kill:9 --expect die:137 --expect start)
}

# Removes everything the killed HOST kept in its data volume, as if the server were lost together
# with its disk. The volume itself stays, so the container that node_fault_kill_restart starts again is
# a new server that knows nothing. The evidence counts what was there before and after.
node_fault_empty_volume() {
    local case_dir="$1"
    local host="$2"
    failure_category=injection
    local volume
    volume="$(jq -er --arg volume "${project_name}_node-${host##*-}-data" '
        .[0] | select(.State.Running == false) | .Mounts[]
        | select(.Type == "volume" and .Name == $volume) | .Name' "${case_dir}/killed-${host}.json")" \
        || node_fault_fail injection "no data volume of the killed ${host} is known"
    # The dollars belong to the shell inside the helper.
    # shellcheck disable=SC2016
    run_bounded 60 docker run --rm --network none \
        --label "io.nervix.chaos.run=${run_id}" --label io.nervix.chaos.role=fault \
        --mount "type=volume,src=${volume},dst=/volume" --entrypoint /bin/sh "${tool_image_ids[probe]}" -euc '
            before="$(find /volume -mindepth 1 | wc -l)"
            find /volume -mindepth 1 -delete
            after="$(find /volume -mindepth 1 | wc -l)"
            printf "{\"entries_before\": %d, \"entries_after\": %d}\n" "${before}" "${after}"' \
        >"${case_dir}/emptied-${host}.json" 2>"${case_dir}/emptied-${host}.stderr"
    jq -e '.entries_before > 0 and .entries_after == 0' "${case_dir}/emptied-${host}.json" >/dev/null \
        || node_fault_fail injection "the data volume of ${host} was not emptied; see emptied-${host}.json"
    failure_category=product
}

# Stops HOST gracefully with a 720-second grace, requires a completed shutdown, runs DURING while it
# is stopped, holds the outage for SECONDS and starts the same container again. Every other node is
# a settled live voter when the stop begins, so on more than one node the stop must move every unit.
node_fault_stop() {
    local case_dir="$1"
    local host="$2"
    local seconds="$3"
    local before_hook="$4"
    local during_hook="$5"
    local replacements_live=false
    if ((node_count > 1)); then
        replacements_live=true
    fi
    node_fault_stop_inject "${case_dir}" "${host}" "${seconds}" "${before_hook}" "${replacements_live}"
    if [[ -n "${during_hook}" ]]; then
        "${during_hook}"
    fi
    node_fault_hold "${seconds}"
    node_fault_stop_restart "${case_dir}" "${host}"
    wait_for "${host} listeners restored" 120 probe_node "${host}"
    # The status the node ended with has its own verdict above; the recording must agree with it.
    node_fault_expected_events=(--target "$(owned_service_container "${host}")"
        --expect kill:15 --expect "die:${node_fault_stop_exit_code}" --expect start)
}

# Pauses HOST with Pumba for SECONDS, between 16 and 99 so the pause outlasts the deployed 15-second
# unavailability timeout inside the pause verifier's window, and runs DURING while it is paused.
node_fault_pause() {
    local case_dir="$1"
    local host="$2"
    local seconds="$3"
    local before_hook="$4"
    local during_hook="$5"
    ((seconds > 15 && seconds < 100)) \
        || node_fault_fail setup "a pause must hold between 16 and 99 seconds, not ${seconds}"
    node_fault_pause_inject "${case_dir}" "${host}" "${seconds}" "${before_hook}"
    if [[ -n "${during_hook}" ]]; then
        "${during_hook}"
    fi
    node_fault_paused_is "$(owned_service_container "${host}")" true \
        || recovery_finding "${case_dir}" "the observations during the pause of ${host} ended only after it resumed"
    node_fault_pause_resume "${case_dir}" "${host}" "${node_fault_pause_pid}" 15001 100000
    node_fault_expected_events=(--target "$(owned_service_container "${host}")" --expect pause --expect unpause)
}

# Isolates HOST from every peer with Pumba rules placed on the peers, runs DURING while the verified
# isolation holds, keeps it for at least SECONDS and heals it.
node_fault_isolate() {
    local case_dir="$1"
    local host="$2"
    local seconds="$3"
    local before_hook="$4"
    local during_hook="$5"
    local partition_dir="${case_dir}/partition"
    mkdir -p "${partition_dir}"
    plan_isolation isolation "${host}" "${partition_dir}/plan.json"
    node_fault_begin "${before_hook}"
    install_partition "${partition_dir}" 1
    failure_category=product
    if [[ -n "${during_hook}" ]]; then
        "${during_hook}"
    fi
    local hold_until_ms=$((isolation_verified_ms + seconds * 1000))
    local remaining_ms=$((hold_until_ms - $(epoch_ms)))
    if ((remaining_ms > 0)); then
        sleep "$((remaining_ms / 1000)).$(printf '%03d' $((remaining_ms % 1000)))"
    fi
    heal_partition "${partition_dir}" 1
    failure_category=product
    jq -n --arg target "${host}" --argjson seconds "${seconds}" \
        --arg verified_at "${isolation_verified_at}" --arg healed_at "${heal_completed_at}" \
        --argjson window_ms "$((heal_started_ms - isolation_verified_ms))" \
        '{target:$target,minimum_isolation_seconds:$seconds,isolation_verified_at:$verified_at,heal_completed_at:$healed_at,isolation_window_ms:$window_ms,plan:"partition/plan.json",links:{isolated:"partition/links-isolated.json",healed:"partition/links-healed.json"}}' \
        >"${case_dir}/fault-command.json"
    ((heal_started_ms - isolation_verified_ms >= seconds * 1000)) \
        || node_fault_fail controller 'the verified isolation window was shorter than declared'
    node_fault_expected_events=()
}

# SIGKILLs every node with one Pumba call, holds the outage for SECONDS and starts each original
# container from its own volume.
node_fault_restart_cluster() {
    local case_dir="$1"
    local seconds="$2"
    local before_hook="$3"
    node_fault_kill_inject "${case_dir}" "${seconds}" "${before_hook}" "${node_hosts[@]}"
    node_fault_hold "${seconds}"
    node_fault_kill_restart "${case_dir}" "${node_hosts[@]}"
    local host
    for host in "${node_hosts[@]}"; do
        wait_for "${host} listeners restored" 120 probe_node "${host}"
    done
    node_fault_restarted_ids=()
    for host in "${node_hosts[@]}"; do
        node_fault_restarted_ids+=("$(owned_service_container "${host}")")
    done
    node_fault_expected_events=()
}

# Checks the node lifecycle events the live recording holds from the fault through now against
# the events the fault is responsible for, recording a product finding for any other.
node_fault_check_events() {
    local case_dir="$1"
    docker_event_window "${node_fault_since_ns}" "${case_dir}/node-events.ndjson" --role node \
        || node_fault_fail controller 'the live Docker event recording does not cover the fault through recovery'
    if ((${#node_fault_restarted_ids[@]} > 0)); then
        local index
        for index in "${!node_fault_restarted_ids[@]}"; do
            local host="${node_hosts[${index}]}"
            jq -c --arg id "${node_fault_restarted_ids[${index}]}" 'select(.Actor.ID == $id)' \
                "${case_dir}/node-events.ndjson" >"${case_dir}/node-events-${host}.ndjson"
            "${script_dir}/verify-docker-events.sh" lifecycle \
                --events "${case_dir}/node-events-${host}.ndjson" \
                --target "${node_fault_restarted_ids[${index}]}" \
                --expect kill:9 --expect die:137 --expect start \
                || recovery_finding "${case_dir}" "${host} had node lifecycle events other than its SIGKILL, exit and explicit start"
        done
        node_fault_restarted_ids=()
        return 0
    fi
    "${script_dir}/verify-docker-events.sh" lifecycle --events "${case_dir}/node-events.ndjson" \
        ${node_fault_expected_events[@]+"${node_fault_expected_events[@]}"} \
        || recovery_finding "${case_dir}" 'node lifecycle events differ from the planned fault'
}

# True when the run's SERVICE container carries exactly one Pumba netem topology whose netem stage
# applies EXPECTED, and nothing else, as inspected into OUTPUT.
node_fault_netem_installed() {
    local service="$1"
    local expected_effect="$2"
    local output="$3"
    inspect_node_rules "${service}" "${output}" || return 1
    local qdiscs
    qdiscs="$(awk '/^# qdisc$/ {in_section=1;next} /^# / {in_section=0} in_section && NF' "${output}")"
    [[ "$(wc -l <<<"${qdiscs}")" -eq 4 ]] || return 1
    grep -Eq '^qdisc prio 504d: root ' <<<"${qdiscs}" || return 1
    grep -Eq "^qdisc netem 5050: parent 504d:3 .*${expected_effect}" <<<"${qdiscs}"
}

# True when the run's SERVICE container carries its default interface state, as inspected into
# OUTPUT.
node_fault_netem_removed() {
    local service="$1"
    local output="$2"
    inspect_node_rules "${service}" "${output}" || return 1
    local container_id
    container_id="$(owned_service_container "${service}")" || return 1
    "${script_dir}/verify-degraded-evidence.sh" rules default "${output}" "$(container_address "${container_id}")" \
        >/dev/null 2>&1
}

# Starts the detached Pumba injector NAME that applies EFFECT... to the egress of the run's SERVICE
# container, whose chaos role is ROLE, toward ADDRESSES, a space-separated list, for at most
# LIFETIME seconds, after a dry run selecting exactly that container, and requires the installed
# netem to show EXPECTED.
node_fault_netem_start() {
    local case_dir="$1"
    local name="$2"
    local service="$3"
    local role="$4"
    local addresses="$5"
    local lifetime="$6"
    local expected_effect="$7"
    shift 7
    failure_category=injection
    node_fault_netem_removed "${service}" "${case_dir}/${name}-rules-before.txt" \
        || node_fault_fail injection "${service} already carries a qdisc, filter or INPUT rule; refusing to overlap faults"
    local container_id container_name
    container_id="$(owned_service_container "${service}")" || return 1
    container_name="$(run_bounded 20 docker inspect --format '{{.Name}}' "${container_id}")"
    container_name="${container_name#/}"
    local common=(--interface eth0 --tc-image "${CHAOS_NETTOOLS_IMAGE}" --pull-image=false)
    local address
    for address in ${addresses}; do
        common+=(--target "${address}")
    done
    node_fault_dry_run "${case_dir}/${name}-dry-run.txt" "${container_id}" "${role}" 'running netem on container' \
        netem --duration 1s "${common[@]}" "$@" "${container_name}"
    local arguments=(netem --duration "${lifetime}s" "${common[@]}" "$@")
    printf '%s\n' "${arguments[@]}" | jq -R . | jq -s . >"${case_dir}/${name}-arguments.json"
    local injector_id
    injector_id="$(run_bounded 30 docker run --detach \
        --name "${name}" \
        --label "io.nervix.chaos.run=${run_id}" --label io.nervix.chaos.role=fault \
        --mount type=bind,src=/var/run/docker.sock,dst=/var/run/docker.sock \
        "${pumba_image_id}" --log-level info \
        --label "io.nervix.chaos.run=${run_id}" --label "io.nervix.chaos.role=${role}" \
        "${arguments[@]}" "${container_name}")"
    printf '%s\n' "${injector_id}" >"${case_dir}/${name}-injector-id.txt"
    wait_for "${name} netem on ${service}" 30 \
        node_fault_netem_installed "${service}" "${expected_effect}" "${case_dir}/${name}-rules-installed.txt" \
        || node_fault_fail injection "the ${name} netem on ${service} never matched ${expected_effect}"
    failure_category=product
}

# Stops the injector NAME with SIGTERM, and requires its exit code zero and the default interface
# state back on the run's SERVICE container.
node_fault_netem_heal() {
    local case_dir="$1"
    local name="$2"
    local service="$3"
    local injector_id
    injector_id="$(<"${case_dir}/${name}-injector-id.txt")"
    run_bounded 60 docker stop -t 40 "${injector_id}" >"${case_dir}/${name}-stop.txt" 2>&1
    local exit_code
    exit_code="$(run_bounded 20 docker inspect --format '{{.State.ExitCode}}' "${injector_id}")"
    run_bounded 20 docker logs "${injector_id}" >"${case_dir}/${name}-pumba.log" 2>&1
    run_bounded 20 docker container rm "${injector_id}" >/dev/null
    [[ "${exit_code}" == 0 ]] || node_fault_fail injection "the ${name} injector exited ${exit_code} after SIGTERM"
    wait_for "${name} netem removed from ${service}" 30 \
        node_fault_netem_removed "${service}" "${case_dir}/${name}-rules-healed.txt" \
        || node_fault_fail injection "${service} kept a qdisc after the ${name} injector stopped"
}

# The name of the injector that slows SERVICE's egress toward the other nodes.
node_fault_link_name() {
    printf '%s-link-%s\n' "${run_id}" "$1"
}

# Delays every node's egress toward the other nodes by DELAY_MS, as between servers of different
# regions, until node_fault_heal_links, or for LIFETIME seconds if the controller never heals the
# links. The broker's links keep their speed.
node_fault_slow_links() {
    local case_dir="$1"
    local delay_ms="$2"
    local lifetime="$3"
    local host other
    for host in "${node_hosts[@]}"; do
        local addresses=()
        for other in "${node_hosts[@]}"; do
            [[ "${other}" == "${host}" ]] || addresses+=("$(node_address "${other}")")
        done
        node_fault_netem_start "${case_dir}" "$(node_fault_link_name "${host}")" "${host}" node \
            "${addresses[*]}" "${lifetime}" "delay ${delay_ms}ms" \
            delay --time "${delay_ms}" --jitter 0 --correlation 0
    done
}

# Ends what node_fault_slow_links started and requires every node's default interface state.
node_fault_heal_links() {
    local case_dir="$1"
    local host
    for host in "${node_hosts[@]}"; do
        node_fault_netem_heal "${case_dir}" "$(node_fault_link_name "${host}")" "${host}"
    done
}

# Ends the injector NAME whose target container stopped. Its netem lived in the network namespace
# the stopped container released, so nothing remains for the injector to remove: it is killed
# rather than asked to delete rules from a namespace that no longer exists, and the caller checks
# the restarted container's interface instead.
node_fault_netem_discard() {
    local case_dir="$1"
    local name="$2"
    local injector_id
    injector_id="$(<"${case_dir}/${name}-injector-id.txt")"
    run_bounded 30 docker kill "${injector_id}" >"${case_dir}/${name}-kill.txt" 2>&1
    run_bounded 20 docker logs "${injector_id}" >"${case_dir}/${name}-pumba.log" 2>&1
    run_bounded 20 docker container rm "${injector_id}" >/dev/null
}
