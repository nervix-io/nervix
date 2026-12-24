#!/usr/bin/env bash
# Exercises the ordinary resource and restore streams with one run-owned filesystem full at a time.
# The other nodes serve the fixture while the failed node is down. Each restart keeps the node's
# original volumes, so the resource replica and restored state must be real, usable copies.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=node-faults.sh
source "${script_dir}/node-faults.sh"
# shellcheck source=held-volume.sh
source "${script_dir}/held-volume.sh"

node_file_upload() {
    local fixture="$1"
    local resource="$2"
    compose run --rm --no-deps -T --interactive=false -v "${fixture}:/chaos-resource:ro" admin \
        nervix-cli --server "http://${cli_host}:47391" --domain chaos_baseline \
        --password "${CHAOS_PASSWORD}" --command "UPLOAD RESOURCE ${resource} VERSION '/chaos-resource';" \
        </dev/null
}

node_file_resource_ready() {
    local resource="$1"
    local evidence="$2"
    domain_cli_command "DESCRIBE RESOURCE ${resource};" >"${evidence}/resource.txt" 2>&1 \
        && grep -Fxq 'latest: 1' "${evidence}/resource.txt" || return 1
    domain_cli_command "DESCRIBE RESOURCE ${resource} VERSION 1;" >"${evidence}/version.txt" 2>&1 \
        || return 1
    local node checksum
    checksum="$(awk '$1 == "root_checksum:" {print $2}' "${evidence}/version.txt")"
    [[ "${checksum}" =~ ^[[:xdigit:]]{64}$ ]] || return 1
    for node in "${node_names[@]}"; do
        grep -Eq -- "^- ${node} topology=alive state=ready incarnation=[^ ]+ checksum=${checksum} " \
            "${evidence}/version.txt" || return 1
    done
}

node_file_node_stopped() {
    [[ "$(run_bounded 20 docker inspect --format '{{.State.Running}}' "$1")" == false ]]
}

node_file_fresh_output() {
    local source_offset="$1"
    local output_offset="$2"
    local evidence="$3"
    local end
    end="$(topic_end_offset chaos_output)" || return 1
    [[ "${end}" =~ ^[0-9]+$ ]] && ((end > output_offset)) || return 1
    compose_call_timeout=25 kcat -q -b broker:9092 -C -t chaos_output -p 0 \
        -o "${output_offset}" -c "$((end - output_offset))" \
        >"${evidence}/surviving-output.ndjson" 2>"${evidence}/surviving-output.stderr" || return 1
    jq -se --argjson offset "${source_offset}" 'any(.[]; .sequence >= $offset)' \
        "${evidence}/surviving-output.ndjson" >/dev/null
}

# The two surviving nodes must answer through their own listeners and agree to a new domain while
# the third process is still down. The emitter must deliver a record produced during that interval.
node_file_survivors_serve() {
    local host="$1"
    local mode="$2"
    local evidence="$3"
    local source_before output_before leader
    source_before="$(topic_end_offset chaos_input)"
    output_before="$(topic_end_offset chaos_output)"
    [[ "${source_before}" =~ ^[0-9]+$ && "${output_before}" =~ ^[0-9]+$ ]] || return 1
    wait_for 'the surviving nodes agree on an available leader' 90 \
        survivors_settled "${host}" "${evidence}" || return 1
    leader="$(<"${evidence}/survivor-leader.txt")"
    cli_host="nervix-${leader##*-}" cli_command "CREATE UNPACED DOMAIN chaos_survived_${mode};" \
        >"${evidence}/survivor-write.txt" 2>&1 || return 1
    wait_for 'emitted a new record while the node was down' 90 \
        node_file_fresh_output "${source_before}" "${output_before}" "${evidence}" || return 1
    jq -s --argjson source "${source_before}" --argjson output "${output_before}" '
        {source_offset_at_exit: $source, output_offset_at_exit: $output,
         new_records_while_node_down: [.[] | select(.sequence >= $source) | .event_id]}
    ' "${evidence}/surviving-output.ndjson" >"${evidence}/surviving-traffic.json"
}

# Fill only HOST's selected volume, then run the real request which writes to it. In replica mode
# the request goes to the healthy leader so that HOST must fetch the resulting resource itself.
node_file_fault() {
    local mode="$1"
    local host="$2"
    local volume_kind="$3"
    local evidence="$4"
    shift 4
    local volume="node-${host##*-}-${volume_kind}"
    local holder_mount="/held/${volume}"
    local node_mount=/var/lib/nervix/db/resources
    local volume_size=32m
    if [[ "${volume_kind}" == staging ]]; then
        node_mount=/var/lib/nervix-staging
        volume_size=256m
    fi
    local target holder empty_blocks
    phase "node file failure ${mode}: fill ${host}'s ${volume_kind} volume"
    failure_category=injection
    target="$(owned_service_container "${host}")"
    holder="$(owned_service_container volume-holder)"
    inspect_target "${target}" "${evidence}/before.json"
    inspect_target "${holder}" "${evidence}/holder.json"
    "${script_dir}/verify-crash-evidence.sh" before "${run_id}" "${project_name}" \
        "${host}" "${image_id}" "${evidence}/before.json" "${evidence}/before.json"
    jq -e --arg name "${project_name}_${volume}" --arg mount "${node_mount}" '
        .[0].Mounts | any(.Type == "volume" and .Name == $name and .Destination == $mount)
    ' "${evidence}/before.json" >/dev/null
    jq -e --arg name "${project_name}_${volume}" --arg mount "${holder_mount}" '
        .[0].State.Running and
        (.[0].Mounts | any(.Type == "volume" and .Name == $name and .Destination == $mount))
    ' "${evidence}/holder.json" >/dev/null
    run_bounded 20 docker volume inspect "${project_name}_${volume}" >"${evidence}/volume.json"
    jq -e --arg run "${run_id}" --arg size "${volume_size}" '
        .[0].Labels["io.nervix.chaos.run"] == $run and .[0].Driver == "local"
        and .[0].Options == {type: "tmpfs", device: "tmpfs", o: "size=\($size),uid=10001,gid=10001,mode=0750"}
    ' "${evidence}/volume.json" >/dev/null \
        || recovery_fail injection "${volume} is not this run's size-limited filesystem"
    record_node_volumes "${evidence}/volumes-before.json"
    empty_blocks="$(held_volume_free_blocks "${holder}" "${holder_mount}")"
    ((empty_blocks > 0)) || recovery_fail injection "${volume} was full before the fault"
    held_volume_fill "${holder}" "${holder_mount}" "${evidence}" \
        || recovery_fail injection "the selected volume did not fill: ${volume}"
    container_running "${target}" || recovery_fail injection "${host} stopped before the request"

    phase "node file failure ${mode}: write while the volume is full"
    failure_category=product
    node_fault_begin ''
    local request_status=0
    # The client can lose its reply when the server exits. Its status is evidence, while the
    # server's exit and the exact write failure determine the fault verdict.
    compose_call_timeout=90 "$@" >"${evidence}/request.txt" 2>"${evidence}/request.stderr" || request_status=$?
    printf '%s\n' "${request_status}" >"${evidence}/request-status.txt"
    if wait_for "${host} exits on its own" 30 node_file_node_stopped "${target}"; then
        recovery_node_stopped "${target}"
    fi
    inspect_target "${target}" "${evidence}/ended.json"
    node_event_window "${node_fault_since_ns}" "${target}" "${evidence}/exit-events.ndjson"
    run_bounded 20 docker logs --since "${node_fault_since}" "${target}" >"${evidence}/node.log" 2>&1
    "${script_dir}/verify-node-file-failure.sh" "${mode}" "${evidence}"
    node_file_survivors_serve "${host}" "${mode}" "${evidence}" \
        || recovery_fail product "the survivors did not serve traffic and a committed change during ${mode}"
    node_file_node_stopped "${target}" \
        || recovery_fail injection "${host} started before the controller released its volume"

    phase "node file failure ${mode}: heal ${host}'s volume and restart the node"
    failure_category=injection
    held_volume_heal "${holder}" "${holder_mount}" "${evidence}" \
        || recovery_fail injection "the selected volume did not regain room: ${volume}"
    run_bounded 60 docker start "${target}" >"${evidence}/restart.txt"
    recovery_node_started "${target}"
    inspect_target "${target}" "${evidence}/started.json"
    "${script_dir}/verify-crash-evidence.sh" started "${run_id}" "${project_name}" \
        "${host}" "${image_id}" "${evidence}/before.json" "${evidence}/started.json"
    node_volumes_unchanged "${evidence}/volumes-before.json" "${evidence}/volumes-after.json"

    failure_category=product
    wait_for "${host} serves again after ${mode}" 120 cluster_settled "${evidence}" \
        || recovery_fail product "the cluster did not settle after ${mode}"
    inspect_target "${target}" "${evidence}/recovered.json"
    "${script_dir}/verify-crash-evidence.sh" recovered "${run_id}" "${project_name}" \
        "${host}" "${image_id}" "${evidence}/started.json" "${evidence}/recovered.json"
    jq -n --arg mode "${mode}" --arg host "${host}" --arg volume "${volume}" \
        --arg since "${node_fault_since}" --argjson request_status "${request_status}" \
        --slurpfile traffic "${evidence}/surviving-traffic.json" \
        '{operation: $mode, host: $host, volume: $volume, fault_since: $since,
          request_status: $request_status, exit_status: 1, survivors: $traffic[0], recovered: true}' \
        >"${evidence}/result.json"
}

node_file_backup_control() {
    local evidence="$1"
    local target="$2"
    local minimum_offset="$3"
    local archive="${evidence}/domain.nvxb"
    backup_archive_domain "${evidence}" chaos_baseline "${archive}" "${evidence}/backup.json"
    backup_require_quiesced_report "${evidence}/backup.json"
    backup_verify_archive "${evidence}" "${archive}" "${evidence}/description.json" "${minimum_offset}"
    backup_verify_restore "${evidence}" "${archive}" "${evidence}/description.json" "${target}" \
        "${evidence}/restore.json" "${evidence}/restored.nvxb" "${evidence}/restored-backup.json" \
        "${evidence}/restored-description.json" "${evidence}/expected-state.json" "${evidence}/restored-state.json"
}

run_node_file_failure() {
    local evidence="${artifact_dir}/node-file-failure"
    local fixture="${artifact_dir}/fixtures/node-file-resource"
    local cli_host="${node_hosts[0]}"
    mkdir -p "${fixture}" "${evidence}"/{before,upload,replica,restore,after}
    chmod 0755 "${fixture}"
    printf '%s\n' 'Nervix Chaos resource for the node-owned file write checks.' >"${fixture}/reading.txt"
    chmod 0644 "${fixture}/reading.txt"
    : >"${recovery_findings_ledger}"

    phase 'node file failure: healthy backup and restore control'
    backup_traffic_start
    node_file_backup_control "${evidence}/before" chaos_files_before 10
    local archived_offset
    archived_offset="$(backup_archived_offset "${evidence}/before/description.json")"
    domain_cli_command 'CREATE RESOURCE chaos_file_upload;' >"${evidence}/upload/declare.txt" 2>&1
    domain_cli_command 'CREATE RESOURCE chaos_file_replica;' >"${evidence}/replica/declare.txt" 2>&1

    local leader
    wait_for 'settled leader before the upload' 120 cluster_settled "${evidence}/upload"
    leader="$(<"${evidence}/upload/leader.txt")"
    cli_host="nervix-${leader##*-}"
    node_file_fault upload "${cli_host}" resources "${evidence}/upload" \
        node_file_upload "${fixture}" chaos_file_upload
    leader="$(<"${evidence}/upload/leader.txt")"
    cli_host="nervix-${leader##*-}"
    domain_cli_command 'DESCRIBE RESOURCE chaos_file_upload;' >"${evidence}/upload/after-exit.txt" 2>&1
    if grep -Fxq 'latest: (none)' "${evidence}/upload/after-exit.txt"; then
        node_file_upload "${fixture}" chaos_file_upload >"${evidence}/upload/retry.txt" 2>&1
    fi
    wait_for 'the upload is installed once and replicated after recovery' 120 \
        node_file_resource_ready chaos_file_upload "${evidence}/upload"

    wait_for 'settled leader before the replica fetch' 120 cluster_settled "${evidence}/replica"
    leader="$(<"${evidence}/replica/leader.txt")"
    cli_host="nervix-${leader##*-}"
    local follower
    for follower in "${node_hosts[@]}"; do
        [[ "${follower}" != "${cli_host}" ]] && break
    done
    node_file_fault replica "${follower}" resources "${evidence}/replica" \
        node_file_upload "${fixture}" chaos_file_replica
    wait_for 'the resource is ready on the recovered replica as well as its peers' 120 \
        node_file_resource_ready chaos_file_replica "${evidence}/replica"
    if grep -Fxq "created_by_node: node-${follower##*-}" "${evidence}/replica/version.txt"; then
        recovery_fail injection 'the replica under test handled the client upload itself'
    fi

    wait_for 'settled leader before the restore upload' 120 cluster_settled "${evidence}/restore"
    leader="$(<"${evidence}/restore/leader.txt")"
    cli_host="nervix-${leader##*-}"
    node_file_fault restore "${cli_host}" staging "${evidence}/restore" \
        backup_restore_domain "${evidence}/before" "${evidence}/before/domain.nvxb" chaos_files_fault_restore

    phase 'node file failure: new backup and matching restored state after recovery'
    node_file_backup_control "${evidence}/after" chaos_files_after "$((archived_offset + 1))"
    jq -s '{faults: ., backup_before: "node-file-failure/before/description.json",
        backup_after: "node-file-failure/after/description.json"}' \
        "${evidence}/upload/result.json" "${evidence}/replica/result.json" "${evidence}/restore/result.json" \
        >"${artifact_dir}/results/node-file-failure-progress.json"
    backup_final_boundary
}
