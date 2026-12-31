#!/usr/bin/env bash
# Sourced by the stateful scenario for two verified kills of one checkpoint owner. Between the
# kills the original container returns before ownership moves, then publishes new branch state.

checkpoint_owner_input() {
    local evidence="$1"
    local from="$2"
    local to="$3"
    local repeat_before="${4:-0}"
    jq -nc --arg run "${run_id}" --argjson from "${from}" --argjson to "${to}" \
        --argjson repeat_before "${repeat_before}" '
        range($from; $to) as $seq
        | {event_id: ($run + "-owner-run-" + ($seq | tostring)),
           branch_name: ["alpha", "beta"][$seq % 2],
           sequence: $seq, branch_index: (($seq / 2 | floor) + 1),
           dedup_key: ("owner-run-" + (if $seq < $repeat_before then $seq - 2 else $seq end | tostring)),
           content: "checkpoint owner run"}' >"${evidence}.input.ndjson"
    kcat -b broker:9092 -t chaos_state_input -P \
        <"${evidence}.input.ndjson" >"${evidence}.producer.log" 2>&1 \
        || stateful_fail setup 'could not produce the checkpoint history input'
    wait_for "checkpoint history source committed ${to} inputs" "${stateful_drain_bound}" \
        stateful_group_committed chaos_stateful chaos_state_input "${to}" "${evidence}.commit.txt" \
        || stateful_fail product 'the checkpoint history input was not processed'
}

checkpoint_owner_window_rows() {
    local host="$1"
    local evidence="$2"
    local minimum="$3"
    local required_events="${4:-[]}"
    inspection_read window "${host}" "${evidence}" checkpoint-owner-run
    jq -eS --argjson minimum "${minimum}" --argjson required "${required_events}" --arg run "${run_id}" '
        select(.status == "table" and .continuation == null)
        | [.rows[] | select(.section == "rows") | {branch, fields}] | group_by(.branch)
        | select(map(.[0].branch) == ["alpha", "beta"] and all(.[]; length >= $minimum))
        | (map(.[].fields.event_id)) as $events
        | select(all($required[]; ($run + "-owner-run-" + tostring) as $id | $events | index($id) != null))' \
        "${evidence}.json" >"${evidence}.rows.json"
}

checkpoint_owner_parameter_is_running() {
    local evidence="$1"
    local parameter="$2"
    local expected="$3"
    capture_cluster_parameters "${evidence}" "${node_names[@]}" || return 1
    jq -e --arg parameter "${parameter}" --arg expected "${expected}" \
        '.committed[$parameter] == $expected' "${evidence}.json" >/dev/null
}

checkpoint_owner_first_restart() {
    local support_node="$1"
    wait_for 'the stateful owner retained its assignment on return' "${stateful_settle_bound}" \
        stateful_placed_on "${owner}" "${ingestor}" "${case_dir}/first-restart-placement" "${support_node}" \
        || stateful_fail injection 'ownership changed before the original node came back'
    node_fault_check_events "${case_dir}/first-crash"
}

checkpoint_owner_second_loss() {
    wait_for 'survivors agree on a caught-up leader during the second loss' 90 \
        survivors_settled "${owner_host}" "${checkpoint_owner_dir}/second-crash" \
        || stateful_fail product 'the survivors did not settle during the second loss'
    wait_for 'the surviving replicas took over the stateful graph' "${stateful_failover_bound}" \
        stateful_moved_off "${owner}" "${cli_host}" "${checkpoint_owner_dir}/second-crash-placement" \
        || stateful_fail product 'the stateful graph did not move off the lost owner'
    wait_for 'both promoted window branches can be read' 30 \
        checkpoint_owner_window_rows "${cli_host}" "${checkpoint_owner_dir}/promoted-window" 1 \
        || recovery_finding "${checkpoint_owner_dir}" 'a promoted window branch had no rows'
    cmp -s "${checkpoint_owner_dir}/published-window.rows.json" "${checkpoint_owner_dir}/promoted-window.rows.json" \
        || recovery_finding "${checkpoint_owner_dir}" 'the promoted windows lost or changed rows published by the restarted owner'

    inspection_read deduplicator "${cli_host}" "${checkpoint_owner_dir}/promoted-dedup" checkpoint-owner-run
    jq -eS 'select(.status == "table" and .continuation == null and ([.rows[].branch] | unique) == ["alpha", "beta"] and (.rows | length) >= 10)
        | [.rows[] | {branch, fields}] | sort_by(.branch, .fields)' \
        "${checkpoint_owner_dir}/promoted-dedup.json" \
        >"${checkpoint_owner_dir}/promoted-dedup.rows.json"
    cmp -s "${checkpoint_owner_dir}/published-dedup.rows.json" "${checkpoint_owner_dir}/promoted-dedup.rows.json" \
        || recovery_finding "${checkpoint_owner_dir}" 'the promoted deduplicator lost or changed keys published by the restarted owner'

    local before after
    before="$(topic_end_offset chaos_unique_output)"
    # The first pair repeats the keys published after the restart. The second pair proves that both
    # branches still process new input on the promoted owner.
    checkpoint_owner_input "${checkpoint_owner_dir}/after-promotion" 10 14 12
    after="$(topic_end_offset chaos_unique_output)"
    local received=$((after - before))
    if ((received < 2)); then
        recovery_finding "${checkpoint_owner_dir}" 'the promoted deduplicator did not admit both new records'
        return 0
    fi
    kcat -q -b broker:9092 -t chaos_unique_output -C -p 0 -o "${before}" -c "${received}" \
        >"${checkpoint_owner_dir}/promoted-dedup.ndjson" 2>"${checkpoint_owner_dir}/promoted-dedup.log"
    jq -e -s 'map(.sequence) | sort == [12, 13]' "${checkpoint_owner_dir}/promoted-dedup.ndjson" >/dev/null \
        || recovery_finding "${checkpoint_owner_dir}" 'the promoted deduplicator emitted a duplicate published after the restart'
}

run_checkpoint_owner_restart() {
    local checkpoint_owner_dir="$1"
    local owner="$2"
    local ingestor="$3"
    local support_node="$4"
    local owner_host="nervix-${owner##*-}"
    local cli_host="nervix-${ingestor##*-}"
    local fault_seconds
    fault_seconds="$(stateful_fault_seconds)"
    mkdir -p "${checkpoint_owner_dir}/first-crash" "${checkpoint_owner_dir}/second-crash"
    # The inspection reader is also used by the ordinary stateful inspection run.
    # shellcheck source=state-inspection.sh
    source "${script_dir}/state-inspection.sh"

    phase 'checkpoint history: save both branches on the original owner'
    cli_command 'ALTER CLUSTER SET RUNTIME_STATE_REPLICA_COUNT = 1, RUNTIME_STATE_SNAPSHOT_INTERVAL = 1s, NODE_UNAVAILABILITY_TIMEOUT = 2m;' \
        >"${checkpoint_owner_dir}/initial-policy.txt"
    stateful_publish_profiles "${stateful_profile_loaded}" "${checkpoint_owner_dir}/profiles"
    checkpoint_owner_input "${checkpoint_owner_dir}/saved" 0 4
    wait_for 'both branches contain the seeded window records' 30 \
        checkpoint_owner_window_rows "${cli_host}" "${checkpoint_owner_dir}/seeded-window" 2
    stateful_sync 'DURABLE TO 1 REPLICAS' "${checkpoint_owner_dir}/sync-seed.txt" \
        || recovery_fail product 'the original owner and its replica did not save the seed. See stateful/sync-seed.txt'

    phase 'checkpoint history: make two replica publications beyond the local save'
    cli_command 'ALTER CLUSTER SET RUNTIME_STATE_SNAPSHOT_INTERVAL = 10m;' >"${checkpoint_owner_dir}/long-interval.txt"
    wait_for 'all nodes installed the long owner snapshot interval' 30 \
        checkpoint_owner_parameter_is_running "${checkpoint_owner_dir}/long-interval-running" runtime-state-snapshot-interval 10m
    checkpoint_owner_input "${checkpoint_owner_dir}/before-first-crash-1" 4 6
    sleep 4
    checkpoint_owner_input "${checkpoint_owner_dir}/before-first-crash-2" 6 8
    sleep 4
    phase 'checkpoint history: kill and quickly restart the owner'
    node_fault_kill "${checkpoint_owner_dir}/first-crash" "${owner_host}" 5 '' ''
    checkpoint_owner_first_restart "${support_node}"

    cli_command 'ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 4s;' >"${checkpoint_owner_dir}/second-loss-policy.txt"
    wait_for 'all nodes installed the shorter loss timeout' 30 \
        checkpoint_owner_parameter_is_running "${checkpoint_owner_dir}/second-loss-running" node-unavailability-timeout 4s

    phase 'checkpoint history: publish new records on the returning owner'
    checkpoint_owner_input "${checkpoint_owner_dir}/after-restart" 8 10
    wait_for 'the returning owner published windows in both branches' 30 \
        checkpoint_owner_window_rows "${cli_host}" "${checkpoint_owner_dir}/published-window" 3 '[8,9]'
    inspection_read deduplicator "${cli_host}" "${checkpoint_owner_dir}/published-dedup" checkpoint-owner-run
    jq -eS 'select(.status == "table" and .continuation == null and ([.rows[].branch] | unique) == ["alpha", "beta"] and (.rows | length) >= 10)
        | [.rows[] | {branch, fields}] | sort_by(.branch, .fields)' \
        "${checkpoint_owner_dir}/published-dedup.json" \
        >"${checkpoint_owner_dir}/published-dedup.rows.json"
    sleep 4
    phase 'checkpoint history: lose the returning owner and read the replica'
    node_fault_kill "${checkpoint_owner_dir}/second-crash" "${owner_host}" "${fault_seconds}" '' checkpoint_owner_second_loss
    node_fault_check_events "${checkpoint_owner_dir}/second-crash"
    wait_for 'all nodes settle after the owner returns again' "${stateful_settle_bound}" \
        cluster_settled_and_connected "${checkpoint_owner_dir}/second-crash"
    check_support_containers

    phase 'checkpoint history verdict'
    jq -n --arg run_id "${run_id}" --arg image_id "${image_id}" \
        --argjson tool_images "$(jq -c '.tool_images' "${artifact_dir}/manifest.json")" \
        --argjson unique_output_records "$(topic_end_offset chaos_unique_output)" \
        --slurpfile findings "${artifact_dir}/results/recovery-findings.ndjson" '
        {verdict: (if ($findings | length) == 0 then "pass" else "fail" end),
         run_id: $run_id, scenario: "stateful", fault: "owner-restart-then-crash",
         image_id: $image_id, tool_images: $tool_images, topology_nodes: 3,
         accepted_source_records: 14, observed_unique_output_records: $unique_output_records,
         source_offsets_committed: true, findings: $findings,
         published_window: "stateful/published-window.rows.json",
         promoted_window: "stateful/promoted-window.rows.json",
         published_deduplicator: "stateful/published-dedup.rows.json",
         promoted_deduplicator: "stateful/promoted-dedup.rows.json",
         post_promotion_output: "stateful/promoted-dedup.ndjson"}' \
        >"${artifact_dir}/results/stateful.json"
    if [[ "$(jq -r '.verdict' "${artifact_dir}/results/stateful.json")" != pass ]]; then
        stateful_fail product 'the promoted branch state or duplicate verdict failed; see results/stateful.json'
    fi
}
