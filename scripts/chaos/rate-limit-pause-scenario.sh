#!/usr/bin/env bash
# A Kafka reader with both a counting and a bytes PAUSE clause through a planned STOP and START,
# a planned RELOCATE move, an ALTER, and an owner crash. Strict verdict: every produced record is
# delivered, exactly once through the planned operations, with only the repeats the crash forces,
# and none is counted throttled.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"
# shellcheck source=node-faults.sh
source "${script_dir}/node-faults.sh"

rate_pause_domain=chaos_rate_pause
rate_pause_input=chaos_rate_pause_input
rate_pause_output=chaos_rate_pause_output

rate_pause_settled() {
    local expected_delivered="$1" expected_committed="$2"
    local delivered committed
    delivered="$(topic_end_offset "${rate_pause_output}")" || return 1
    committed="$(burst_load_committed "${rate_pause_domain}" "${rate_pause_input}")" || return 1
    ((delivered >= expected_delivered && committed >= expected_committed))
}

rate_pause_produce_range() {
    local case_dir="$1" label="$2" first="$3" last="$4" pad_len="$5"
    local batch="${case_dir}/batch-${label}.ndjson"
    : >"${batch}"
    local pad
    pad="$(printf '%*s' "${pad_len}" '' | tr ' ' 'x')"
    local seq
    for ((seq = first; seq <= last; seq++)); do
        jq -nc --argjson seq "${seq}" --arg pad "${pad}" '{seq: $seq, pad: $pad}' >>"${batch}"
    done
    burst_load_produce "rate-limit-pause-${label}" "${rate_pause_input}" "${batch}"
}

rate_pause_owner() {
    local out_file="$1"
    run_cli "${rate_pause_domain}" 'DESCRIBE INGESTOR limited;' >"${out_file}" 2>&1 || return 1
    awk -F ': ' '$1 == "owner" {print $2; exit}' "${out_file}"
}

rate_pause_owner_is() {
    local out_file="$1" expected_owner="$2"
    local current
    current="$(rate_pause_owner "${out_file}")" || return 1
    [[ "${current}" == "${expected_owner}" ]]
}

rate_pause_owner_moved() {
    local out_file="$1" previous_owner="$2"
    local current
    current="$(rate_pause_owner "${out_file}")" || return 1
    [[ "${current}" =~ ^node-[123]$ && "${current}" != "${previous_owner}" ]]
}

rate_pause_read_metrics() {
    local dir="$1"
    capture_all_metrics "${dir}" || return 1
    local labels=("domain=\"${rate_pause_domain}\"" 'ingestor="limited"')
    local paused returned throttled
    paused="$(metric_series_total "${dir}" nervix_ingestor_rate_limit_paused_total "${labels[@]}")" || return 1
    returned="$(metric_series_total "${dir}" nervix_ingestor_rate_limit_returned_total "${labels[@]}")" || return 1
    throttled="$(metric_series_total "${dir}" nervix_ingestor_rate_limit_throttled_total "${labels[@]}")" || return 1
    jq -n --arg paused "${paused}" --arg returned "${returned}" --arg throttled "${throttled}" '
        def total: if . == "absent" then 0 else tonumber end;
        {paused: ($paused | total), returned: ($returned | total), throttled: ($throttled | total)}' \
        >"${dir}/metrics.json"
}

rate_pause_metric_at_least() {
    local dir="$1" field="$2" min_val="$3"
    rate_pause_read_metrics "${dir}" || return 1
    local value
    value="$(jq -r ".${field}" "${dir}/metrics.json")" || return 1
    ((value >= min_val))
}

run_rate_limit_pause() {
    local case_dir="${artifact_dir}/rate-limit-pause"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"
    local fixture="${script_dir}/fixtures/rate-limit-pause.plexus"
    cp "${fixture}" "${case_dir}/graph.plexus"

    phase 'rate limit pause: install the graph and pause on counting clause'
    failure_category=product
    cli_command "CREATE UNPACED DOMAIN ${rate_pause_domain};" >"${case_dir}/create-domain.txt" 2>&1
    run_cli "${rate_pause_domain}" "$(<"${fixture}")" >"${case_dir}/configure-plexus.txt" 2>&1
    run_cli "${rate_pause_domain}" 'START;' >"${case_dir}/start.txt" 2>&1

    # Phase 1: 4 small records (~35 bytes each). BURST 2 PAUSE admits seq 1..2, returns seq 3..4,
    # and pauses. STOP must leave committed offset at 2; START delivers seq 3..4 once.
    rate_pause_produce_range "${case_dir}" initial 1 4 15 \
        || recovery_fail controller 'initial batch was not produced'
    wait_for 'first two records settled before pause' 120 rate_pause_settled 2 2 \
        || recovery_fail product 'first two records did not settle'
    wait_for 'counting pause recorded with returned records' 60 \
        rate_pause_metric_at_least "${case_dir}/after-initial" returned 1 \
        || recovery_fail product 'counting pause did not record returned messages'

    phase 'rate limit pause: planned STOP and START during pause'
    local stop_ok=false
    if run_cli "${rate_pause_domain}" 'STOP;' >"${case_dir}/stop-answer.txt" 2>&1 \
        && grep -Fq "stopped domain '${rate_pause_domain}': every message in motion finished" \
            "${case_dir}/stop-answer.txt"; then
        stop_ok=true
    fi
    local stop_committed
    stop_committed="$(burst_load_committed "${rate_pause_domain}" "${rate_pause_input}")" \
        || recovery_fail product 'could not read committed offset after STOP'
    local stop_offset_ok=false
    if ((stop_committed == 2)); then
        stop_offset_ok=true
    fi
    run_cli "${rate_pause_domain}" 'START;' >"${case_dir}/restart.txt" 2>&1
    wait_for 'returned records 3..4 delivered after START' 120 rate_pause_settled 4 4 \
        || recovery_fail product 'returned records did not deliver after START'

    # Phase 2: 4 larger records (~95 bytes each). Fresh unit starts with burst 2 / 160B.
    # Actually seq 3..4 spent burst 2 on this unit, so STOP/START or wait? No: Phase 2 produces
    # 4 larger records (seq 5..8, ~95B each) AFTER a planned move OR wait — the unit already spent
    # burst 2 on seq 3..4! Let's ALTER to a bytes-binding limit first, or move now:
    # Actually, let's produce seq 5..8 (~95B each) NOW while the unit is at 0 count tokens, wait for
    # pause, then RELOCATE to another node so the moved unit starts with fresh burst (2 / 160B),
    # admits seq 5 (~95B <= 160B), and hits the BYTES PAUSE on seq 6 (~190B > 160B)!
    phase 'rate limit pause: planned RELOCATE move during pause into bytes PAUSE'
    rate_pause_produce_range "${case_dir}" bytes-batch 5 8 75 \
        || recovery_fail controller 'bytes batch was not produced'
    local owner_before_move move_target="" node
    owner_before_move="$(rate_pause_owner "${case_dir}/owner-before-move.txt")" \
        || recovery_fail product 'could not determine ingestor owner before move'
    for node in node-1 node-2 node-3; do
        if [[ "${node}" != "${owner_before_move}" ]]; then
            move_target="${node}"
            break
        fi
    done
    local move_ok=false
    if run_cli "${rate_pause_domain}" \
        "RELOCATE INGESTOR limited ONTO NODE ${move_target} IGNORE PREFERENCES;" \
        >"${case_dir}/move-answer.txt" 2>&1 \
        && wait_for 'ingestor moved onto target node' 60 \
            rate_pause_owner_is "${case_dir}/owner-after-move.txt" "${move_target}"; then
        move_ok=true
    fi
    # The relocated owner has fresh burst 2 / 160B: seq 5 (~95B) fits, seq 6 (~95B more -> 190B)
    # triggers the bytes PAUSE clause before counting burst 2 runs out.
    wait_for 'bytes PAUSE delivered seq 5 and stopped at seq 6' 120 rate_pause_settled 5 5 \
        || recovery_fail product 'bytes PAUSE did not settle seq 5'
    wait_for 'bytes PAUSE recorded returned records' 60 \
        rate_pause_metric_at_least "${case_dir}/after-move" returned 1 \
        || recovery_fail product 'bytes PAUSE did not record returned messages'

    # Phase 3: ALTER during bytes pause to raise burst to 3 / 1000B -> ends pause at once and
    # delivers seq 6..8 (all 3 remaining records fit within burst 3 and 1000B).
    phase 'rate limit pause: ALTER rate limit during bytes pause'
    local alter_ok=false
    if run_cli "${rate_pause_domain}" \
        'ALTER KAFKA TOPIC INGESTOR limited SET RATE LIMIT 1 PER 1h BURST 3 PAUSE RATE LIMIT 100 OF payload.bytes PER 1h BURST 1000 PAUSE;' \
        >"${case_dir}/alter-answer.txt" 2>&1; then
        alter_ok=true
    fi
    wait_for 'post-alter records 6..8 delivered' 120 rate_pause_settled 8 8 \
        || recovery_fail product 'post-alter records did not settle'
    rate_pause_read_metrics "${case_dir}/before-crash" \
        || recovery_fail product 'pre-crash metrics capture failed'

    # Phase 4: Produce seq 9..11 while burst 3 is spent -> pauses at seq 9, then crash the owner.
    # Surviving node takes over with fresh burst 3 / 1000B and delivers seq 9..11.
    phase 'rate limit pause: crash ingestor owner during pause and recover'
    rate_pause_produce_range "${case_dir}" crash-batch 9 11 15 \
        || recovery_fail controller 'crash batch was not produced'
    local owner_node owner_host
    owner_node="$(rate_pause_owner "${case_dir}/owner-before-crash.txt")" \
        || recovery_fail product 'could not determine ingestor owner before crash'
    [[ "${owner_node}" =~ ^node-[123]$ ]] \
        || recovery_fail product "unexpected ingestor owner before crash: ${owner_node}"
    owner_host="nervix-${owner_node##*-}"
    local survivor_host="" host
    for host in "${node_hosts[@]}"; do
        if [[ "${host}" != "${owner_host}" ]]; then
            survivor_host="${host}"
            break
        fi
    done
    mkdir -p "${case_dir}/owner-crash"
    node_fault_kill_inject "${case_dir}/owner-crash" 5 true "${owner_host}"
    cli_host="${survivor_host}"
    wait_for 'ingestor ownership moved to a surviving node' 120 \
        rate_pause_owner_moved "${case_dir}/owner-after-crash.txt" "${owner_node}" \
        || recovery_fail product 'ingestor ownership did not move after owner crash'

    wait_for 'post-crash records 9..11 delivered on surviving owner' 120 rate_pause_settled 11 11 \
        || recovery_fail product 'post-crash batch did not settle after owner failover'

    node_fault_kill_restart "${case_dir}/owner-crash" "${owner_host}"
    mkdir -p "${case_dir}/after-restart"
    wait_for 'restarted owner rejoined cluster' 120 cluster_settled "${case_dir}/after-restart" \
        || recovery_fail product 'restarted owner did not rejoin cluster'
    rate_pause_read_metrics "${case_dir}/after-crash" \
        || recovery_fail product 'post-crash metrics capture failed'
    run_cli "${rate_pause_domain}" 'STOP;' >"${case_dir}/stop-final.txt" 2>&1

    local output_end
    output_end="$(topic_end_offset "${rate_pause_output}")"
    kcat -q -b broker:9092 -C -t "${rate_pause_output}" -p 0 -o beginning -c "${output_end}" \
        >"${case_dir}/output.ndjson" 2>"${case_dir}/output.stderr"

    jq -n --arg scenario "${scenario}" \
        --argjson stop_ok "${stop_ok}" \
        --argjson stop_offset_ok "${stop_offset_ok}" \
        --argjson move_ok "${move_ok}" \
        --argjson alter_ok "${alter_ok}" \
        --slurpfile delivered "${case_dir}/output.ndjson" \
        --slurpfile initial_metrics "${case_dir}/after-initial/metrics.json" \
        --slurpfile move_metrics "${case_dir}/after-move/metrics.json" \
        --slurpfile pre_crash_metrics "${case_dir}/before-crash/metrics.json" \
        --slurpfile post_crash_metrics "${case_dir}/after-crash/metrics.json" '
        ([range(1; 12)]) as $all
        | ($delivered | map(.seq)) as $del_seqs
        | ($del_seqs | unique) as $del_uniq
        | ($all - $del_uniq) as $missing
        | ($del_seqs | map(select(. <= 8))) as $planned_del
        | ($planned_del | length != ($planned_del | unique | length)) as $planned_dup
        | ($del_seqs | map(select(. > 11 or . < 1))) as $unexpected
        | [if $stop_ok then empty else {name: "stop-not-acknowledged"} end,
           if $stop_offset_ok then empty else {name: "stop-offset-advanced"} end,
           if $move_ok then empty else {name: "relocate-refused"} end,
           if $alter_ok then empty else {name: "alteration-refused"} end,
           if ($missing | length) == 0 then empty else {name: "missing-records", seqs: $missing} end,
           if ($planned_dup | not) then empty else {name: "duplicate-planned-records", delivered: $planned_del} end,
           if ($unexpected | length) == 0 then empty else {name: "unexpected-records", seqs: $unexpected} end,
           if ($initial_metrics[0].throttled == 0 and $move_metrics[0].throttled == 0
               and $pre_crash_metrics[0].throttled == 0 and $post_crash_metrics[0].throttled == 0)
              then empty
              else {name: "unexpected-throttle", initial: $initial_metrics[0].throttled,
                    move: $move_metrics[0].throttled, pre_crash: $pre_crash_metrics[0].throttled,
                    post_crash: $post_crash_metrics[0].throttled} end,
           if ($initial_metrics[0].paused >= 1 and $move_metrics[0].paused >= 1)
              then empty
              else {name: "unreported-pause", initial: $initial_metrics[0].paused,
                    move: $move_metrics[0].paused} end,
           if ($initial_metrics[0].returned >= 1 and $move_metrics[0].returned >= 1)
              then empty
              else {name: "unreported-return", initial: $initial_metrics[0].returned,
                    move: $move_metrics[0].returned} end]
        | {scenario: $scenario, verdict: (if length == 0 then "pass" else "fail" end), symptoms: .}' \
        >"${artifact_dir}/results/symptoms.json"
    jq --argjson stop_ok "${stop_ok}" --argjson stop_offset_ok "${stop_offset_ok}" \
        --argjson move_ok "${move_ok}" --argjson alter_ok "${alter_ok}" \
        '. + {stop_acknowledged: $stop_ok, stop_offset_exact: $stop_offset_ok,
              move_acknowledged: $move_ok, alter_acknowledged: $alter_ok,
              evidence: {delivered: "rate-limit-pause/output.ndjson"}}' \
        "${artifact_dir}/results/symptoms.json" >"${artifact_dir}/results/rate-limit-pause-progress.json"
    local finding
    while IFS= read -r finding; do
        recovery_finding "${case_dir}" "${finding}"
    done < <(jq -c '.symptoms[]' "${artifact_dir}/results/symptoms.json")
    recovery_final_boundary
}
