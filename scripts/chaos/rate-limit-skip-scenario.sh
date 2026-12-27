#!/usr/bin/env bash
# A Kafka reader with a SKIP rate-limit clause through a planned STOP and START, an ALTER, and an
# owner crash. Strict verdict: every produced record is either delivered or counted throttled,
# never both and never neither, and no record is delivered twice outside what the crash forces.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"
# shellcheck source=node-faults.sh
source "${script_dir}/node-faults.sh"

rate_skip_domain=chaos_rate_skip
rate_skip_input=chaos_rate_skip_input
rate_skip_output=chaos_rate_skip_output
rate_skip_throttled=chaos_rate_skip_throttled

rate_skip_settled() {
    local expected_delivered="$1" expected_throttled="$2" expected_committed="$3"
    local delivered throttled committed
    delivered="$(topic_end_offset "${rate_skip_output}")" || return 1
    throttled="$(topic_end_offset "${rate_skip_throttled}")" || return 1
    committed="$(burst_load_committed "${rate_skip_domain}" "${rate_skip_input}")" || return 1
    ((delivered >= expected_delivered && throttled >= expected_throttled && committed >= expected_committed))
}

rate_skip_produce_range() {
    local case_dir="$1" label="$2" first="$3" last="$4"
    local batch="${case_dir}/batch-${label}.ndjson"
    : >"${batch}"
    local seq
    for ((seq = first; seq <= last; seq++)); do
        jq -nc --argjson seq "${seq}" '{seq: $seq}' >>"${batch}"
    done
    burst_load_produce "rate-limit-skip-${label}" "${rate_skip_input}" "${batch}"
}

rate_skip_owner() {
    local out_file="$1"
    run_cli "${rate_skip_domain}" 'DESCRIBE INGESTOR limited;' >"${out_file}" 2>&1 || return 1
    awk -F ': ' '$1 == "owner" {print $2; exit}' "${out_file}"
}

rate_skip_owner_moved() {
    local out_file="$1" previous_owner="$2"
    local current
    current="$(rate_skip_owner "${out_file}")" || return 1
    [[ "${current}" =~ ^node-[123]$ && "${current}" != "${previous_owner}" ]]
}

rate_skip_read_metrics() {
    local dir="$1"
    capture_all_metrics "${dir}" || return 1
    local labels=("domain=\"${rate_skip_domain}\"" 'ingestor="limited"')
    local paused throttled
    paused="$(metric_series_total "${dir}" nervix_ingestor_rate_limit_paused_total "${labels[@]}")" || return 1
    throttled="$(metric_series_total "${dir}" nervix_ingestor_rate_limit_throttled_total "${labels[@]}")" || return 1
    jq -n --arg paused "${paused}" --arg throttled "${throttled}" '
        def total: if . == "absent" then 0 else tonumber end;
        {paused: ($paused | total), throttled: ($throttled | total)}' >"${dir}/metrics.json"
}

run_rate_limit_skip() {
    local case_dir="${artifact_dir}/rate-limit-skip"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"
    local fixture="${script_dir}/fixtures/rate-limit-skip.plexus"
    cp "${fixture}" "${case_dir}/graph.plexus"

    phase 'rate limit skip: install the graph and process initial batch'
    failure_category=product
    cli_command "CREATE UNPACED DOMAIN ${rate_skip_domain};" >"${case_dir}/create-domain.txt" 2>&1
    run_cli "${rate_skip_domain}" "$(<"${fixture}")" >"${case_dir}/configure-plexus.txt" 2>&1
    run_cli "${rate_skip_domain}" 'START;' >"${case_dir}/start.txt" 2>&1

    # Phase 1: BURST 2 SKIP over 4 records -> 2 delivered, 2 throttled.
    rate_skip_produce_range "${case_dir}" initial 1 4 \
        || recovery_fail controller 'initial batch was not produced'
    wait_for 'initial batch delivered and throttled with committed offsets' 120 \
        rate_skip_settled 2 2 4 \
        || recovery_fail product 'initial batch did not settle'
    rate_skip_read_metrics "${case_dir}/after-initial" \
        || recovery_fail product 'initial metrics capture failed'

    # Phase 2: planned STOP and START, then 4 more records -> 2 delivered, 2 throttled.
    phase 'rate limit skip: planned STOP and START'
    local stop_ok=false
    if run_cli "${rate_skip_domain}" 'STOP;' >"${case_dir}/stop-answer.txt" 2>&1 \
        && grep -Fq "stopped domain '${rate_skip_domain}': every message in motion finished" \
            "${case_dir}/stop-answer.txt"; then
        stop_ok=true
    fi
    run_cli "${rate_skip_domain}" 'START;' >"${case_dir}/restart.txt" 2>&1
    rate_skip_produce_range "${case_dir}" after-stop 5 8 \
        || recovery_fail controller 'post-stop batch was not produced'
    wait_for 'post-stop batch settled' 120 rate_skip_settled 4 4 8 \
        || recovery_fail product 'post-stop batch did not settle'

    # Phase 3: ALTER SET RATE LIMIT ... BURST 3 SKIP, then 5 records -> 3 delivered, 2 throttled.
    phase 'rate limit skip: ALTER rate limit burst to 3 SKIP'
    local alter_ok=false
    if run_cli "${rate_skip_domain}" \
        'ALTER KAFKA TOPIC INGESTOR limited SET RATE LIMIT 1 PER 1h BURST 3 SKIP;' \
        >"${case_dir}/alter-answer.txt" 2>&1; then
        alter_ok=true
    fi
    rate_skip_produce_range "${case_dir}" after-alter 9 13 \
        || recovery_fail controller 'post-alter batch was not produced'
    wait_for 'post-alter batch settled' 120 rate_skip_settled 7 6 13 \
        || recovery_fail product 'post-alter batch did not settle'
    rate_skip_read_metrics "${case_dir}/before-crash" \
        || recovery_fail product 'pre-crash metrics capture failed'

    # Phase 4: crash the ingestor owner, recover on a surviving node, and process 4 more records.
    phase 'rate limit skip: crash ingestor owner and recover'
    local owner_node owner_host
    owner_node="$(rate_skip_owner "${case_dir}/owner-before-crash.txt")" \
        || recovery_fail product 'could not determine ingestor owner before crash'
    [[ "${owner_node}" =~ ^node-[123]$ ]] \
        || recovery_fail product "unexpected ingestor owner before crash: ${owner_node}"
    owner_host="nervix-${owner_node##*-}"
    local survivor_host=""
    local host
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
        rate_skip_owner_moved "${case_dir}/owner-after-crash.txt" "${owner_node}" \
        || recovery_fail product 'ingestor ownership did not move after owner crash'

    # With BURST 3 SKIP preserved across owner failover, 3 of the 4 records deliver and 1 throttles.
    rate_skip_produce_range "${case_dir}" after-crash 14 17 \
        || recovery_fail controller 'post-crash batch was not produced'
    wait_for 'post-crash batch settled on surviving owner' 120 rate_skip_settled 10 7 17 \
        || recovery_fail product 'post-crash batch did not settle after owner failover'

    node_fault_kill_restart "${case_dir}/owner-crash" "${owner_host}"
    wait_for 'restarted owner rejoined cluster' 120 cluster_settled "${case_dir}/after-restart" \
        || recovery_fail product 'restarted owner did not rejoin cluster'
    rate_skip_read_metrics "${case_dir}/after-crash" \
        || recovery_fail product 'post-crash metrics capture failed'
    run_cli "${rate_skip_domain}" 'STOP;' >"${case_dir}/stop-final.txt" 2>&1

    local output_end throttled_end
    output_end="$(topic_end_offset "${rate_skip_output}")"
    throttled_end="$(topic_end_offset "${rate_skip_throttled}")"
    kcat -q -b broker:9092 -C -t "${rate_skip_output}" -p 0 -o beginning -c "${output_end}" \
        >"${case_dir}/output.ndjson" 2>"${case_dir}/output.stderr"
    kcat -q -b broker:9092 -C -t "${rate_skip_throttled}" -p 0 -o beginning -c "${throttled_end}" \
        >"${case_dir}/throttled.ndjson" 2>"${case_dir}/throttled.stderr"

    jq -n --arg scenario "${scenario}" \
        --argjson stop_ok "${stop_ok}" \
        --argjson alter_ok "${alter_ok}" \
        --slurpfile delivered "${case_dir}/output.ndjson" \
        --slurpfile throttled_rows "${case_dir}/throttled.ndjson" \
        --slurpfile initial_metrics "${case_dir}/after-initial/metrics.json" \
        --slurpfile pre_crash_metrics "${case_dir}/before-crash/metrics.json" \
        --slurpfile post_crash_metrics "${case_dir}/after-crash/metrics.json" '
        ([range(1; 18)]) as $all
        | ($delivered | map(.seq)) as $del_seqs
        | ($throttled_rows | map(.body | @base64d | fromjson | .seq)) as $thr_seqs
        | ($del_seqs | unique) as $del_uniq
        | ($thr_seqs | unique) as $thr_uniq
        | ($all - ($del_uniq + $thr_uniq | unique)) as $missing
        | ([($del_uniq[] as $x | select($thr_uniq | index($x) != null) | $x)]) as $both
        | ($del_seqs | map(select(. <= 13))) as $pre_del
        | ($pre_del | length != ($pre_del | unique | length)) as $pre_dup
        | (($del_seqs + $thr_seqs) | map(select(. > 17 or . < 1))) as $unexpected
        | [if $stop_ok then empty else {name: "stop-not-acknowledged"} end,
           if $alter_ok then empty else {name: "alteration-refused"} end,
           if ($missing | length) == 0 then empty else {name: "missing-records", seqs: $missing} end,
           if ($both | length) == 0 then empty else {name: "both-delivered-and-throttled", seqs: $both} end,
           if ($pre_dup | not) then empty else {name: "duplicate-records", delivered: $pre_del} end,
           if ($unexpected | length) == 0 then empty else {name: "unexpected-records", seqs: $unexpected} end,
           if ($initial_metrics[0].paused == 0 and $pre_crash_metrics[0].paused == 0 and $post_crash_metrics[0].paused == 0)
              then empty
              else {name: "unexpected-pause", initial: $initial_metrics[0].paused,
                    pre_crash: $pre_crash_metrics[0].paused, post_crash: $post_crash_metrics[0].paused} end,
           if ($initial_metrics[0].throttled == 2 and $pre_crash_metrics[0].throttled >= 6)
              then empty
              else {name: "unreported-throttle", initial: $initial_metrics[0].throttled,
                    pre_crash: $pre_crash_metrics[0].throttled} end]
        | {scenario: $scenario, verdict: (if length == 0 then "pass" else "fail" end), symptoms: .}' \
        >"${artifact_dir}/results/symptoms.json"
    jq --argjson stop_ok "${stop_ok}" --argjson alter_ok "${alter_ok}" \
        '. + {stop_acknowledged: $stop_ok, alter_acknowledged: $alter_ok,
              evidence: {delivered: "rate-limit-skip/output.ndjson",
                         throttled: "rate-limit-skip/throttled.ndjson"}}' \
        "${artifact_dir}/results/symptoms.json" >"${artifact_dir}/results/rate-limit-skip-progress.json"
    local finding
    while IFS= read -r finding; do
        recovery_finding "${case_dir}" "${finding}"
    done < <(jq -c '.symptoms[]' "${artifact_dir}/results/symptoms.json")
    recovery_final_boundary
}
