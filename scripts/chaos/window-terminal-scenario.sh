#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# window-terminal scenario: an ATTACHED window that confirms each reading as it takes the reading in,
# through every planned operation a window's state must survive, judged by a strict result ledger.
#
# The domain chaos_terminal installs fixtures/window-terminal.plexus. An acknowledged Kafka source
# and a source without acknowledgements each feed two branches of one window processor, which takes
# three readings per branch and names the first and the last reading of each result. Readings arrive
# in five bursts, and between two bursts every branch's window holds one reading it has not counted
# yet, while the run performs one planned operation:
#
#   relocate   RELOCATE of the window onto another node
#   drain      DRAIN NODE of the node that runs the window, then UNCORDON NODE
#   restart    a graceful restart of the node that runs the window
#   restore    a quiesced backup of the domain, STOP, and a restore of the archive as
#              chaos_terminal_restored with --resume, which reads the next burst
#
# The first window of each acknowledged branch sums to zero, and a junction downstream divides by
# the total with no arm for the failure, so those results fail after the window produced them: the
# downstream result failure.
#
# A window that holds a reading's acknowledgement until it steps past the reading has every one of
# these operations, and the failed results, refuse the readings it holds; the acknowledged source
# then reads them again, and the window counts them twice. The verdict is strict: the result ledger
# of every branch is exactly what the accepted readings produce in order, three at a time, with no
# duplicate, no missing or changed result, and no negative acknowledgement before the restart (the
# counters a process keeps restart with it, so only that segment can be compared).

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=node-faults.sh
source "${script_dir}/node-faults.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"
# shellcheck source=backup-scenario.sh
source "${script_dir}/backup-scenario.sh"

window_terminal_domain=chaos_terminal
window_terminal_restored_domain=chaos_terminal_restored
window_terminal_output_topic=chaos_terminal_totals
window_terminal_sources=(ack no_ack)
window_terminal_branches=(a b)
# The readings each branch receives in each burst. Every branch's window holds one reading between
# two bursts, and the last burst completes every window: fifteen readings, five results per branch.
window_terminal_bursts=(4 3 3 3 2)
window_terminal_ingest_node='node-1'
window_terminal_window_node='node-2'
window_terminal_restart_seconds=10
window_terminal_settle_bound=90

window_terminal_fail() {
    recovery_fail "$@"
}

window_terminal_cli() {
    run_cli "${window_terminal_domain}" "$1"
}

# The node DESCRIBE reports as the owner of ENTITY in DOMAIN, into FILE.
window_terminal_owner() {
    local domain="$1"
    local entity="$2"
    local file="$3"
    run_cli "${domain}" "DESCRIBE ${entity};" >"${file}" 2>&1 || return 1
    awk -F ': ' '$1 == "owner" { print $2; exit }' "${file}"
}

# True when DESCRIBE reports NODE as the owner of ENTITY in DOMAIN. FILE keeps the answer.
window_terminal_owned_by() {
    local owner
    owner="$(window_terminal_owner "$1" "$2" "$4")" || return 1
    [[ "${owner}" == "$3" ]]
}

# True when DESCRIBE reports an owner of ENTITY in DOMAIN other than NODE. FILE keeps the answer.
window_terminal_moved_off() {
    local owner
    owner="$(window_terminal_owner "$1" "$2" "$4")" || return 1
    [[ -n "${owner}" && "${owner}" != "$3" ]]
}

# Writes the readings of burst INDEX of SOURCE to FILE. Sequences continue across bursts, so the
# n-th reading of a branch has sequence n. The first window of every acknowledged branch sums to
# zero; every other reading is positive.
window_terminal_burst_fixture() {
    local source="$1"
    local index="$2"
    local file="$3"
    local first=0
    local burst
    for burst in $(seq 0 $((index - 1))); do
        first=$((first + window_terminal_bursts[burst]))
    done
    jq -nc --arg run_id "${run_id}" --arg source "${source}" --argjson first "${first}" \
        --argjson count "${window_terminal_bursts[index]}" --argjson branches '["a","b"]' '
        range($first; $first + $count) as $sequence
        | $branches[] as $branch
        | {event_id: "\($run_id)-terminal-\($source)-\($branch)-\($sequence)",
           branch_name: "\($source)-\($branch)", sequence: $sequence,
           value: (if $source == "ack" and $sequence < 3 then [-5, 5, 0][$sequence]
                   else $sequence + 1 end)}
    ' >"${file}"
}

# Produces burst INDEX of both sources.
window_terminal_produce() {
    local index="$1"
    local source
    for source in "${window_terminal_sources[@]}"; do
        local fixture="${artifact_dir}/fixtures/window-terminal-${source}-${index}.ndjson"
        window_terminal_burst_fixture "${source}" "${index}" "${fixture}"
        burst_load_produce "window-terminal-${source}" "chaos_terminal_${source}_input" "${fixture}"
    done
}

# The results every branch has completed once burst INDEX was read: one for every three readings.
window_terminal_results_after() {
    local index="$1"
    local readings=0
    local burst
    for burst in $(seq 0 "${index}"); do
        readings=$((readings + window_terminal_bursts[burst]))
    done
    printf '%s\n' $(((readings / 3) * ${#window_terminal_sources[@]} * ${#window_terminal_branches[@]}))
}

# True once burst INDEX settled: the source without acknowledgements committed everything it read,
# and the output holds at least the results the bursts so far complete. Appends each observation to
# CASE_DIR/settle.ndjson.
window_terminal_settled() {
    local case_dir="$1"
    local index="$2"
    local end committed output_end expected
    end="$(topic_end_offset chaos_terminal_no_ack_input)" || return 1
    committed="$(burst_load_committed chaos_terminal_no_ack chaos_terminal_no_ack_input)" || return 1
    output_end="$(topic_end_offset "${window_terminal_output_topic}")" || return 1
    expected="$(window_terminal_results_after "${index}")"
    jq -nc --argjson at_ms "$(epoch_ms)" --argjson burst "${index}" --argjson end "${end}" \
        --argjson committed "${committed}" --argjson output_end "${output_end}" \
        --argjson expected "${expected}" \
        '{at_ms: $at_ms, burst: $burst, no_ack_end: $end, no_ack_committed: $committed,
          output_end: $output_end, expected_results: $expected}' >>"${case_dir}/settle.ndjson"
    ((committed == end && output_end >= expected))
}

# Waits for burst INDEX to settle. A window that holds acknowledgements can keep its acknowledged
# source from settling, so an unsettled burst is recorded and the run goes on: the verdict judges.
window_terminal_wait_settled() {
    local case_dir="$1"
    local index="$2"
    wait_for "window-terminal burst ${index} settled" "${window_terminal_settle_bound}" \
        window_terminal_settled "${case_dir}" "${index}" \
        || printf '{"burst":%s,"settled":false}\n' "${index}" >>"${case_dir}/unsettled.ndjson"
}

window_terminal_negative_snapshot() {
    local case_dir="$1"
    local label="$2"
    capture_all_metrics "${case_dir}/metrics-${label}" \
        || window_terminal_fail observation "could not capture the node metrics ${label}"
    "${script_dir}/negative-outcomes.sh" snapshot --domain "${window_terminal_domain}" \
        --ingestor terminal_ack --ingestor terminal_no_ack --emitter terminal_totals_out \
        --output "${case_dir}/negative-outcomes-${label}.json" \
        "${case_dir}/metrics-${label}"/metrics-*.txt \
        || window_terminal_fail observation "could not read the negative-outcome counters ${label}"
}

window_terminal_relocate() {
    local case_dir="$1"
    local destination="node-3"
    window_terminal_cli "RELOCATE WINDOW PROCESSOR terminal_window ONTO NODE ${destination} IGNORE PREFERENCES;" \
        >"${case_dir}/relocate.txt" 2>&1 \
        || window_terminal_fail product 'RELOCATE of the window was refused; see window-terminal/relocate.txt'
    wait_for "the window on ${destination}" 120 window_terminal_owned_by "${window_terminal_domain}" \
        'WINDOW PROCESSOR terminal_window' "${destination}" "${case_dir}/relocated-owner.txt" \
        || window_terminal_fail product "the window did not move onto ${destination}"
}

window_terminal_drain() {
    local case_dir="$1"
    local owner
    owner="$(window_terminal_owner "${window_terminal_domain}" 'WINDOW PROCESSOR terminal_window' \
        "${case_dir}/drain-owner.txt")" || window_terminal_fail observation 'could not read the window owner'
    cli_command "DRAIN NODE ${owner};" >"${case_dir}/drain.txt" 2>&1 \
        || window_terminal_fail product "DRAIN NODE ${owner} was refused; see window-terminal/drain.txt"
    wait_for "the window off ${owner}" 180 window_terminal_moved_off "${window_terminal_domain}" \
        'WINDOW PROCESSOR terminal_window' "${owner}" "${case_dir}/drained-owner.txt" \
        || window_terminal_fail product "DRAIN NODE ${owner} did not move the window"
    cli_command "UNCORDON NODE ${owner};" >"${case_dir}/uncordon.txt" 2>&1 \
        || window_terminal_fail product "UNCORDON NODE ${owner} was refused"
}

window_terminal_restart() {
    local case_dir="$1"
    local owner
    owner="$(window_terminal_owner "${window_terminal_domain}" 'WINDOW PROCESSOR terminal_window' \
        "${case_dir}/restart-owner.txt")" || window_terminal_fail observation 'could not read the window owner'
    mkdir -p "${case_dir}/restart"
    node_fault_stop "${case_dir}/restart" "${owner}" "${window_terminal_restart_seconds}" "" ""
    node_fault_check_events "${case_dir}/restart"
}

window_terminal_backup_restore() {
    local case_dir="$1"
    local archive_dir="${case_dir}/backup"
    mkdir -p "${archive_dir}"
    backup_archive_domain "${archive_dir}" "${window_terminal_domain}" "${archive_dir}/terminal.nvxb" \
        "${archive_dir}/backup-report.json" \
        || window_terminal_fail product 'the quiesced backup of the window domain failed'
    backup_require_quiesced_report "${archive_dir}/backup-report.json" \
        || window_terminal_fail product 'the backup of the window domain is not a completed quiesced cut'
    window_terminal_cli 'STOP;' >"${case_dir}/stop.txt" 2>&1 \
        || window_terminal_fail product 'STOP of the window domain failed; see window-terminal/stop.txt'
    local status=0
    compose run --rm --no-deps --user "$(id -u):$(id -g)" \
        -v "${archive_dir}:/chaos-backup:ro" admin \
        nervix-cli --server "http://${cli_host}:47391" \
        --domain "${window_terminal_domain}" --password "${CHAOS_PASSWORD}" \
        restore domain "${window_terminal_domain}" --as "${window_terminal_restored_domain}" \
        --input /chaos-backup/terminal.nvxb --resume --format json \
        >"${archive_dir}/restore-report.json" 2>"${archive_dir}/restore.stderr" || status=$?
    ((status == 0)) || window_terminal_fail product 'the restore of the window domain failed; see window-terminal/backup'
}

# Judges the run into CASE_DIR/verdict.json and records each symptom as a finding.
window_terminal_verify() {
    local case_dir="$1"
    phase 'window terminal: verdict'
    failure_category=observation
    local source
    for source in "${window_terminal_sources[@]}"; do
        burst_load_accepted "window-terminal-${source}" "chaos_terminal_${source}_input" \
            "${case_dir}/accepted-${source}.ndjson" \
            || window_terminal_fail observation "the accepted-input ledger of the ${source} source could not be read"
    done
    jq -sc '
        group_by(.branch_name)[]
        | sort_by(.sequence)
        | . as $readings
        | range(0; ($readings | length) / 3 | floor) as $window
        | $readings[($window * 3):($window * 3 + 3)]
        | {event_id: .[2].event_id, branch_name: .[2].branch_name, sequence: .[2].sequence,
           content: .[0].event_id, samples: 3, total: (map(.value) | add)}
    ' "${case_dir}/accepted-ack.ndjson" "${case_dir}/accepted-no_ack.ndjson" \
        >"${case_dir}/expected-totals.ndjson"
    local end
    end="$(topic_end_offset "${window_terminal_output_topic}")" \
        || window_terminal_fail observation 'the result boundary could not be read'
    if ((end > 0)); then
        kcat -q -b broker:9092 -C -t "${window_terminal_output_topic}" -p 0 -o beginning -c "${end}" \
            >"${case_dir}/totals.ndjson" 2>"${case_dir}/totals.stderr" \
            || window_terminal_fail observation 'the result ledger could not be read'
    else
        : >"${case_dir}/totals.ndjson"
    fi
    [[ "$(wc -l <"${case_dir}/totals.ndjson")" -eq "${end}" ]] \
        || window_terminal_fail observation "the result ledger does not hold its ${end} results"
    local status=0
    "${script_dir}/verify-ledger.sh" "${case_dir}/expected-totals.ndjson" "${case_dir}/totals.ndjson" \
        "${case_dir}/totals.json" >"${case_dir}/totals.txt" 2>&1 || status=$?
    ((status <= 1)) || window_terminal_fail observation 'the result ledger could not be verified'
    status=0
    "${script_dir}/negative-outcomes.sh" compare --before "${case_dir}/negative-outcomes-before.json" \
        --after "${case_dir}/negative-outcomes-segment.json" \
        --output "${case_dir}/negative-outcomes.json" || status=$?
    ((status <= 1)) || window_terminal_fail observation 'could not compare the negative-outcome counters'
    jq -n --slurpfile totals "${case_dir}/totals.json" \
        --slurpfile expected <(jq -s '.' "${case_dir}/expected-totals.ndjson") \
        --slurpfile observed <(jq -s '.' "${case_dir}/totals.ndjson") \
        --slurpfile outcomes "${case_dir}/negative-outcomes.json" '
        ($expected[0] | map({key: .event_id, value: {samples, total}}) | from_entries) as $want
        | [ $observed[0][] | select($want[.event_id] != null and $want[.event_id] != {samples, total}) ]
            as $changed
        | [
            if $totals[0].verdict != "pass" then {name: "window-results"} else empty end,
            if ($changed | length) > 0 then {name: "window-aggregates", results: ($changed | length)}
                else empty end,
            if $outcomes[0].negative_acknowledgements > 0 then {name: "negative-acknowledgements"}
                else empty end,
            if $outcomes[0].emitter_failures > 0 then {name: "emitter-failures"} else empty end
          ] as $symptoms
        | {scenario: "window-terminal", verdict_file: "window-terminal/verdict.json",
           verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
           symptoms: $symptoms}
    ' >"${case_dir}/verdict.json" || window_terminal_fail observation 'could not judge the window-terminal evidence'
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    local symptom
    while IFS= read -r symptom; do
        recovery_finding "${case_dir}" "${symptom}; see window-terminal/verdict.json"
    done < <(jq -r '.symptoms[].name' "${case_dir}/verdict.json")
}

run_window_terminal() {
    local case_dir="${artifact_dir}/window-terminal"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"

    phase 'window terminal: install and place the graph'
    failure_category=product
    cli_command "CREATE UNPACED DOMAIN ${window_terminal_domain};" >"${case_dir}/create-domain.txt" 2>&1
    cp "${script_dir}/fixtures/window-terminal.plexus" "${artifact_dir}/fixtures/window-terminal.plexus"
    window_terminal_cli "$(<"${artifact_dir}/fixtures/window-terminal.plexus")" \
        >"${case_dir}/configure-plexus.txt" 2>&1
    window_terminal_cli "RELOCATE INGESTOR terminal_ack, INGESTOR terminal_no_ack, EMITTER terminal_totals_out ONTO NODE ${window_terminal_ingest_node} IGNORE PREFERENCES;" \
        >"${case_dir}/place-intake.txt" 2>&1 \
        || window_terminal_fail product 'the intake could not be placed; see window-terminal/place-intake.txt'
    window_terminal_cli "RELOCATE WINDOW PROCESSOR terminal_window, JUNCTION terminal_check ONTO NODE ${window_terminal_window_node} IGNORE PREFERENCES;" \
        >"${case_dir}/place-window.txt" 2>&1 \
        || window_terminal_fail product 'the window could not be placed; see window-terminal/place-window.txt'
    wait_for "the window on ${window_terminal_window_node}" 60 window_terminal_owned_by \
        "${window_terminal_domain}" 'WINDOW PROCESSOR terminal_window' "${window_terminal_window_node}" \
        "${case_dir}/placed-owner.txt" || window_terminal_fail product 'the window did not report its planned owner'
    window_terminal_negative_snapshot "${case_dir}" before
    window_terminal_cli 'START;' >"${case_dir}/start.txt" 2>&1

    phase 'window terminal: first burst and the failing results'
    window_terminal_produce 0
    window_terminal_wait_settled "${case_dir}" 0

    phase 'window terminal: RELOCATE'
    window_terminal_relocate "${case_dir}"
    window_terminal_produce 1
    window_terminal_wait_settled "${case_dir}" 1

    phase 'window terminal: DRAIN NODE'
    window_terminal_drain "${case_dir}"
    window_terminal_produce 2
    window_terminal_wait_settled "${case_dir}" 2
    window_terminal_negative_snapshot "${case_dir}" segment

    phase 'window terminal: graceful restart'
    window_terminal_restart "${case_dir}"
    window_terminal_produce 3
    window_terminal_wait_settled "${case_dir}" 3

    phase 'window terminal: quiesced backup and restore'
    window_terminal_backup_restore "${case_dir}"
    window_terminal_produce 4
    window_terminal_wait_settled "${case_dir}" 4

    window_terminal_verify "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/window-terminal-progress.json"
}
