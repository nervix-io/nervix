#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# moved-timers scenario: planned moves of a window while its results fall due, judged by a strict
# result ledger.
#
# The domain chaos_timers installs fixtures/moved-timers.plexus. A Kafka source without
# acknowledgements feeds the window timer_window, which sends one result for every branch three
# seconds after the branch's readings arrived. Each payload holds the three readings of a branch of
# its own, so the windows open one after another, for as long as the load runs, and fall due in the
# same way.
#
# The cluster's leader runs the source, both relays and the emitter. The window runs on one of the
# other two nodes, and every round moves it to the other one:
#
#   trickle  the round's payloads arrive one after another, one for every branch
#   move     once results of the round leave, one RELOCATE of the window alone
#   settle   the trickle ends and every result of the round has left
#
# A move copies what the window holds and then ends the window on its former server. A result that
# falls due in between leaves twice when both servers send it. A branch opens its next window only in
# the next round, after every result of this one, so its three readings always make one result, and
# the verdict is strict: exactly one result for the readings of each branch and round, every field
# included. No move is refused, no source hears a negative answer, and no node restarts, so the
# counters compare across the whole scenario. A run in which no result fell due during one of its
# moves shows nothing about them and is no pass.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"

moved_timers_domain=chaos_timers
moved_timers_input_topic=chaos_timers_input
moved_timers_totals_topic=chaos_timers_totals
moved_timers_rounds=6
# The payloads of a round. A producer of its own for each makes them take seconds to arrive, several
# times as long as the results' boundary takes to read, so windows still open and fall due while the
# round's move is under way.
moved_timers_payloads=900
# How long after its readings a window falls due, as fixtures/moved-timers.plexus declares it.
moved_timers_width_ms=3000
# The results of a round that have left when its move starts.
moved_timers_flowing=20
moved_timers_settle_bound=120
# The nodes the window moves between, set by moved_timers_choose_nodes, and the one it runs on.
moved_timers_window_nodes=()
moved_timers_window_node=''
moved_timers_leader=''

moved_timers_fail() {
    recovery_fail "$@"
}

moved_timers_cli() {
    run_cli "${moved_timers_domain}" "$1"
}

moved_timers_choose_nodes() {
    local case_dir="$1"
    cli_command 'SHOW CLUSTER STATUS;' >"${case_dir}/cluster-status.txt" 2>&1 \
        || moved_timers_fail observation 'the cluster status could not be read'
    moved_timers_leader="$(status_value "${case_dir}/cluster-status.txt" raft.current_leader)"
    moved_timers_window_nodes=()
    local node
    for node in node-1 node-2 node-3; do
        [[ "${node}" == "${moved_timers_leader}" ]] || moved_timers_window_nodes+=("${node}")
    done
    ((${#moved_timers_window_nodes[@]} == 2)) \
        || moved_timers_fail observation "the cluster reports '${moved_timers_leader}' as its leader"
    moved_timers_window_node="${moved_timers_window_nodes[0]}"
    jq -n --arg leader "${moved_timers_leader}" \
        --argjson window "$(jq -nc '$ARGS.positional' --args "${moved_timers_window_nodes[@]}")" \
        '{leader: $leader, window_nodes: $window}' >"${case_dir}/nodes.json"
}

# Places the graph nodes NODES names on NODE before the first round. CASE_DIR keeps the answer as STEP.
moved_timers_place() {
    local case_dir="$1"
    local step="$2"
    local node="$3"
    local nodes="$4"
    moved_timers_cli "RELOCATE ${nodes} ONTO NODE ${node} IGNORE PREFERENCES;" \
        >"${case_dir}/${step}.txt" 2>&1 \
        || moved_timers_fail product "the RELOCATE of ${nodes} was refused; see moved-timers/${step}.txt"
}

# Moves the window to the node it does not run on, as the move of ROUND, and appends the move to
# CASE_DIR/moves.ndjson. A refused move leaves the window where it was and counts among the symptoms.
moved_timers_move() {
    local case_dir="$1"
    local round="$2"
    local from="${moved_timers_window_node}"
    local onto="${moved_timers_window_nodes[0]}"
    if [[ "${from}" == "${onto}" ]]; then
        onto="${moved_timers_window_nodes[1]}"
    fi
    local answer="${case_dir}/relocate-${round}.txt"
    local started_ms ended_ms refused=false
    started_ms="$(epoch_ms)"
    moved_timers_cli "RELOCATE WINDOW PROCESSOR timer_window ONTO NODE ${onto} IGNORE PREFERENCES;" \
        >"${answer}" 2>&1 || refused=true
    ended_ms="$(epoch_ms)"
    jq -nc --argjson round "${round}" --arg node "${onto}" --argjson refused "${refused}" \
        --argjson started_ms "${started_ms}" --argjson ended_ms "${ended_ms}" \
        '{round: $round, node: $node, refused: $refused, started_ms: $started_ms, ended_ms: $ended_ms}' \
        >>"${case_dir}/moves.ndjson"
    if [[ "${refused}" == true ]]; then
        printf 'the move of round %d was refused; see moved-timers/relocate-%d.txt\n' "${round}" "${round}"
        return 0
    fi
    grep -Eq -- "name=timer_window .*owner=${from} moves=yes" "${answer}" \
        || moved_timers_fail observation "the window did not leave ${from}; see moved-timers/relocate-${round}.txt"
    moved_timers_window_node="${onto}"
}

# Starts ROUND's payloads in the background. The exit trap ends a trickle that outlives the scenario.
moved_timers_trickle_pid=''
moved_timers_start_trickle() {
    local case_dir="$1"
    local round="$2"
    local fixture="${artifact_dir}/fixtures/moved-timers-${round}.ndjson"
    jq -nc --arg run_id "${run_id}" --argjson round "${round}" --argjson payloads "${moved_timers_payloads}" \
        -f "${script_dir}/fixtures/generate-moved-timers.jq" >"${fixture}"
    (
        trap - EXIT INT TERM HUP
        # A busy worker stretches the trickle, whose payloads each take a producer of their own.
        # shellcheck disable=SC2034
        local compose_call_timeout=180
        burst_load_produce moved-timers "${moved_timers_input_topic}" "${fixture}" one-by-one
    ) >"${case_dir}/trickle-${round}.txt" 2>&1 &
    moved_timers_trickle_pid=$!
}

moved_timers_finish_trickle() {
    local status=0
    wait "${moved_timers_trickle_pid}" || status=$?
    moved_timers_trickle_pid=''
    ((status == 0)) \
        || moved_timers_fail observation "the trickle of round $1 was not produced; see moved-timers/trickle-$1.txt"
}

# True once the topic of the results holds COUNT of them.
moved_timers_left() {
    local count="$1"
    local end
    end="$(topic_end_offset "${moved_timers_totals_topic}")" || return 1
    ((end >= count))
}

# True once the EXPECTED results have left and no other one followed for three observations in a row.
# They lie far enough apart for a window that opened at the first to fall due before the last.
# Appends each observation to CASE_DIR/settle.ndjson.
moved_timers_settled_ends=()
moved_timers_settled() {
    local case_dir="$1"
    local expected="$2"
    local end
    end="$(topic_end_offset "${moved_timers_totals_topic}")" || return 1
    jq -nc --argjson at_ms "$(epoch_ms)" --argjson results "${end}" --argjson expected "${expected}" \
        '{at_ms: $at_ms, results: $results, expected: $expected}' >>"${case_dir}/settle.ndjson"
    moved_timers_settled_ends+=("${end}")
    local count="${#moved_timers_settled_ends[@]}"
    if ((end >= expected && count >= 3)) \
        && ((moved_timers_settled_ends[count - 1] == moved_timers_settled_ends[count - 2])) \
        && ((moved_timers_settled_ends[count - 1] == moved_timers_settled_ends[count - 3])); then
        return 0
    fi
    sleep 1
    return 1
}

# Waits until every result of the first ROUNDS rounds has left. Returns nonzero when some never do.
moved_timers_settle() {
    local case_dir="$1"
    local rounds="$2"
    moved_timers_settled_ends=()
    wait_for "every result of ${rounds} rounds" "${moved_timers_settle_bound}" \
        moved_timers_settled "${case_dir}" $((rounds * moved_timers_payloads))
}

moved_timers_round() {
    local case_dir="$1"
    local round="$2"
    phase "moved timers: round ${round}"
    local before
    before="$(topic_end_offset "${moved_timers_totals_topic}")" \
        || moved_timers_fail observation "the results before round ${round} could not be counted"
    moved_timers_start_trickle "${case_dir}" "${round}"
    wait_for "round ${round}: results leaving" 60 moved_timers_left $((before + moved_timers_flowing)) \
        || moved_timers_fail observation "no result of round ${round} left before its move"
    moved_timers_move "${case_dir}" "${round}"
    moved_timers_finish_trickle "${round}"
}

moved_timers_negative_snapshot() {
    local case_dir="$1"
    local label="$2"
    capture_all_metrics "${case_dir}/metrics-${label}" \
        || moved_timers_fail observation "could not capture the node metrics ${label}"
    "${script_dir}/negative-outcomes.sh" snapshot --domain "${moved_timers_domain}" \
        --ingestor timer_readings --emitter timer_totals_out \
        --output "${case_dir}/negative-outcomes-${label}.json" \
        "${case_dir}/metrics-${label}"/metrics-*.txt \
        || moved_timers_fail observation "could not read the negative-outcome counters ${label}"
}

# Counts the windows that fell due during each move into CASE_DIR/due.json, and fails a run with a
# move that met none: its ledger would say nothing about that move.
moved_timers_require_due() {
    local case_dir="$1"
    local payloads
    payloads="$(wc -l <"${artifact_dir}/traffic/moved-timers-payloads.ndjson")"
    kcat -q -b broker:9092 -C -t "${moved_timers_input_topic}" -p 0 -o beginning -c "${payloads}" -f '%T\n' \
        >"${case_dir}/arrivals.txt" 2>"${case_dir}/arrivals.stderr" \
        || moved_timers_fail observation 'the arrival times of the readings could not be read'
    jq -n --slurpfile arrivals "${case_dir}/arrivals.txt" --slurpfile moves "${case_dir}/moves.ndjson" \
        --argjson width_ms "${moved_timers_width_ms}" \
        -f "${script_dir}/moved-timers-due.jq" >"${case_dir}/due.json" \
        || moved_timers_fail observation 'the windows that fell due during the moves could not be counted'
    jq -e 'length > 0 and all(.due > 0)' "${case_dir}/due.json" >/dev/null \
        || moved_timers_fail observation 'no window fell due during one of the moves; see moved-timers/due.json'
}

# Judges the run into CASE_DIR/verdict.json and records each symptom as a finding.
moved_timers_verify() {
    local case_dir="$1"
    phase 'moved timers: verdict'
    failure_category=observation
    burst_load_accepted moved-timers "${moved_timers_input_topic}" "${case_dir}/accepted.ndjson" \
        || moved_timers_fail observation 'the accepted-input ledger could not be read'
    moved_timers_require_due "${case_dir}"
    jq -sc -f "${script_dir}/window-readings-expected.jq" "${case_dir}/accepted.ndjson" \
        >"${case_dir}/expected.ndjson"
    local end
    end="$(topic_end_offset "${moved_timers_totals_topic}")" \
        || moved_timers_fail observation 'the boundary of the results could not be read'
    if ((end > 0)); then
        kcat -q -b broker:9092 -C -t "${moved_timers_totals_topic}" -p 0 -o beginning -c "${end}" \
            >"${case_dir}/totals.ndjson" 2>"${case_dir}/totals.stderr" \
            || moved_timers_fail observation 'the ledger of the results could not be read'
    else
        : >"${case_dir}/totals.ndjson"
    fi
    [[ "$(wc -l <"${case_dir}/totals.ndjson")" -eq "${end}" ]] \
        || moved_timers_fail observation "the ledger of the results does not hold its ${end} results"
    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${case_dir}/totals.ndjson" \
        --result "${case_dir}/delivery.json" --source "results=${case_dir}/expected.ndjson" \
        --negative-outcomes "${case_dir}/negative-outcomes-before.json" "${case_dir}/negative-outcomes-after.json" \
        >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || moved_timers_fail observation 'the ledger of the results could not be verified'
    jq -n --slurpfile delivery "${case_dir}/delivery.json" --slurpfile moves "${case_dir}/moves.ndjson" \
        -f "${script_dir}/verify-moved-timers.jq" >"${case_dir}/verdict.json" \
        || moved_timers_fail observation 'could not judge the moved-timers evidence'
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    local symptom
    while IFS= read -r symptom; do
        recovery_finding "${case_dir}" "${symptom}; see moved-timers/verdict.json"
    done < <(jq -r '.symptoms[]
        | (.count // ([.sources[]?.count] | add)) as $count
        | .name + (if $count then " (\($count))" else "" end)' "${case_dir}/verdict.json")
}

run_moved_timers() {
    local case_dir="${artifact_dir}/moved-timers"
    mkdir -p "${case_dir}"
    : >"${case_dir}/moves.ndjson"
    recovery_traffic_startup "${case_dir}"

    phase 'moved timers: install and place the graph'
    failure_category=product
    moved_timers_choose_nodes "${case_dir}"
    cli_command "CREATE UNPACED DOMAIN ${moved_timers_domain};" >"${case_dir}/create-domain.txt" 2>&1
    cp "${script_dir}/fixtures/moved-timers.plexus" "${artifact_dir}/fixtures/moved-timers.plexus"
    moved_timers_cli "$(<"${artifact_dir}/fixtures/moved-timers.plexus")" \
        >"${case_dir}/configure-plexus.txt" 2>&1
    moved_timers_place "${case_dir}" place-ends "${moved_timers_leader}" \
        'INGESTOR timer_readings, RELAY timer_input, RELAY timer_totals, EMITTER timer_totals_out'
    moved_timers_place "${case_dir}" place-window "${moved_timers_window_node}" 'WINDOW PROCESSOR timer_window'
    moved_timers_cli 'START;' >"${case_dir}/start.txt" 2>&1
    moved_timers_negative_snapshot "${case_dir}" before

    local round
    for ((round = 0; round < moved_timers_rounds; round++)); do
        moved_timers_round "${case_dir}" "${round}"
        # A round whose results never all leave is the last one. The verdict names what is missing.
        moved_timers_settle "${case_dir}" $((round + 1)) || break
    done
    moved_timers_negative_snapshot "${case_dir}" after

    moved_timers_verify "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/moved-timers-progress.json"
}
