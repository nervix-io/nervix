#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# relocated-chain scenario: planned moves of windows while readings are still on their way to them,
# judged by a strict result ledger.
#
# The domain chaos_chain installs fixtures/relocated-chain.plexus, whose two windows each take three
# readings per branch and list the readings they counted:
#
#   chain_window   is fed by the junction chain_collect through the relay chain_collected. The
#                  junction collects readings for far longer than a round, from an acknowledged Kafka
#                  source and one without acknowledgements.
#   direct_window  reads the relay direct_input of a source without acknowledgements of its own.
#
# The cluster's leader is the destination of every move, and it runs the result relays and emitters.
# The sources, their relays and the junction run on one of the other nodes and the windows on the
# last one, and the link from the first to the last is slow: what is sent over it arrives 180 ms
# later. The leader reaches both at full speed, so a move is under way while readings still cross
# that link. Every round starts there:
#
#   rest     a burst of every source; what the junction receives rests there
#   flood    a longer burst of the junction's source without acknowledgements
#   pair     one RELOCATE of the junction together with chain_window onto the leader, which makes the
#            junction send on everything it holds while the flood still reaches it
#   trickle  the direct window's readings arrive one after another, faster than the slow link takes
#            their small batches, until direct_input holds as many as it can, and go on arriving
#   alone    one RELOCATE of direct_window alone onto the leader
#   split    the junction and both windows go back where the round started, with chain_collected
#            beside the junction or beside the window in turn
#
# A move that copies a window's rows before every reading on its way to the window has arrived leaves
# the late ones behind. The window's former owner takes them in and confirms them to the source, and
# the moved window never counts them. With more readings on their way than the halted window has room
# for, the move waits for them until its deadline and is refused. The verdict is strict: each
# window's result ledger is exactly what the accepted readings of each branch produce, three at a
# time in order. A reading no result counted although a result counted a later one of its branch is
# named as lost, per window. No move is refused, no source hears a negative answer, and no node
# restarts, so the counters compare across the whole scenario.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"
# shellcheck source=link-degradation.sh
source "${script_dir}/link-degradation.sh"

relocated_chain_domain=chaos_chain
relocated_chain_sources=(ack no_ack direct)
relocated_chain_branches=(a b c d e f)
relocated_chain_windows=(chain direct)
# The sources each window's readings come from.
declare -A relocated_chain_window_sources=([chain]='ack no_ack' [direct]='direct')
relocated_chain_rounds=4
# The readings each branch of each source receives in a round's resting burst. All branches of the
# acknowledged source stay within the 24 payloads it has in flight, since the junction holds their
# acknowledgements until the round's move.
relocated_chain_rest=4
# The readings each branch of the source without acknowledgements receives in a round's flood.
relocated_chain_flood=400
# The readings each branch of the direct window's source receives in a round's trickle, which takes
# seconds to produce, and how many readings fill direct_input before the window moves: one more than
# the sixteen batches the relay holds, either entered into it or held back by its ingestor for want
# of room. The slow link passes about one of these small batches on every one to three seconds, so
# most of them are still on their way when the move begins, and a later round starts while the
# ingestor still holds readings of the trickles before it.
relocated_chain_trickle=200
relocated_chain_trickle_entered=17
# The entity gate deadline of the scenario's cluster. Over the slow link a relay hands on about one
# small batch every one to three seconds, also while no move is under way, so a move that waits until
# direct_input has handed on the sixteen batches it holds takes up to about a minute. The default of
# thirty seconds would refuse such a move for the link's pace alone. Two minutes leave the move room
# to finish, while a window that takes none of those batches in still holds the move up past them.
relocated_chain_gate_deadline=2m
relocated_chain_settle_bound=180
# Where each part of a round runs, set by relocated_chain_choose_nodes.
relocated_chain_source_node=''
relocated_chain_window_node=''
relocated_chain_destination=''

relocated_chain_fail() {
    recovery_fail "$@"
}

relocated_chain_cli() {
    run_cli "${relocated_chain_domain}" "$1"
}

# Gives every node its part: the leader is the destination of every move, the first other node runs
# the sources and the junction, and the last one the windows.
relocated_chain_choose_nodes() {
    local case_dir="$1"
    cli_command 'SHOW CLUSTER STATUS;' >"${case_dir}/cluster-status.txt" 2>&1 \
        || relocated_chain_fail observation 'the cluster status could not be read'
    relocated_chain_destination="$(status_value "${case_dir}/cluster-status.txt" raft.current_leader)"
    local others=()
    local node
    for node in node-1 node-2 node-3; do
        [[ "${node}" == "${relocated_chain_destination}" ]] || others+=("${node}")
    done
    ((${#others[@]} == 2)) \
        || relocated_chain_fail observation "the cluster reports '${relocated_chain_destination}' as its leader"
    relocated_chain_source_node="${others[0]}"
    relocated_chain_window_node="${others[1]}"
    jq -n --arg source "${relocated_chain_source_node}" --arg window "${relocated_chain_window_node}" \
        --arg destination "${relocated_chain_destination}" \
        '{source_node: $source, window_node: $window, destination: $destination}' >"${case_dir}/nodes.json"
}

# Slows the link from the node of the sources to the node of the windows until
# relocated_chain_heal_link, and proves on the link itself that it is slow.
relocated_chain_slow_link() {
    local link_dir="$1/link"
    local sender="nervix-${relocated_chain_source_node#node-}"
    local receiver="nervix-${relocated_chain_window_node#node-}"
    mkdir -p "${link_dir}"
    link_ping "${link_dir}/ping-baseline.txt" "${sender}" "${receiver}" baseline
    link_degradation_start "${link_dir}" "${sender}" "${receiver}" delay "${project_name}-slow-link" \
        "${overall_timeout}"
    link_degradation_verify "${link_dir}" "${sender}" "${receiver}" delay
    link_ping "${link_dir}/ping-fault.txt" "${sender}" "${receiver}" delay
    "${script_dir}/verify-degraded-evidence.sh" effect delay "${link_dir}/ping-baseline.json" \
        "${link_dir}/ping-fault.json" >"${link_dir}/effect-verdict.txt" 2>&1 \
        || relocated_chain_fail injection "the link from ${sender} to ${receiver} did not slow down"
}

relocated_chain_heal_link() {
    local link_dir="$1/link"
    link_degradation_heal "${link_dir}" "nervix-${relocated_chain_source_node#node-}" \
        "nervix-${relocated_chain_window_node#node-}" "${link_degradation_injector_id}" \
        "${link_dir}/ping-baseline.json"
}

# Moves the graph nodes NODES names onto NODE with one RELOCATE, whose answer CASE_DIR keeps as STEP.
# Returns 1 when it is refused.
relocated_chain_move() {
    local case_dir="$1"
    local step="$2"
    local node="$3"
    local nodes="$4"
    relocated_chain_cli "RELOCATE ${nodes} ONTO NODE ${node} IGNORE PREFERENCES;" \
        >"${case_dir}/${step}.txt" 2>&1 || return 1
}

# Moves NODES as relocated_chain_move does, where the scenario cannot go on without the move.
relocated_chain_relocate() {
    relocated_chain_move "$@" \
        || relocated_chain_fail product "the RELOCATE of $4 was refused; see relocated-chain/$2.txt"
}

# Counts the refused RELOCATE that CASE_DIR keeps as STEP among the symptoms of the run.
relocated_chain_refused() {
    local case_dir="$1"
    local step="$2"
    local nodes="$3"
    jq -nc --arg step "${step}" --arg nodes "${nodes}" '{step: $step, nodes: $nodes}' \
        >>"${case_dir}/refused-moves.ndjson"
    printf 'the RELOCATE of %s was refused; see relocated-chain/%s.txt\n' "${nodes}" "${step}"
}

# Requires the answer CASE_DIR keeps as STEP to say that its RELOCATE moved NAME away from NODE, so a
# round that did not start split cannot pass for one that did.
relocated_chain_require_moved() {
    local case_dir="$1"
    local step="$2"
    local name="$3"
    local node="$4"
    grep -Eq -- "name=${name} .*owner=${node} moves=yes" "${case_dir}/${step}.txt" \
        || relocated_chain_fail observation "${name} did not leave ${node}; see relocated-chain/${step}.txt"
}

# The readings each branch of SOURCE received so far.
declare -A relocated_chain_produced=([ack]=0 [no_ack]=0 [direct]=0)

# Produces COUNT more readings for each branch of SOURCE as one burst with the burst load's ARRIVAL.
relocated_chain_produce() {
    local source="$1"
    local count="$2"
    local arrival="${3:-at-once}"
    local first="${relocated_chain_produced[${source}]}"
    local fixture="${artifact_dir}/fixtures/relocated-chain-${source}-${first}.ndjson"
    jq -nc --arg run_id "${run_id}" --arg source "${source}" --argjson first "${first}" \
        --argjson count "${count}" \
        --argjson branches "$(jq -nc '$ARGS.positional' --args "${relocated_chain_branches[@]}")" \
        -f "${script_dir}/fixtures/generate-relocated-chain.jq" >"${fixture}"
    burst_load_produce "relocated-chain-${source}" "chaos_chain_${source}_input" "${fixture}" "${arrival}"
    relocated_chain_produced[${source}]=$((first + count))
}

# The label pairs that count the readings the junction received, those that entered direct_input, and
# those its ingestor read.
relocated_chain_rested=('target_kind="JUNCTION"' 'target="chain_collect"' 'direction="received"')
relocated_chain_entered=('target_kind="INGESTOR"' 'target="chain_direct"' 'direction="sent"')
relocated_chain_read=('target_kind="INGESTOR"' 'target="chain_direct"' 'direction="received"')

# The readings nervix_messages_total holds under every LABEL pair in the metrics recorded into DIR.
relocated_chain_total() {
    local dir="$1"
    shift
    local readings
    readings="$(metric_series_total "${dir}" nervix_messages_total \
        "domain=\"${relocated_chain_domain}\"" "$@")" || return 1
    if [[ "${readings}" == absent ]]; then
        readings=0
    fi
    printf '%s\n' "${readings}"
}

# The readings nervix_messages_total counts so far under every LABEL pair, over every node.
relocated_chain_counted() {
    local dir="$1"
    shift
    capture_all_metrics "${dir}" || return 1
    relocated_chain_total "${dir}" "$@"
}

# Whether direct_input is full of readings for the slow link: COUNT readings entered it since it had
# taken SENT_BEFORE, or its ingestor, which has READ readings and sent SENT into it, holds COUNT of them
# back. The ingestor flushes each reading into the relay beside it at once, so it holds readings back
# only while the relay has no room. A round that starts while the ingestor still holds readings of an
# earlier trickle finds the relay full at once, and readings then enter it only at the slow link's
# pace.
relocated_chain_fills_direct_input() {
    local sent_before="$1"
    local read="$2"
    local sent="$3"
    local count="$4"
    ((sent - sent_before >= count || read - sent >= count))
}

# True once direct_input is full of readings for the slow link, by every node's metrics recorded into
# DIR now, with SENT_BEFORE readings entered into it when the trickle started and COUNT filling it.
relocated_chain_direct_input_full() {
    local dir="$1"
    local sent_before="$2"
    local count="$3"
    capture_all_metrics "${dir}" || return 1
    local read
    local sent
    read="$(relocated_chain_total "${dir}" "${relocated_chain_read[@]}")" || return 1
    sent="$(relocated_chain_total "${dir}" "${relocated_chain_entered[@]}")" || return 1
    relocated_chain_fills_direct_input "${sent_before}" "${read}" "${sent}" "${count}"
}

# True once COUNT more readings than BEFORE are counted under every LABEL pair.
relocated_chain_counted_more() {
    local dir="$1"
    local before="$2"
    local count="$3"
    shift 3
    local readings
    readings="$(relocated_chain_counted "${dir}" "$@")" || return 1
    ((readings - before >= count))
}

# Puts the junction, the relay behind it and both windows where ROUND starts. The relay runs beside
# the junction in even rounds and beside the window in odd ones. Returns 1 when one of the moves is
# refused, which leaves the round without its start.
relocated_chain_split() {
    local case_dir="$1"
    local round="$2"
    local junction='JUNCTION chain_collect'
    local windows='WINDOW PROCESSOR chain_window, WINDOW PROCESSOR direct_window'
    if ((round % 2 == 0)); then
        junction+=', RELAY chain_collected'
    else
        windows+=', RELAY chain_collected'
    fi
    local step="split-${round}-junction"
    if ! relocated_chain_move "${case_dir}" "${step}" "${relocated_chain_source_node}" "${junction}"; then
        relocated_chain_refused "${case_dir}" "${step}" "${junction}"
        return 1
    fi
    step="split-${round}-windows"
    if ! relocated_chain_move "${case_dir}" "${step}" "${relocated_chain_window_node}" "${windows}"; then
        relocated_chain_refused "${case_dir}" "${step}" "${windows}"
        return 1
    fi
}

# Starts ROUND's trickle in the background and waits until direct_input holds as many batches as it
# can. The exit trap ends a trickle that outlives the scenario.
relocated_chain_trickle_pid=''
relocated_chain_start_trickle() {
    local case_dir="$1"
    local round="$2"
    local before
    before="$(relocated_chain_counted "${case_dir}/metrics-trickle-${round}" "${relocated_chain_entered[@]}")" \
        || relocated_chain_fail observation "the direct window's readings could not be counted before the trickle of round ${round}"
    (
        trap - EXIT INT TERM HUP
        # A busy worker stretches the trickle, whose payloads each take a producer of their own.
        # shellcheck disable=SC2034
        local compose_call_timeout=180
        relocated_chain_produce direct "${relocated_chain_trickle}" one-by-one
    ) >"${case_dir}/trickle-${round}.txt" 2>&1 &
    relocated_chain_trickle_pid=$!
    # The background shell counted what it produces in a copy of this count.
    relocated_chain_produced[direct]=$((relocated_chain_produced[direct] + relocated_chain_trickle))
    wait_for "round ${round}: direct_input full of readings for the slow link" 60 relocated_chain_direct_input_full \
        "${case_dir}/metrics-entered-${round}" "${before}" "${relocated_chain_trickle_entered}" \
        || relocated_chain_fail observation "the trickle of round ${round} did not fill direct_input"
}

relocated_chain_finish_trickle() {
    local status=0
    wait "${relocated_chain_trickle_pid}" || status=$?
    relocated_chain_trickle_pid=''
    ((status == 0)) \
        || relocated_chain_fail observation "the trickle of round $1 was not produced; see relocated-chain/trickle-$1.txt"
}

relocated_chain_round() {
    local case_dir="$1"
    local round="$2"

    phase "relocated chain: round ${round}, rest"
    local before source
    before="$(relocated_chain_counted "${case_dir}/metrics-before-${round}" "${relocated_chain_rested[@]}")" \
        || relocated_chain_fail observation "the junction's readings could not be counted before round ${round}"
    for source in "${relocated_chain_sources[@]}"; do
        relocated_chain_produce "${source}" "${relocated_chain_rest}"
    done
    local readings=0
    for source in ${relocated_chain_window_sources[chain]}; do
        readings=$((readings + relocated_chain_rest * ${#relocated_chain_branches[@]}))
    done
    wait_for "round ${round}: ${readings} readings resting in the junction" 60 relocated_chain_counted_more \
        "${case_dir}/metrics-rest-${round}" "${before}" "${readings}" "${relocated_chain_rested[@]}" \
        || relocated_chain_fail observation "the junction did not receive the resting burst of round ${round}"

    phase "relocated chain: round ${round}, flood and the pair"
    relocated_chain_produce no_ack "${relocated_chain_flood}"
    local step="relocate-${round}-chain"
    local nodes='JUNCTION chain_collect, WINDOW PROCESSOR chain_window'
    if relocated_chain_move "${case_dir}" "${step}" "${relocated_chain_destination}" "${nodes}"; then
        relocated_chain_require_moved "${case_dir}" "${step}" chain_collect "${relocated_chain_source_node}"
        relocated_chain_require_moved "${case_dir}" "${step}" chain_window "${relocated_chain_window_node}"
    else
        relocated_chain_refused "${case_dir}" "${step}" "${nodes}"
    fi

    phase "relocated chain: round ${round}, trickle and the window alone"
    relocated_chain_start_trickle "${case_dir}" "${round}"
    step="relocate-${round}-direct"
    nodes='WINDOW PROCESSOR direct_window'
    if relocated_chain_move "${case_dir}" "${step}" "${relocated_chain_destination}" "${nodes}"; then
        relocated_chain_require_moved "${case_dir}" "${step}" direct_window "${relocated_chain_window_node}"
    else
        relocated_chain_refused "${case_dir}" "${step}" "${nodes}"
    fi
    relocated_chain_finish_trickle "${round}"
}

# The results WINDOW completes from the readings produced so far: one for every three readings of a
# branch.
relocated_chain_results() {
    local results=0
    local source
    for source in ${relocated_chain_window_sources[$1]}; do
        results=$((results + relocated_chain_produced[${source}] / 3 * ${#relocated_chain_branches[@]}))
    done
    printf '%s\n' "${results}"
}

# True once every source committed everything its topic holds and neither window's results moved for
# three observations in a row, three seconds apart. Appends each observation to CASE_DIR/settle.ndjson.
relocated_chain_settled_ends=()
relocated_chain_settled() {
    local case_dir="$1"
    local confirmed=true
    local source end committed window
    local sources='{}'
    for source in "${relocated_chain_sources[@]}"; do
        end="$(topic_end_offset "chaos_chain_${source}_input")" || return 1
        committed="$(burst_load_committed "chaos_chain_${source}" "chaos_chain_${source}_input")" || return 1
        sources="$(jq -c --arg source "${source}" --argjson end "${end}" --argjson committed "${committed}" \
            '.[$source] = {end: $end, committed: $committed}' <<<"${sources}")"
        if ((committed != end)); then
            confirmed=false
        fi
    done
    local results=()
    for window in "${relocated_chain_windows[@]}"; do
        end="$(topic_end_offset "chaos_${window}_totals")" || return 1
        results+=("${end}")
    done
    jq -nc --argjson at_ms "$(epoch_ms)" --argjson sources "${sources}" \
        --argjson chain "${results[0]}" --argjson direct "${results[1]}" \
        --argjson expected_chain "$(relocated_chain_results chain)" \
        --argjson expected_direct "$(relocated_chain_results direct)" \
        '{at_ms: $at_ms, sources: $sources, chain_results: $chain, expected_chain_results: $expected_chain,
          direct_results: $direct, expected_direct_results: $expected_direct}' >>"${case_dir}/settle.ndjson"
    if [[ "${confirmed}" != true ]]; then
        relocated_chain_settled_ends=()
        sleep 2
        return 1
    fi
    relocated_chain_settled_ends+=("${results[*]}")
    local count="${#relocated_chain_settled_ends[@]}"
    if ((count >= 3)) \
        && [[ "${relocated_chain_settled_ends[count - 1]}" == "${relocated_chain_settled_ends[count - 2]}" ]] \
        && [[ "${relocated_chain_settled_ends[count - 1]}" == "${relocated_chain_settled_ends[count - 3]}" ]]; then
        return 0
    fi
    sleep 2
    return 1
}

relocated_chain_negative_snapshot() {
    local case_dir="$1"
    local label="$2"
    capture_all_metrics "${case_dir}/metrics-${label}" \
        || relocated_chain_fail observation "could not capture the node metrics ${label}"
    "${script_dir}/negative-outcomes.sh" snapshot --domain "${relocated_chain_domain}" \
        --ingestor chain_ack --ingestor chain_no_ack --ingestor chain_direct \
        --emitter chain_totals_out --emitter direct_totals_out \
        --output "${case_dir}/negative-outcomes-${label}.json" \
        "${case_dir}/metrics-${label}"/metrics-*.txt \
        || relocated_chain_fail observation "could not read the negative-outcome counters ${label}"
}

# Judges the run into CASE_DIR/verdict.json and records each symptom as a finding.
relocated_chain_verify() {
    local case_dir="$1"
    phase 'relocated chain: verdict'
    failure_category=observation
    local window source end status
    for window in "${relocated_chain_windows[@]}"; do
        : >"${case_dir}/${window}-accepted.ndjson"
        for source in ${relocated_chain_window_sources[${window}]}; do
            burst_load_accepted "relocated-chain-${source}" "chaos_chain_${source}_input" \
                "${case_dir}/accepted-${source}.ndjson" \
                || relocated_chain_fail observation "the accepted-input ledger of the ${source} source could not be read"
            cat "${case_dir}/accepted-${source}.ndjson" >>"${case_dir}/${window}-accepted.ndjson"
        done
        jq -sc -f "${script_dir}/window-readings-expected.jq" "${case_dir}/${window}-accepted.ndjson" \
            >"${case_dir}/${window}-expected.ndjson"
        end="$(topic_end_offset "chaos_${window}_totals")" \
            || relocated_chain_fail observation "the result boundary of the ${window} window could not be read"
        if ((end > 0)); then
            kcat -q -b broker:9092 -C -t "chaos_${window}_totals" -p 0 -o beginning -c "${end}" \
                >"${case_dir}/${window}-totals.ndjson" 2>"${case_dir}/${window}-totals.stderr" \
                || relocated_chain_fail observation "the result ledger of the ${window} window could not be read"
        else
            : >"${case_dir}/${window}-totals.ndjson"
        fi
        [[ "$(wc -l <"${case_dir}/${window}-totals.ndjson")" -eq "${end}" ]] \
            || relocated_chain_fail observation "the ledger of the ${window} window does not hold its ${end} results"
        status=0
        "${script_dir}/verify-ledger.sh" "${case_dir}/${window}-expected.ndjson" "${case_dir}/${window}-totals.ndjson" \
            "${case_dir}/${window}-ledger.json" >"${case_dir}/${window}-ledger.txt" 2>&1 || status=$?
        ((status <= 1)) || relocated_chain_fail observation "the result ledger of the ${window} window could not be verified"
        jq -nc --slurpfile accepted "${case_dir}/${window}-accepted.ndjson" \
            --slurpfile totals "${case_dir}/${window}-totals.ndjson" \
            -f "${script_dir}/window-readings-lost.jq" >"${case_dir}/${window}-lost.json" \
            || relocated_chain_fail observation "the readings the ${window} window passed over could not be read"
    done
    status=0
    "${script_dir}/negative-outcomes.sh" compare --before "${case_dir}/negative-outcomes-before.json" \
        --after "${case_dir}/negative-outcomes-after.json" \
        --output "${case_dir}/negative-outcomes.json" || status=$?
    ((status <= 1)) || relocated_chain_fail observation 'could not compare the negative-outcome counters'
    jq -n --slurpfile chain "${case_dir}/chain-ledger.json" --slurpfile direct "${case_dir}/direct-ledger.json" \
        --slurpfile chain_lost "${case_dir}/chain-lost.json" --slurpfile direct_lost "${case_dir}/direct-lost.json" \
        --slurpfile refused "${case_dir}/refused-moves.ndjson" \
        --slurpfile outcomes "${case_dir}/negative-outcomes.json" \
        -f "${script_dir}/verify-relocated-chain.jq" >"${case_dir}/verdict.json" \
        || relocated_chain_fail observation 'could not judge the relocated-chain evidence'
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    local symptom
    while IFS= read -r symptom; do
        recovery_finding "${case_dir}" "${symptom}; see relocated-chain/verdict.json"
    done < <(jq -r '.symptoms[] | .name + (if .count then " (\(.count))" else "" end)' "${case_dir}/verdict.json")
}

run_relocated_chain() {
    local case_dir="${artifact_dir}/relocated-chain"
    mkdir -p "${case_dir}"
    : >"${case_dir}/refused-moves.ndjson"
    recovery_traffic_startup "${case_dir}"

    phase 'relocated chain: install and place the graph'
    failure_category=product
    relocated_chain_choose_nodes "${case_dir}"
    cli_command "ALTER CLUSTER SET ENTITY_GATE_DEADLINE = ${relocated_chain_gate_deadline};" \
        >"${case_dir}/gate-deadline.txt" 2>&1 \
        || relocated_chain_fail product "ENTITY_GATE_DEADLINE could not be set to ${relocated_chain_gate_deadline}; see relocated-chain/gate-deadline.txt"
    cli_command "CREATE UNPACED DOMAIN ${relocated_chain_domain};" >"${case_dir}/create-domain.txt" 2>&1
    cp "${script_dir}/fixtures/relocated-chain.plexus" "${artifact_dir}/fixtures/relocated-chain.plexus"
    relocated_chain_cli "$(<"${artifact_dir}/fixtures/relocated-chain.plexus")" \
        >"${case_dir}/configure-plexus.txt" 2>&1
    relocated_chain_relocate "${case_dir}" place-sources "${relocated_chain_source_node}" \
        'INGESTOR chain_ack, INGESTOR chain_no_ack, INGESTOR chain_direct, RELAY chain_input, RELAY direct_input'
    relocated_chain_relocate "${case_dir}" place-results "${relocated_chain_destination}" \
        'RELAY chain_totals, RELAY direct_totals, EMITTER chain_totals_out, EMITTER direct_totals_out'
    relocated_chain_split "${case_dir}" 0 \
        || relocated_chain_fail product 'the graph could not be placed for the first round'
    relocated_chain_cli 'START;' >"${case_dir}/start.txt" 2>&1
    relocated_chain_negative_snapshot "${case_dir}" before

    phase 'relocated chain: slow the link to the windows'
    failure_category=injection
    relocated_chain_slow_link "${case_dir}"
    failure_category=product

    local round
    for ((round = 0; round < relocated_chain_rounds; round++)); do
        if ((round > 0)); then
            phase "relocated chain: round ${round}, split"
            # A round that cannot start is the last one. The verdict judges what came before it.
            relocated_chain_split "${case_dir}" "${round}" || break
        fi
        relocated_chain_round "${case_dir}" "${round}"
    done

    phase 'relocated chain: last move and settlement'
    failure_category=injection
    relocated_chain_heal_link "${case_dir}"
    failure_category=product
    # A planned move makes the junction send on what it holds, long before its collection ends.
    relocated_chain_relocate "${case_dir}" release "${relocated_chain_source_node}" 'JUNCTION chain_collect'
    wait_for 'every source confirmed and both windows at rest' "${relocated_chain_settle_bound}" \
        relocated_chain_settled "${case_dir}" \
        || printf '{"settled":false}\n' >>"${case_dir}/unsettled.ndjson"
    relocated_chain_negative_snapshot "${case_dir}" after

    relocated_chain_verify "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/relocated-chain-progress.json"
}
