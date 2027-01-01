#!/usr/bin/env bash
# Sourced by a scenario that keeps the two saves a processor makes apart: the window of a branch, and
# the list of branches that names it. Owns what every such scenario does the same way: installing its
# domain, sending a step's records and waiting until they settled, moving the state snapshot interval,
# a crash of every node between the two saves, and the ledgers its verdict reads. The scenario owns
# its graph, its records, the order of its steps, a crash that spares nodes and its verdict.
# replaced-replica, which judges the results of a window too, uses the records, observations and
# ledgers without the interval and the crash.
#
# A processor saves the list of its branches one RUNTIME_STATE_SNAPSHOT_INTERVAL after its last save
# or its start, as the interval stood then, while each branch's window saves on the interval in
# force. Once the interval rose to an hour, the list's next save is an hour away. When it falls back,
# every window saves at once, and the list still names only the branches it named before. A scenario
# whose deployment starts with the hour moves no interval: its lists save as branches appear, and
# nothing else within the run saves them.
#
# The scenario assigns these before it calls a function of this file:
#
#   branch_saves_scenario      its name, which is its case directory, its load, and the name of its
#                              graph and record generator under fixtures/
#   branch_saves_domain        its domain
#   branch_saves_group         the consumer group of its acknowledged Kafka source
#   branch_saves_input_topic   the topic that source reads
#   branch_saves_output_topic  the topic its window's results go to
#   branch_saves_window        its window processor, or nothing where its graph has none
#   branch_saves_parametrizer  its parametrizer
#
# A scenario that runs on the graph and the records of another one also assigns branch_saves_graph,
# the name of that one.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=node-faults.sh
source "${script_dir}/node-faults.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"

# The interval that a deployment whose scenario moves it starts with, and the one that keeps the
# list's next save beyond the run.
branch_saves_interval=1s
branch_saves_raised_interval=1h
# How long the run holds after an interval is installed: the list's save the old interval planned,
# or the windows' saves on the new one, take at most two intervals of one second.
branch_saves_hold_seconds=5
branch_saves_crash_seconds=5
branch_saves_settle_bound=120

# Starts the run's phase NAME, named after the scenario.
branch_saves_phase() {
    phase "${branch_saves_scenario//-/ }: $1"
}

# Holds while the saves an interval change starts or ends are made. The hold is the scenario's own
# step, never a product deadline.
branch_saves_hold() {
    sleep "${branch_saves_hold_seconds}"
}

# Runs STATEMENT in the scenario's domain, as run_cli does, keeping the CLI's stderr in the optional
# STDERR file.
branch_saves_cli() {
    run_cli "${branch_saves_domain}" "$1" "${2:-}"
}

# Creates the domain, installs the scenario's graph in it and starts it. PREPARE, when named, gives
# the new domain what the graph needs to find there.
branch_saves_install() {
    local case_dir="$1"
    local prepare="${2:-}"
    branch_saves_phase 'install the graph'
    failure_category=product
    cli_command "CREATE UNPACED DOMAIN ${branch_saves_domain};" >"${case_dir}/create-domain.txt" 2>&1
    if [[ -n "${prepare}" ]]; then
        "${prepare}"
    fi
    local graph="${branch_saves_graph:-${branch_saves_scenario}}.plexus"
    cp "${script_dir}/fixtures/${graph}" "${artifact_dir}/fixtures/${graph}"
    branch_saves_cli "$(<"${artifact_dir}/fixtures/${graph}")" \
        >"${case_dir}/configure-plexus.txt" 2>&1
    branch_saves_cli 'START;' >"${case_dir}/start.txt" 2>&1
    if [[ -n "${branch_saves_window}" ]]; then
        branch_saves_cli "DESCRIBE WINDOW PROCESSOR ${branch_saves_window};" >"${case_dir}/window.txt" 2>&1 \
            || recovery_fail product "the window could not be described; see ${branch_saves_scenario}/window.txt"
    fi
}

# Writes the records of STEP to FILE, from the scenario's record generator.
branch_saves_fixture() {
    jq -nc --arg run_id "${run_id}" --arg step "$1" \
        -f "${script_dir}/fixtures/generate-${branch_saves_graph:-${branch_saves_scenario}}.jq" >"$2"
}

# Produces the records of STEP.
branch_saves_produce() {
    local step="$1"
    local fixture="${artifact_dir}/fixtures/${branch_saves_scenario}-${step}.ndjson"
    branch_saves_fixture "${step}" "${fixture}"
    burst_load_produce "${branch_saves_scenario}" "${branch_saves_input_topic}" "${fixture}"
}

# True once the source has confirmed everything it read and the output holds at least EXPECTED
# results. Appends each observation to CASE_DIR/settle.ndjson.
branch_saves_settled() {
    local case_dir="$1"
    local step="$2"
    local expected="$3"
    local end committed output_end
    end="$(topic_end_offset "${branch_saves_input_topic}")" || return 1
    committed="$(burst_load_committed "${branch_saves_group}" "${branch_saves_input_topic}")" \
        || return 1
    output_end="$(topic_end_offset "${branch_saves_output_topic}")" || return 1
    jq -nc --argjson at_ms "$(epoch_ms)" --arg step "${step}" --argjson end "${end}" \
        --argjson committed "${committed}" --argjson output_end "${output_end}" \
        --argjson expected "${expected}" \
        '{at_ms: $at_ms, step: $step, input_end: $end, committed: $committed,
          output_end: $output_end, expected_results: $expected}' >>"${case_dir}/settle.ndjson"
    ((committed == end && output_end >= expected))
}

# Produces the records of STEP and waits until the source has confirmed them and the output holds
# EXPECTED results.
branch_saves_send() {
    local case_dir="$1"
    local step="$2"
    local expected="$3"
    branch_saves_phase "${step}"
    branch_saves_produce "${step}"
    wait_for "${branch_saves_scenario} ${step} settled" "${branch_saves_settle_bound}" \
        branch_saves_settled "${case_dir}" "${step}" "${expected}" \
        || recovery_fail product "the ${step} records did not settle; see ${branch_saves_scenario}/settle.ndjson"
}

# Produces the records of the last step, completion, and waits until the source has confirmed them
# and the output holds the EXPECTED results. A window that lost a reading can produce fewer results,
# so an unsettled step is recorded and the run goes on: the verdict judges what the output holds.
branch_saves_complete() {
    local case_dir="$1"
    local expected="$2"
    branch_saves_phase completion
    branch_saves_produce completion
    wait_for "${branch_saves_scenario} completion settled" "${branch_saves_settle_bound}" \
        branch_saves_settled "${case_dir}" completion "${expected}" \
        || printf '{"step":"completion","settled":false}\n' >>"${case_dir}/unsettled.ndjson"
}

# True once every node runs the committed state snapshot interval VALUE. PREFIX names the evidence.
branch_saves_interval_installed() {
    local value="$1"
    local prefix="$2"
    capture_cluster_parameters "${prefix}" "${node_names[@]}" 2>/dev/null || return 1
    jq -e --arg value "${value}" '.committed["runtime-state-snapshot-interval"] == $value' \
        "${prefix}.json" >/dev/null
}

# Commits the state snapshot interval VALUE, waits until every node runs it, and holds while the
# saves the change starts or ends are made.
branch_saves_set_interval() {
    local case_dir="$1"
    local value="$2"
    branch_saves_phase "snapshot interval ${value}"
    cli_command "ALTER CLUSTER SET RUNTIME_STATE_SNAPSHOT_INTERVAL = ${value};" \
        >"${case_dir}/interval-${value}.txt" 2>&1 \
        || recovery_fail product "ALTER CLUSTER SET of the ${value} snapshot interval was refused"
    wait_for "the ${value} snapshot interval on every node" 60 branch_saves_interval_installed \
        "${value}" "${case_dir}/interval-${value}" \
        || recovery_fail product "the nodes did not install the ${value} snapshot interval"
    branch_saves_hold
}

# A node named node-N runs in the Compose service nervix-N.
branch_saves_host() {
    printf 'nervix-%s\n' "${1#node-}"
}

# Prints the nodes whose metrics, as capture_all_metrics recorded them into DIR, count a live branch
# of the parametrizer: only the owner of its partition does.
branch_saves_partition_nodes() {
    local dir="$1"
    local node branches
    for node in "${node_names[@]}"; do
        branches="$(metric_value "${dir}/metrics-$(branch_saves_host "${node}").txt" nervix_branches \
            "domain=\"${branch_saves_domain}\"" "parametrizer=\"${branch_saves_parametrizer}\"")" || return 1
        if [[ -n "${branches}" && "${branches}" != 0 ]]; then
            printf '%s\n' "${node}"
        fi
    done
}

# True once exactly one node owns the partition, by every node's metrics recorded into DIR now. A
# branch must be live.
branch_saves_partition_owned() {
    local dir="$1"
    capture_all_metrics "${dir}" || return 1
    local owners
    owners="$(branch_saves_partition_nodes "${dir}")" || return 1
    [[ -n "${owners}" && "${owners}" != *$'\n'* ]]
}

# Moves the graph nodes NODES names onto NODE. CASE_DIR keeps the answer as STEP.
branch_saves_relocate() {
    local case_dir="$1"
    local step="$2"
    local node="$3"
    local nodes="$4"
    branch_saves_cli "RELOCATE ${nodes} ONTO NODE ${node} IGNORE PREFERENCES;" \
        >"${case_dir}/${step}.txt" 2>&1 \
        || recovery_fail product "the RELOCATE of ${nodes} was refused; see ${branch_saves_scenario}/${step}.txt"
}

# Keeps what the window, where there is one, holds for each branch, and the branches the parametrizer
# lists, as LABEL. The observation is evidence for the verdict's reader and never judged: a refused
# read is kept too.
branch_saves_observe() {
    local case_dir="$1"
    local label="$2"
    if [[ -n "${branch_saves_window}" ]]; then
        branch_saves_cli "SHOW WINDOW PROCESSOR ${branch_saves_window} STATE rows LIMIT 100 FORMAT JSON;" \
            >"${case_dir}/window-state-${label}.txt" 2>&1 || true
    fi
    branch_saves_cli "DESCRIBE PARAMETRIZER ${branch_saves_parametrizer};" \
        >"${case_dir}/parametrizer-${label}.txt" 2>&1 || true
}

# Reads the rows that RELAY shows into CASE_DIR/rows-LABEL.json as {answered, rows}, and keeps the
# answer itself beside it. A read the product refuses is an answer for the verdict, and one that cannot
# be understood ends the run.
branch_saves_read_rows() {
    local case_dir="$1"
    local label="$2"
    local relay="$3"
    local output="${case_dir}/rows-${label}"
    if ! branch_saves_cli "SHOW RELAY ${relay} MATERIALIZED STATE record LIMIT 100 FORMAT JSON;" \
        "${output}.stderr" >"${output}.txt"; then
        jq -n '{answered: false, rows: []}' >"${output}.json"
        return 0
    fi
    sed -n '/^{/,$p' "${output}.txt" \
        | jq -s --arg domain "${branch_saves_domain}" --arg relay "${relay}" \
            -f "${script_dir}/materialized-rows.jq" >"${output}.json" \
        || recovery_fail observation "the rows the relay shows could not be read; see ${branch_saves_scenario}/rows-${label}.txt"
}

# Kills every node and starts each again from its own volume.
branch_saves_crash() {
    local case_dir="$1"
    branch_saves_phase 'crash every node'
    mkdir -p "${case_dir}/crash"
    node_fault_restart_cluster "${case_dir}/crash" "${branch_saves_crash_seconds}" ""
    node_fault_check_events "${case_dir}/crash"
}

# Reads every result TOPIC holds into FILE, in the order they came.
branch_saves_read_topic() {
    burst_load_read_topic "$1" "$2" \
        || recovery_fail observation "the results of $1 could not be read"
}

# Reads the accepted records into CASE_DIR/accepted.ndjson and every result the window's topic holds
# into CASE_DIR/totals.ndjson, derives the results the accepted records call for with the jq program
# EXPECTED, and compares the two into CASE_DIR/totals.json.
branch_saves_read_ledgers() {
    local case_dir="$1"
    local expected="$2"
    burst_load_accepted "${branch_saves_scenario}" "${branch_saves_input_topic}" "${case_dir}/accepted.ndjson" \
        || recovery_fail observation 'the accepted-input ledger could not be read'
    jq -sc -f "${expected}" "${case_dir}/accepted.ndjson" >"${case_dir}/expected-totals.ndjson"
    branch_saves_read_topic "${branch_saves_output_topic}" "${case_dir}/totals.ndjson"
    local status=0
    "${script_dir}/verify-ledger.sh" "${case_dir}/expected-totals.ndjson" "${case_dir}/totals.ndjson" \
        "${case_dir}/totals.json" >"${case_dir}/totals.txt" 2>&1 || status=$?
    ((status <= 1)) || recovery_fail observation 'the result ledger could not be verified'
}

# Reads the ledgers of a window that takes three readings at a time, as branch_saves_read_ledgers
# does, and the readings the window passed over into CASE_DIR/lost.json.
branch_saves_read_readings() {
    local case_dir="$1"
    branch_saves_read_ledgers "${case_dir}" "${script_dir}/window-readings-expected.jq"
    jq -nc --slurpfile accepted "${case_dir}/accepted.ndjson" --slurpfile totals "${case_dir}/totals.ndjson" \
        -f "${script_dir}/window-readings-lost.jq" >"${case_dir}/lost.json" \
        || recovery_fail observation 'the readings the window passed over could not be read'
}

# Judges a window that takes three readings at a time by its results alone, into
# CASE_DIR/verdict.json: the results are exactly what the accepted readings call for. Records each
# symptom as a finding.
branch_saves_judge_readings() {
    local case_dir="$1"
    branch_saves_read_readings "${case_dir}"
    jq -n -L "${script_dir}" --arg scenario "${branch_saves_scenario}" \
        --slurpfile totals "${case_dir}/totals.json" --slurpfile lost "${case_dir}/lost.json" \
        -f "${script_dir}/verify-window-readings.jq" \
        >"${case_dir}/verdict.json" \
        || recovery_fail observation "could not judge the ${branch_saves_scenario} evidence"
    branch_saves_report "${case_dir}"
}

# Records the symptoms of CASE_DIR/verdict.json as the run's, each one as a finding that names the
# event, the readings, the branches or the partitions it was seen in.
branch_saves_report() {
    local case_dir="$1"
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    local symptom
    while IFS= read -r symptom; do
        recovery_finding "${case_dir}" "${symptom}; see ${branch_saves_scenario}/verdict.json"
    done < <(jq -r '
        .symptoms[]
        | [.name, .event_id // empty, .readings[]?, .branches[]?.branch,
           (.partitions // empty | join("; "))]
        | join(" ")' "${case_dir}/verdict.json")
}
