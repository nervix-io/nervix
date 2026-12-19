#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# returning-branch scenario: a window branch that returns after its key's former branch ended, and a
# crash of every node that leaves each processor a list of branches older than the window the
# returning branch saved, judged by a strict result ledger.
#
# The domain chaos_returning installs fixtures/returning-branch.plexus: a window that sums three
# readings per branch, under a parametrizer that holds two branches, fed by an acknowledged Kafka
# source. A processor saves the list of its branches one RUNTIME_STATE_SNAPSHOT_INTERVAL after its
# last save, as the interval stood then, while each branch's window saves on the interval in force:
#
#   acme, beta  acme and then beta send a reading, and the processor saves both in its list
#   raise       the interval rises to an hour, so the list's next save is an hour away
#   gamma       gamma takes the place of acme, the less recently active branch
#   touch       beta sends a record its window does not take, so gamma is the less recently active
#   return      acme returns in gamma's place, as a new branch whose window takes one reading
#   lower       the interval falls back, so every window saves at once, acme's returning reading
#               included, while the list still names the branch acme had before
#   crash       every node is killed and started again from its own volume
#   completion  acme and beta send the readings that complete their windows
#
# A node that restores acme's former branch from that list must leave the reading acme's present
# branch saved, for the present branch to continue from. The verdict is strict: the result ledger is
# exactly what the accepted readings of each lifetime of each branch produce, three at a time, and a
# result starts with acme's returning reading; returning-row-lost names that reading when none does.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=node-faults.sh
source "${script_dir}/node-faults.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"

returning_branch_domain=chaos_returning
returning_branch_input_topic=chaos_returning_input
returning_branch_output_topic=chaos_returning_totals
returning_branch_group=chaos_returning
# The interval the deployment runs with, and the one that keeps the list's next save beyond the run.
returning_branch_interval=1s
returning_branch_raised_interval=1h
# How long the run holds after an interval is installed: the list's save the old interval planned,
# or the windows' saves on the new one, take at most two intervals of one second.
returning_branch_save_hold_seconds=5
returning_branch_crash_seconds=5
returning_branch_settle_bound=120

returning_branch_fail() {
    recovery_fail "$@"
}

# Holds while the saves an interval change starts or ends are made. The hold is the scenario's own
# step, never a product deadline.
returning_branch_hold_for_saves() {
    sleep "${returning_branch_save_hold_seconds}"
}

returning_branch_cli() {
    run_cli "${returning_branch_domain}" "$1"
}

# Writes the records of STEP to FILE, from fixtures/generate-returning-branch.jq.
returning_branch_fixture() {
    jq -nc --arg run_id "${run_id}" --arg step "$1" \
        -f "${script_dir}/fixtures/generate-returning-branch.jq" >"$2"
}

# The event id of the reading acme's returning branch takes, which the result of its first complete
# window starts with.
returning_branch_returning_reading() {
    returning_branch_fixture return /dev/stdout | jq -r '.event_id'
}

# Produces the records of STEP.
returning_branch_produce() {
    local step="$1"
    local fixture="${artifact_dir}/fixtures/returning-branch-${step}.ndjson"
    returning_branch_fixture "${step}" "${fixture}"
    burst_load_produce returning-branch "${returning_branch_input_topic}" "${fixture}"
}

# True once the source has confirmed everything it read and the output holds at least EXPECTED
# results. Appends each observation to CASE_DIR/settle.ndjson.
returning_branch_settled() {
    local case_dir="$1"
    local step="$2"
    local expected="$3"
    local end committed output_end
    end="$(topic_end_offset "${returning_branch_input_topic}")" || return 1
    committed="$(burst_load_committed "${returning_branch_group}" "${returning_branch_input_topic}")" \
        || return 1
    output_end="$(topic_end_offset "${returning_branch_output_topic}")" || return 1
    jq -nc --argjson at_ms "$(epoch_ms)" --arg step "${step}" --argjson end "${end}" \
        --argjson committed "${committed}" --argjson output_end "${output_end}" \
        --argjson expected "${expected}" \
        '{at_ms: $at_ms, step: $step, input_end: $end, committed: $committed,
          output_end: $output_end, expected_results: $expected}' >>"${case_dir}/settle.ndjson"
    ((committed == end && output_end >= expected))
}

# Produces the records of STEP and waits until the source has confirmed them and the output holds
# EXPECTED results.
returning_branch_send() {
    local case_dir="$1"
    local step="$2"
    local expected="$3"
    phase "returning branch: ${step}"
    returning_branch_produce "${step}"
    wait_for "returning-branch ${step} settled" "${returning_branch_settle_bound}" \
        returning_branch_settled "${case_dir}" "${step}" "${expected}" \
        || returning_branch_fail product "the ${step} records did not settle; see returning-branch/settle.ndjson"
}

# Produces the records of the last step and waits until the source has confirmed them and the
# output holds the EXPECTED results. A window that lost a reading produces fewer results, so an
# unsettled step is recorded and the run goes on: the verdict judges what the output holds.
returning_branch_complete() {
    local case_dir="$1"
    local expected="$2"
    phase 'returning branch: completion'
    returning_branch_produce completion
    wait_for 'returning-branch completion settled' "${returning_branch_settle_bound}" \
        returning_branch_settled "${case_dir}" completion "${expected}" \
        || printf '{"step":"completion","settled":false}\n' >>"${case_dir}/unsettled.ndjson"
}

# True once every node runs the committed state snapshot interval VALUE. FILE keeps the evidence.
returning_branch_interval_installed() {
    local value="$1"
    local prefix="$2"
    capture_cluster_parameters "${prefix}" "${node_names[@]}" 2>/dev/null || return 1
    jq -e --arg value "${value}" '.committed["runtime-state-snapshot-interval"] == $value' \
        "${prefix}.json" >/dev/null
}

# Keeps what the window holds for each branch, and the branches the parametrizer lists, as LABEL.
# The observation is evidence for the verdict's reader and never judged: a refused read is kept too.
returning_branch_observe() {
    local case_dir="$1"
    local label="$2"
    returning_branch_cli 'SHOW WINDOW PROCESSOR returning_window STATE FOR ALL BRANCHES LIMIT 100 FORMAT JSON;' \
        >"${case_dir}/window-state-${label}.txt" 2>&1 || true
    returning_branch_cli 'DESCRIBE PARAMETRIZER by_returning_key;' \
        >"${case_dir}/parametrizer-${label}.txt" 2>&1 || true
}

# Commits the state snapshot interval VALUE, waits until every node runs it, and holds while the
# saves the change starts or ends are made.
returning_branch_set_interval() {
    local case_dir="$1"
    local value="$2"
    phase "returning branch: snapshot interval ${value}"
    cli_command "ALTER CLUSTER SET RUNTIME_STATE_SNAPSHOT_INTERVAL = ${value};" \
        >"${case_dir}/interval-${value}.txt" 2>&1 \
        || returning_branch_fail product "ALTER CLUSTER SET of the ${value} snapshot interval was refused"
    wait_for "the ${value} snapshot interval on every node" 60 returning_branch_interval_installed \
        "${value}" "${case_dir}/interval-${value}" \
        || returning_branch_fail product "the nodes did not install the ${value} snapshot interval"
    returning_branch_hold_for_saves
}

# Judges the run into CASE_DIR/verdict.json and records each symptom as a finding.
returning_branch_verify() {
    local case_dir="$1"
    phase 'returning branch: verdict'
    failure_category=observation
    burst_load_accepted returning-branch "${returning_branch_input_topic}" "${case_dir}/accepted.ndjson" \
        || returning_branch_fail observation 'the accepted-input ledger could not be read'
    jq -sc -f "${script_dir}/returning-branch-expected.jq" "${case_dir}/accepted.ndjson" \
        >"${case_dir}/expected-totals.ndjson"
    local end
    end="$(topic_end_offset "${returning_branch_output_topic}")" \
        || returning_branch_fail observation 'the result boundary could not be read'
    if ((end > 0)); then
        kcat -q -b broker:9092 -C -t "${returning_branch_output_topic}" -p 0 -o beginning -c "${end}" \
            >"${case_dir}/totals.ndjson" 2>"${case_dir}/totals.stderr" \
            || returning_branch_fail observation 'the result ledger could not be read'
    else
        : >"${case_dir}/totals.ndjson"
    fi
    [[ "$(wc -l <"${case_dir}/totals.ndjson")" -eq "${end}" ]] \
        || returning_branch_fail observation "the result ledger does not hold its ${end} results"
    local status=0
    "${script_dir}/verify-ledger.sh" "${case_dir}/expected-totals.ndjson" "${case_dir}/totals.ndjson" \
        "${case_dir}/totals.json" >"${case_dir}/totals.txt" 2>&1 || status=$?
    ((status <= 1)) || returning_branch_fail observation 'the result ledger could not be verified'
    jq -sc --arg event_id "$(returning_branch_returning_reading)" \
        '{event_id: $event_id, kept: any(.[]; .content == $event_id)}' "${case_dir}/totals.ndjson" \
        >"${case_dir}/returning.json" \
        || returning_branch_fail observation 'could not look for the returning reading in the results'
    jq -n --slurpfile totals "${case_dir}/totals.json" \
        --slurpfile returning "${case_dir}/returning.json" \
        -f "${script_dir}/verify-returning-branch.jq" \
        >"${case_dir}/verdict.json" \
        || returning_branch_fail observation 'could not judge the returning-branch evidence'
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    local symptom
    while IFS= read -r symptom; do
        recovery_finding "${case_dir}" "${symptom}; see returning-branch/verdict.json"
    done < <(jq -r '.symptoms[] | .name + (if .event_id then " " + .event_id else "" end)' \
        "${case_dir}/verdict.json")
}

run_returning_branch() {
    local case_dir="${artifact_dir}/returning-branch"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"

    phase 'returning branch: install the graph'
    failure_category=product
    cli_command "CREATE UNPACED DOMAIN ${returning_branch_domain};" >"${case_dir}/create-domain.txt" 2>&1
    cp "${script_dir}/fixtures/returning-branch.plexus" "${artifact_dir}/fixtures/returning-branch.plexus"
    returning_branch_cli "$(<"${artifact_dir}/fixtures/returning-branch.plexus")" \
        >"${case_dir}/configure-plexus.txt" 2>&1
    returning_branch_cli 'START;' >"${case_dir}/start.txt" 2>&1
    returning_branch_cli 'DESCRIBE WINDOW PROCESSOR returning_window;' >"${case_dir}/window.txt" 2>&1 \
        || returning_branch_fail product 'the window could not be described; see returning-branch/window.txt'

    returning_branch_send "${case_dir}" acme 0
    returning_branch_send "${case_dir}" beta 0
    # The processor saves its list of both branches, and each branch's window, on the deployment's
    # interval.
    returning_branch_hold_for_saves
    returning_branch_set_interval "${case_dir}" "${returning_branch_raised_interval}"
    returning_branch_send "${case_dir}" gamma 0
    returning_branch_send "${case_dir}" touch 0
    returning_branch_send "${case_dir}" return 0
    returning_branch_observe "${case_dir}" returned
    returning_branch_set_interval "${case_dir}" "${returning_branch_interval}"
    returning_branch_observe "${case_dir}" before-crash

    phase 'returning branch: crash every node'
    mkdir -p "${case_dir}/crash"
    node_fault_restart_cluster "${case_dir}/crash" "${returning_branch_crash_seconds}" ""
    node_fault_check_events "${case_dir}/crash"

    returning_branch_observe "${case_dir}" restarted
    returning_branch_complete "${case_dir}" 2
    returning_branch_observe "${case_dir}" completed
    returning_branch_verify "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/returning-branch-progress.json"
}
