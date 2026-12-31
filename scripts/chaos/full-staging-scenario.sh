#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# full-staging scenario: a materialized relay whose saved copies need more room than the snapshot
# staging area of its node has, judged by the rows the relay still holds after its node restarted in
# order, and by the answers of the lookups that read those rows.
#
# A node writes a large file it is about to save or to send, such as the state of a materialized
# relay's partition, into its snapshot staging area first. compose.full-staging.yaml gives that area
# room for six files on every node. The domain chaos_staging installs fixtures/full-staging.plexus:
# the relay staging_rows keeps the newest row of each of 32 branches in eight partitions, and the
# junction staging_answer answers a lookup with the row of its branch. On three nodes node-2 owns
# every partition of the relay and node-1 runs the junction, so each lookup reads its row from
# another node. On one node the run shows what the node itself saves:
#
#   first    a row and then a lookup for every branch, and a hold in which every partition saves its
#            rows on the deployment's interval
#   update   a newer row and then a lookup for every branch
#   restart  the node that owns the relay stops in order and starts again from its own volume
#   after    a newer row for one branch, and then a lookup for every branch
#
# No node fails and nothing is cut off, so a full staging area may only hold work back. The verdict
# is strict: at the end the relay holds exactly the newest accepted row of every branch, and every
# accepted lookup was answered once, with the newest row its branch had when it was sent. The
# lookups come from a source without acknowledgements, so one that is refused is lost.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=node-faults.sh
source "${script_dir}/node-faults.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"

full_staging_domain=chaos_staging
full_staging_rows_topic=chaos_staging_rows
full_staging_rows_group=chaos_staging_rows
full_staging_lookups_topic=chaos_staging_lookups
full_staging_answers_topic=chaos_staging_answers
full_staging_partitions=8
# How long the run holds after the first rows, several times the one-second snapshot interval. The
# hold is the scenario's own step, never a product deadline.
full_staging_hold_seconds=5
full_staging_stop_seconds=5
full_staging_settle_bound=120
full_staging_answer_bound=60
# The answers every lookup sent so far calls for.
full_staging_expected_answers=0

full_staging_phase() {
    phase "full staging: $1"
}

full_staging_cli() {
    run_cli "${full_staging_domain}" "$@"
}

# The node that owns every partition of the relay: the only node, or node-2 on three nodes.
full_staging_owner() {
    if ((node_count == 1)); then
        printf 'node-1\n'
    else
        printf 'node-2\n'
    fi
}

# True once OWNER owns every partition of the relay. OUTPUT keeps the description that shows it.
full_staging_placed() {
    local owner="$1"
    local output="$2"
    full_staging_cli 'DESCRIBE RELAY staging_rows;' >"${output}" 2>&1 || return 1
    [[ "$(grep -Ec "^partition [0-9]+: owner=${owner} " "${output}")" -eq "${full_staging_partitions}" ]]
}

# Creates the domain, installs its graph, places the relay and the junction on separate nodes where
# there are three, and starts the domain.
full_staging_install() {
    local case_dir="$1"
    full_staging_phase 'install and place the graph'
    failure_category=product
    cli_command "CREATE UNPACED DOMAIN ${full_staging_domain};" >"${case_dir}/create-domain.txt" 2>&1
    cp "${script_dir}/fixtures/full-staging.plexus" "${artifact_dir}/fixtures/full-staging.plexus"
    full_staging_cli "$(<"${artifact_dir}/fixtures/full-staging.plexus")" \
        >"${case_dir}/configure-plexus.txt" 2>&1
    if ((node_count > 1)); then
        full_staging_cli 'RELOCATE RELAY staging_rows ONTO NODE node-2 IGNORE PREFERENCES;' \
            >"${case_dir}/relocate-relay.txt" 2>&1
        full_staging_cli 'RELOCATE JUNCTION staging_answer ONTO NODE node-1 IGNORE PREFERENCES;' \
            >"${case_dir}/relocate-junction.txt" 2>&1
    fi
    full_staging_cli 'START;' >"${case_dir}/start.txt" 2>&1
    local owner
    owner="$(full_staging_owner)"
    wait_for "every partition of the relay on ${owner}" 60 \
        full_staging_placed "${owner}" "${case_dir}/relay-placed.txt" \
        || recovery_fail product "${owner} does not own every partition of the relay; see full-staging/relay-placed.txt"
}

# Produces the records of KIND, row or lookup, that STEP sends.
full_staging_produce() {
    local step="$1"
    local kind="$2"
    local topic="$3"
    local fixture="${artifact_dir}/fixtures/full-staging-${step}-${kind}s.ndjson"
    jq -nc --arg run_id "${run_id}" --arg step "${step}" --arg kind "${kind}" \
        -f "${script_dir}/fixtures/generate-full-staging.jq" >"${fixture}"
    burst_load_produce "full-staging-${kind}s" "${topic}" "${fixture}"
}

# True once the source of the rows has confirmed everything it read. Appends each observation to
# CASE_DIR/settle.ndjson.
full_staging_rows_confirmed() {
    local case_dir="$1"
    local step="$2"
    local end committed
    end="$(topic_end_offset "${full_staging_rows_topic}")" || return 1
    committed="$(burst_load_committed "${full_staging_rows_group}" "${full_staging_rows_topic}")" \
        || return 1
    jq -nc --argjson at_ms "$(epoch_ms)" --arg step "${step}" --argjson end "${end}" \
        --argjson committed "${committed}" \
        '{at_ms: $at_ms, step: $step, rows_end: $end, rows_committed: $committed}' \
        >>"${case_dir}/settle.ndjson"
    ((committed == end))
}

# Produces the rows of STEP and waits until their source has confirmed them, so the relay holds them.
full_staging_send_rows() {
    local case_dir="$1"
    local step="$2"
    full_staging_phase "${step} rows"
    full_staging_produce "${step}" row "${full_staging_rows_topic}"
    wait_for "the ${step} rows confirmed" "${full_staging_settle_bound}" \
        full_staging_rows_confirmed "${case_dir}" "${step}" \
        || recovery_fail product "the ${step} rows were not confirmed; see full-staging/settle.ndjson"
}

# True once the output holds an answer for every lookup sent so far. Appends each observation to
# CASE_DIR/settle.ndjson.
full_staging_answered() {
    local case_dir="$1"
    local step="$2"
    local end
    end="$(topic_end_offset "${full_staging_answers_topic}")" || return 1
    jq -nc --argjson at_ms "$(epoch_ms)" --arg step "${step}" --argjson end "${end}" \
        --argjson expected "${full_staging_expected_answers}" \
        '{at_ms: $at_ms, step: $step, answers: $end, expected_answers: $expected}' \
        >>"${case_dir}/settle.ndjson"
    ((end >= full_staging_expected_answers))
}

# Produces the lookups of STEP and waits for their answers. A lookup that was refused has none, so
# an unanswered step is recorded and the run goes on: the verdict judges what the output holds.
full_staging_send_lookups() {
    local case_dir="$1"
    local step="$2"
    full_staging_phase "${step} lookups"
    full_staging_produce "${step}" lookup "${full_staging_lookups_topic}"
    full_staging_expected_answers="$(topic_end_offset "${full_staging_lookups_topic}")" \
        || recovery_fail observation 'the lookups could not be counted'
    wait_for "the ${step} lookups answered" "${full_staging_answer_bound}" \
        full_staging_answered "${case_dir}" "${step}" \
        || jq -nc --arg step "${step}" '{step: $step, answered: false}' >>"${case_dir}/unanswered.ndjson"
}

# Keeps the relay's description as LABEL: its owners and how many rows each partition holds. The
# observation is evidence for the verdict's reader and never judged, so a refused one is kept too.
full_staging_observe() {
    local case_dir="$1"
    local label="$2"
    full_staging_cli 'DESCRIBE RELAY staging_rows;' >"${case_dir}/relay-${label}.txt" 2>&1 || true
}

# Stops the node that owns the relay in order and starts it again from its own volume.
full_staging_restart() {
    local case_dir="$1"
    local owner
    owner="$(full_staging_owner)"
    full_staging_phase "restart ${owner} in order"
    mkdir -p "${case_dir}/restart"
    node_fault_stop "${case_dir}/restart" "nervix-${owner#node-}" "${full_staging_stop_seconds}" "" ""
    node_fault_check_events "${case_dir}/restart"
}

# Reads every row the relay holds into CASE_DIR/rows.ndjson. False while the relay does not answer
# the read, such as while a node still takes its partitions over.
full_staging_read_rows() {
    local case_dir="$1"
    full_staging_cli 'SHOW RELAY staging_rows MATERIALIZED STATE record LIMIT 100 FORMAT JSON;' \
        "${case_dir}/rows.stderr" >"${case_dir}/rows.txt" || return 1
    # The pretty JSON document comes from the CLI's stdout alone.
    sed -n '/^{/,$p' "${case_dir}/rows.txt" >"${case_dir}/rows.json"
    jq -sc -f "${script_dir}/full-staging-rows.jq" "${case_dir}/rows.json" \
        >"${case_dir}/rows.ndjson" 2>"${case_dir}/rows-reader.txt"
}

# Reads every answer the output holds into CASE_DIR/answers.ndjson.
full_staging_read_answers() {
    local case_dir="$1"
    local end
    end="$(topic_end_offset "${full_staging_answers_topic}")" \
        || recovery_fail observation 'the end of the answers could not be read'
    if ((end > 0)); then
        kcat -q -b broker:9092 -C -t "${full_staging_answers_topic}" -p 0 -o beginning -c "${end}" \
            >"${case_dir}/answers.ndjson" 2>"${case_dir}/answers.stderr" \
            || recovery_fail observation 'the answers could not be read'
    else
        : >"${case_dir}/answers.ndjson"
    fi
    [[ "$(wc -l <"${case_dir}/answers.ndjson")" -eq "${end}" ]] \
        || recovery_fail observation "the answer ledger does not hold its ${end} answers"
}

# Compares the records of LEDGER, rows or answers, with what the accepted records call for, into
# CASE_DIR/LEDGER-verdict.json.
full_staging_compare() {
    local case_dir="$1"
    local ledger="$2"
    jq -nc --arg ledger "${ledger}" --slurpfile rows "${case_dir}/accepted-rows.ndjson" \
        --slurpfile lookups "${case_dir}/accepted-lookups.ndjson" \
        -f "${script_dir}/full-staging-expected.jq" >"${case_dir}/expected-${ledger}.ndjson" \
        || recovery_fail observation "the expected ${ledger} could not be derived"
    local status=0
    "${script_dir}/verify-ledger.sh" "${case_dir}/expected-${ledger}.ndjson" \
        "${case_dir}/${ledger}.ndjson" "${case_dir}/${ledger}-verdict.json" \
        >"${case_dir}/${ledger}-verdict.txt" 2>&1 || status=$?
    ((status <= 1)) || recovery_fail observation "the ${ledger} could not be compared"
}

# Judges the run into CASE_DIR/verdict.json and records each symptom as a finding.
full_staging_verify() {
    local case_dir="$1"
    full_staging_phase verdict
    failure_category=observation
    wait_for 'the rows the relay holds' 60 full_staging_read_rows "${case_dir}" \
        || recovery_fail observation 'the relay did not answer a read of its rows; see full-staging/rows.txt'
    full_staging_read_answers "${case_dir}"
    local kind
    for kind in rows lookups; do
        burst_load_accepted "full-staging-${kind}" "chaos_staging_${kind}" \
            "${case_dir}/accepted-${kind}.ndjson" \
            || recovery_fail observation "the accepted ${kind} could not be read"
    done
    full_staging_compare "${case_dir}" rows
    full_staging_compare "${case_dir}" answers
    jq -n --slurpfile rows "${case_dir}/rows-verdict.json" \
        --slurpfile answers "${case_dir}/answers-verdict.json" \
        -f "${script_dir}/verify-full-staging.jq" >"${case_dir}/verdict.json" \
        || recovery_fail observation 'could not judge the full-staging evidence'
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    local symptom
    while IFS= read -r symptom; do
        recovery_finding "${case_dir}" "${symptom}; see full-staging/verdict.json"
    done < <(jq -r '.symptoms[]
        | .name + (if .records then ": \(.records | length) records, \(.records[0]) first" else "" end)' \
        "${case_dir}/verdict.json")
    failure_category=product
}

run_full_staging() {
    local case_dir="${artifact_dir}/full-staging"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"
    full_staging_install "${case_dir}"

    full_staging_send_rows "${case_dir}" first
    full_staging_send_lookups "${case_dir}" first
    sleep "${full_staging_hold_seconds}"
    full_staging_observe "${case_dir}" first
    full_staging_send_rows "${case_dir}" update
    full_staging_send_lookups "${case_dir}" update
    full_staging_observe "${case_dir}" before-restart

    full_staging_restart "${case_dir}"

    full_staging_send_rows "${case_dir}" after
    full_staging_send_lookups "${case_dir}" after
    full_staging_observe "${case_dir}" after
    full_staging_verify "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/full-staging-progress.json"
}
