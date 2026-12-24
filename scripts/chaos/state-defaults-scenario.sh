#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# state-defaults scenario: two junctions that join a profile from materialized state to every reading
# while no profile has arrived, so every reading takes the DEFAULT each junction declares. The
# baseline path keeps its own traffic and exact ledger in its domain.
#
# The domain chaos_defaults installs fixtures/state-defaults.plexus. An acknowledged Kafka source, in
# MODE ACK PARALLEL, and one without acknowledgements, in MODE NO ACK, each read their own topic into
# one relay on three branches. Both junctions read that relay and the materialized state of a relay
# that no record ever reaches. The DEFAULT of one writes a whole number into a U8 field and a fraction
# into an F32 field. The DEFAULT of the other reads text that is no number with TRY_PARSE into an
# optional I64 field, which is null. Each default has a junction of its own, because an image that
# refuses a batch reports only the first field it could not fill. Each source receives one burst
# load, a backlog produced before START and read at once, so the defaults fill whole batches.
#
# An image that takes a default's type from the default alone, and not from the field it fills,
# accepts this graph and then refuses every batch that needs either default. The source without
# acknowledgements loses its readings, and the acknowledged source sends its own again without end.
#
# The verdict is strict (verify-strict-delivery.sh) over the two results each accepted reading makes
# (state-defaults-expected.jq): each result exactly once with its default's values, no duplicate of
# any kind, no missing, changed or other record, no increase of a negative-outcome counter and no
# error event. A failing verdict names its symptoms in results/symptoms.json, which an expected
# failure (--expect-failure) matches.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"
# shellcheck source=events-observer.sh
source "${script_dir}/events-observer.sh"

state_defaults_domain=chaos_defaults
state_defaults_sources=(acked unacked)
# The records of each source's backlog, a third of them on each branch.
state_defaults_records=48
# How long both sources may take to confirm their backlogs and the output to settle, in seconds.
state_defaults_settle_bound=180

# Produces each source's backlog with the baseline's generator, whose event ids the source's name
# keeps apart.
state_defaults_produce() {
    local source fixture
    for source in "${state_defaults_sources[@]}"; do
        fixture="${artifact_dir}/fixtures/state-defaults-${source}.ndjson"
        jq -nc --arg run_id "${run_id}-${source}" --argjson count "${state_defaults_records}" \
            -f "${fixture_generator}" >"${fixture}"
        burst_load_produce "state-defaults-${source}" "chaos_defaults_${source}_input" "${fixture}" \
            || recovery_fail controller "the ${source} backlog was not produced at once"
    done
}

# Reads the negative-outcome counters of both sources and the emitter from every node's public
# metrics into CASE_DIR, as WHEN.
state_defaults_counters() {
    local case_dir="$1"
    local when="$2"
    capture_all_metrics "${case_dir}/metrics-${when}" \
        || recovery_fail controller "the metrics ${when} the run could not be read"
    "${script_dir}/negative-outcomes.sh" snapshot --domain "${state_defaults_domain}" \
        --ingestor chaos_defaults_acked --ingestor chaos_defaults_unacked \
        --emitter chaos_defaults_output \
        --output "${case_dir}/negative-outcomes-${when}.json" "${case_dir}/metrics-${when}"/metrics-*.txt \
        || recovery_fail controller "the negative-outcome counters ${when} the run could not be read"
}

# True once, for three observations in a row at least five seconds apart, both sources had confirmed
# their whole backlog and the output had not moved. Appends every observation to
# CASE_DIR/settle.ndjson.
state_defaults_settled() {
    local case_dir="$1"
    local acked unacked output
    acked="$(burst_load_committed chaos_defaults_acked chaos_defaults_acked_input)" || return 1
    unacked="$(burst_load_committed chaos_defaults_unacked chaos_defaults_unacked_input)" || return 1
    output="$(topic_end_offset chaos_defaults_output)" || return 1
    jq -nc --argjson at_ms "$(epoch_ms)" --argjson acked "${acked}" --argjson unacked "${unacked}" \
        --argjson output "${output}" --argjson backlog "${state_defaults_records}" \
        '{at_ms: $at_ms, backlog: $backlog, acked_committed: $acked, unacked_committed: $unacked,
          output_end: $output}' >>"${case_dir}/settle.ndjson"
    if jq -es '.[-3:]
        | length == 3 and (map(.output_end) | unique | length) == 1
          and all(.acked_committed == .backlog and .unacked_committed == .backlog)
        ' "${case_dir}/settle.ndjson" >/dev/null; then
        return 0
    fi
    sleep 4
    return 1
}

# Judges the output against the results the accepted readings make, and records every symptom as a
# recovery finding.
state_defaults_verify() {
    local case_dir="$1"
    phase 'state defaults: verdict'
    local evidence=()
    local source
    for source in "${state_defaults_sources[@]}"; do
        burst_load_accepted "state-defaults-${source}" "chaos_defaults_${source}_input" \
            "${case_dir}/accepted-${source}.ndjson" \
            || recovery_fail controller "the accepted-input ledger of the ${source} source could not be read"
        jq -c -f "${script_dir}/state-defaults-expected.jq" "${case_dir}/accepted-${source}.ndjson" \
            >"${case_dir}/expected-${source}.ndjson"
        evidence+=(--source "${source}=${case_dir}/expected-${source}.ndjson")
    done
    local host
    for host in "${node_hosts[@]}"; do
        evidence+=(--events "${case_dir}/events-${host}.log")
    done
    local end
    end="$(topic_end_offset chaos_defaults_output)" \
        || recovery_fail controller 'the output boundary could not be read'
    if ((end > 0)); then
        kcat -q -b broker:9092 -C -t chaos_defaults_output -p 0 -o beginning -c "${end}" \
            >"${case_dir}/observed.ndjson" 2>"${case_dir}/observed.stderr" \
            || recovery_fail controller 'the output could not be read'
    else
        : >"${case_dir}/observed.ndjson"
    fi
    [[ "$(wc -l <"${case_dir}/observed.ndjson")" -eq "${end}" ]] \
        || recovery_fail controller "the output ledger does not hold its ${end} records"
    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${case_dir}/observed.ndjson" \
        --negative-outcomes "${case_dir}/negative-outcomes-before.json" "${case_dir}/negative-outcomes-after.json" \
        --events-window "${case_dir}/events-window.json" "${evidence[@]}" \
        --result "${case_dir}/verdict.json" >"${case_dir}/verdict.txt" 2>&1 || status=$?
    ((status <= 1)) \
        || recovery_fail observation 'the strict delivery evidence cannot be judged; see state-defaults/verdict.txt'
    jq --arg scenario "${scenario}" \
        '{scenario: $scenario, verdict_file: "state-defaults/verdict.json", verdict, symptoms}' \
        "${case_dir}/verdict.json" >"${artifact_dir}/results/symptoms.json"
    local finding
    while IFS= read -r finding; do
        recovery_finding "${case_dir}" "${finding}; see state-defaults/verdict.json"
    done < <(jq -r '.symptoms[]
        | "\(.name): " + ({sources, count} | with_entries(select(.value != null)) | tojson)' \
        "${case_dir}/verdict.json")
    if ((status == 0)) && [[ "${state_defaults_settled_within_bound}" != true ]]; then
        recovery_fail observation "the sources did not settle within ${state_defaults_settle_bound}s after START; see state-defaults/settle.ndjson"
    fi
}

run_state_defaults() {
    local case_dir="${artifact_dir}/state-defaults"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"
    state_defaults_settled_within_bound=false

    failure_category=controller
    phase 'state defaults: error-event observers'
    events_observer_prepare "${case_dir}" \
        || recovery_fail controller 'the error-event observers'"'"' quiet domain could not be created; see state-defaults/observer-*.txt'
    events_observer_start "${case_dir}" \
        || recovery_fail controller 'the error-event observers did not attach'

    failure_category=product
    phase 'state defaults: graph installation'
    cli_command "CREATE UNPACED DOMAIN ${state_defaults_domain};" >"${case_dir}/create-domain.txt" 2>&1 \
        || recovery_fail product "the domain ${state_defaults_domain} could not be created"
    cp "${script_dir}/fixtures/state-defaults.plexus" "${artifact_dir}/fixtures/state-defaults.plexus"
    run_cli "${state_defaults_domain}" "$(<"${artifact_dir}/fixtures/state-defaults.plexus")" \
        >"${case_dir}/configure-plexus.txt" 2>&1 \
        || recovery_fail product 'the state-defaults graph could not be installed; see state-defaults/configure-plexus.txt'

    failure_category=controller
    phase 'state defaults: burst backlog of both sources'
    state_defaults_counters "${case_dir}" before
    state_defaults_produce

    failure_category=product
    phase 'state defaults: START with the backlog waiting'
    run_cli "${state_defaults_domain}" 'START;' >"${case_dir}/start.txt" 2>&1 \
        || recovery_fail product "START of ${state_defaults_domain} was not acknowledged; see state-defaults/start.txt"
    if wait_for 'both sources confirmed and the output settled' "${state_defaults_settle_bound}" \
        state_defaults_settled "${case_dir}"; then
        state_defaults_settled_within_bound=true
    fi

    failure_category=controller
    state_defaults_counters "${case_dir}" after
    events_observer_collect "${case_dir}" \
        || recovery_fail controller 'the error-event observers'"'"' transcripts could not be read'
    check_support_containers

    failure_category=product
    state_defaults_verify "${case_dir}"
    recovery_final_boundary
    jq --arg domain "${state_defaults_domain}" --argjson records "${state_defaults_records}" \
        --argjson settled "${state_defaults_settled_within_bound}" \
        '. + {domain: $domain, records_per_source: $records, settled: $settled}' \
        "${artifact_dir}/results/symptoms.json" >"${artifact_dir}/results/state-defaults-progress.json"
}
