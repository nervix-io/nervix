#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# stopped-intake scenario: a domain STOP that arrives while an ingestor still computes the route of a
# payload it has read, and nothing else of the domain is in motion, judged by a strict verdict. The
# baseline path keeps its own traffic and exact ledger in its domain.
#
# The domain chaos_intake installs fixtures/stopped-intake.plexus: one Kafka source without
# acknowledgements, one relay and one emitter. The source commits what it reads at once, so nothing
# sends a record again once the ingestor holds it: a record the stop does not wait for is lost.
#
# The route's filter extracts a capture from a long repeated text, which takes tens of milliseconds
# for each record. A small payload first shows that records pass. Then one payload of
# stopped_intake_held_records records arrives. The ingestor decodes it at once, and computes the
# route of all its records together for many seconds before the first of them can leave. No other
# record moves meanwhile, which graceful-stop cannot offer: there the stop first waits for a slow
# destination, and an ingestor finishes its work in that time.
#
# STOP is requested once the public counters show that the ingestor took in the payload and sent
# none of its records. The stop has met them there when the domain no longer runs and the ingestor
# has still sent none; otherwise the run proves nothing and fails as an injection failure. An image
# that stops counting a payload once it is decoded finds nothing in motion, ends the domain's clock
# and loses every one of these records, although its answer says that every message in motion
# finished. An image that counts them waits until the relay holds them.
#
# The domain then starts again and delivers a last small payload, so a loss is not mistaken for a
# domain that no longer moves.
#
# The verdict is strict (verify-graceful-stop.sh over verify-strict-delivery.sh): every record
# delivered exactly once, no duplicate of any kind, no missing record, no increase of a
# negative-outcome counter, no error event, and a STOP answer that acknowledges the stop and reports
# no cut. A failing verdict names its symptoms in results/symptoms.json, which an expected failure
# (--expect-failure) matches.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"
# shellcheck source=events-observer.sh
source "${script_dir}/events-observer.sh"

stopped_intake_domain=chaos_intake
stopped_intake_input_topic=chaos_intake_input
stopped_intake_output_topic=chaos_intake_output
stopped_intake_group=chaos_intake
stopped_intake_ingestor=chaos_intake_source
stopped_intake_relay=chaos_intake_records
stopped_intake_emitter=chaos_intake_publisher
# The load's name in the manifest and the artifacts.
stopped_intake_load=stopped-intake
# The records of the payload before the stop, of the payload the stop meets, and of the payload after
# the domain started again. The second stays below the 1,024 rows that close an ingest group, so all
# of its records wait in one open group.
stopped_intake_first_records=8
stopped_intake_held_records=500
stopped_intake_last_records=8
# External bounds, in seconds.
stopped_intake_first_bound=120
stopped_intake_held_bound=60
stopped_intake_engaged_bound=60
stopped_intake_answer_bound=300
stopped_intake_settle_bound=180

stopped_intake_fail() {
    recovery_fail "$@"
}

stopped_intake_cli() {
    run_cli "${stopped_intake_domain}" "$1"
}

# Writes the fixture of payload NAME: COUNT records whose sequences run on from FIRST.
stopped_intake_fixture() {
    local name="$1"
    local first="$2"
    local count="$3"
    local fixture="${artifact_dir}/fixtures/stopped-intake-${name}.ndjson"
    jq -nc --arg run_id "${run_id}" --argjson first "${first}" --argjson count "${count}" \
        -f "${script_dir}/fixtures/generate-stopped-intake.jq" >"${fixture}"
    jq -e --argjson count "${count}" 'length == $count' "${fixture}" >/dev/null \
        || stopped_intake_fail controller "the ${name} payload was not generated completely"
}

# Produces payload NAME and requires the topic to take exactly it.
stopped_intake_produce() {
    burst_load_produce "${stopped_intake_load}" "${stopped_intake_input_topic}" \
        "${artifact_dir}/fixtures/stopped-intake-$1.ndjson"
}

# Records from every node's public metrics, into DIR and DIR/intake.json, how many records the
# ingestor took in and how many it sent to its relay. An absent series reads as null.
stopped_intake_record_intake() {
    local dir="$1"
    capture_all_metrics "${dir}" || return 1
    local labels=("domain=\"${stopped_intake_domain}\"" "target=\"${stopped_intake_ingestor}\"" 'target_kind="INGESTOR"')
    local received sent
    received="$(metric_series_total "${dir}" nervix_messages_total 'direction="received"' "${labels[@]}")" || return 1
    sent="$(metric_series_total "${dir}" nervix_messages_total 'direction="sent"' \
        "relay=\"${stopped_intake_relay}\"" "${labels[@]}")" || return 1
    jq -n --argjson at_ms "$(epoch_ms)" --arg received "${received}" --arg sent "${sent}" '
        def total: if . == "absent" then null else tonumber end;
        {at_ms: $at_ms, received: ($received | total), sent: ($sent | total)}' >"${dir}/intake.json"
}

# True once the first payload is delivered and its position confirmed, and the counters show its
# records alone. Writes CASE_DIR/first-delivered.json.
stopped_intake_first_delivered() {
    local case_dir="$1"
    local output_end committed
    output_end="$(topic_end_offset "${stopped_intake_output_topic}")" || return 1
    committed="$(burst_load_committed "${stopped_intake_group}" "${stopped_intake_input_topic}")" || return 1
    stopped_intake_record_intake "${case_dir}/first-delivered" || return 1
    jq --argjson records "${stopped_intake_first_records}" --argjson output_end "${output_end}" \
        --argjson committed "${committed}" \
        '. + {output_end: $output_end, committed: $committed,
              delivered: ($output_end == $records and $committed == 1
                          and .received == $records and .sent == $records)}' \
        "${case_dir}/first-delivered/intake.json" >"${case_dir}/first-delivered.json"
    jq -e '.delivered' "${case_dir}/first-delivered.json" >/dev/null
}

# True once the ingestor took in every record of the payload the stop is to meet. Writes
# CASE_DIR/in-hand.json, which also says whether the ingestor still holds all of them.
stopped_intake_taken_in() {
    local case_dir="$1"
    stopped_intake_record_intake "${case_dir}/in-hand" || return 1
    jq --argjson first "${stopped_intake_first_records}" --argjson held "${stopped_intake_held_records}" \
        '. + {taken_in: (.received == $first + $held), in_hand: (.received == $first + $held and .sent == $first)}' \
        "${case_dir}/in-hand/intake.json" >"${case_dir}/in-hand.json"
    jq -c '.' "${case_dir}/in-hand.json" >>"${case_dir}/in-hand.ndjson"
    jq -e '.taken_in' "${case_dir}/in-hand.json" >/dev/null
}

# Requests the STOP in the background. Its answer, exit status and the moment it answered go to
# CASE_DIR, so the foreground can look at the domain while the stop waits.
stopped_intake_request() {
    local case_dir="$1"
    stopped_intake_requested_ms="$(epoch_ms)"
    (
        local compose_call_timeout="${stopped_intake_answer_bound}"
        local status=0
        stopped_intake_cli 'STOP;' >"${case_dir}/stop-answer.txt" 2>&1 || status=$?
        epoch_ms >"${case_dir}/stop.answered-ms"
        printf '%s\n' "${status}" >"${case_dir}/stop.exit"
    ) &
    stopped_intake_stop_pid=$!
}

# True once the domain no longer runs, which it shows as stopping while the stop waits and as stopped
# afterwards. Keeps the last description in CASE_DIR/describe-domain.txt.
stopped_intake_engaged() {
    local case_dir="$1"
    stopped_intake_cli 'DESCRIBE DOMAIN;' >"${case_dir}/describe-domain.txt" 2>&1 || return 1
    grep -Eq '^[[:space:]]*status: (stopping|stopped)' "${case_dir}/describe-domain.txt"
}

# True when the ingestor still holds every record of the payload. It is read after the domain stopped
# running, so the stop found the records in the ingestor's hands. Writes CASE_DIR/met.json.
stopped_intake_stop_met_records() {
    local case_dir="$1"
    stopped_intake_record_intake "${case_dir}/met" \
        || stopped_intake_fail controller 'the metrics after the stop began could not be read'
    local status
    status="$(awk '$1 == "status:" { print $2; exit }' "${case_dir}/describe-domain.txt")"
    jq --argjson first "${stopped_intake_first_records}" --argjson held "${stopped_intake_held_records}" \
        --arg status "${status}" \
        '. + {domain_status: $status, met: (.received == $first + $held and .sent == $first)}' \
        "${case_dir}/met/intake.json" >"${case_dir}/met.json"
    jq -e '.met' "${case_dir}/met.json" >/dev/null
}

# True once the source confirmed every position it read and the output has not moved for three
# observations in a row, five seconds apart. Appends every observation to CASE_DIR/settle.ndjson.
stopped_intake_settled_ends=()
stopped_intake_settled() {
    local case_dir="$1"
    local input_end_offset committed output_end
    input_end_offset="$(topic_end_offset "${stopped_intake_input_topic}")" || return 1
    committed="$(burst_load_committed "${stopped_intake_group}" "${stopped_intake_input_topic}")" || return 1
    output_end="$(topic_end_offset "${stopped_intake_output_topic}")" || return 1
    stopped_intake_settled_ends+=("${output_end}")
    jq -nc --argjson at_ms "$(epoch_ms)" --argjson input_end "${input_end_offset}" \
        --argjson committed "${committed}" --argjson output_end "${output_end}" \
        '{at_ms: $at_ms, input_end: $input_end, committed: $committed, output_end: $output_end}' \
        >>"${case_dir}/settle.ndjson"
    local count="${#stopped_intake_settled_ends[@]}"
    if ((committed != input_end_offset || count < 3)); then
        sleep 4
        return 1
    fi
    if [[ "${stopped_intake_settled_ends[$((count - 1))]}" != "${stopped_intake_settled_ends[$((count - 2))]}" \
        || "${stopped_intake_settled_ends[$((count - 2))]}" != "${stopped_intake_settled_ends[$((count - 3))]}" ]]; then
        sleep 4
        return 1
    fi
}

# Reads the negative-outcome counters from every node's public metrics into CASE_DIR, as WHEN.
stopped_intake_counters() {
    local case_dir="$1"
    local when="$2"
    capture_all_metrics "${case_dir}/metrics-${when}" \
        || stopped_intake_fail controller "the metrics ${when} the run could not be read"
    "${script_dir}/negative-outcomes.sh" snapshot --domain "${stopped_intake_domain}" \
        --ingestor "${stopped_intake_ingestor}" --emitter "${stopped_intake_emitter}" \
        --output "${case_dir}/negative-outcomes-${when}.json" "${case_dir}/metrics-${when}"/metrics-*.txt \
        || stopped_intake_fail controller "the negative-outcome counters ${when} the run could not be read"
}

# Judges the scenario and records every symptom as a recovery finding.
stopped_intake_verify() {
    local case_dir="$1"
    phase 'stopped intake: verdict'
    local accepted="${artifact_dir}/traffic/${stopped_intake_load}-accepted.ndjson"
    local observed="${artifact_dir}/traffic/${stopped_intake_output_topic}.ndjson"
    burst_load_accepted "${stopped_intake_load}" "${stopped_intake_input_topic}" "${accepted}" \
        || stopped_intake_fail controller 'the accepted-input ledger could not be read'
    local output_end
    output_end="$(topic_end_offset "${stopped_intake_output_topic}")" \
        || stopped_intake_fail controller 'the stopped-intake output boundary could not be read'
    if ((output_end > 0)); then
        kcat -q -b broker:9092 -C -t "${stopped_intake_output_topic}" -p 0 -o beginning -c "${output_end}" \
            >"${observed}" 2>"${artifact_dir}/traffic/${stopped_intake_output_topic}.stderr" \
            || stopped_intake_fail controller 'the stopped-intake output could not be read'
    else
        : >"${observed}"
    fi
    [[ "$(wc -l <"${observed}")" -eq "${output_end}" ]] \
        || stopped_intake_fail controller "the stopped-intake output ledger does not hold its ${output_end} records"
    local transcripts=()
    local host
    for host in "${node_hosts[@]}"; do
        transcripts+=(--events "${case_dir}/events-${host}.log")
    done
    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${observed}" --source "intake=${accepted}" \
        --negative-outcomes "${case_dir}/negative-outcomes-before.json" "${case_dir}/negative-outcomes-after.json" \
        --events-window "${case_dir}/events-window.json" "${transcripts[@]}" \
        --result "${case_dir}/delivery.json" >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || stopped_intake_fail observation "the strict delivery evidence cannot be judged; see stopped-intake/delivery.txt"
    status=0
    "${script_dir}/verify-graceful-stop.sh" --delivery "${case_dir}/delivery.json" \
        --stop-answer "${case_dir}/stop-answer.txt" --stop-exit "$(<"${case_dir}/stop.exit")" \
        --domain "${stopped_intake_domain}" --entity "${stopped_intake_ingestor}" \
        --entity "${stopped_intake_relay}" --entity "${stopped_intake_emitter}" \
        --stop-timing "${case_dir}/stop-timing.json" \
        --result "${case_dir}/verdict.json" >"${case_dir}/verdict.txt" 2>&1 || status=$?
    ((status <= 1)) || stopped_intake_fail controller "the stopped-intake verdict cannot be judged; see stopped-intake/verdict.txt"
    jq --arg scenario "${scenario}" '{scenario: $scenario, verdict_file: "stopped-intake/verdict.json",
            verdict: .verdict, symptoms: .symptoms}' "${case_dir}/verdict.json" \
        >"${artifact_dir}/results/symptoms.json"
    local finding
    while IFS= read -r finding; do
        recovery_finding "${case_dir}" "${finding}"
    done < <(jq -r '.symptoms[] | "\(.name): " + ({sources, count, entities, exit_code} | with_entries(select(.value != null)) | tojson)' \
        "${case_dir}/verdict.json")
    if ((status == 0)) && [[ "${stopped_intake_settled_within_bound}" != true ]]; then
        stopped_intake_fail observation "the source did not settle within ${stopped_intake_settle_bound}s after START; see stopped-intake/settle.ndjson"
    fi
}

run_stopped_intake() {
    local case_dir="${artifact_dir}/stopped-intake"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"
    stopped_intake_settled_within_bound=false

    failure_category=controller
    phase 'stopped intake: error-event observers'
    events_observer_prepare "${case_dir}" \
        || stopped_intake_fail controller 'the error-event observers'"'"' quiet domain could not be created; see stopped-intake/observer-*.txt'
    events_observer_start "${case_dir}" \
        || stopped_intake_fail controller 'the error-event observers did not attach'
    stopped_intake_fixture first 0 "${stopped_intake_first_records}"
    stopped_intake_fixture held "${stopped_intake_first_records}" "${stopped_intake_held_records}"
    stopped_intake_fixture last "$((stopped_intake_first_records + stopped_intake_held_records))" \
        "${stopped_intake_last_records}"

    failure_category=product
    phase 'stopped intake: graph installation'
    cli_command "CREATE UNPACED DOMAIN ${stopped_intake_domain};" >"${case_dir}/create-domain.txt" 2>&1 \
        || stopped_intake_fail product "the domain ${stopped_intake_domain} could not be created"
    stopped_intake_cli "$(<"${script_dir}/fixtures/stopped-intake.plexus")" >"${case_dir}/configure-plexus.txt" 2>&1 \
        || stopped_intake_fail product 'the stopped-intake graph could not be installed; see stopped-intake/configure-plexus.txt'
    cp "${script_dir}/fixtures/stopped-intake.plexus" "${artifact_dir}/fixtures/stopped-intake.plexus"

    phase 'stopped intake: counters before START'
    failure_category=controller
    stopped_intake_counters "${case_dir}" before

    phase 'stopped intake: START and a first small payload'
    failure_category=product
    local started_ms
    started_ms="$(epoch_ms)"
    stopped_intake_cli 'START;' >"${case_dir}/start.txt" 2>&1 \
        || stopped_intake_fail product "START of ${stopped_intake_domain} was not acknowledged; see stopped-intake/start.txt"
    failure_category=controller
    stopped_intake_produce first \
        || stopped_intake_fail controller 'the first payload was not produced at once'
    failure_category=product
    wait_for 'the first payload delivered and confirmed' "${stopped_intake_first_bound}" \
        stopped_intake_first_delivered "${case_dir}" \
        || stopped_intake_fail product 'the first payload was not delivered; see stopped-intake/first-delivered.json'

    phase 'stopped intake: a payload in the ingestor'"'"'s hands'
    # The payload is produced in the background, because its producer's own offset checks take
    # seconds in which the ingestor already computes.
    failure_category=injection
    local held_ms held_pid
    held_ms="$(epoch_ms)"
    stopped_intake_produce held &
    held_pid=$!
    wait_for 'the ingestor took in the payload' "${stopped_intake_held_bound}" \
        stopped_intake_taken_in "${case_dir}" \
        || stopped_intake_fail injection 'the ingestor did not take in the payload; see stopped-intake/in-hand.ndjson'
    jq -e '.in_hand' "${case_dir}/in-hand.json" >/dev/null \
        || stopped_intake_fail injection 'the ingestor sent records of the payload before the stop was requested, so its route was too cheap; see stopped-intake/in-hand.json'

    phase 'stopped intake: STOP while the ingestor holds the payload'
    failure_category=product
    stopped_intake_request "${case_dir}"
    wait_for 'the domain no longer runs' "${stopped_intake_engaged_bound}" \
        stopped_intake_engaged "${case_dir}" \
        || stopped_intake_fail product 'the domain kept running after STOP; see stopped-intake/describe-domain.txt'
    failure_category=injection
    stopped_intake_stop_met_records "${case_dir}" \
        || stopped_intake_fail injection 'the ingestor sent records of the payload before the stop was seen, so the stop met none of them for certain; see stopped-intake/met.json'
    failure_category=controller
    wait "${held_pid}" \
        || stopped_intake_fail controller 'the payload the stop meets was not produced at once'
    failure_category=product
    wait "${stopped_intake_stop_pid}" || true
    [[ -s "${case_dir}/stop.exit" && -s "${case_dir}/stop.answered-ms" ]] \
        || stopped_intake_fail controller 'the STOP request recorded no outcome'
    local answered_ms
    answered_ms="$(<"${case_dir}/stop.answered-ms")"
    jq -n --argjson started "${started_ms}" --argjson held "${held_ms}" \
        --argjson requested "${stopped_intake_requested_ms}" --argjson answered "${answered_ms}" \
        --argjson exit_code "$(<"${case_dir}/stop.exit")" \
        --slurpfile in_hand "${case_dir}/in-hand.json" --slurpfile met "${case_dir}/met.json" \
        '{start_ms: $started, payload_ms: $held, in_hand_ms: $in_hand[0].at_ms, requested_ms: $requested,
          met_ms: $met[0].at_ms, answered_ms: $answered, exit_code: $exit_code,
          duration_ms: ($answered - $requested),
          held_after_request_ms: ($met[0].at_ms - $requested)}' >"${case_dir}/stop-timing.json"
    printf 'STOP answered in %sms with exit %s: %s\n' "$((answered_ms - stopped_intake_requested_ms))" \
        "$(<"${case_dir}/stop.exit")" "$(tr '\n' ' ' <"${case_dir}/stop-answer.txt")"

    phase 'stopped intake: START after the stop and a last small payload'
    stopped_intake_cli 'START;' >"${case_dir}/start-after-stop.txt" 2>&1 \
        || recovery_finding "${case_dir}" "START after the stop was not acknowledged; see stopped-intake/start-after-stop.txt"
    failure_category=controller
    stopped_intake_produce last \
        || stopped_intake_fail controller 'the last payload was not produced at once'

    phase 'stopped intake: the ledger settles'
    failure_category=product
    stopped_intake_settled_ends=()
    if wait_for 'the source confirmed and the output settled' "${stopped_intake_settle_bound}" \
        stopped_intake_settled "${case_dir}"; then
        stopped_intake_settled_within_bound=true
    fi

    failure_category=controller
    stopped_intake_counters "${case_dir}" after
    events_observer_collect "${case_dir}" \
        || stopped_intake_fail controller 'the error-event observers'"'"' transcripts could not be read'
    check_support_containers

    failure_category=product
    stopped_intake_verify "${case_dir}"
    recovery_final_boundary
    jq -n --arg domain "${stopped_intake_domain}" \
        --argjson first "${stopped_intake_first_records}" --argjson held "${stopped_intake_held_records}" \
        --argjson last "${stopped_intake_last_records}" \
        --argjson settled "${stopped_intake_settled_within_bound}" \
        --slurpfile in_hand "${case_dir}/in-hand.json" --slurpfile met "${case_dir}/met.json" \
        --slurpfile timing "${case_dir}/stop-timing.json" --slurpfile verdict "${case_dir}/verdict.json" \
        '{domain: $domain, records: {first: $first, held: $held, last: $last},
          in_hand: $in_hand[0], met: $met[0],
          stop: ($timing[0] + {answer: $verdict[0].stop.answer}),
          settled: $settled, verdict: $verdict[0].verdict, symptoms: $verdict[0].symptoms,
          evidence: {verdict: "stopped-intake/verdict.json", delivery: "stopped-intake/delivery.json",
                     symptoms: "results/symptoms.json"}}' \
        >"${artifact_dir}/results/stopped-intake-progress.json"
}
