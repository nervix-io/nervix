#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# stopped-poll scenario: a domain STOP that arrives while an ingestor still reads the answer to a
# poll, and nothing else of the domain is in motion, judged by a strict verdict. The baseline path
# keeps its own traffic and exact ledger in its domain.
#
# The domain chaos_poll installs fixtures/stopped-poll.plexus: one Prometheus query that an ingestor
# without acknowledgements polls every second, one relay and one emitter. Its server,
# prometheus-answers.py, gives each answer to one poll and never again, so a sample the ingestor took
# in is lost unless the stop waits for it.
#
# An ingestor learns of a stop once it has finished the step it is in. The Prometheus connector
# decodes a whole answer in one step of the ingestor's own task, so an answer that takes seconds to
# decode keeps the ingestor from noticing a stop for as long. That is what stopped_poll_crowd_* make:
# an answer of about 100 MB whose first sample writes 100,000 labels 80 times over. A connector that
# decodes on the node's executor instead leaves the ingestor free to notice the stop, and the scenario
# then needs another way to keep it busy.
#
# A small answer first shows that samples pass. Then the server sends the large one. STOP is requested
# as soon as its last byte has left. The stop has met the read when the domain no longer runs and the
# public counters show that the ingestor has still not taken the answer in; otherwise the run proves
# nothing and fails as an injection failure. An image whose stop does not wait for the read finds
# nothing in motion, ends the domain's clock and loses every sample of the answer, although its STOP
# says that every message in motion finished. An image whose stop waits delivers them all.
#
# The domain then starts again and delivers a last small answer, so a loss is not mistaken for a
# domain that no longer moves.
#
# The verdict is strict (verify-graceful-stop.sh over verify-strict-delivery.sh): every sample the
# server gave out delivered exactly once, no duplicate of any kind, no missing sample, no increase of
# a negative-outcome counter, no error event, and a STOP answer that acknowledges the stop and reports
# no cut. A failing verdict names its symptoms in results/symptoms.json, which an expected failure
# (--expect-failure) matches.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=events-observer.sh
source "${script_dir}/events-observer.sh"

stopped_poll_domain=chaos_poll
stopped_poll_output_topic=chaos_poll_output
stopped_poll_ingestor=chaos_poll_source
stopped_poll_relay=chaos_poll_records
stopped_poll_emitter=chaos_poll_publisher
# The directory the server reads its answers from.
stopped_poll_answers="${CHAOS_ANSWERS_DIR:?the controller names the answers directory}"
# The answers in the order the server gives them out: before the stop, for the stop to meet, and
# after the domain started again. A name starts with its place, which is the order of the files.
stopped_poll_first=1-first
stopped_poll_held=2-held
stopped_poll_last=3-last
# The samples of each answer. The connector lets the ingestor look at a stop once in a while as it
# goes through the samples, and may then give the answer up, which loses nothing it took in. Eight are
# far too few for that.
stopped_poll_samples=8
# The labels the first sample of the held answer carries, and how many times over it writes them.
stopped_poll_crowd_labels=100000
stopped_poll_crowd_passes=80
# External bounds, in seconds.
stopped_poll_server_bound=60
stopped_poll_first_bound=120
stopped_poll_answered_bound=60
stopped_poll_engaged_bound=60
stopped_poll_answer_bound=300
stopped_poll_settle_bound=180

stopped_poll_fail() {
    recovery_fail "$@"
}

stopped_poll_cli() {
    run_cli "${stopped_poll_domain}" "$1"
}

# Hands answer NAME to the server: samples whose sequences run on from FIRST, the first of them with
# CROWD_PASSES passes over the crowd's labels. The rename makes the whole file appear at once.
stopped_poll_offer() {
    local name="$1"
    local first="$2"
    local crowd_passes="$3"
    local answer="${stopped_poll_answers}/${name}.json"
    jq -nc --arg run_id "${run_id}" --argjson first "${first}" --argjson count "${stopped_poll_samples}" \
        --argjson crowd_labels "${stopped_poll_crowd_labels}" --argjson crowd_passes "${crowd_passes}" \
        -f "${script_dir}/fixtures/generate-stopped-poll.jq" >"${answer}.next"
    jq -e --argjson count "${stopped_poll_samples}" '.samples | length == $count' "${answer}.next" >/dev/null \
        || stopped_poll_fail controller "the answer ${name} was not generated completely"
    mv "${answer}.next" "${answer}"
}

# Reads the server's ledger from its log into CASE_DIR/answers.ndjson.
stopped_poll_read_ledger() {
    local case_dir="$1"
    run_bounded 30 docker logs "${stopped_poll_server_id}" >"${case_dir}/answers.ndjson.next" 2>/dev/null \
        || return 1
    mv "${case_dir}/answers.ndjson.next" "${case_dir}/answers.ndjson"
}

# True once the server's ledger holds a line of KIND, about the answer NAME when it is given.
stopped_poll_ledger_holds() {
    local case_dir="$1"
    local kind="$2"
    local name="${3:-}"
    stopped_poll_read_ledger "${case_dir}" || return 1
    jq -e -s --arg kind "${kind}" --arg name "${name}" \
        'any(.[]; .kind == $kind and ($name == "" or .name == $name))' "${case_dir}/answers.ndjson" >/dev/null
}

# Waits for at most BOUND seconds until the command that follows holds. The ingestor is busy with the
# held answer for seconds only, so this looks again at once, where wait_for would sleep for a second.
stopped_poll_at_once() {
    local bound="$1"
    shift
    local deadline=$((SECONDS + bound))
    until "$@"; do
        ((SECONDS < deadline && SECONDS < overall_deadline)) || return 1
        sleep 0.05
    done
}

# Records from every node's public metrics, into DIR and DIR/intake.json, how many payloads the
# ingestor took in, one for each sample. An absent series reads as null.
stopped_poll_record_intake() {
    local dir="$1"
    capture_all_metrics "${dir}" || return 1
    local taken
    taken="$(metric_series_total "${dir}" nervix_ingestor_read_payloads_total \
        "domain=\"${stopped_poll_domain}\"" "ingestor=\"${stopped_poll_ingestor}\"")" || return 1
    jq -n --argjson at_ms "$(epoch_ms)" --arg taken "${taken}" \
        '{at_ms: $at_ms, taken_in: (if $taken == "absent" then null else ($taken | tonumber) end)}' \
        >"${dir}/intake.json"
}

# True once the first answer is delivered and the counters show its samples alone. Writes
# CASE_DIR/first-delivered.json.
stopped_poll_first_delivered() {
    local case_dir="$1"
    local output_end
    output_end="$(topic_end_offset "${stopped_poll_output_topic}")" || return 1
    stopped_poll_record_intake "${case_dir}/first-delivered" || return 1
    jq --argjson samples "${stopped_poll_samples}" --argjson output_end "${output_end}" \
        '. + {output_end: $output_end, delivered: (.taken_in == $samples and $output_end == $samples)}' \
        "${case_dir}/first-delivered/intake.json" >"${case_dir}/first-delivered.json"
    jq -e '.delivered' "${case_dir}/first-delivered.json" >/dev/null
}

# Requests the STOP in the background. Its answer, exit status and the moment it answered go to
# CASE_DIR, so the foreground can look at the domain while the stop waits.
stopped_poll_request() {
    local case_dir="$1"
    stopped_poll_requested_ms="$(epoch_ms)"
    (
        local compose_call_timeout="${stopped_poll_answer_bound}"
        local status=0
        stopped_poll_cli 'STOP;' >"${case_dir}/stop-answer.txt" 2>&1 || status=$?
        epoch_ms >"${case_dir}/stop.answered-ms"
        printf '%s\n' "${status}" >"${case_dir}/stop.exit"
    ) &
    stopped_poll_stop_pid=$!
}

# True once the domain no longer runs, which it shows as stopping while the stop waits and as stopped
# afterwards. Keeps the last description in CASE_DIR/describe-domain.txt.
stopped_poll_engaged() {
    local case_dir="$1"
    stopped_poll_cli 'DESCRIBE DOMAIN;' >"${case_dir}/describe-domain.txt" 2>&1 || return 1
    grep -Eq '^[[:space:]]*status: (stopping|stopped)' "${case_dir}/describe-domain.txt"
}

# True when the ingestor has still not taken in the held answer. It is read after the domain stopped
# running, so the stop found the ingestor in the read of that answer. Writes CASE_DIR/met.json.
stopped_poll_stop_met_read() {
    local case_dir="$1"
    stopped_poll_record_intake "${case_dir}/met" \
        || stopped_poll_fail controller 'the metrics after the stop began could not be read'
    local status
    status="$(awk '$1 == "status:" { print $2; exit }' "${case_dir}/describe-domain.txt")"
    jq --argjson samples "${stopped_poll_samples}" --arg status "${status}" \
        '. + {domain_status: $status, met: (.taken_in == $samples)}' \
        "${case_dir}/met/intake.json" >"${case_dir}/met.json"
    jq -e '.met' "${case_dir}/met.json" >/dev/null
}

# True when the ingestor took in the held answer after all. An ingestor may instead give up a read that
# a stop interrupts. The samples are then no input it took in, and their absence proves nothing. Writes
# CASE_DIR/taken-in.json.
stopped_poll_took_in_held() {
    local case_dir="$1"
    stopped_poll_record_intake "${case_dir}/taken-in" \
        || stopped_poll_fail controller 'the metrics after the stop could not be read'
    jq --argjson samples "$((2 * stopped_poll_samples))" '. + {held_taken_in: (.taken_in == $samples)}' \
        "${case_dir}/taken-in/intake.json" >"${case_dir}/taken-in.json"
    jq -e '.held_taken_in' "${case_dir}/taken-in.json" >/dev/null
}

# True once the output has grown past BEFORE by the last answer's samples and has not moved for three
# observations in a row, five seconds apart. Appends every observation to CASE_DIR/settle.ndjson.
stopped_poll_settled_ends=()
stopped_poll_settled() {
    local case_dir="$1"
    local before="$2"
    local output_end
    output_end="$(topic_end_offset "${stopped_poll_output_topic}")" || return 1
    stopped_poll_settled_ends+=("${output_end}")
    jq -nc --argjson at_ms "$(epoch_ms)" --argjson output_end "${output_end}" \
        '{at_ms: $at_ms, output_end: $output_end}' >>"${case_dir}/settle.ndjson"
    local count="${#stopped_poll_settled_ends[@]}"
    if ((count < 3 || output_end < before + stopped_poll_samples)) \
        || [[ "${stopped_poll_settled_ends[$((count - 2))]}" != "${output_end}" \
            || "${stopped_poll_settled_ends[$((count - 3))]}" != "${output_end}" ]]; then
        sleep 4
        return 1
    fi
}

# Reads the negative-outcome counters from every node's public metrics into CASE_DIR, as WHEN.
stopped_poll_counters() {
    local case_dir="$1"
    local when="$2"
    capture_all_metrics "${case_dir}/metrics-${when}" \
        || stopped_poll_fail controller "the metrics ${when} the run could not be read"
    "${script_dir}/negative-outcomes.sh" snapshot --domain "${stopped_poll_domain}" \
        --ingestor "${stopped_poll_ingestor}" --emitter "${stopped_poll_emitter}" \
        --output "${case_dir}/negative-outcomes-${when}.json" "${case_dir}/metrics-${when}"/metrics-*.txt \
        || stopped_poll_fail controller "the negative-outcome counters ${when} the run could not be read"
}

# Writes the records of the samples the server gave out into OUTPUT, in order. Every answer must have
# reached one poll as a whole, which the server's ledger says.
stopped_poll_accepted() {
    local case_dir="$1"
    local output="$2"
    stopped_poll_read_ledger "${case_dir}" || return 1
    jq -e -s --argjson samples "${stopped_poll_samples}" \
        --args 'map(select(.kind != "listening")) | map([.kind, .name, .samples])
            == [$ARGS.positional[] | ["answered", ., $samples]]' \
        "${stopped_poll_first}" "${stopped_poll_held}" "${stopped_poll_last}" \
        <"${case_dir}/answers.ndjson" >/dev/null || return 1
    jq -c '.samples[] | .sequence |= tonumber' "${stopped_poll_answers}/${stopped_poll_first}.json" \
        "${stopped_poll_answers}/${stopped_poll_held}.json" \
        "${stopped_poll_answers}/${stopped_poll_last}.json" >"${output}"
}

# Judges the scenario and records every symptom as a recovery finding.
stopped_poll_verify() {
    local case_dir="$1"
    phase 'stopped poll: verdict'
    local accepted="${artifact_dir}/traffic/stopped-poll-accepted.ndjson"
    local observed="${artifact_dir}/traffic/${stopped_poll_output_topic}.ndjson"
    stopped_poll_accepted "${case_dir}" "${accepted}" \
        || stopped_poll_fail controller 'the server did not give each answer to one poll as a whole; see stopped-poll/answers.ndjson'
    local output_end
    output_end="$(topic_end_offset "${stopped_poll_output_topic}")" \
        || stopped_poll_fail controller 'the stopped-poll output boundary could not be read'
    if ((output_end > 0)); then
        kcat -q -b broker:9092 -C -t "${stopped_poll_output_topic}" -p 0 -o beginning -c "${output_end}" \
            >"${observed}" 2>"${artifact_dir}/traffic/${stopped_poll_output_topic}.stderr" \
            || stopped_poll_fail controller 'the stopped-poll output could not be read'
    else
        : >"${observed}"
    fi
    [[ "$(wc -l <"${observed}")" -eq "${output_end}" ]] \
        || stopped_poll_fail controller "the stopped-poll output ledger does not hold its ${output_end} records"
    local transcripts=()
    local host
    for host in "${node_hosts[@]}"; do
        transcripts+=(--events "${case_dir}/events-${host}.log")
    done
    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${observed}" --source "poll=${accepted}" \
        --negative-outcomes "${case_dir}/negative-outcomes-before.json" "${case_dir}/negative-outcomes-after.json" \
        --events-window "${case_dir}/events-window.json" "${transcripts[@]}" \
        --result "${case_dir}/delivery.json" >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || stopped_poll_fail observation 'the strict delivery evidence cannot be judged; see stopped-poll/delivery.txt'
    status=0
    "${script_dir}/verify-graceful-stop.sh" --delivery "${case_dir}/delivery.json" \
        --stop-answer "${case_dir}/stop-answer.txt" --stop-exit "$(<"${case_dir}/stop.exit")" \
        --domain "${stopped_poll_domain}" --entity "${stopped_poll_ingestor}" \
        --entity "${stopped_poll_relay}" --entity "${stopped_poll_emitter}" \
        --stop-timing "${case_dir}/stop-timing.json" \
        --result "${case_dir}/verdict.json" >"${case_dir}/verdict.txt" 2>&1 || status=$?
    ((status <= 1)) || stopped_poll_fail controller 'the stopped-poll verdict cannot be judged; see stopped-poll/verdict.txt'
    jq --arg scenario "${scenario}" '{scenario: $scenario, verdict_file: "stopped-poll/verdict.json",
            verdict: .verdict, symptoms: .symptoms}' "${case_dir}/verdict.json" \
        >"${artifact_dir}/results/symptoms.json"
    local finding
    while IFS= read -r finding; do
        recovery_finding "${case_dir}" "${finding}"
    done < <(jq -r '.symptoms[] | "\(.name): " + ({sources, count, entities, exit_code} | with_entries(select(.value != null)) | tojson)' \
        "${case_dir}/verdict.json")
    if ((status == 0)) && [[ "${stopped_poll_settled_within_bound}" != true ]]; then
        stopped_poll_fail observation "the output did not settle within ${stopped_poll_settle_bound}s after START; see stopped-poll/settle.ndjson"
    fi
}

run_stopped_poll() {
    local case_dir="${artifact_dir}/stopped-poll"
    mkdir -p "${case_dir}" "${stopped_poll_answers}"
    recovery_traffic_startup "${case_dir}"
    stopped_poll_settled_within_bound=false

    failure_category=controller
    phase 'stopped poll: error-event observers and the Prometheus server'
    events_observer_prepare "${case_dir}" \
        || stopped_poll_fail controller 'the error-event observers'"'"' quiet domain could not be created; see stopped-poll/observer-*.txt'
    events_observer_start "${case_dir}" \
        || stopped_poll_fail controller 'the error-event observers did not attach'
    compose up --detach --no-deps prometheus \
        || stopped_poll_fail controller 'the Prometheus server could not be started'
    stopped_poll_server_id="$(owned_service_container prometheus)" \
        || stopped_poll_fail controller 'the Prometheus server has no container'
    wait_for 'the Prometheus server takes queries' "${stopped_poll_server_bound}" \
        stopped_poll_ledger_holds "${case_dir}" listening \
        || stopped_poll_fail controller 'the Prometheus server did not start; see stopped-poll/answers.ndjson'

    failure_category=product
    phase 'stopped poll: graph installation'
    cli_command "CREATE UNPACED DOMAIN ${stopped_poll_domain};" >"${case_dir}/create-domain.txt" 2>&1 \
        || stopped_poll_fail product "the domain ${stopped_poll_domain} could not be created"
    cp "${script_dir}/fixtures/stopped-poll.plexus" "${artifact_dir}/fixtures/stopped-poll.plexus"
    stopped_poll_cli "$(<"${artifact_dir}/fixtures/stopped-poll.plexus")" >"${case_dir}/configure-plexus.txt" 2>&1 \
        || stopped_poll_fail product 'the stopped-poll graph could not be installed; see stopped-poll/configure-plexus.txt'

    phase 'stopped poll: counters before START'
    failure_category=controller
    stopped_poll_counters "${case_dir}" before

    phase 'stopped poll: START and a first small answer'
    stopped_poll_offer "${stopped_poll_first}" 0 0
    failure_category=product
    local started_ms
    started_ms="$(epoch_ms)"
    stopped_poll_cli 'START;' >"${case_dir}/start.txt" 2>&1 \
        || stopped_poll_fail product "START of ${stopped_poll_domain} was not acknowledged; see stopped-poll/start.txt"
    wait_for 'the first answer delivered' "${stopped_poll_first_bound}" \
        stopped_poll_first_delivered "${case_dir}" \
        || stopped_poll_fail product 'the first answer was not delivered; see stopped-poll/first-delivered.json'

    phase 'stopped poll: STOP while the ingestor reads an answer'
    failure_category=controller
    stopped_poll_offer "${stopped_poll_held}" "${stopped_poll_samples}" "${stopped_poll_crowd_passes}"
    stopped_poll_at_once "${stopped_poll_answered_bound}" \
        stopped_poll_ledger_holds "${case_dir}" answered "${stopped_poll_held}" \
        || stopped_poll_fail controller 'no poll got the whole of the held answer; see stopped-poll/answers.ndjson'
    failure_category=product
    stopped_poll_request "${case_dir}"
    stopped_poll_at_once "${stopped_poll_engaged_bound}" stopped_poll_engaged "${case_dir}" \
        || stopped_poll_fail product 'the domain kept running after STOP; see stopped-poll/describe-domain.txt'
    failure_category=injection
    stopped_poll_stop_met_read "${case_dir}" \
        || stopped_poll_fail injection 'the ingestor had taken in the held answer before the stop was seen, so the stop did not meet its read for certain; see stopped-poll/met.json'
    failure_category=product
    wait "${stopped_poll_stop_pid}" || true
    [[ -s "${case_dir}/stop.exit" && -s "${case_dir}/stop.answered-ms" ]] \
        || stopped_poll_fail controller 'the STOP request recorded no outcome'
    failure_category=injection
    stopped_poll_took_in_held "${case_dir}" \
        || stopped_poll_fail injection 'the ingestor gave up the held answer instead of taking it in, so the stop had nothing to wait for; see stopped-poll/taken-in.json'
    local answered_ms
    answered_ms="$(<"${case_dir}/stop.answered-ms")"
    jq -n --argjson started "${started_ms}" \
        --argjson sent "$(jq --arg name "${stopped_poll_held}" 'select(.kind == "answered" and .name == $name).at_ms' "${case_dir}/answers.ndjson")" \
        --argjson requested "${stopped_poll_requested_ms}" --argjson answered "${answered_ms}" \
        --argjson exit_code "$(<"${case_dir}/stop.exit")" --slurpfile met "${case_dir}/met.json" \
        '{start_ms: $started, held_answer_sent_ms: $sent, requested_ms: $requested, met_ms: $met[0].at_ms,
          answered_ms: $answered, exit_code: $exit_code, duration_ms: ($answered - $requested),
          read_after_request_ms: ($met[0].at_ms - $requested)}' >"${case_dir}/stop-timing.json"
    printf 'STOP answered in %sms with exit %s: %s\n' "$((answered_ms - stopped_poll_requested_ms))" \
        "$(<"${case_dir}/stop.exit")" "$(tr '\n' ' ' <"${case_dir}/stop-answer.txt")"

    phase 'stopped poll: START after the stop and a last small answer'
    failure_category=controller
    local stopped_end
    stopped_end="$(topic_end_offset "${stopped_poll_output_topic}")" \
        || stopped_poll_fail controller 'the output boundary of the stopped domain could not be read'
    stopped_poll_offer "${stopped_poll_last}" "$((2 * stopped_poll_samples))" 0
    failure_category=product
    stopped_poll_cli 'START;' >"${case_dir}/start-after-stop.txt" 2>&1 \
        || recovery_finding "${case_dir}" "START after the stop was not acknowledged; see stopped-poll/start-after-stop.txt"

    phase 'stopped poll: the ledger settles'
    stopped_poll_settled_ends=()
    if wait_for 'the output settled' "${stopped_poll_settle_bound}" \
        stopped_poll_settled "${case_dir}" "${stopped_end}"; then
        stopped_poll_settled_within_bound=true
    fi

    failure_category=controller
    stopped_poll_counters "${case_dir}" after
    events_observer_collect "${case_dir}" \
        || stopped_poll_fail controller 'the error-event observers'"'"' transcripts could not be read'
    check_support_containers

    failure_category=product
    stopped_poll_verify "${case_dir}"
    recovery_final_boundary
    jq -n --arg domain "${stopped_poll_domain}" --argjson samples "${stopped_poll_samples}" \
        --argjson settled "${stopped_poll_settled_within_bound}" \
        --slurpfile met "${case_dir}/met.json" --slurpfile taken_in "${case_dir}/taken-in.json" \
        --slurpfile timing "${case_dir}/stop-timing.json" --slurpfile verdict "${case_dir}/verdict.json" \
        '{domain: $domain, samples: {first: $samples, held: $samples, last: $samples},
          met: $met[0], taken_in: $taken_in[0],
          stop: ($timing[0] + {answer: $verdict[0].stop.answer}),
          settled: $settled, verdict: $verdict[0].verdict, symptoms: $verdict[0].symptoms,
          evidence: {verdict: "stopped-poll/verdict.json", delivery: "stopped-poll/delivery.json",
                     symptoms: "results/symptoms.json"}}' \
        >"${artifact_dir}/results/stopped-poll-progress.json"
}
