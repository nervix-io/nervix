#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# paused-subscriber scenario: the node a client subscribes through freezes for a few seconds, judged
# by a strict ledger of the rows the client received.
#
# The domain chaos_subscribed installs fixtures/paused-subscriber.plexus: a Kafka reader, the relay
# subscribed_records and an emitter that writes every record of the relay to a topic. One follower
# is cordoned before the domain exists, so it runs none of this graph, and the packaged CLI
# subscribes to the relay through that follower. While a load sends five records a second, Pumba
# freezes the follower for ten seconds.
#
# The cluster's node-unavailability timeout is thirty seconds, so the frozen follower stays a member
# whose deliveries wait for it. Gossip judges for itself and much sooner: a node it has not heard for
# a few seconds leaves its live set, and returns once it is heard again. The relay's owner logs both.
# The run counts only when the owner's log shows the follower leave inside the freeze and the source
# took records after that, since those are the records a subscription loses when its rows go only to
# the nodes gossip calls live.
#
# The verdict is strict: the client received every record of the source exactly once and was told of
# no gap, and the emitter delivered every record exactly once, which shows that the graph itself lost
# nothing. Holding rows back while the follower is frozen costs latency and is no symptom.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=node-faults.sh
source "${script_dir}/node-faults.sh"

paused_subscriber_domain=chaos_subscribed
paused_subscriber_relay=subscribed_records
# The name of the client's subscription, which every line about it carries.
paused_subscriber_name=follower
paused_subscriber_input_topic=chaos_subscribed_input
paused_subscriber_output_topic=chaos_subscribed_output
# The records the load can send: three minutes of them, longer than the run needs.
paused_subscriber_fixture_records=900
# The rows the client receives before the freeze and the records the source takes after it.
paused_subscriber_rows_before=25
paused_subscriber_records_after=50
# How long the follower stays frozen, in seconds, and the bounds of the recorded interval: longer
# than gossip takes to give a silent node up, and well inside the node-unavailability timeout.
paused_subscriber_pause_seconds=10
paused_subscriber_pause_min_ms=9000
paused_subscriber_pause_max_ms=20000
# The records the source must take while gossip has given the frozen follower up.
paused_subscriber_unheard_records=5
# Bounds, in seconds, of the client's attachment, of each wait for records, and of the wait for the
# last rows once the source is complete.
paused_subscriber_attach_bound=90
paused_subscriber_progress_bound=120
paused_subscriber_settle_bound=90
# How long the run waits for a late repetition after every row arrived.
paused_subscriber_quiet_seconds=5
# The frozen follower and the relay's owner, each as a node and as a host.
paused_subscriber_node=''
paused_subscriber_host=''
paused_subscriber_owner=''
# The records the source holds once the load has ended.
paused_subscriber_produced=0
# Whether the client received as many rows as the source holds records within the bound.
paused_subscriber_settled=false

paused_subscriber_fail() {
    recovery_fail "$@"
}

paused_subscriber_cli() {
    run_cli "${paused_subscriber_domain}" "$1"
}

# Chooses the node the client subscribes through: the last follower, which the freeze then costs no
# leadership.
paused_subscriber_choose_node() {
    local case_dir="$1"
    cli_command 'SHOW CLUSTER STATUS;' >"${case_dir}/cluster-status.txt" 2>&1 \
        || paused_subscriber_fail observation 'the cluster status could not be read'
    local leader node
    leader="$(status_value "${case_dir}/cluster-status.txt" raft.current_leader)"
    [[ "${leader}" =~ ^node-[123]$ ]] \
        || paused_subscriber_fail observation "the cluster reports '${leader}' as its leader"
    for node in "${node_names[@]}"; do
        [[ "${node}" == "${leader}" ]] || paused_subscriber_node="${node}"
    done
    paused_subscriber_host="nervix-${paused_subscriber_node#node-}"
}

# Reads the owner of every graph node into CASE_DIR/placement-LABEL.json and names the relay's in
# paused_subscriber_owner. Fails when the subscriber's node runs one of them, whose work the freeze
# would then stop.
paused_subscriber_placement() {
    local case_dir="$1"
    local label="$2"
    local placement='{}'
    local entity file owner
    for entity in 'INGESTOR subscribed_reader' "RELAY ${paused_subscriber_relay}" 'EMITTER subscribed_records_out'; do
        file="${case_dir}/describe-${label}-${entity%% *}.txt"
        paused_subscriber_cli "DESCRIBE ${entity};" >"${file}" 2>&1 || return 1
        owner="$(status_value "${file}" owner)"
        [[ "${owner}" =~ ^node-[123]$ ]] || return 1
        placement="$(jq -c --arg entity "${entity}" --arg owner "${owner}" '.[$entity] = $owner' <<<"${placement}")"
    done
    jq --arg subscriber "${paused_subscriber_node}" '{subscriber: $subscriber, owners: .}' <<<"${placement}" \
        >"${case_dir}/placement-${label}.json"
    jq -e 'all(.owners[]; . != $subscriber)' --arg subscriber "${paused_subscriber_node}" \
        "${case_dir}/placement-${label}.json" >/dev/null || return 1
    paused_subscriber_owner="$(jq -r --arg relay "RELAY ${paused_subscriber_relay}" '.owners[$relay]' \
        "${case_dir}/placement-${label}.json")"
}

# Copies what the client printed so far to CASE_DIR/subscriber.log.
paused_subscriber_read_transcript() {
    local case_dir="$1"
    local container_id
    container_id="$(owned_service_container relay-subscriber)" || return 1
    run_bounded 30 docker logs "${container_id}" >"${case_dir}/subscriber.log" 2>&1
}

# True once the client's subscription is open.
paused_subscriber_attached() {
    local case_dir="$1"
    paused_subscriber_read_transcript "${case_dir}" || return 1
    grep -Fq "listening for events from relay '${paused_subscriber_relay}'" "${case_dir}/subscriber.log"
}

# Splits the stamped TRANSCRIPT of the client into ROWS, one record per line as the client printed
# it, and NOTICES, every line that reports a gap in the subscription or its end. The other lines, such
# as a server notice about a node that left, say nothing about the rows.
paused_subscriber_split() {
    local transcript="$1"
    local rows="$2"
    local notices="$3"
    : >"${rows}"
    : >"${notices}"
    awk -v subscription="[events] subscription [${paused_subscriber_name}] " \
        -v relay="from [${paused_subscriber_relay}]: " -v rows="${rows}" -v notices="${notices}" '
        {
            line = $0
            sub(/^[0-9]+ /, "", line)
            if (index(line, subscription) == 1) {
                rest = substr(line, length(subscription) + 1)
                if (index(rest, relay) == 1) { print substr(rest, length(relay) + 1) >rows }
                else { print line >notices }
            } else if (index(line, "[events] notice: ") == 1 || line == "subscriber: the follow ended") {
                print line >notices
            }
        }' "${transcript}"
}

# True once the client printed at least COUNT rows.
paused_subscriber_received() {
    local case_dir="$1"
    local count="$2"
    paused_subscriber_read_transcript "${case_dir}" || return 1
    paused_subscriber_split "${case_dir}/subscriber.log" "${case_dir}/received.ndjson" "${case_dir}/notices.txt"
    (($(wc -l <"${case_dir}/received.ndjson") >= count))
}

# True once TOPIC holds at least COUNT records.
paused_subscriber_topic_holds() {
    local end
    end="$(topic_end_offset "$1")" || return 1
    [[ "${end}" =~ ^[0-9]+$ ]] && ((end >= $2))
}

# Freezes the client's node and keeps the evidence in CASE_DIR/pause.
paused_subscriber_freeze() {
    local pause_dir="$1/pause"
    mkdir -p "${pause_dir}"
    node_fault_pause_inject "${pause_dir}" "${paused_subscriber_host}" "${paused_subscriber_pause_seconds}" ""
    node_fault_pause_resume "${pause_dir}" "${paused_subscriber_host}" "${node_fault_pause_pid}" \
        "${paused_subscriber_pause_min_ms}" "${paused_subscriber_pause_max_ms}"
    node_fault_expected_events=(--target "$(owned_service_container "${paused_subscriber_host}")"
        --expect pause --expect unpause)
}

# Ends the load and reads the source's ledger into CASE_DIR/accepted.ndjson.
paused_subscriber_end_load() {
    local case_dir="$1"
    touch "${artifact_dir}/traffic/stop-subscribed-load"
    local load_id
    load_id="$(owned_service_container subscribed-load)" || return 1
    wait_for 'subscribed load flushed and exited' 40 load_exited_cleanly "${load_id}" \
        || paused_subscriber_fail controller 'the subscribed load did not stop'
    run_bounded 20 docker logs "${load_id}" >"${artifact_dir}/traffic/subscribed-producer.log" 2>&1
    paused_subscriber_produced="$(topic_end_offset "${paused_subscriber_input_topic}")" \
        || paused_subscriber_fail observation 'the source boundary could not be read'
    kcat -q -b broker:9092 -C -t "${paused_subscriber_input_topic}" -p 0 -o beginning \
        -c "${paused_subscriber_produced}" >"${case_dir}/accepted.ndjson" 2>"${case_dir}/accepted.stderr" \
        || paused_subscriber_fail observation 'the source ledger could not be read'
    [[ "$(wc -l <"${case_dir}/accepted.ndjson")" -eq "${paused_subscriber_produced}" ]] \
        || paused_subscriber_fail observation "the source ledger does not hold its ${paused_subscriber_produced} records"
    record_load_pacing subscribed-load "${paused_subscriber_input_topic}" "${paused_subscriber_produced}" \
        "${CHAOS_SUBSCRIBED_LOAD_INTERVAL_MS}"
}

# Prints when a node's LOG, as docker logs --timestamps wrote it, reports that NODE left gossip, in
# Unix milliseconds, one line for each report.
paused_subscriber_departures() {
    local log="$1"
    local node="$2"
    local stamp
    while IFS= read -r stamp; do
        date -d "${stamp}" +%s%3N
    done < <(sed -E 's/\x1b\[[0-9;]*m//g' "${log}" | grep -F 'cluster node left' \
        | grep -E "node[\"=:]+${node}([^0-9]|\$)" | cut -d ' ' -f 1)
}

# Copies the log the relay's owner wrote since the freeze began to CASE_DIR/node-owner.log and reads
# from it when the frozen node left gossip.
paused_subscriber_read_owner() {
    local case_dir="$1"
    local owner_id
    owner_id="$(owned_service_container "nervix-${paused_subscriber_owner#node-}")" || return 1
    run_bounded 30 docker logs --timestamps --since "${node_fault_since}" "${owner_id}" \
        >"${case_dir}/node-owner.log" 2>&1 || return 1
    paused_subscriber_departures "${case_dir}/node-owner.log" "${paused_subscriber_node}" \
        >"${case_dir}/departures.txt"
}

# Writes CASE_DIR/exercise.json: the freeze as Docker recorded it, when the relay's owner reported
# that the frozen node left gossip, and how many records the source took between that and the end of
# the freeze.
paused_subscriber_exercise() {
    local case_dir="$1"
    jq -n --arg subscriber "${paused_subscriber_node}" --arg owner "${paused_subscriber_owner}" \
        --slurpfile pause "${case_dir}/pause/pause-duration.json" \
        --slurpfile departures "${case_dir}/departures.txt" \
        --rawfile stamps "${artifact_dir}/traffic/subscribed-load-timestamps.txt" '
        ($pause[0].pause_started_ns / 1000000 | floor) as $frozen_ms
        | ($pause[0].pause_ended_ns / 1000000 | floor) as $resumed_ms
        | ([$departures[] | select(. >= $frozen_ms and . <= $resumed_ms)] | first) as $left_ms
        | [$stamps | split("\n")[] | select(length > 0) | split(" ")[0] | tonumber] as $taken
        | {subscriber: $subscriber, relay_owner: $owner, frozen_ms: $frozen_ms, resumed_ms: $resumed_ms,
           left_gossip_ms: $left_ms,
           left_gossip_after_ms: (if $left_ms == null then null else $left_ms - $frozen_ms end),
           records_taken_unheard: (if $left_ms == null then 0
               else [$taken[] | select(. >= $left_ms and . <= $resumed_ms)] | length end)}' \
        >"${case_dir}/exercise.json"
}

# True when the relay's owner ran on another node and saw the frozen one leave gossip while the
# source went on taking records, or the run did not exercise what it is for.
paused_subscriber_exercised() {
    jq -e --argjson records "${paused_subscriber_unheard_records}" \
        '.relay_owner != .subscriber and .left_gossip_ms != null and .records_taken_unheard >= $records' \
        "$1/exercise.json" >/dev/null
}

# Judges OUTPUT against the source's ledger into CASE_DIR/LABEL-delivery.json.
paused_subscriber_judge() {
    local case_dir="$1"
    local label="$2"
    local output="$3"
    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${output}" \
        --result "${case_dir}/${label}-delivery.json" --source "reader=${case_dir}/accepted.ndjson" \
        >"${case_dir}/${label}-delivery.txt" 2>&1 || status=$?
    ((status <= 1)) \
        || paused_subscriber_fail observation "the ${label} ledger cannot be judged; see paused-subscriber/${label}-delivery.txt"
}

# Judges the run into CASE_DIR/verdict.json and records each symptom as a finding.
paused_subscriber_verify() {
    local case_dir="$1"
    phase 'paused subscriber: verdict'
    failure_category=observation
    paused_subscriber_read_owner "${case_dir}" \
        || paused_subscriber_fail observation 'the log of the relay owner could not be read'
    paused_subscriber_exercise "${case_dir}" \
        || paused_subscriber_fail observation 'the freeze could not be set against the log of the relay owner'
    paused_subscriber_exercised "${case_dir}" \
        || paused_subscriber_fail injection 'gossip never gave the frozen node up while the source took records; see paused-subscriber/exercise.json'
    ! grep -Fq 'event lines were omitted' "${case_dir}/notices.txt" \
        || paused_subscriber_fail observation 'the client printed fewer rows than it received; see paused-subscriber/notices.txt'
    local end
    end="$(topic_end_offset "${paused_subscriber_output_topic}")" \
        || paused_subscriber_fail observation 'the output boundary could not be read'
    if ((end > 0)); then
        kcat -q -b broker:9092 -C -t "${paused_subscriber_output_topic}" -p 0 -o beginning -c "${end}" \
            >"${case_dir}/emitted.ndjson" 2>"${case_dir}/emitted.stderr" \
            || paused_subscriber_fail observation 'the output ledger could not be read'
    else
        : >"${case_dir}/emitted.ndjson"
    fi
    [[ "$(wc -l <"${case_dir}/emitted.ndjson")" -eq "${end}" ]] \
        || paused_subscriber_fail observation "the output ledger does not hold its ${end} records"
    paused_subscriber_judge "${case_dir}" subscriber "${case_dir}/received.ndjson"
    paused_subscriber_judge "${case_dir}" emitter "${case_dir}/emitted.ndjson"
    jq -n --slurpfile subscriber "${case_dir}/subscriber-delivery.json" \
        --slurpfile emitter "${case_dir}/emitter-delivery.json" --rawfile notices "${case_dir}/notices.txt" \
        -f "${script_dir}/verify-paused-subscriber.jq" >"${case_dir}/verdict.json" \
        || paused_subscriber_fail observation 'could not judge the paused-subscriber evidence'
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    local symptom
    while IFS= read -r symptom; do
        recovery_finding "${case_dir}" "${symptom}; see paused-subscriber/verdict.json"
    done < <(jq -r '.symptoms[].name' "${case_dir}/verdict.json")
    # A client that got every row in the end, but later than the bound, tells of a problem the ledger
    # does not show.
    if [[ "$(jq -r '.verdict' "${case_dir}/verdict.json")" == pass && "${paused_subscriber_settled}" != true ]]; then
        paused_subscriber_fail observation "the rows did not arrive within ${paused_subscriber_settle_bound}s after the source was complete"
    fi
}

run_paused_subscriber() {
    local case_dir="${artifact_dir}/paused-subscriber"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"

    phase 'paused subscriber: install the graph'
    failure_category=product
    paused_subscriber_choose_node "${case_dir}"
    cli_command "CORDON NODE ${paused_subscriber_node};" >"${case_dir}/cordon.txt" 2>&1 \
        || paused_subscriber_fail product "CORDON NODE ${paused_subscriber_node} failed; see paused-subscriber/cordon.txt"
    cli_command "CREATE UNPACED DOMAIN ${paused_subscriber_domain};" >"${case_dir}/create-domain.txt" 2>&1 \
        || paused_subscriber_fail product "the domain ${paused_subscriber_domain} could not be created; see paused-subscriber/create-domain.txt"
    cp "${script_dir}/fixtures/paused-subscriber.plexus" "${artifact_dir}/fixtures/paused-subscriber.plexus"
    paused_subscriber_cli "$(<"${artifact_dir}/fixtures/paused-subscriber.plexus")" \
        >"${case_dir}/configure-plexus.txt" 2>&1 \
        || paused_subscriber_fail product 'the paused-subscriber graph could not be installed; see paused-subscriber/configure-plexus.txt'
    paused_subscriber_cli 'START;' >"${case_dir}/start.txt" 2>&1 \
        || paused_subscriber_fail product "START of ${paused_subscriber_domain} was not acknowledged; see paused-subscriber/start.txt"
    paused_subscriber_placement "${case_dir}" before \
        || paused_subscriber_fail observation "the graph did not settle off ${paused_subscriber_node}; see paused-subscriber/placement-before.json"

    phase "paused subscriber: subscribe through ${paused_subscriber_node}"
    failure_category=controller
    CHAOS_SUBSCRIBER_HOST="${paused_subscriber_host}" compose up --detach --no-deps relay-subscriber \
        >"${case_dir}/subscriber-start.txt" 2>&1 \
        || paused_subscriber_fail controller 'the subscriber could not be started'
    wait_for 'the subscription is open' "${paused_subscriber_attach_bound}" paused_subscriber_attached "${case_dir}" \
        || paused_subscriber_fail product 'the subscription was not opened; see paused-subscriber/subscriber.log'
    rm -f "${artifact_dir}/traffic/stop-subscribed-load"
    jq -nc --arg run_id "${run_id}" --argjson count "${paused_subscriber_fixture_records}" \
        -f "${script_dir}/fixtures/generate-paused-subscriber.jq" >"${CHAOS_SUBSCRIBED_LOAD_FILE}"
    [[ "$(wc -l <"${CHAOS_SUBSCRIBED_LOAD_FILE}")" -eq "${paused_subscriber_fixture_records}" ]] \
        || paused_subscriber_fail controller 'the paused-subscriber fixture generation was incomplete'
    compose up --detach --no-deps subscribed-load >"${case_dir}/load-start.txt" 2>&1 \
        || paused_subscriber_fail controller 'the subscribed load could not be started'
    wait_for "${paused_subscriber_rows_before} rows received before the freeze" "${paused_subscriber_progress_bound}" \
        paused_subscriber_received "${case_dir}" "${paused_subscriber_rows_before}" \
        || paused_subscriber_fail product 'the client received no rows before the freeze; see paused-subscriber/subscriber.log'

    phase "paused subscriber: freeze ${paused_subscriber_node} for ${paused_subscriber_pause_seconds} s"
    paused_subscriber_freeze "${case_dir}"
    local target
    target="$(topic_end_offset "${paused_subscriber_input_topic}")" \
        || paused_subscriber_fail observation 'the source could not be read after the freeze'
    target=$((target + paused_subscriber_records_after))
    wait_for "the source took ${paused_subscriber_records_after} records after the freeze" \
        "${paused_subscriber_progress_bound}" \
        paused_subscriber_topic_holds "${paused_subscriber_input_topic}" "${target}" \
        || paused_subscriber_fail controller 'the load did not go on after the freeze'

    phase 'paused subscriber: settle'
    paused_subscriber_end_load "${case_dir}"
    failure_category=product
    wait_for "the emitter delivered ${paused_subscriber_produced} records" "${paused_subscriber_settle_bound}" \
        paused_subscriber_topic_holds "${paused_subscriber_output_topic}" "${paused_subscriber_produced}" \
        || printf 'the emitter did not deliver every record within %ss\n' "${paused_subscriber_settle_bound}" >&2
    if wait_for "the client received ${paused_subscriber_produced} rows" "${paused_subscriber_settle_bound}" \
        paused_subscriber_received "${case_dir}" "${paused_subscriber_produced}"; then
        paused_subscriber_settled=true
    fi
    sleep "${paused_subscriber_quiet_seconds}"
    paused_subscriber_received "${case_dir}" 0 \
        || paused_subscriber_fail observation 'the rows the client printed could not be read'
    local subscriber_id
    subscriber_id="$(owned_service_container relay-subscriber)" \
        || paused_subscriber_fail controller 'the subscriber container is gone'
    run_bounded 30 docker stop -t 5 "${subscriber_id}" >/dev/null 2>&1 || true
    paused_subscriber_placement "${case_dir}" after \
        || paused_subscriber_fail observation "the graph moved to ${paused_subscriber_node}; see paused-subscriber/placement-after.json"
    cmp -s "${case_dir}/placement-before.json" "${case_dir}/placement-after.json" \
        || paused_subscriber_fail observation 'a graph node moved during the run; see paused-subscriber/placement-after.json'
    node_fault_check_events "${case_dir}"
    cli_command "UNCORDON NODE ${paused_subscriber_node};" >"${case_dir}/uncordon.txt" 2>&1 \
        || paused_subscriber_fail product "UNCORDON NODE ${paused_subscriber_node} failed; see paused-subscriber/uncordon.txt"

    paused_subscriber_verify "${case_dir}"
    recovery_final_boundary
    jq -n --arg domain "${paused_subscriber_domain}" --argjson settled "${paused_subscriber_settled}" \
        --argjson produced "${paused_subscriber_produced}" --slurpfile exercise "${case_dir}/exercise.json" \
        --slurpfile verdict "${case_dir}/verdict.json" \
        '{scenario: "paused-subscriber", domain: $domain, records: $produced, exercise: $exercise[0],
          settled_within_bound: $settled, verdict: $verdict[0].verdict, symptoms: $verdict[0].symptoms,
          evidence: {verdict: "paused-subscriber/verdict.json", transcript: "paused-subscriber/subscriber.log",
                     exercise: "paused-subscriber/exercise.json", symptoms: "results/symptoms.json"}}' \
        >"${artifact_dir}/results/paused-subscriber-progress.json"
}
