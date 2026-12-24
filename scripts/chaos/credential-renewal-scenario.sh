#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# credential-renewal scenario, which qualifies with the packaged image, on three nodes and under the
# continuous Kafka load of one record a second, that a node reads its files again only when SIGHUP
# asks it to, applies a complete renewal of its interconnect credentials from the run's authority,
# refuses files that do not form its credentials while it keeps every file it had, and loses or
# repeats no record while the renewals retire the connections the records cross. Four steps each
# send one node one SIGHUP:
#
#   unchanged   nervix-1's files stay as they were: its reload must find no change, and its
#               interconnect listener keep presenting the certificate it was started with
#   renewal     nervix-2's key and certificate are renewed from the run's authority with the same
#               identity, written over the mounted files in place. After a hold five times the
#               one-second poll with which a node used to read them again, the listener must still
#               present the previous certificate; on SIGHUP the node must apply the renewal, naming
#               its interconnect credentials, and present the renewed certificate to new handshakes
#   refusal     nervix-3's key is replaced in place by a fresh key that does not match its
#               certificate: on SIGHUP the node must refuse the reload, naming its interconnect
#               credentials, and keep presenting its certificate
#   correction  nervix-3 then gets a renewed key and certificate in place, applies them on SIGHUP and
#               presents the renewed certificate
#
# The ingestor, the relay and the emitter run on nervix-1, nervix-2 and nervix-3, so every node of
# the cross-node path reloads, and both applied renewals retire connections the records cross.
# certificate-probe.py, in the pinned Python image, reads the certificate each listener presents to a
# new TLS handshake. Throughout, no node may stop or restart and the cluster must stay whole with its
# leader, term and owners; after the final boundary, the baseline path's strict verdict
# (verify-strict-delivery.sh) admits no duplicate, missing or changed record, no negative
# acknowledgement or emitter failure, and no error event. verify-credential-renewal.sh judges every
# step and names each symptom in results/symptoms.json, and every symptom is a recovery finding.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=events-observer.sh
source "${script_dir}/events-observer.sh"
# shellcheck source=credential-files.sh
source "${script_dir}/credential-files.sh"

credential_renewal_dir="${artifact_dir}/credential-renewal"
credential_renewal_verifier="${script_dir}/verify-credential-renewal.sh"
# The node whose files stay as they were, the node whose credentials are renewed, and the node whose
# key is first refused and then renewed: the ingestor's, the relay's and the emitter's.
credential_renewal_unchanged_host=nervix-1
credential_renewal_renewed_host=nervix-2
credential_renewal_refused_host=nervix-3
# The interconnect listener every probe reads.
credential_renewal_port=47395
# How long renewed files rest on disk before the probe that must still see the previous certificate,
# in seconds: five times the one-second poll with which a node used to read its files again.
credential_renewal_hold_seconds=5
# Each probe's own bound on its connection and handshake, in seconds.
credential_renewal_probe_seconds=5
# External bounds, in seconds.
credential_renewal_settle_bound=150
credential_renewal_probe_bound=60
credential_renewal_outcome_bound=60
credential_renewal_presentation_bound=30
credential_renewal_delivery_bound=30
# The certificate each node was started with, keyed by host, before any step changes a file.
declare -A credential_renewal_issued=()
# The container of every SIGHUP the steps sent, in order: what the node events must hold.
credential_renewal_signalled=()
# When the last step's node was seen to log the outcome of its reload, in epoch milliseconds, or
# empty when it was not seen within the bound.
credential_renewal_outcome_logged_ms=""

credential_renewal_fail() {
    recovery_fail "$@"
}

# Probes the certificate HOST's interconnect listener presents to a new TLS handshake into
# DIR/probe-NAME.json, keeping every attempt in DIR/probe-NAME.attempts.ndjson. True when the listener
# presented a certificate and, when EXPECTED_SHA256 names one, exactly that one.
credential_renewal_presents() {
    local dir="$1"
    local name="$2"
    local host="$3"
    local expected_sha256="${4:-}"
    local document="${dir}/probe-${name}.json"
    local status=0
    compose_call_timeout=30 helper_request certificate-probe python3 -I /opt/chaos/certificate-probe.py \
        --ca /opt/chaos/ca.pem --port "${credential_renewal_port}" \
        --timeout "${credential_renewal_probe_seconds}" "${host}" \
        >"${document}" 2>"${dir}/probe-${name}.stderr" || status=$?
    if [[ "${status}" -ne 0 && "${status}" -ne 1 ]] \
        || ! jq -e '.targets | type == "array"' "${document}" >/dev/null 2>&1; then
        return 1
    fi
    jq -c --argjson probe_exit "${status}" '. + {probe_exit: $probe_exit}' "${document}" \
        >>"${dir}/probe-${name}.attempts.ndjson"
    local presented
    presented="$(jq -r --arg host "${host}" \
        '[.targets[] | select(.host == $host and .outcome == "presented") | .sha256] | first // ""' "${document}")"
    [[ -n "${presented}" ]] || return 1
    [[ -z "${expected_sha256}" || "${presented}" == "${expected_sha256}" ]]
}

# Keeps HOST's log from SINCE through now in OUTPUT, bounded like a restart log.
credential_renewal_log() {
    local host="$1"
    local since="$2"
    local output="$3"
    local container_id
    container_id="$(owned_service_container "${host}")" || return 1
    run_bounded 20 docker logs --since "${since}" "${container_id}" >"${output}" 2>&1 || return 1
    trim_file "${output}" 2097152
}

# True once HOST has logged the outcome of a node file reload since SINCE; keeps the log in OUTPUT.
credential_renewal_outcome_logged() {
    local host="$1"
    local since="$2"
    local output="$3"
    credential_renewal_log "${host}" "${since}" "${output}" || return 1
    "${credential_renewal_verifier}" logged --log "${output}"
}

# Requires HOST to present HELD_SHA256, the certificate it holds, at the start of the step in DIR.
credential_renewal_before() {
    local dir="$1"
    local host="$2"
    local held_sha256="$3"
    wait_for "${host} presents the certificate it holds" "${credential_renewal_probe_bound}" \
        credential_renewal_presents "${dir}" before "${host}" "${held_sha256}" \
        || credential_renewal_fail observation "${host} did not present the certificate it holds before ${dir#"${artifact_dir}/"}; see probe-before.attempts.ndjson there"
}

# Sends HOST's container one SIGHUP, which the container's init passes to the server process, and
# waits for the node to log the outcome of the reload it asked for. Keeps the signal in
# DIR/signal.json and the node's log from just before the signal in DIR/reload.log, and sets
# credential_renewal_outcome_logged_ms to the moment the outcome was seen, or to nothing when it was
# not seen within the bound, which the verdict judges.
credential_renewal_reload() {
    local dir="$1"
    local host="$2"
    credential_renewal_outcome_logged_ms=""
    local container_id
    container_id="$(owned_service_container "${host}")" || return 1
    local since sent_ms status=0
    since="$(date -u +%Y-%m-%dT%H:%M:%S.%NZ)"
    printf '%s\n' "${since}" >"${dir}/reload-since.txt"
    sent_ms="$(epoch_ms)"
    run_bounded 20 docker kill --signal HUP "${container_id}" >"${dir}/signal.txt" 2>&1 || status=$?
    jq -n --arg host "${host}" --arg container "${container_id}" --argjson sent_ms "${sent_ms}" \
        --argjson docker_exit "${status}" \
        '{host: $host, container: $container, signal: "SIGHUP", sent_ms: $sent_ms, docker_exit: $docker_exit}' \
        >"${dir}/signal.json"
    if ((status != 0)); then
        credential_renewal_fail injection "SIGHUP could not be sent to ${host}; see ${dir#"${artifact_dir}/"}/signal.txt"
        return 1
    fi
    credential_renewal_signalled+=("${container_id}")
    if wait_for "${host} logged the outcome of its reload" "${credential_renewal_outcome_bound}" \
        credential_renewal_outcome_logged "${host}" "${since}" "${dir}/reload.log"; then
        credential_renewal_outcome_logged_ms="$(epoch_ms)"
    fi
}

# Writes the step record DIR/step.json that verify-credential-renewal.sh judges. EXPECT is
# unchanged, applied or refused; RENEWED, WRITTEN_MS, HOLD_MS and OUTPUT_ADVANCED are empty when
# the step has none.
credential_renewal_record() {
    local dir="$1"
    local ordinal="$2"
    local name="$3"
    local host="$4"
    local expect="$5"
    local previous="$6"
    local renewed="$7"
    local written_ms="$8"
    local hold_ms="$9"
    local outcome_logged_ms="${10}"
    local output_advanced="${11}"
    jq -n \
        --argjson ordinal "${ordinal}" \
        --arg name "${name}" \
        --arg host "${host}" \
        --arg node "node-${host##*-}" \
        --arg expect "${expect}" \
        --arg previous "${previous}" \
        --arg renewed "${renewed}" \
        --argjson written_ms "${written_ms:-null}" \
        --argjson hold_ms "${hold_ms:-null}" \
        --argjson outcome_logged_ms "${outcome_logged_ms:-null}" \
        --argjson output_advanced "${output_advanced:-null}" \
        --slurpfile signal "${dir}/signal.json" \
        '{ordinal: $ordinal, name: $name, host: $host, node: $node, expect: $expect,
          previous_sha256: $previous, renewed_sha256: (if $renewed == "" then null else $renewed end),
          written_ms: $written_ms, hold_ms: $hold_ms, signal: $signal[0],
          outcome_logged_ms: $outcome_logged_ms, output_advanced: $output_advanced}' \
        >"${dir}/step.json"
}

# Step 1: HOST reloads files that did not change.
credential_renewal_unchanged() {
    local ordinal="$1"
    local host="$2"
    local dir="${credential_renewal_dir}/steps/${ordinal}-unchanged-${host}"
    mkdir -p "${dir}"
    phase "credential renewal: ${host} reloads files that did not change"
    check_support_containers
    local previous="${credential_renewal_issued[${host}]}"
    credential_renewal_before "${dir}" "${host}" "${previous}"
    credential_renewal_reload "${dir}" "${host}"
    wait_for "${host} presents a certificate after its reload" "${credential_renewal_presentation_bound}" \
        credential_renewal_presents "${dir}" after "${host}" || true
    credential_renewal_log "${host}" "$(<"${dir}/reload-since.txt")" "${dir}/reload.log" \
        || credential_renewal_fail controller "the log of ${host} could not be read"
    credential_renewal_record "${dir}" "${ordinal}" unchanged "${host}" unchanged "${previous}" "" "" "" \
        "${credential_renewal_outcome_logged_ms}" ""
}

# Steps 2 and 4: HOST's key and certificate are renewed from the run's authority, with the node's
# identity, written in place, and applied on SIGHUP. A HOLD_SECONDS that is not empty first holds
# the written files, and requires the listener to still present PREVIOUS once the hold has passed
# and the node to have logged no reload meanwhile.
credential_renewal_renew() {
    local ordinal="$1"
    local name="$2"
    local host="$3"
    local previous="$4"
    local hold_seconds="$5"
    local node="node-${host##*-}"
    local dir="${credential_renewal_dir}/steps/${ordinal}-${name}-${host}"
    local tls_dir="${artifact_dir}/tls"
    mkdir -p "${dir}"
    phase "credential renewal: ${host} renews its interconnect credentials from the run's authority (${name})"
    check_support_containers
    if [[ -n "${hold_seconds}" ]]; then
        credential_renewal_before "${dir}" "${host}" "${previous}"
    fi
    failure_category=controller
    issue_interconnect_certificate "${cluster_id}" "${node}" "${host}" \
        "${artifact_dir}/diagnostics/openssl-renewals.txt" "${node}-${name}" \
        || credential_renewal_fail controller "the renewed certificate of ${host} could not be issued; see diagnostics/openssl-renewals.txt"
    local renewed
    renewed="$(credential_certificate_sha256 "${tls_dir}/${node}-${name}.pem")" \
        || credential_renewal_fail controller "the renewed certificate of ${host} cannot be read"
    [[ "${renewed}" != "${previous}" ]] \
        || credential_renewal_fail controller "the renewed certificate of ${host} is the one it holds"
    local written_since
    written_since="$(date -u +%Y-%m-%dT%H:%M:%S.%NZ)"
    credential_file_replace "${tls_dir}/${node}-${name}-key.pem" "${tls_dir}/${node}-key.pem" "${dir}/files.ndjson" \
        || credential_renewal_fail controller "the renewed key of ${host} was not written over its mounted file in place; see ${dir#"${artifact_dir}/"}/files.ndjson"
    credential_file_replace "${tls_dir}/${node}-${name}.pem" "${tls_dir}/${node}.pem" "${dir}/files.ndjson" \
        || credential_renewal_fail controller "the renewed certificate of ${host} was not written over its mounted file in place; see ${dir#"${artifact_dir}/"}/files.ndjson"
    local written_ms hold_ms=""
    written_ms="$(epoch_ms)"
    failure_category=product
    if [[ -n "${hold_seconds}" ]]; then
        hold_ms=$((hold_seconds * 1000))
        sleep "${hold_seconds}"
        wait_for "${host} presents a certificate once its renewal has rested on disk" "${credential_renewal_probe_bound}" \
            credential_renewal_presents "${dir}" held "${host}" \
            || credential_renewal_fail observation "${host} presented no certificate after the hold; see ${dir#"${artifact_dir}/"}/probe-held.attempts.ndjson"
        credential_renewal_log "${host}" "${written_since}" "${dir}/hold.log" \
            || credential_renewal_fail controller "the log of ${host} could not be read"
    fi
    local output_before
    output_before="$(topic_end_offset chaos_output)"
    [[ "${output_before}" =~ ^[0-9]+$ ]] \
        || credential_renewal_fail controller "the output offset was unavailable before ${host} reloaded"
    credential_renewal_reload "${dir}" "${host}"
    local outcome_logged_ms="${credential_renewal_outcome_logged_ms}"
    wait_for "${host} presents its renewed certificate" "${credential_renewal_presentation_bound}" \
        credential_renewal_presents "${dir}" after "${host}" "${renewed}" || true
    local output_advanced=false
    if wait_for "output advanced after ${host} reloaded" "${credential_renewal_delivery_bound}" \
        topic_progressed chaos_output "${output_before}"; then
        output_advanced=true
    fi
    credential_renewal_log "${host}" "$(<"${dir}/reload-since.txt")" "${dir}/reload.log" \
        || credential_renewal_fail controller "the log of ${host} could not be read"
    credential_renewal_record "${dir}" "${ordinal}" "${name}" "${host}" applied "${previous}" "${renewed}" \
        "${written_ms}" "${hold_ms}" "${outcome_logged_ms}" "${output_advanced}"
}

# Step 3: HOST's key is replaced in place by a fresh key that does not match its certificate, and
# its reload must be refused.
credential_renewal_refuse() {
    local ordinal="$1"
    local host="$2"
    local node="node-${host##*-}"
    local dir="${credential_renewal_dir}/steps/${ordinal}-refusal-${host}"
    local tls_dir="${artifact_dir}/tls"
    mkdir -p "${dir}"
    phase "credential renewal: ${host} reloads a key that does not match its certificate"
    check_support_containers
    local previous="${credential_renewal_issued[${host}]}"
    credential_renewal_before "${dir}" "${host}" "${previous}"
    failure_category=controller
    run_bounded 30 openssl req -newkey "${interconnect_key_algorithm}" "${interconnect_digest_args[@]}" -nodes \
        -subj "/CN=${host}" -keyout "${tls_dir}/${node}-mismatched-key.pem" -out /dev/null \
        >>"${artifact_dir}/diagnostics/openssl-renewals.txt" 2>&1 \
        || credential_renewal_fail controller "a key that does not match the certificate of ${host} could not be generated; see diagnostics/openssl-renewals.txt"
    credential_file_replace "${tls_dir}/${node}-mismatched-key.pem" "${tls_dir}/${node}-key.pem" "${dir}/files.ndjson" \
        || credential_renewal_fail controller "the mismatched key of ${host} was not written over its mounted file in place; see ${dir#"${artifact_dir}/"}/files.ndjson"
    failure_category=product
    credential_renewal_reload "${dir}" "${host}"
    wait_for "${host} presents a certificate after its refused reload" "${credential_renewal_presentation_bound}" \
        credential_renewal_presents "${dir}" after "${host}" || true
    credential_renewal_log "${host}" "$(<"${dir}/reload-since.txt")" "${dir}/reload.log" \
        || credential_renewal_fail controller "the log of ${host} could not be read"
    credential_renewal_record "${dir}" "${ordinal}" refusal "${host}" refused "${previous}" "" "" "" \
        "${credential_renewal_outcome_logged_ms}" ""
}

# Writes OUTPUT: the leader, its Raft term and the owners of the settled observation in DIR.
credential_renewal_roles() {
    local dir="$1"
    local output="$2"
    local leader term
    leader="$(jq -r '.leader' "${dir}/role.json")"
    term="$(status_value "${dir}/status-nervix-${leader##*-}.attempt.txt" raft.current_term)"
    [[ "${term}" =~ ^[0-9]+$ ]] || credential_renewal_fail controller "the Raft term of ${leader} could not be read from ${dir#"${artifact_dir}/"}"
    jq --arg term "${term}" '. + {settled: true, term: $term}' "${dir}/role.json" >"${output}"
}

# Reads the negative-outcome counters of the baseline path from every node's metrics, as WHEN.
credential_renewal_counters() {
    local when="$1"
    capture_all_metrics "${credential_renewal_dir}/metrics-${when}" \
        || credential_renewal_fail controller "the metrics ${when} the reloads could not be read"
    "${script_dir}/negative-outcomes.sh" snapshot --domain chaos_baseline \
        --ingestor chaos_ingestor --emitter chaos_emitter \
        --output "${credential_renewal_dir}/negative-outcomes-${when}.json" \
        "${credential_renewal_dir}/metrics-${when}"/metrics-*.txt \
        || credential_renewal_fail controller "the negative-outcome counters ${when} the reloads could not be read"
}

# Judges the steps, the node containers and the cluster, and with DELIVERY also the strict delivery
# verdict of the baseline path, into credential-renewal/verdict.json and results/symptoms.json.
credential_renewal_judge() {
    local delivery="${1:-}"
    local case_dir="${credential_renewal_dir}"
    local step_args=()
    local dir
    for dir in "${case_dir}"/steps/*/; do
        step_args+=(--step "${dir%/}")
    done
    local delivery_args=()
    if [[ -n "${delivery}" ]]; then
        delivery_args=(--delivery "${delivery}")
    fi
    local status=0
    "${credential_renewal_verifier}" verdict "${step_args[@]}" \
        --nodes-before "${case_dir}/nodes-before.json" --nodes-after "${case_dir}/nodes-after.json" \
        --node-events "${case_dir}/node-events.ndjson" \
        --roles-before "${case_dir}/roles-before.json" --roles-after "${case_dir}/roles-after.json" \
        ${delivery_args[@]+"${delivery_args[@]}"} --result "${case_dir}/verdict.json" \
        >"${case_dir}/verdict.txt" 2>&1 || status=$?
    ((status <= 1)) \
        || credential_renewal_fail controller 'the credential-renewal verdict cannot be judged; see credential-renewal/verdict.txt'
    jq --arg scenario "${scenario}" '{scenario: $scenario, verdict_file: "credential-renewal/verdict.json",
            verdict: .verdict, symptoms: .symptoms}' "${case_dir}/verdict.json" \
        >"${artifact_dir}/results/symptoms.json"
}

# Records each symptom of the verdict as a recovery finding; with DELIVERY, only those its strict
# delivery verdict named, since the others were recorded when the reloads were judged.
credential_renewal_findings() {
    local delivery="${1:-}"
    local case_dir="${credential_renewal_dir}"
    local names='null'
    if [[ -n "${delivery}" ]]; then
        names="$(jq -c '[.symptoms[].name]' "${delivery}")"
    fi
    local finding
    while IFS= read -r finding; do
        recovery_finding "${case_dir}" "${finding}"
    done < <(jq -r --argjson names "${names}" '
        .symptoms[] | select($names == null or (.name | IN($names[])))
        | "\(.name): \(del(.name) | tojson); see credential-renewal/verdict.json"' "${case_dir}/verdict.json")
}

# Writes results/credential-renewal-progress.json from the latest verdict.
credential_renewal_progress() {
    local case_dir="${credential_renewal_dir}"
    jq --argjson port "${credential_renewal_port}" --argjson hold "${credential_renewal_hold_seconds}" \
        --slurpfile issued "${case_dir}/issued.json" --slurpfile signals "${case_dir}/signals.json" '
        {evidence_class: "node file reloads asked for by SIGHUP under continuous Kafka traffic across three nodes: files that did not change, interconnect credentials renewed from the run authority, a key that does not match its certificate, and its correction",
         port: $port, hold_seconds: $hold, issued: $issued[0], signals: $signals[0],
         verdict, symptoms, steps, cluster, delivery,
         evidence: {verdict: "credential-renewal/verdict.json", symptoms: "results/symptoms.json",
                    steps: "credential-renewal/steps", node_events: "credential-renewal/node-events.ndjson",
                    events_window: "credential-renewal/events-window.json",
                    negative_outcomes: {before: "credential-renewal/negative-outcomes-before.json",
                                        after: "credential-renewal/negative-outcomes-after.json"},
                    delivery: "credential-renewal/delivery.json",
                    findings: "credential-renewal/findings.ndjson"}}' "${case_dir}/verdict.json" \
        >"${artifact_dir}/results/credential-renewal-progress.json"
}

run_credential_renewal() {
    local case_dir="${credential_renewal_dir}"
    mkdir -p "${case_dir}/steps"
    [[ "${node_count}" == 3 ]] || credential_renewal_fail setup 'credential-renewal requires three nodes'
    recovery_traffic_startup "${case_dir}"

    failure_category=controller
    phase 'credential renewal: error-event observers and the certificate probe'
    events_observer_prepare "${case_dir}" \
        || credential_renewal_fail controller "the error-event observers' quiet domain could not be created; see credential-renewal/observer-*.txt"
    events_observer_start "${case_dir}" \
        || credential_renewal_fail controller 'the error-event observers did not attach'
    compose up --detach --no-deps certificate-probe >"${case_dir}/certificate-probe-up.txt" 2>&1 \
        || credential_renewal_fail controller 'the certificate probe helper did not start; see credential-renewal/certificate-probe-up.txt'

    failure_category=product
    phase 'credential renewal: settled cluster and the certificates the nodes were started with'
    wait_for 'settled, connected cluster before the reloads' "${credential_renewal_settle_bound}" \
        observe_partition_roles "${case_dir}/before" \
        || credential_renewal_fail product 'the cluster did not settle and connect before the reloads'
    credential_renewal_roles "${case_dir}/before" "${case_dir}/roles-before.json"
    failure_category=controller
    local host
    for host in "${node_hosts[@]}"; do
        credential_renewal_issued["${host}"]="$(credential_certificate_sha256 "${artifact_dir}/tls/node-${host##*-}.pem")" \
            || credential_renewal_fail controller "the certificate ${host} was started with cannot be read"
    done
    jq -n --arg one "${credential_renewal_issued[nervix-1]}" --arg two "${credential_renewal_issued[nervix-2]}" \
        --arg three "${credential_renewal_issued[nervix-3]}" \
        '{"nervix-1": $one, "nervix-2": $two, "nervix-3": $three}' >"${case_dir}/issued.json"
    local node_ids=()
    for host in "${node_hosts[@]}"; do
        node_ids+=("$(owned_service_container "${host}")")
    done
    run_bounded 20 docker inspect "${node_ids[@]}" >"${case_dir}/nodes-before.json"
    credential_renewal_counters before
    local window_since_ns
    window_since_ns="$(date +%s%N)"

    failure_category=product
    credential_renewal_unchanged 1 "${credential_renewal_unchanged_host}"
    credential_renewal_renew 2 renewal "${credential_renewal_renewed_host}" \
        "${credential_renewal_issued[${credential_renewal_renewed_host}]}" "${credential_renewal_hold_seconds}"
    credential_renewal_refuse 3 "${credential_renewal_refused_host}"
    credential_renewal_renew 4 correction "${credential_renewal_refused_host}" \
        "${credential_renewal_issued[${credential_renewal_refused_host}]}" ""

    phase 'credential renewal: the cluster stayed whole'
    if wait_for 'settled, connected cluster after the reloads' "${credential_renewal_settle_bound}" \
        observe_partition_roles "${case_dir}/after"; then
        credential_renewal_roles "${case_dir}/after" "${case_dir}/roles-after.json"
    else
        jq -n '{settled: false}' >"${case_dir}/roles-after.json"
    fi
    failure_category=controller
    run_bounded 20 docker inspect "${node_ids[@]}" >"${case_dir}/nodes-after.json"
    docker_event_window "${window_since_ns}" "${case_dir}/node-events.ndjson" --role node \
        || credential_renewal_fail controller 'the live Docker event recording does not cover the reloads'
    local planned_args=()
    local container_id
    for container_id in "${credential_renewal_signalled[@]}"; do
        planned_args+=(--planned "${container_id}")
    done
    "${credential_renewal_verifier}" signals --events "${case_dir}/node-events.ndjson" "${planned_args[@]}" \
        --result "${case_dir}/signals.json" >"${case_dir}/signals.txt" 2>&1 \
        || credential_renewal_fail injection 'the node events do not hold exactly the SIGHUPs the steps sent; see credential-renewal/signals.json'
    credential_renewal_counters after
    events_observer_collect "${case_dir}" \
        || credential_renewal_fail controller "the error-event observers' transcripts could not be read"
    check_support_containers

    failure_category=product
    credential_renewal_judge
    credential_renewal_findings
    credential_renewal_progress
    recovery_final_boundary
}

# Run by run-baseline.sh once the shared ledger has read the whole output: the strict verdict of the
# baseline path, with the negative-outcome counters and the error-event observers of the reloads'
# window as inputs, joins the scenario's verdict. Every symptom it names is a recovery finding.
credential_renewal_delivery_verdict() {
    local case_dir="${credential_renewal_dir}"
    local transcripts=()
    local host
    for host in "${node_hosts[@]}"; do
        transcripts+=(--events "${case_dir}/events-${host}.log")
    done
    local status=0
    "${script_dir}/verify-strict-delivery.sh" \
        --output "${artifact_dir}/traffic/observed-output.ndjson" \
        --source "baseline=${artifact_dir}/traffic/accepted-input.ndjson" \
        --negative-outcomes "${case_dir}/negative-outcomes-before.json" "${case_dir}/negative-outcomes-after.json" \
        --events-window "${case_dir}/events-window.json" "${transcripts[@]}" \
        --result "${case_dir}/delivery.json" >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) \
        || credential_renewal_fail observation 'the strict delivery evidence of the reloads cannot be judged; see credential-renewal/delivery.txt'
    credential_renewal_judge "${case_dir}/delivery.json"
    credential_renewal_findings "${case_dir}/delivery.json"
    credential_renewal_progress
    # A violation the shared ledger finds next is one of the product's.
    failure_category=product
}
