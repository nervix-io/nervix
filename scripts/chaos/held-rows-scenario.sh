#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# held-rows scenario: the node that runs a reorderer is killed while the reorderer holds a burst of
# notifications that arrived out of order, and the node that takes the reorderer over must release
# every one of them in order.
#
# The domain chaos_held installs fixtures/held-rows.plexus. An acknowledged Kafka source and a
# source without acknowledgements each send one burst of notifications, alternating between two
# branches, and every branch's order runs through both sources (fixtures/generate-held-rows.jq). The
# ingestors run on node-1, the reorderer alone on node-3 and the emitter on node-2, so the kill takes
# nothing but what the reorderer holds. The cluster keeps one state replica, and it saves runtime
# state only every ten minutes, so a node other than the owner holds the notifications only when it
# follows what the reorderer publishes:
#
#   burst     both sources send their notifications at once, and the reorderer holds all of them
#   publish   the run holds for many publication intervals, so the last publication names every one
#   kill      SIGKILL of node-3, before any notification is due
#   takeover  a surviving node takes the reorderer over, and node-3 returns from its own volume
#   release   the notifications come due and leave
#
# The verdict is strict (verify-held-rows.jq): every notification of both sources is delivered, those
# of the source without acknowledgements exactly once, and the first deliveries of each branch leave
# in the order of their sequences. The acknowledged source sends again what the lost node had not
# confirmed, so only its notifications may arrive a second time, and the verdict counts each. An
# image that keeps held rows in one node's memory loses those of the source without acknowledgements,
# which the verdict names as missing-records.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=node-faults.sh
source "${script_dir}/node-faults.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"

held_rows_domain=chaos_held
held_rows_reorderer=held_notifications
held_rows_output_topic=chaos_held_output
held_rows_sources=(ack no_ack)
# The notifications each source sends to each of its two branches, and the stride that puts them out
# of order, which shares no factor with their count.
held_rows_per_branch=250
held_rows_stride=97
held_rows_total=$((held_rows_per_branch * 2 * ${#held_rows_sources[@]}))
held_rows_intake_node='node-1'
held_rows_emitter_node='node-2'
held_rows_owner_node='node-3'
# How long the fixture's reorderer holds a notification: its MAX TIME and its route's FLUSH EACH.
held_rows_release_ms=120000
# How long the run holds once the reorderer has every notification. A state publication takes one
# second, so the last one names them all long before the hold ends.
held_rows_publish_hold_seconds=10
# The kill must land this long before the first notification is due.
held_rows_kill_margin_ms=15000
held_rows_outage_seconds=20
# External bounds, in seconds.
held_rows_placement_bound=60
held_rows_held_bound=60
held_rows_takeover_bound=120
held_rows_settle_bound=420

held_rows_fail() {
    recovery_fail "$@"
}

held_rows_cli() {
    run_cli "${held_rows_domain}" "$1"
}

held_rows_topic() {
    printf 'chaos_held_%s_input\n' "$1"
}

# Writes the burst of SOURCE to FILE, from fixtures/generate-held-rows.jq.
held_rows_fixture() {
    jq -nc --arg run_id "${run_id}" --arg source "$1" --argjson count "${held_rows_per_branch}" \
        --argjson stride "${held_rows_stride}" -f "${script_dir}/fixtures/generate-held-rows.jq" >"$2"
}

# Describes the reorderer into PREFIX.txt, and its owner and the rows it holds into PREFIX.json. An
# owner that cannot say how many rows it holds yet has the count null.
held_rows_observe() {
    local prefix="$1"
    held_rows_cli "DESCRIBE REORDERER ${held_rows_reorderer};" >"${prefix}.txt" 2>&1 || return 1
    awk -F ': ' '
        $1 == "owner" { owner = $2 }
        $1 == "branches" { branches = $2 }
        $1 == "rows" { rows = $2 }
        END { printf "%s\t%s\t%s\n", owner, branches, rows }
    ' "${prefix}.txt" | jq -R --argjson at_ms "$(epoch_ms)" '
        split("\t") as [$owner, $branches, $rows]
        | {at_ms: $at_ms, owner: $owner, branches: ($branches | tonumber? // null),
           rows: ($rows | tonumber? // null)}' >"${prefix}.json" || return 1
    jq -e '.owner != ""' "${prefix}.json" >/dev/null
}

# True once the reorderer runs on its planned node.
held_rows_placed() {
    held_rows_observe "$1" || return 1
    jq -e --arg owner "${held_rows_owner_node}" '.owner == $owner' "$1.json" >/dev/null
}

# True once the planned owner holds every notification of the run.
held_rows_all_held() {
    held_rows_observe "$1" || return 1
    jq -e --arg owner "${held_rows_owner_node}" --argjson rows "${held_rows_total}" \
        '.owner == $owner and .branches == 2 and .rows == $rows' "$1.json" >/dev/null
}

# True once a node other than the lost owner runs the reorderer.
held_rows_taken_over() {
    held_rows_observe "$1" || return 1
    jq -e --arg lost "${held_rows_owner_node}" '.owner != $lost' "$1.json" >/dev/null
}

# Immediately before the kill: the owner still holds every notification, nothing has left, and the
# first release is still ahead.
held_rows_before_fault() {
    held_rows_all_held "${held_rows_case_dir}/before-kill" \
        || held_rows_fail injection "${held_rows_owner_node} no longer holds every notification; see held-rows/before-kill.txt"
    local released
    released="$(topic_end_offset "${held_rows_output_topic}")" \
        || held_rows_fail controller 'the output boundary before the kill could not be read'
    local age_ms=$(($(epoch_ms) - held_rows_burst_ms))
    jq -n --argjson released "${released}" --argjson age_ms "${age_ms}" \
        --argjson release_ms "${held_rows_release_ms}" \
        '{released_before_kill: $released, burst_age_ms: $age_ms, held_for_ms: $release_ms}' \
        >"${held_rows_case_dir}/before-kill-boundary.json"
    ((released == 0)) \
        || held_rows_fail injection "${released} notifications left the reorderer before its owner was killed"
    ((age_ms < held_rows_release_ms - held_rows_kill_margin_ms)) \
        || held_rows_fail injection "the burst is ${age_ms} ms old, too close to its release to kill the owner before it"
}

# While the owner is down: a surviving node takes the reorderer over. What it holds at its first
# answer is evidence, never judged: the acknowledged source adds what it sends again.
held_rows_during_fault() {
    failure_category=product
    wait_for 'the reorderer on a surviving node' "${held_rows_takeover_bound}" \
        held_rows_taken_over "${held_rows_case_dir}/taken-over" \
        || held_rows_fail product 'no surviving node took the reorderer over; see held-rows/taken-over.txt'
}

# True once the acknowledged source confirmed everything it read and the output has not moved for
# three observations in a row. Appends each observation to CASE_DIR/settle.ndjson.
held_rows_ends=()
held_rows_settled() {
    local case_dir="$1"
    local end committed output_end
    end="$(topic_end_offset "$(held_rows_topic ack)")" || return 1
    committed="$(burst_load_committed chaos_held_ack "$(held_rows_topic ack)")" || return 1
    output_end="$(topic_end_offset "${held_rows_output_topic}")" || return 1
    held_rows_ends+=("${output_end}")
    jq -nc --argjson at_ms "$(epoch_ms)" --argjson end "${end}" --argjson committed "${committed}" \
        --argjson output_end "${output_end}" \
        '{at_ms: $at_ms, ack_end: $end, ack_committed: $committed, output_end: $output_end}' \
        >>"${case_dir}/settle.ndjson"
    local count="${#held_rows_ends[@]}"
    if ((committed != end || count < 3)) \
        || [[ "${held_rows_ends[$((count - 1))]}" != "${held_rows_ends[$((count - 2))]}" \
            || "${held_rows_ends[$((count - 2))]}" != "${held_rows_ends[$((count - 3))]}" ]]; then
        sleep 4
        return 1
    fi
}

# Judges OUTPUT against the accepted ledgers CASE_DIR/accepted-SOURCE.ndjson into
# CASE_DIR/verdict.json. Fails when the evidence cannot be judged, never for a failing verdict.
held_rows_judge() {
    local case_dir="$1"
    local output="$2"
    local source
    for source in "${held_rows_sources[@]}"; do
        # The dollars in this jq filter are jq variables, not shell expansion.
        # shellcheck disable=SC2016
        jq -c -n --slurpfile accepted "${case_dir}/accepted-${source}.ndjson" \
            '($accepted | map({key: .event_id, value: true}) | from_entries) as $ids
             | inputs | select($ids[.event_id] == true)' "${output}" >"${case_dir}/delivered-${source}.ndjson" \
            || return 1
        local repeats=()
        if [[ "${source}" == ack ]]; then repeats=(--allow-replay-duplicates); fi
        local status=0
        "${script_dir}/verify-ledger.sh" "${case_dir}/accepted-${source}.ndjson" \
            "${case_dir}/delivered-${source}.ndjson" "${case_dir}/ledger-${source}.json" \
            ${repeats[@]+"${repeats[@]}"} >"${case_dir}/ledger-${source}.txt" 2>&1 || status=$?
        ((status <= 1)) || return 1
    done
    # shellcheck disable=SC2016
    jq -c -n --slurpfile accepted <(cat "${case_dir}/accepted-ack.ndjson" "${case_dir}/accepted-no_ack.ndjson") \
        '($accepted | map({key: .event_id, value: true}) | from_entries) as $ids
         | inputs | select($ids[.event_id] != true)' "${output}" >"${case_dir}/unattributed.ndjson" || return 1
    jq -n --slurpfile ack "${case_dir}/ledger-ack.json" --slurpfile no_ack "${case_dir}/ledger-no_ack.json" \
        --slurpfile observed "${output}" --slurpfile unattributed "${case_dir}/unattributed.ndjson" \
        -f "${script_dir}/verify-held-rows.jq" >"${case_dir}/verdict.json"
}

# Judges the run into CASE_DIR/verdict.json and records each symptom as a finding.
held_rows_verify() {
    local case_dir="$1"
    phase 'held rows: verdict'
    failure_category=observation
    local source
    for source in "${held_rows_sources[@]}"; do
        burst_load_accepted "held-rows-${source}" "$(held_rows_topic "${source}")" \
            "${case_dir}/accepted-${source}.ndjson" \
            || held_rows_fail observation "the accepted-input ledger of the ${source} source could not be read"
    done
    local end
    end="$(topic_end_offset "${held_rows_output_topic}")" \
        || held_rows_fail observation 'the output boundary could not be read'
    if ((end > 0)); then
        kcat -q -b broker:9092 -C -t "${held_rows_output_topic}" -p 0 -o beginning -c "${end}" \
            >"${case_dir}/output.ndjson" 2>"${case_dir}/output.stderr" \
            || held_rows_fail observation 'the output could not be read'
    else
        : >"${case_dir}/output.ndjson"
    fi
    [[ "$(wc -l <"${case_dir}/output.ndjson")" -eq "${end}" ]] \
        || held_rows_fail observation "the output ledger does not hold its ${end} records"
    held_rows_judge "${case_dir}" "${case_dir}/output.ndjson" \
        || held_rows_fail observation 'the held-rows evidence could not be judged; see held-rows/ledger-*.txt'
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    local finding
    while IFS= read -r finding; do
        recovery_finding "${case_dir}" "${finding}; see held-rows/verdict.json"
    done < <(jq -r '.symptoms[] | "\(.name): \(del(.name) | tojson)"' "${case_dir}/verdict.json")
}

run_held_rows() {
    local case_dir="${artifact_dir}/held-rows"
    mkdir -p "${case_dir}/crash"
    held_rows_case_dir="${case_dir}"
    recovery_traffic_startup "${case_dir}"

    phase 'held rows: graph installation and placement'
    failure_category=product
    cli_command "CREATE UNPACED DOMAIN ${held_rows_domain};" >"${case_dir}/create-domain.txt" 2>&1 \
        || held_rows_fail product "the domain ${held_rows_domain} could not be created"
    cp "${script_dir}/fixtures/held-rows.plexus" "${artifact_dir}/fixtures/held-rows.plexus"
    held_rows_cli "$(<"${artifact_dir}/fixtures/held-rows.plexus")" >"${case_dir}/configure-plexus.txt" 2>&1 \
        || held_rows_fail product 'the held-rows graph could not be installed; see held-rows/configure-plexus.txt'
    held_rows_cli "RELOCATE INGESTOR held_ack, INGESTOR held_no_ack, RELAY held_incoming ONTO NODE ${held_rows_intake_node} IGNORE PREFERENCES;" \
        >"${case_dir}/place-intake.txt" 2>&1 \
        || held_rows_fail product 'the intake could not be placed; see held-rows/place-intake.txt'
    held_rows_cli "RELOCATE RELAY held_ordered, EMITTER held_out ONTO NODE ${held_rows_emitter_node} IGNORE PREFERENCES;" \
        >"${case_dir}/place-emitter.txt" 2>&1 \
        || held_rows_fail product 'the emitter could not be placed; see held-rows/place-emitter.txt'
    held_rows_cli "RELOCATE REORDERER ${held_rows_reorderer} ONTO NODE ${held_rows_owner_node} IGNORE PREFERENCES;" \
        >"${case_dir}/place-reorderer.txt" 2>&1 \
        || held_rows_fail product 'the reorderer could not be placed; see held-rows/place-reorderer.txt'
    wait_for "the reorderer on ${held_rows_owner_node}" "${held_rows_placement_bound}" \
        held_rows_placed "${case_dir}/placed" \
        || held_rows_fail product 'the reorderer did not report its planned owner; see held-rows/placed.txt'
    held_rows_cli 'START;' >"${case_dir}/start.txt" 2>&1 \
        || held_rows_fail product "START of ${held_rows_domain} was not acknowledged; see held-rows/start.txt"

    phase 'held rows: burst of both sources'
    failure_category=controller
    local source
    for source in "${held_rows_sources[@]}"; do
        held_rows_fixture "${source}" "${artifact_dir}/fixtures/held-rows-${source}.ndjson" \
            || held_rows_fail controller "the burst of the ${source} source could not be generated"
    done
    held_rows_burst_ms="$(epoch_ms)"
    for source in "${held_rows_sources[@]}"; do
        burst_load_produce "held-rows-${source}" "$(held_rows_topic "${source}")" \
            "${artifact_dir}/fixtures/held-rows-${source}.ndjson" \
            || held_rows_fail controller "the burst of the ${source} source was not produced at once"
    done

    phase 'held rows: every notification held and published'
    failure_category=product
    wait_for "the reorderer holding ${held_rows_total} notifications" "${held_rows_held_bound}" \
        held_rows_all_held "${case_dir}/held" \
        || held_rows_fail product 'the reorderer did not hold every notification; see held-rows/held.txt'
    held_rows_cli 'DESCRIBE PARAMETRIZER by_held_key;' >"${case_dir}/parametrizer.txt" 2>&1 || true
    sleep "${held_rows_publish_hold_seconds}"

    phase "held rows: SIGKILL of ${held_rows_owner_node}"
    local owner_host="nervix-${held_rows_owner_node#node-}"
    node_fault_kill "${case_dir}/crash" "${owner_host}" "${held_rows_outage_seconds}" \
        held_rows_before_fault held_rows_during_fault
    node_fault_check_events "${case_dir}/crash"

    phase 'held rows: release'
    failure_category=product
    local settled=false
    if wait_for 'the acknowledged source confirmed and the output settled' "${held_rows_settle_bound}" \
        held_rows_settled "${case_dir}"; then
        settled=true
    fi
    check_support_containers

    held_rows_verify "${case_dir}"
    if [[ "${settled}" != true && "$(jq -r '.verdict' "${case_dir}/verdict.json")" == pass ]]; then
        held_rows_fail observation "the acknowledged source did not settle within ${held_rows_settle_bound}s; see held-rows/settle.ndjson"
    fi
    recovery_final_boundary
    jq -n --arg domain "${held_rows_domain}" --argjson per_branch "${held_rows_per_branch}" \
        --argjson burst_ms "${held_rows_burst_ms}" --argjson fault_ms "${node_fault_started_ms}" \
        --argjson settled "${settled}" \
        --slurpfile before "${case_dir}/before-kill.json" --slurpfile after "${case_dir}/taken-over.json" \
        --slurpfile verdict "${case_dir}/verdict.json" '
        {domain: $domain, notifications_per_source_and_branch: $per_branch,
         held_before_kill: $before[0], taken_over: $after[0],
         burst_age_at_kill_ms: ($fault_ms - $burst_ms),
         takeover_observed_after_ms: ($after[0].at_ms - $fault_ms), settled: $settled,
         sent_again: $verdict[0].sent_again, order: $verdict[0].order,
         verdict: $verdict[0].verdict, symptoms: $verdict[0].symptoms}' \
        >"${artifact_dir}/results/held-rows-progress.json"
}
