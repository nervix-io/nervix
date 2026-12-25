#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# moved-partition scenario: customers whose branches begin while the partition that decides about
# branches moves to another node, judged by what a deduplicator still remembers of them.
#
# The domain chaos_moved installs fixtures/moved-partition.plexus: an acknowledged Kafka source and
# one without acknowledgements feed a deduplicator that drops a customer's repeated payment, and
# every customer is a branch of its own. The parametrizer has one partition, whose node alone
# decides which branches live. The sources, the relays, the deduplicator and the emitter run on the
# leader, which stays cordoned, and the partition runs on one of the two followers. Every link
# between two nodes takes 25 ms each way, as between servers of different regions. Then the run
# makes the same move three times, from one follower to the other and back:
#
#   burst   the first payment of several hundred customers no node has seen, from each source
#   drain   DRAIN NODE of the partition's node while those customers still wait for their branches
#   return  UNCORDON NODE of the drained node, so that the next round can move the partition back
#
# A new branch takes a round trip or two over the slow links, so the burst outlasts the drain, and
# branches begin at every moment of the move: before the partition's list of branches is copied to
# the other node, between that copy and the switch, and after it. The links then heal, and every
# customer's payment is sent a second time. The deduplicator drops it as long as the customer still
# has the branch that saw the first one. A branch that began between the copy and the switch, and
# that the new owner never heard of, is gone. What it had seen is forgotten, so the second payment
# passes, and a first payment that was still on its way to it is refused, which the source without
# acknowledgements never sends again.
#
# The verdict is strict: the output holds the first payment of every customer exactly once and no
# second one, no source hears a negative answer, and no drain is refused. branches-forgotten names
# the customers whose second payment passed, whether or not the first one had.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=node-faults.sh
source "${script_dir}/node-faults.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"

moved_partition_domain=chaos_moved
moved_partition_parametrizer=by_moved_customer
moved_partition_graph='INGESTOR moved_ack, INGESTOR moved_no_ack, RELAY moved_payments, DEDUPLICATOR moved_dedup, RELAY moved_unique, EMITTER moved_out'
moved_partition_output_topic=chaos_moved_output
moved_partition_sources=(ack no_ack)
moved_partition_rounds=3
# The new customers of each source in one round.
moved_partition_customers=400
moved_partition_link_delay_ms=25
# The longest a link may stay slow if the controller never heals it.
moved_partition_link_lifetime=900
moved_partition_settle_bound=240
# The node that runs the partition now.
moved_partition_node=""
# The first payments the sources were given so far, over both sources and every round.
moved_partition_produced=0
# Whether a drain was refused, which ends the rounds.
moved_partition_refused=false

moved_partition_fail() {
    recovery_fail "$@"
}

moved_partition_cli() {
    run_cli "${moved_partition_domain}" "$1"
}

# The node the drain whose answer is in FILE moved the partition to, or nothing when it did not move
# it. SHOW CLUSTER STATUS does not list the partitions of a parametrizer, but a drain names each unit
# it moved.
moved_partition_destination() {
    sed -n "s/^- kind=parametrizer name=${moved_partition_parametrizer} from=[^ ]* to=\([^ ]*\) .*\$/\1/p" "$1"
}

# Writes the payments of ROUND's customers of SOURCE to FILE, as their first ones or AGAIN.
moved_partition_fixture() {
    local source="$1"
    local round="$2"
    local again="$3"
    local file="$4"
    jq -nc --arg run_id "${run_id}" --arg source "${source}" --argjson round "${round}" \
        --argjson count "${moved_partition_customers}" --argjson again "${again}" \
        -f "${script_dir}/fixtures/generate-moved-partition.jq" >"${file}"
}

# Produces the first payment of every new customer of ROUND to both sources.
moved_partition_produce() {
    local round="$1"
    local source
    for source in "${moved_partition_sources[@]}"; do
        local fixture="${artifact_dir}/fixtures/moved-partition-${source}-${round}.ndjson"
        moved_partition_fixture "${source}" "${round}" false "${fixture}"
        burst_load_produce "moved-partition-${source}" "chaos_moved_${source}_input" "${fixture}"
        moved_partition_produced=$((moved_partition_produced + moved_partition_customers))
    done
}

# Produces every customer's payment a second time, all rounds in one burst for each source.
moved_partition_repeat() {
    local source round
    for source in "${moved_partition_sources[@]}"; do
        local fixture="${artifact_dir}/fixtures/moved-partition-${source}-again.ndjson"
        : >"${fixture}"
        for ((round = 1; round <= moved_partition_rounds; round++)); do
            [[ -e "${artifact_dir}/fixtures/moved-partition-${source}-${round}.ndjson" ]] || continue
            moved_partition_fixture "${source}" "${round}" true "${fixture}.round"
            cat "${fixture}.round" >>"${fixture}"
        done
        rm -f "${fixture}.round"
        burst_load_produce "moved-partition-${source}" "chaos_moved_${source}_input" "${fixture}"
    done
}

moved_partition_cordon() {
    local case_dir="$1"
    local statement="$2"
    local node="$3"
    cli_command "${statement} NODE ${node};" >>"${case_dir}/cordons.txt" 2>&1 \
        || moved_partition_fail product "${statement} NODE ${node} failed; see moved-partition/cordons.txt"
}

# Installs the graph and gives every node its part. A partition cannot be relocated, so the graph is
# created while only one follower takes new units, which puts all of it there. Everything but the
# partition then moves onto the leader, which stays cordoned, so a drain of the partition's node can
# move the partition to the other follower only and moves nothing else of this domain. The leader
# drives every step of a move, so each step crosses a slow link.
moved_partition_install() {
    local case_dir="$1"
    cli_command 'SHOW CLUSTER STATUS;' >"${case_dir}/cluster-status.txt" 2>&1 \
        || moved_partition_fail observation 'the cluster status could not be read'
    local leader node
    local followers=()
    leader="$(status_value "${case_dir}/cluster-status.txt" raft.current_leader)"
    for node in "${node_names[@]}"; do
        [[ "${node}" == "${leader}" ]] || followers+=("${node}")
    done
    [[ "${#followers[@]}" -eq 2 ]] \
        || moved_partition_fail observation "the cluster reports '${leader}' as its leader"
    moved_partition_node="${followers[0]}"
    jq -n --arg graph "${leader}" --arg partition "${moved_partition_node}" --arg other "${followers[1]}" \
        '{graph: $graph, partition: $partition, other: $other}' >"${case_dir}/nodes.json"
    moved_partition_cordon "${case_dir}" CORDON "${leader}"
    moved_partition_cordon "${case_dir}" CORDON "${followers[1]}"
    cli_command "CREATE UNPACED DOMAIN ${moved_partition_domain};" >"${case_dir}/create-domain.txt" 2>&1
    cp "${script_dir}/fixtures/moved-partition.plexus" "${artifact_dir}/fixtures/moved-partition.plexus"
    moved_partition_cli "$(<"${artifact_dir}/fixtures/moved-partition.plexus")" \
        >"${case_dir}/configure-plexus.txt" 2>&1
    moved_partition_cordon "${case_dir}" UNCORDON "${leader}"
    moved_partition_cordon "${case_dir}" UNCORDON "${followers[1]}"
    moved_partition_cli "RELOCATE ${moved_partition_graph} ONTO NODE ${leader} IGNORE PREFERENCES;" \
        >"${case_dir}/place.txt" 2>&1 \
        || moved_partition_fail product "the graph could not be placed on ${leader}; see moved-partition/place.txt"
    moved_partition_cordon "${case_dir}" CORDON "${leader}"
}

# Drains the partition's node while ROUND's new customers wait for their branches. Appends the
# round's record to CASE_DIR/rounds.ndjson: what the drain answered, where it moved the partition
# from and to, and how many first payments were delivered before it began and after it answered, out
# of those the sources held by then. A refused drain sets moved_partition_refused.
moved_partition_round() {
    local case_dir="$1"
    local round="$2"
    local round_dir="${case_dir}/round-${round}"
    mkdir -p "${round_dir}"
    phase "moved partition: round ${round}"
    local from="${moved_partition_node}"
    local to
    moved_partition_produce "${round}"
    local delivered_before delivered_after
    delivered_before="$(topic_end_offset "${moved_partition_output_topic}")" \
        || moved_partition_fail observation "the output's end could not be read before the drain of round ${round}"
    local answer=succeeded
    local started_ms elapsed_ms
    started_ms="$(epoch_ms)"
    cli_command "DRAIN NODE ${from};" >"${round_dir}/drain.txt" 2>&1 || answer=failed
    elapsed_ms="$(($(epoch_ms) - started_ms))"
    delivered_after="$(topic_end_offset "${moved_partition_output_topic}")" \
        || moved_partition_fail observation "the output's end could not be read after the drain of round ${round}"
    to="$(moved_partition_destination "${round_dir}/drain.txt")"
    jq -nc --argjson round "${round}" --arg answer "${answer}" --arg from "${from}" --arg to "${to}" \
        --argjson produced "${moved_partition_produced}" \
        --argjson delivered_before "${delivered_before}" --argjson delivered_after "${delivered_after}" \
        --argjson elapsed_ms "${elapsed_ms}" \
        '{round: $round, answer: $answer, from: $from, to: $to, produced: $produced,
          delivered_before: $delivered_before, delivered_after: $delivered_after,
          elapsed_ms: $elapsed_ms}' >>"${case_dir}/rounds.ndjson"
    moved_partition_cordon "${case_dir}" UNCORDON "${from}"
    if [[ "${answer}" != succeeded ]]; then
        moved_partition_refused=true
    elif [[ -n "${to}" ]]; then
        moved_partition_node="${to}"
    fi
}

# Every drain that succeeded must have moved the partition, and first payments must have been
# delivered while it ran and still have been waiting when it answered. Otherwise branches did not
# begin throughout the move, and the run did not exercise what it is for.
moved_partition_exercised() {
    local case_dir="$1"
    jq -es 'length > 0 and all(.[]; .answer != "succeeded"
        or (.to != "" and .delivered_before < .delivered_after and .delivered_after < .produced))' \
        "${case_dir}/rounds.ndjson" >/dev/null
}

# True once every source committed everything its topic holds and the output did not grow for three
# observations in a row, two seconds apart. Appends each observation to CASE_DIR/settle.ndjson.
moved_partition_settled_ends=()
moved_partition_settled() {
    local case_dir="$1"
    local step="$2"
    local confirmed=true
    local source end committed
    local sources='{}'
    for source in "${moved_partition_sources[@]}"; do
        end="$(topic_end_offset "chaos_moved_${source}_input")" || return 1
        committed="$(burst_load_committed "chaos_moved_${source}" "chaos_moved_${source}_input")" || return 1
        sources="$(jq -c --arg source "${source}" --argjson end "${end}" --argjson committed "${committed}" \
            '.[$source] = {end: $end, committed: $committed}' <<<"${sources}")"
        if ((committed != end)); then
            confirmed=false
        fi
    done
    end="$(topic_end_offset "${moved_partition_output_topic}")" || return 1
    jq -nc --argjson at_ms "$(epoch_ms)" --arg step "${step}" --argjson sources "${sources}" \
        --argjson delivered "${end}" --argjson expected "${moved_partition_produced}" \
        '{at_ms: $at_ms, step: $step, sources: $sources, delivered: $delivered, expected: $expected}' \
        >>"${case_dir}/settle.ndjson"
    if [[ "${confirmed}" != true ]]; then
        moved_partition_settled_ends=()
        sleep 1
        return 1
    fi
    moved_partition_settled_ends+=("${end}")
    local count="${#moved_partition_settled_ends[@]}"
    if ((count >= 3)) && [[ "${moved_partition_settled_ends[count - 1]}" == "${moved_partition_settled_ends[count - 2]}" ]] \
        && [[ "${moved_partition_settled_ends[count - 1]}" == "${moved_partition_settled_ends[count - 3]}" ]]; then
        return 0
    fi
    sleep 1
    return 1
}

# Waits until STEP settled. A step that does not is recorded and the run goes on: the verdict judges
# what the output holds.
moved_partition_settle() {
    local case_dir="$1"
    local step="$2"
    moved_partition_settled_ends=()
    wait_for "moved-partition ${step} settled" "${moved_partition_settle_bound}" \
        moved_partition_settled "${case_dir}" "${step}" \
        || jq -nc --arg step "${step}" '{step: $step, settled: false}' >>"${case_dir}/unsettled.ndjson"
}

moved_partition_negative_snapshot() {
    local case_dir="$1"
    local label="$2"
    capture_all_metrics "${case_dir}/metrics-${label}" \
        || moved_partition_fail observation "could not capture the node metrics ${label}"
    "${script_dir}/negative-outcomes.sh" snapshot --domain "${moved_partition_domain}" \
        --ingestor moved_ack --ingestor moved_no_ack --emitter moved_out \
        --output "${case_dir}/negative-outcomes-${label}.json" \
        "${case_dir}/metrics-${label}"/metrics-*.txt \
        || moved_partition_fail observation "could not read the negative-outcome counters ${label}"
}

# Reads what every source accepted and everything the output holds into CASE_DIR.
moved_partition_collect() {
    local case_dir="$1"
    local source end
    for source in "${moved_partition_sources[@]}"; do
        burst_load_accepted "moved-partition-${source}" "chaos_moved_${source}_input" \
            "${case_dir}/accepted-${source}.ndjson" \
            || moved_partition_fail observation "the accepted-input ledger of the ${source} source could not be read"
    done
    end="$(topic_end_offset "${moved_partition_output_topic}")" \
        || moved_partition_fail observation 'the output boundary could not be read'
    if ((end > 0)); then
        kcat -q -b broker:9092 -C -t "${moved_partition_output_topic}" -p 0 -o beginning -c "${end}" \
            >"${case_dir}/delivered.ndjson" 2>"${case_dir}/delivered.stderr" \
            || moved_partition_fail observation 'the output ledger could not be read'
    else
        : >"${case_dir}/delivered.ndjson"
    fi
    [[ "$(wc -l <"${case_dir}/delivered.ndjson")" -eq "${end}" ]] \
        || moved_partition_fail observation "the output ledger does not hold its ${end} payments"
}

# Judges CASE_DIR's round records, ledgers and counters into CASE_DIR/verdict.json.
moved_partition_judge() {
    local case_dir="$1"
    local source keep
    local strict_sources=()
    for source in "${moved_partition_sources[@]}"; do
        jq -sc -f "${script_dir}/moved-partition-expected.jq" "${case_dir}/accepted-${source}.ndjson" \
            >"${case_dir}/first-${source}.ndjson"
        # The strict verdict takes no underscore in the name of a source.
        strict_sources+=(--source "${source//_/-}=${case_dir}/first-${source}.ndjson")
    done
    for keep in repeats rest; do
        jq -nc --arg keep "${keep}" --slurpfile delivered "${case_dir}/delivered.ndjson" \
            --slurpfile accepted <(cat "${case_dir}"/accepted-*.ndjson) \
            --slurpfile first <(cat "${case_dir}"/first-*.ndjson) \
            -f "${script_dir}/moved-partition-repeats.jq" >"${case_dir}/delivered-${keep}.ndjson" \
            || moved_partition_fail observation 'the repeated payments could not be told from the first ones'
    done
    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${case_dir}/delivered-rest.ndjson" \
        --result "${case_dir}/delivery.json" "${strict_sources[@]}" \
        --negative-outcomes "${case_dir}/negative-outcomes-before.json" "${case_dir}/negative-outcomes-after.json" \
        >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || moved_partition_fail observation 'the delivery ledger could not be verified; see moved-partition/delivery.txt'
    jq -n --slurpfile repeats "${case_dir}/delivered-repeats.ndjson" \
        --slurpfile delivery "${case_dir}/delivery.json" --slurpfile rounds "${case_dir}/rounds.ndjson" \
        -f "${script_dir}/verify-moved-partition.jq" >"${case_dir}/verdict.json" \
        || moved_partition_fail observation 'could not judge the moved-partition evidence'
}

# Judges the run and records each symptom as a finding.
moved_partition_verify() {
    local case_dir="$1"
    phase 'moved partition: verdict'
    failure_category=observation
    moved_partition_exercised "${case_dir}" \
        || moved_partition_fail observation 'a drain did not move the partition while branches began; see moved-partition/rounds.ndjson'
    moved_partition_collect "${case_dir}"
    moved_partition_judge "${case_dir}"
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    local symptom
    while IFS= read -r symptom; do
        recovery_finding "${case_dir}" "${symptom}; see moved-partition/verdict.json"
    done < <(jq -r '.symptoms[] | .name + (if .count then " (\(.count))" else "" end)
        + (if .round then " in round \(.round)" else "" end)' "${case_dir}/verdict.json")
}

run_moved_partition() {
    local case_dir="${artifact_dir}/moved-partition"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"

    phase 'moved partition: install and place the graph'
    failure_category=product
    moved_partition_install "${case_dir}"
    moved_partition_cli 'START;' >"${case_dir}/start.txt" 2>&1
    moved_partition_negative_snapshot "${case_dir}" before

    phase 'moved partition: slow links'
    node_fault_slow_links "${case_dir}" "${moved_partition_link_delay_ms}" "${moved_partition_link_lifetime}"

    local round
    for ((round = 1; round <= moved_partition_rounds; round++)); do
        moved_partition_round "${case_dir}" "${round}"
        [[ "${moved_partition_refused}" == false ]] || break
    done

    phase 'moved partition: every payment a second time'
    node_fault_heal_links "${case_dir}"
    moved_partition_settle "${case_dir}" first
    moved_partition_repeat
    moved_partition_settle "${case_dir}" again
    moved_partition_negative_snapshot "${case_dir}" after

    moved_partition_verify "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/moved-partition-progress.json"
}
