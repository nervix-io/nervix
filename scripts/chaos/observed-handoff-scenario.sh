#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# observed-handoff scenario: a committed change that moves a running reader to other nodes while the
# leader observes the reader's topic again, judged by a strict delivery ledger.
#
# The domain chaos_observed installs fixtures/observed-handoff.plexus: a Kafka reader that keeps its
# offsets in the domain and runs one instance for each of its topic's 32 partitions, each instance on
# the node of that partition of the relay it writes, and an emitter that delivers every record. Every
# link between two nodes takes 25 ms each way, as between servers of different regions. Then the run
# makes one change three times:
#
#   gather  RELOCATE puts the relay, and with it every reader instance, on one follower, and CORDON
#           NODE keeps new work off that node
#   change  one transaction sets the client.id of the reader's Kafka client and creates an emitter
#           with INSTANCES PER PARTITION, each instance on the node of one relay partition
#   burst   one record for every partition of the topic
#
# The new emitter cannot run on the cordoned node, so the transaction moves every relay partition and
# every reader instance to the leader and the other follower. Once it committed, the leader activates
# the moved units one after another, one round trip for each unit of the other follower. The changed
# client is another configuration of the reader's source, so the leader observes the topic again as
# soon as the transaction commits, and publishes what it observed while most of the units still wait
# for their activation. No owner changes by that publication, so every unit must activate on the node
# the transaction moved it to, with the position it handed over.
#
# The verdict is strict: every record delivered exactly once, no change that committed reported as
# failed, and every burst delivered within its bound. A change that does not deliver its burst is the
# last one the run makes.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=node-faults.sh
source "${script_dir}/node-faults.sh"

observed_handoff_domain=chaos_observed
observed_handoff_input_topic=chaos_observed_input
observed_handoff_output_topic=chaos_observed_output
observed_handoff_partitions=32
observed_handoff_changes=3
observed_handoff_link_delay_ms=25
# The longest a link may stay slow if the controller never heals it.
observed_handoff_link_lifetime=900
# The longest a burst may take to arrive. A healthy domain delivers one within a few seconds.
observed_handoff_settle_bound=60
# How long the run waits for a late repetition after the last burst arrived.
observed_handoff_quiet_seconds=10
# The records the source holds, over every burst.
observed_handoff_produced=0
# Whether a change already failed or left its burst undelivered, which ends the changes.
observed_handoff_broken=false

observed_handoff_fail() {
    recovery_fail "$@"
}

observed_handoff_cli() {
    run_cli "${observed_handoff_domain}" "$1"
}

observed_handoff_host() {
    printf 'nervix-%s\n' "${1#node-}"
}

observed_handoff_link_name() {
    printf '%s-link-%s\n' "${run_id}" "$1"
}

# The records every partition of the input topic holds, summed.
observed_handoff_input_end() {
    local listing
    listing="$(broker_offset_query /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server broker:9092 \
        --topic "${observed_handoff_input_topic}" 2>/dev/null)" || return 1
    awk -F: -v topic="${observed_handoff_input_topic}" -v partitions="${observed_handoff_partitions}" '
        $1 == topic && $2 ~ /^[0-9]+$/ && $3 ~ /^[0-9]+$/ { seen++; sum += $3 }
        END { if (seen != partitions) { exit 1 } print sum }
    ' <<<"${listing}"
}

# Produces burst BURST: one record to every partition of the input topic, each with a kcat call of
# its own inside one container, because kcat writes one named partition per call. The topic must end
# exactly that many records further on.
observed_handoff_produce() {
    local burst="$1"
    local fixture="${artifact_dir}/fixtures/observed-handoff-${burst}.ndjson"
    jq -nc --arg run_id "${run_id}" --argjson burst "${burst}" \
        --argjson partitions "${observed_handoff_partitions}" \
        -f "${script_dir}/fixtures/generate-observed-handoff.jq" >"${fixture}"
    # The dollars belong to the shell inside the container.
    # shellcheck disable=SC2016
    jq -r '"\(.partition)\t\(.record | tojson)"' "${fixture}" \
        | compose run --rm --no-deps -T --entrypoint sh kcat -c '
            while IFS="$(printf "\t")" read -r partition record; do
                printf "%s\n" "${record}" | kcat -b broker:9092 -P -t "$1" -p "${partition}" || exit 1
            done' sh "${observed_handoff_input_topic}" \
            >"${artifact_dir}/traffic/observed-handoff-burst-${burst}.log" 2>&1 \
        || observed_handoff_fail controller "burst ${burst} was not produced; see traffic/observed-handoff-burst-${burst}.log"
    observed_handoff_produced=$((observed_handoff_produced + observed_handoff_partitions))
    local end
    end="$(observed_handoff_input_end)" \
        || observed_handoff_fail observation "the end of ${observed_handoff_input_topic} could not be read after burst ${burst}"
    ((end == observed_handoff_produced)) \
        || observed_handoff_fail controller "${observed_handoff_input_topic} holds ${end} records after burst ${burst}, expected ${observed_handoff_produced}"
}

# True once the output holds at least as many records as the source.
observed_handoff_delivered() {
    local case_dir="$1"
    local burst="$2"
    local end
    end="$(topic_end_offset "${observed_handoff_output_topic}")" || return 1
    jq -nc --argjson at_ms "$(epoch_ms)" --argjson burst "${burst}" \
        --argjson produced "${observed_handoff_produced}" --argjson delivered "${end}" \
        '{at_ms: $at_ms, burst: $burst, produced: $produced, delivered: $delivered}' \
        >>"${case_dir}/settle.ndjson"
    ((end >= observed_handoff_produced))
}

# Waits until the output holds burst BURST. Returns nonzero when it does not arrive within the bound,
# which a change records for the verdict.
observed_handoff_settle() {
    local case_dir="$1"
    local burst="$2"
    wait_for "observed-handoff burst ${burst} delivered" "${observed_handoff_settle_bound}" \
        observed_handoff_delivered "${case_dir}" "${burst}"
}

# The node that leads the cluster, read into FILE.
observed_handoff_leader() {
    local file="$1"
    cli_command 'SHOW CLUSTER STATUS;' >"${file}" 2>&1 || return 1
    local leader
    leader="$(status_value "${file}" raft.current_leader)"
    [[ "${leader}" =~ ^node-[0-9]+$ ]] || return 1
    printf '%s\n' "${leader}"
}

# The epoch of the reader's latest committed observation, read into FILE. It rises with every
# observation that differs from the one before it. A reader that reports an error of its own still
# reports its epoch, so only the epoch decides whether the read succeeded.
observed_handoff_epoch() {
    local file="$1"
    observed_handoff_cli 'DESCRIBE INGESTOR observed_reader;' >"${file}" 2>&1 || true
    local epoch
    epoch="$(awk -F ': ' '$1 == "KAFKA rebalance epoch" { print $2; exit }' "${file}")"
    [[ "${epoch}" =~ ^[0-9]+$ ]] || return 1
    printf '%s\n' "${epoch}"
}

# True once the reader's observation is newer than EPOCH. FILE keeps the answer.
observed_handoff_observed_after() {
    local epoch="$1"
    local file="$2"
    local current
    current="$(observed_handoff_epoch "${file}")" || return 1
    ((current > epoch))
}

# Slows every node's egress toward the two other nodes. The broker's links keep their speed.
observed_handoff_slow_links() {
    local case_dir="$1"
    local host other
    for host in "${node_hosts[@]}"; do
        local addresses=()
        for other in "${node_hosts[@]}"; do
            [[ "${other}" == "${host}" ]] || addresses+=("$(node_address "${other}")")
        done
        node_fault_netem_start "${case_dir}" "$(observed_handoff_link_name "${host}")" "${host}" node \
            "${addresses[*]}" "${observed_handoff_link_lifetime}" "delay ${observed_handoff_link_delay_ms}ms" \
            delay --time "${observed_handoff_link_delay_ms}" --jitter 0 --correlation 0
    done
}

observed_handoff_heal_links() {
    local case_dir="$1"
    local host
    for host in "${node_hosts[@]}"; do
        node_fault_netem_heal "${case_dir}" "$(observed_handoff_link_name "${host}")" "${host}"
    done
}

# Puts every relay partition and reader instance on NODE and keeps new work off that node.
observed_handoff_gather() {
    local change_dir="$1"
    local node="$2"
    observed_handoff_cli "RELOCATE RELAY observed_records ONTO NODE ${node} IGNORE PREFERENCES;" \
        >"${change_dir}/relocate.txt" 2>&1 \
        || observed_handoff_fail product "RELOCATE onto ${node} failed; see ${change_dir#"${artifact_dir}/"}/relocate.txt"
    cli_command "CORDON NODE ${node};" >"${change_dir}/cordon.txt" 2>&1 \
        || observed_handoff_fail product "CORDON NODE ${node} failed"
}

# The transaction of change CHANGE: a setting of the reader's client, which makes its topic a source
# the leader has not observed, and an emitter that runs with the relay's partitions.
observed_handoff_transaction() {
    cat <<EOF
BEGIN;
ALTER CLIENT observed_source SET CONFIG { 'client.id' = 'observed-reader-$1' };
CREATE KAFKA TOPIC EMITTER observed_copy
  FROM observed_records
  INSTANCES PER PARTITION
  ATTACHED
  TO observed_destination TOPIC 'chaos_observed_copy'
    MODE ACK SEQUENTIAL ACK TIMEOUT 1m RETRY POLICY BACKOFF 200ms MAX 1s
    ENCODE USING observed_record_json
  INHERIT ALL
  FLUSH IMMEDIATE;
COMMIT;
EOF
}

# Makes change CHANGE off NODE and sends its burst. Appends the change's record to
# CASE_DIR/changes.ndjson: what its statement answered, whether it was committed, how many units it
# planned to move, whether the leader observed the topic again, and whether its burst arrived. A
# change that failed or left its burst undelivered sets observed_handoff_broken.
observed_handoff_change() {
    local case_dir="$1"
    local change="$2"
    local node="$3"
    local change_dir="${case_dir}/change-${change}"
    mkdir -p "${change_dir}"
    phase "observed handoff: change ${change} off ${node}"
    observed_handoff_gather "${change_dir}" "${node}"
    local epoch_before
    epoch_before="$(observed_handoff_epoch "${change_dir}/reader-before.txt")" \
        || observed_handoff_fail observation 'the reader reported no observation before the change'

    local answer=succeeded
    local started_ms elapsed_ms
    started_ms="$(epoch_ms)"
    observed_handoff_cli "$(observed_handoff_transaction "${change}")" >"${change_dir}/transaction.txt" 2>&1 \
        || answer=failed
    elapsed_ms="$(($(epoch_ms) - started_ms))"
    local relocations
    relocations="$(awk 'match($0, /planned relocations: [0-9]+/) {
        count = substr($0, RSTART + 21, RLENGTH - 21) + 0
        if (count > most) { most = count }
    } END { print most + 0 }' "${change_dir}/transaction.txt")"
    local committed=true
    observed_handoff_cli 'DESCRIBE EMITTER observed_copy;' >"${change_dir}/emitter.txt" 2>&1 || committed=false

    local observed=false
    if [[ "${committed}" == true ]] && wait_for "the topic observed again after change ${change}" 30 \
        observed_handoff_observed_after "${epoch_before}" "${change_dir}/reader-after.txt"; then
        observed=true
    fi
    observed_handoff_produce "${change}"
    local delivered=true
    observed_handoff_settle "${case_dir}" "${change}" || delivered=false
    jq -nc --argjson change "${change}" --arg node "${node}" --arg answer "${answer}" \
        --argjson committed "${committed}" --argjson relocations "${relocations}" \
        --argjson observed "${observed}" --argjson delivered "${delivered}" --argjson elapsed_ms "${elapsed_ms}" \
        '{change: $change, from: $node, answer: $answer, committed: $committed,
          planned_relocations: $relocations, observed_again: $observed, delivered: $delivered,
          elapsed_ms: $elapsed_ms}' >>"${case_dir}/changes.ndjson"
    observed_handoff_cli 'DESCRIBE INGESTOR observed_reader;' >"${change_dir}/reader-settled.txt" 2>&1 || true
    cli_command "UNCORDON NODE ${node};" >"${change_dir}/uncordon.txt" 2>&1 \
        || observed_handoff_fail product "UNCORDON NODE ${node} failed"
    if [[ "${answer}" != succeeded || "${delivered}" != true ]]; then
        observed_handoff_broken=true
        return
    fi
    observed_handoff_cli 'DROP EMITTER observed_copy;' >"${change_dir}/drop.txt" 2>&1 \
        || observed_handoff_fail product 'DROP EMITTER observed_copy failed'
}

# Every change the run judges must have moved the reader and made the leader observe its topic again,
# or the run did not exercise what it is for.
observed_handoff_exercised() {
    local case_dir="$1"
    jq -es --argjson units "$((2 * observed_handoff_partitions))" \
        'length > 0 and all(.[]; .committed and .planned_relocations >= $units and .observed_again)' \
        "${case_dir}/changes.ndjson" >/dev/null
}

# Judges the run into CASE_DIR/verdict.json and records each symptom as a finding.
observed_handoff_verify() {
    local case_dir="$1"
    phase 'observed handoff: verdict'
    failure_category=observation
    observed_handoff_exercised "${case_dir}" \
        || observed_handoff_fail observation 'a change moved fewer units than planned or never made the leader observe the topic again; see observed-handoff/changes.ndjson'
    kcat -q -b broker:9092 -C -t "${observed_handoff_input_topic}" -o beginning -e \
        >"${case_dir}/accepted.ndjson" 2>"${case_dir}/accepted.stderr" \
        || observed_handoff_fail observation 'the accepted-input ledger could not be read'
    [[ "$(wc -l <"${case_dir}/accepted.ndjson")" -eq "${observed_handoff_produced}" ]] \
        || observed_handoff_fail observation "the accepted-input ledger does not hold its ${observed_handoff_produced} records"
    local end
    end="$(topic_end_offset "${observed_handoff_output_topic}")" \
        || observed_handoff_fail observation 'the output boundary could not be read'
    if ((end > 0)); then
        kcat -q -b broker:9092 -C -t "${observed_handoff_output_topic}" -p 0 -o beginning -c "${end}" \
            >"${case_dir}/delivered.ndjson" 2>"${case_dir}/delivered.stderr" \
            || observed_handoff_fail observation 'the output ledger could not be read'
    else
        : >"${case_dir}/delivered.ndjson"
    fi
    [[ "$(wc -l <"${case_dir}/delivered.ndjson")" -eq "${end}" ]] \
        || observed_handoff_fail observation "the output ledger does not hold its ${end} records"
    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${case_dir}/delivered.ndjson" \
        --result "${case_dir}/delivery.json" --source "reader=${case_dir}/accepted.ndjson" \
        >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || observed_handoff_fail observation 'the delivery ledger could not be verified'
    jq -n --slurpfile delivery "${case_dir}/delivery.json" --slurpfile changes "${case_dir}/changes.ndjson" \
        -f "${script_dir}/verify-observed-handoff.jq" >"${case_dir}/verdict.json" \
        || observed_handoff_fail observation 'could not judge the observed-handoff evidence'
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    local symptom
    while IFS= read -r symptom; do
        recovery_finding "${case_dir}" "${symptom}; see observed-handoff/verdict.json"
    done < <(jq -r '.symptoms[] | .name + (if .change then " in change \(.change)" else "" end)' \
        "${case_dir}/verdict.json")
}

run_observed_handoff() {
    local case_dir="${artifact_dir}/observed-handoff"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"

    phase 'observed handoff: install the graph'
    failure_category=product
    cli_command "CREATE UNPACED DOMAIN ${observed_handoff_domain};" >"${case_dir}/create-domain.txt" 2>&1
    cp "${script_dir}/fixtures/observed-handoff.plexus" "${artifact_dir}/fixtures/observed-handoff.plexus"
    observed_handoff_cli "$(<"${artifact_dir}/fixtures/observed-handoff.plexus")" \
        >"${case_dir}/configure-plexus.txt" 2>&1
    observed_handoff_cli 'START;' >"${case_dir}/start.txt" 2>&1
    observed_handoff_produce 0
    observed_handoff_settle "${case_dir}" 0 \
        || observed_handoff_fail product 'the first burst did not arrive; see observed-handoff/settle.ndjson'

    phase 'observed handoff: slow links'
    observed_handoff_slow_links "${case_dir}"
    local leader
    leader="$(observed_handoff_leader "${case_dir}/leader.txt")" \
        || observed_handoff_fail observation 'the cluster reported no leader'
    local followers=()
    local node
    for node in "${node_names[@]}"; do
        [[ "${node}" == "${leader}" ]] || followers+=("${node}")
    done

    local change
    for ((change = 1; change <= observed_handoff_changes; change++)); do
        observed_handoff_change "${case_dir}" "${change}" "${followers[$(((change - 1) % ${#followers[@]}))]}"
        [[ "${observed_handoff_broken}" == false ]] || break
    done
    observed_handoff_heal_links "${case_dir}"
    sleep "${observed_handoff_quiet_seconds}"

    observed_handoff_verify "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/observed-handoff-progress.json"
}
