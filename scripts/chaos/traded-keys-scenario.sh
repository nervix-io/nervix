#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# traded-keys scenario: changes of a partition count in which two partitions take keys over from each
# other, judged by a strict delivery ledger and by windows that span each change.
#
# The domain chaos_traded installs fixtures/traded-keys.plexus. An acknowledged Kafka source and one
# without acknowledgements each feed 192 customers into one parametrizer of four partitions. One
# emitter delivers every reading to the topic partition that carries the number of the parametrizer
# partition its key lies in, and a window pairs each customer's readings two at a time. The keys are
# chosen (fixtures/generate-traded-keys.jq) so that a change between four and six partitions moves
# them in every way it can: partitions 0 and 2 take keys over from each other, partitions 1 and 3 do
# the same, and other keys stay or move to a partition that only the larger count has.
#
#   reading 0  of every customer, which opens its window
#   change 1   ALTER PARAMETRIZER to six partitions, and reading 1, which completes the window
#   reading 2  of every customer, which opens its next window
#   change 2   ALTER PARAMETRIZER back to four partitions, and reading 3, which completes that one
#
# A key moves in one of two ways, and each change makes keys move in both. The early customers send
# their reading right after the change. It waits until its new partition took the key over from the
# former one. The late customers send theirs once every partition had the time to look for the keys
# that nobody asked it for, which all partitions do at the same moment. So partitions that take keys
# over from each other have to answer each other meanwhile. Where they wait for each other instead, no
# later reading of their keys arrives, and the change never ends.
#
# The verdict is strict: every reading delivered exactly once from the partition its key lies in,
# every window with the reading from before its change and the one from after it, no negative
# acknowledgement, all readings delivered within their bound, and every change ended. A change that
# does not deliver its readings or does not end is the last one the run makes.
#
# The new-keys scenario runs on the same graph, customers and verdict, so what both do is written
# once here. Each keeps its evidence in the directory of its own name.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"

traded_keys_domain=chaos_traded
traded_keys_sources=(ack no_ack)
traded_keys_readings_topic=chaos_traded_readings
# One topic partition for each partition of the larger count.
traded_keys_readings_partitions=6
traded_keys_pairs_topic=chaos_traded_pairs
# The partition count the graph starts with, and the one each change gives it.
traded_keys_first_count=4
traded_keys_change_counts=(6 4)
# How long after a change the late customers send their reading. A partition looks for keys it has to
# take over 30 seconds after the change reached it, and every 30 seconds from then on: the branch scan
# and the state snapshot interval the cluster runs with.
traded_keys_late_after=40
# The longest readings may take to arrive, and a change to end after its readings arrived. A healthy
# domain does both within a few seconds.
traded_keys_settle_bound=90
traded_keys_end_bound=60
# A description waits for the owner of every partition, and one that waits itself never answers.
traded_keys_describe_bound=20
# How long the run waits for a late repetition after the last reading.
traded_keys_quiet_seconds=10
# The number of the reading each customer sends next.
traded_keys_sequence=0
# The readings produced so far, and the pairs they complete.
traded_keys_readings=0
traded_keys_pairs=0
# Whether a step already left a reading undelivered or a change open, which ends the steps.
traded_keys_broken=false

traded_keys_fail() {
    recovery_fail "$@"
}

traded_keys_cli() {
    run_cli "${traded_keys_domain}" "$1"
}

traded_keys_phase() {
    phase "${scenario//-/ }: $1"
}

# Creates the domain, installs and starts its graph, and reads the counters the verdict begins with.
traded_keys_install() {
    local case_dir="$1"
    traded_keys_phase 'install the graph'
    failure_category=product
    cli_command "CREATE UNPACED DOMAIN ${traded_keys_domain};" >"${case_dir}/create-domain.txt" 2>&1
    cp "${script_dir}/fixtures/traded-keys.plexus" "${artifact_dir}/fixtures/traded-keys.plexus"
    traded_keys_cli "$(<"${artifact_dir}/fixtures/traded-keys.plexus")" >"${case_dir}/configure-plexus.txt" 2>&1 \
        || traded_keys_fail product "the traded-keys graph could not be installed; see ${scenario}/configure-plexus.txt"
    traded_keys_cli 'START;' >"${case_dir}/start.txt" 2>&1
    traded_keys_negative_snapshot "${case_dir}" before
}

# Produces the reading CUSTOMERS (all, early or late) of both sources send next, while the parametrizer
# has COUNT partitions.
traded_keys_produce() {
    local count="$1"
    local customers="$2"
    local source
    for source in "${traded_keys_sources[@]}"; do
        local fixture="${artifact_dir}/fixtures/traded-keys-${source}-${traded_keys_sequence}-${customers}.ndjson"
        jq -nc --arg run_id "${run_id}" --arg source "${source}" --arg customers "${customers}" \
            --argjson sequence "${traded_keys_sequence}" --argjson partitions "${count}" \
            -f "${script_dir}/fixtures/generate-traded-keys.jq" >"${fixture}"
        burst_load_produce "traded-keys-${source}" "chaos_traded_${source}_input" "${fixture}"
        local produced
        produced="$(wc -l <"${fixture}")"
        traded_keys_readings=$((traded_keys_readings + produced))
        # Every second reading of a customer completes a window.
        if ((traded_keys_sequence % 2 == 1)); then
            traded_keys_pairs=$((traded_keys_pairs + produced))
        fi
    done
}

# The readings every partition of the output topic holds, summed.
traded_keys_readings_end() {
    local listing
    listing="$(broker_offset_query /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server broker:9092 \
        --topic "${traded_keys_readings_topic}" 2>/dev/null)" || return 1
    awk -F: -v topic="${traded_keys_readings_topic}" -v partitions="${traded_keys_readings_partitions}" '
        $1 == topic && $2 ~ /^[0-9]+$/ && $3 ~ /^[0-9]+$/ { seen++; sum += $3 }
        END { if (seen != partitions) { exit 1 } print sum }
    ' <<<"${listing}"
}

# True once the output holds every reading produced so far and every pair they complete. Appends each
# observation to CASE_DIR/settle.ndjson.
traded_keys_delivered() {
    local case_dir="$1"
    local readings pairs
    readings="$(traded_keys_readings_end)" || return 1
    pairs="$(topic_end_offset "${traded_keys_pairs_topic}")" || return 1
    jq -nc --argjson at_ms "$(epoch_ms)" --argjson sequence "${traded_keys_sequence}" \
        --argjson readings "${readings}" --argjson expected_readings "${traded_keys_readings}" \
        --argjson pairs "${pairs}" --argjson expected_pairs "${traded_keys_pairs}" \
        '{at_ms: $at_ms, sequence: $sequence, readings: $readings, expected_readings: $expected_readings,
          pairs: $pairs, expected_pairs: $expected_pairs}' >>"${case_dir}/settle.ndjson"
    ((readings >= traded_keys_readings && pairs >= traded_keys_pairs))
}

# Waits until every reading so far arrived. Returns nonzero when one does not within the bound, which
# a step records for the verdict.
traded_keys_settle() {
    local case_dir="$1"
    wait_for "the ${traded_keys_readings} traded-keys readings so far delivered" "${traded_keys_settle_bound}" \
        traded_keys_delivered "${case_dir}"
}

# True once the parametrizer reports COUNT partitions and no previous ones, which it does from the
# end of a change on. FILE keeps the answer.
traded_keys_change_ended() {
    local count="$1"
    local file="$2"
    local compose_call_timeout="${traded_keys_describe_bound}"
    traded_keys_cli 'DESCRIBE PARAMETRIZER by_traded_key;' >"${file}" 2>&1 || return 1
    awk -F ': ' -v count="${count}" '
        $1 == "partitions" { current = $2 }
        $1 == "previous partitions" { changing = 1 }
        END { exit !(current == count && !changing) }
    ' "${file}"
}

traded_keys_negative_snapshot() {
    local case_dir="$1"
    local label="$2"
    capture_all_metrics "${case_dir}/metrics-${label}" \
        || traded_keys_fail observation "could not capture the node metrics ${label}"
    "${script_dir}/negative-outcomes.sh" snapshot --domain "${traded_keys_domain}" \
        --ingestor traded_ack --ingestor traded_no_ack \
        --emitter traded_readings_out --emitter traded_pairs_out \
        --output "${case_dir}/negative-outcomes-${label}.json" \
        "${case_dir}/metrics-${label}"/metrics-*.txt \
        || traded_keys_fail observation "could not read the negative-outcome counters ${label}"
}

# Waits until the late customers' turn has come after a change that was made at CHANGED_MS.
traded_keys_wait_for_late() {
    local changed_ms="$1"
    local now
    now="$(epoch_ms)"
    local rest_ms=$((changed_ms + traded_keys_late_after * 1000 - now))
    if ((rest_ms > 0)); then
        sleep "$(((rest_ms + 999) / 1000))"
    fi
}

# Appends to CASE_DIR/steps.ndjson what the verdict judges STEP by: whether its readings arrived and,
# for a change of the count, whether it ended (null for any other step). Either one missing sets
# traded_keys_broken.
traded_keys_record_step() {
    local case_dir="$1"
    local step="$2"
    local delivered="$3"
    local ended="$4"
    local started_ms="$5"
    jq -nc --arg step "${step}" --argjson delivered "${delivered}" --argjson ended "${ended}" \
        --argjson elapsed_ms "$(($(epoch_ms) - started_ms))" \
        '{step: $step, delivered: $delivered, ended: $ended, elapsed_ms: $elapsed_ms}' \
        >>"${case_dir}/steps.ndjson"
    if [[ "${delivered}" != true || "${ended}" == false ]]; then
        traded_keys_broken=true
    fi
}

# Makes change CHANGE from FROM to TO partitions and sends the next reading of the CUSTOMERS after it:
# the early ones at once, and the late ones after the partitions took their keys over.
traded_keys_change() {
    local case_dir="$1"
    local change="$2"
    local from="$3"
    local to="$4"
    shift 4
    local change_dir="${case_dir}/change-${change}"
    mkdir -p "${change_dir}"
    traded_keys_phase "change ${change} from ${from} to ${to} partitions"
    failure_category=product
    local started_ms
    started_ms="$(epoch_ms)"
    traded_keys_cli "ALTER PARAMETRIZER by_traded_key SET PARTITIONS ${to};" >"${change_dir}/alter.txt" 2>&1 \
        || traded_keys_fail product "the change to ${to} partitions was refused; see ${scenario}/change-${change}/alter.txt"
    local changed_ms
    changed_ms="$(epoch_ms)"
    local delivered=true
    local customers
    for customers in "$@"; do
        if [[ "${customers}" == late ]]; then
            traded_keys_wait_for_late "${changed_ms}"
        fi
        traded_keys_produce "${to}" "${customers}"
        if ! traded_keys_settle "${case_dir}"; then
            delivered=false
            break
        fi
    done
    traded_keys_sequence=$((traded_keys_sequence + 1))
    local ended=true
    wait_for "the change to ${to} partitions ended" "${traded_keys_end_bound}" \
        traded_keys_change_ended "${to}" "${change_dir}/parametrizer.txt" || ended=false
    traded_keys_record_step "${case_dir}" "change ${change}" "${delivered}" "${ended}" "${started_ms}"
}

# Reads the delivered readings with the partition each one left into CASE_DIR/placed.ndjson, and the
# readings alone into CASE_DIR/delivered.ndjson.
traded_keys_read_readings() {
    local case_dir="$1"
    local end
    end="$(traded_keys_readings_end)" || return 1
    if ((end > 0)); then
        kcat -q -b broker:9092 -C -t "${traded_keys_readings_topic}" -o beginning -c "${end}" \
            -f '{"partition":%p,"record":%s}\n' \
            >"${case_dir}/placed.ndjson" 2>"${case_dir}/placed.stderr" || return 1
    else
        : >"${case_dir}/placed.ndjson"
    fi
    [[ "$(wc -l <"${case_dir}/placed.ndjson")" -eq "${end}" ]] || return 1
    jq -c '.record' "${case_dir}/placed.ndjson" >"${case_dir}/delivered.ndjson"
}

# Before the first change every key lies where the generator expects it. A key placed elsewhere means
# that a change moves other keys than the ones this run is about.
traded_keys_placed_as_expected() {
    local case_dir="$1"
    jq -es '[.[] | select(.record.sequence == 0)] | length > 0 and all(.partition == .record.placed_in)' \
        "${case_dir}/placed.ndjson" >/dev/null
}

# Judges the run into CASE_DIR/verdict.json and records each symptom as a finding.
traded_keys_verify() {
    local case_dir="$1"
    traded_keys_phase 'verdict'
    failure_category=observation
    local source
    local arguments=()
    for source in "${traded_keys_sources[@]}"; do
        burst_load_accepted "traded-keys-${source}" "chaos_traded_${source}_input" \
            "${case_dir}/accepted-${source}.ndjson" \
            || traded_keys_fail observation "the accepted-input ledger of the ${source} source could not be read"
        arguments+=(--source "${source//_/-}=${case_dir}/accepted-${source}.ndjson")
    done
    traded_keys_read_readings "${case_dir}" \
        || traded_keys_fail observation 'the delivered readings could not be read'
    traded_keys_placed_as_expected "${case_dir}" \
        || traded_keys_fail observation "the keys do not lie in the partitions the run expects; see ${scenario}/placed.ndjson"
    local end
    end="$(topic_end_offset "${traded_keys_pairs_topic}")" \
        || traded_keys_fail observation 'the boundary of the pairs could not be read'
    if ((end > 0)); then
        kcat -q -b broker:9092 -C -t "${traded_keys_pairs_topic}" -p 0 -o beginning -c "${end}" \
            >"${case_dir}/pairs.ndjson" 2>"${case_dir}/pairs.stderr" \
            || traded_keys_fail observation 'the ledger of the pairs could not be read'
    else
        : >"${case_dir}/pairs.ndjson"
    fi
    [[ "$(wc -l <"${case_dir}/pairs.ndjson")" -eq "${end}" ]] \
        || traded_keys_fail observation "the ledger of the pairs does not hold its ${end} pairs"

    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${case_dir}/delivered.ndjson" \
        --result "${case_dir}/delivery.json" "${arguments[@]}" \
        --negative-outcomes "${case_dir}/negative-outcomes-before.json" "${case_dir}/negative-outcomes-after.json" \
        >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || traded_keys_fail observation 'the delivery ledger could not be verified'
    jq -sc -f "${script_dir}/traded-keys-expected.jq" \
        "${case_dir}/accepted-ack.ndjson" "${case_dir}/accepted-no_ack.ndjson" \
        >"${case_dir}/expected-pairs.ndjson"
    status=0
    "${script_dir}/verify-ledger.sh" "${case_dir}/expected-pairs.ndjson" "${case_dir}/pairs.ndjson" \
        "${case_dir}/pairs.json" >"${case_dir}/pairs.txt" 2>&1 || status=$?
    ((status <= 1)) || traded_keys_fail observation 'the ledger of the pairs could not be verified'
    jq -n --arg scenario "${scenario}" --slurpfile steps "${case_dir}/steps.ndjson" \
        --slurpfile delivery "${case_dir}/delivery.json" --slurpfile placed "${case_dir}/placed.ndjson" \
        --slurpfile pairs "${case_dir}/pairs.json" \
        -f "${script_dir}/verify-traded-keys.jq" >"${case_dir}/verdict.json" \
        || traded_keys_fail observation "could not judge the ${scenario} evidence"
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    local symptom
    while IFS= read -r symptom; do
        recovery_finding "${case_dir}" "${symptom}; see ${scenario}/verdict.json"
    done < <(jq -r '.symptoms[] | .name + (if .step then " in \(.step)" else "" end)' "${case_dir}/verdict.json")
}

run_traded_keys() {
    local case_dir="${artifact_dir}/traded-keys"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"

    traded_keys_install "${case_dir}"

    local count="${traded_keys_first_count}"
    local change=0
    local next
    for next in "${traded_keys_change_counts[@]}"; do
        change=$((change + 1))
        traded_keys_phase "readings before change ${change}"
        failure_category=product
        traded_keys_produce "${count}" all
        traded_keys_settle "${case_dir}" \
            || traded_keys_fail product "the readings before change ${change} did not arrive; see traded-keys/settle.ndjson"
        traded_keys_sequence=$((traded_keys_sequence + 1))
        traded_keys_change "${case_dir}" "${change}" "${count}" "${next}" early late
        [[ "${traded_keys_broken}" == false ]] || break
        count="${next}"
    done
    sleep "${traded_keys_quiet_seconds}"
    traded_keys_negative_snapshot "${case_dir}" after

    traded_keys_verify "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/traded-keys-progress.json"
}
