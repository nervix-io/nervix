#!/usr/bin/env bash
# Sourced by run-baseline.sh after the external cluster and the baseline graph are ready. Owns the
# grown-topic scenario: a Kafka topic gets more partitions, and then the orders of a customer arrive
# from its former and its new partition side by side. It is judged by what Nervix still remembers of
# every customer, and by a strict delivery ledger.
#
# The domain chaos_grown installs fixtures/grown-topic.plexus. The parametrizer has the partitions of
# the topic, and an instance of the ingestor reads each of them. Nervix remembers two things of each of
# the 64 customers. A deduplicator remembers which orders it accepted and drops one that comes again,
# and a row of a materialized relay names the order that wrote it last. A junction in front of the
# deduplicator collects the orders of each customer until they fill a batch, so a short order waits
# there and a long one leaves at once. Every delivered order carries what the customer's row named.
#
#   round 0  the first order of every customer, in the four partitions the topic starts with. It
#            writes the customer's row
#   growth   the topic gets eight partitions
#   round 1  a short order of every customer, which waits in the junction. Half of the customers send
#            it to their new partition, which takes them over. The others send it to their former
#            partition, which keeps them
#   round 2  a long order of every customer in the other one of its two partitions. It passes the
#            waiting order, so it reaches the deduplicator first. It writes a row as well
#   round 3  the first order of every customer once more, in the partition round 1 went to
#   round 4  another order of every customer behind it
#
# While round 1 waits, the parametrizer has already decided which partition a customer lies in, but the
# deduplicator and the row are still in the former one. Round 2 then begins the customer anew in the
# other partition. What Nervix remembers belongs to the partition the customer lies in. So the
# deduplicator has to drop round 3, and the orders of the rounds 1 and 4 have to find the row of round 0.
# Where one of the two partitions throws the memory away instead, the order passes a second time, and
# the later orders find no row or the one of round 2.
#
# A partition also offers the customers it holds for another one at every branch expiration scan, which
# would hand the memory over before round 2 arrives. compose.grown-topic.yaml makes that a minute, and
# a run whose round 2 took longer proves nothing, so it fails as an observation.
#
# The verdict is strict: every order of the rounds 0, 1, 2 and 4 delivered exactly once from the
# partition it was read from, no order of round 3, the row of round 0 in the rounds 1 and 4, no negative
# acknowledgement, all orders delivered within their bound, and the change of the partition count ended.
# A round that does not arrive is the last one the run sends.

# shellcheck source=recovery-scenario.sh
source "${script_dir}/recovery-scenario.sh"
# shellcheck source=burst-load.sh
source "${script_dir}/burst-load.sh"

grown_topic_domain=chaos_grown
grown_topic_input=chaos_grown_input
# One partition for each one the input has once it grew.
grown_topic_output=chaos_grown_output
grown_topic_first_count=4
grown_topic_next_count=8
grown_topic_customers=64
# The branch expiration scan of compose.grown-topic.yaml.
grown_topic_scan_seconds=60
# The longest the cluster may take to follow the topic, and the orders of a round to arrive. A healthy
# cluster does each within a few seconds.
grown_topic_follow_bound=90
grown_topic_settle_bound=90
# The change ends at a branch expiration scan, once every partition has the customers that belong to it.
grown_topic_end_bound=240
# A description waits for the owner of every partition, and one that waits itself never answers.
grown_topic_describe_bound=20
# How long the run waits for a late repetition after the last order.
grown_topic_quiet_seconds=10
# The orders that have to arrive so far.
grown_topic_expected=0
# When the parametrizer was last seen with the partitions the topic started with.
grown_topic_unchanged_ms=0
# Whether a round already stayed away, which ends the rounds.
grown_topic_broken=false

grown_topic_fail() {
    recovery_fail "$@"
}

grown_topic_cli() {
    run_cli "${grown_topic_domain}" "$@"
}

# Creates the domain, installs and starts its graph, and reads the counters the verdict begins with.
grown_topic_install() {
    local case_dir="$1"
    phase 'grown topic: install the graph'
    failure_category=product
    cli_command "CREATE UNPACED DOMAIN ${grown_topic_domain};" >"${case_dir}/create-domain.txt" 2>&1
    cp "${script_dir}/fixtures/grown-topic.plexus" "${artifact_dir}/fixtures/grown-topic.plexus"
    grown_topic_cli "$(<"${artifact_dir}/fixtures/grown-topic.plexus")" >"${case_dir}/configure-plexus.txt" 2>&1 \
        || grown_topic_fail product 'the grown-topic graph could not be installed; see grown-topic/configure-plexus.txt'
    grown_topic_cli 'START;' >"${case_dir}/start.txt" 2>&1
    grown_topic_negative_snapshot "${case_dir}" before
}

grown_topic_negative_snapshot() {
    local case_dir="$1"
    local label="$2"
    capture_all_metrics "${case_dir}/metrics-${label}" \
        || grown_topic_fail observation "could not capture the node metrics ${label}"
    "${script_dir}/negative-outcomes.sh" snapshot --domain "${grown_topic_domain}" \
        --ingestor grown_in --emitter grown_out \
        --output "${case_dir}/negative-outcomes-${label}.json" \
        "${case_dir}/metrics-${label}"/metrics-*.txt \
        || grown_topic_fail observation "could not read the negative-outcome counters ${label}"
}

# Produces the orders of ROUND to the topic, which has COUNT partitions by now.
grown_topic_produce() {
    local round="$1"
    local count="$2"
    local fixture="${artifact_dir}/fixtures/grown-topic-${round}.ndjson"
    jq -nc --arg run_id "${run_id}" --argjson round "${round}" \
        --argjson customers "${grown_topic_customers}" --argjson partitions "${grown_topic_first_count}" \
        -f "${script_dir}/fixtures/generate-grown-topic.jq" >"${fixture}"
    burst_load_produce grown-topic "${grown_topic_input}" "${fixture}" placed "${count}" \
        || grown_topic_fail controller "round ${round} was not produced; see traffic/grown-topic-bursts.ndjson"
}

# True once the output holds every order that has to arrive so far. Appends each observation to
# CASE_DIR/settle.ndjson.
grown_topic_delivered() {
    local case_dir="$1"
    local delivered
    delivered="$(burst_load_placed_end "${grown_topic_output}" "${grown_topic_next_count}")" || return 1
    jq -nc --argjson at_ms "$(epoch_ms)" --argjson delivered "${delivered}" \
        --argjson expected "${grown_topic_expected}" \
        '{at_ms: $at_ms, delivered: $delivered, expected: $expected}' >>"${case_dir}/settle.ndjson"
    ((delivered >= grown_topic_expected))
}

# Waits until ROUNDS more rounds arrived, and records for the verdict whether they did after STEP.
grown_topic_settle() {
    local case_dir="$1"
    local step="$2"
    local rounds="$3"
    grown_topic_expected=$((grown_topic_expected + rounds * grown_topic_customers))
    local delivered=true
    wait_for "the orders of ${step} delivered" "${grown_topic_settle_bound}" \
        grown_topic_delivered "${case_dir}" || delivered=false
    grown_topic_record_step "${case_dir}" "${step}" "${delivered}" null
}

# Appends to CASE_DIR/steps.ndjson what the verdict judges STEP by: whether its orders arrived, and
# whether the change ended. The one a step says nothing about is null.
grown_topic_record_step() {
    local case_dir="$1"
    local step="$2"
    local delivered="$3"
    local ended="$4"
    jq -nc --arg step "${step}" --argjson delivered "${delivered}" --argjson ended "${ended}" \
        --argjson at_ms "$(epoch_ms)" \
        '{step: $step, delivered: $delivered, ended: $ended, at_ms: $at_ms}' >>"${case_dir}/steps.ndjson"
    if [[ "${delivered}" == false || "${ended}" == false ]]; then
        grown_topic_broken=true
    fi
}

# Reads what the parametrizer says about its partitions into FILE.txt and parses it into FILE.json.
grown_topic_describe() {
    local file="$1"
    local compose_call_timeout="${grown_topic_describe_bound}"
    rm -f "${file}.json"
    grown_topic_cli 'DESCRIBE PARAMETRIZER by_grown_key;' "${file}.stderr" >"${file}.txt" || return 1
    jq -Rs -L "${script_dir}" 'include "parametrizer-description"; parametrizer_description' \
        "${file}.txt" >"${file}.json"
}

# True once the parametrizer follows the grown topic: it has the new partitions and still moves the
# customers of the former ones. FILE keeps the answer.
grown_topic_followed() {
    local file="$1"
    local asked_ms
    asked_ms="$(epoch_ms)"
    if grown_topic_describe "${file}" && jq -e --argjson first "${grown_topic_first_count}" \
        --argjson next "${grown_topic_next_count}" \
        '.partitions == $next and .external_partitions == $next and .previous == $first' \
        "${file}.json" >/dev/null; then
        return 0
    fi
    grown_topic_unchanged_ms="${asked_ms}"
    return 1
}

# True once the parametrizer decided where every customer lies, by the description in FILE.json: it
# holds no customer for another partition any more, and the new partitions took over the customers whose
# newer order came first. A junction keeps nothing per customer that would have to move, so the
# description does not list it. The orders of round 1 wait there, or are on their way to it.
grown_topic_customers_placed() {
    local file="$1"
    jq -e --argjson count "${grown_topic_next_count}" --argjson taken "$((grown_topic_customers / 2))" '
        [.units[] | select(.kind == "parametrizer")]
        | length == $count and all(.held == 0 and .claiming == 0 and .waiting == 0)
          and (map(.claimed) | add) == $taken' "${file}.json" >/dev/null
}

# Asks for that description, FILE, and returns whether round 1 is placed.
grown_topic_first_placed() {
    grown_topic_describe "$1" && grown_topic_customers_placed "$1"
}

# True when no partition of the deduplicator or of the relay with the rows took over what another one
# remembers, by the description in FILE.json. Round 2 has to find it like that.
grown_topic_remembers_as_before() {
    local file="$1"
    jq -e --argjson count "${grown_topic_next_count}" '
        [.units[] | select(.kind == "deduplicator" or .kind == "relay")]
        | length == 2 * $count and all(.claiming == 0 and .waiting == 0 and .claimed == 0)' "${file}.json" >/dev/null
}

# Grows the topic, and lets the two orders of every customer arrive in the wrong order.
grown_topic_grow_and_overtake() {
    local case_dir="$1"
    phase 'grown topic: the topic grows'
    broker_admin /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker:9092 --alter \
        --topic "${grown_topic_input}" --partitions "${grown_topic_next_count}" \
        >"${case_dir}/grow-topic.txt" 2>&1 \
        || grown_topic_fail setup "the broker did not grow ${grown_topic_input}; see grown-topic/grow-topic.txt"
    grown_topic_unchanged_ms="$(epoch_ms)"
    failure_category=product
    wait_for "the partitions of the grown topic" "${grown_topic_follow_bound}" \
        grown_topic_followed "${case_dir}/grown" \
        || grown_topic_fail product "the parametrizer never got the ${grown_topic_next_count} partitions of its topic; see grown-topic/grown.txt"

    phase 'grown topic: older and newer orders side by side'
    grown_topic_produce 1 "${grown_topic_next_count}"
    wait_for 'the orders of round 1 placed' "${grown_topic_settle_bound}" \
        grown_topic_first_placed "${case_dir}/waiting" \
        || grown_topic_fail product 'the parametrizer never placed the orders of round 1; see grown-topic/waiting.txt'
    grown_topic_remembers_as_before "${case_dir}/waiting" \
        || grown_topic_fail observation 'a partition handed its memory over before round 2; see grown-topic/waiting.txt'
    grown_topic_produce 2 "${grown_topic_next_count}"
    grown_topic_settle "${case_dir}" 'round 2' 1
    local elapsed_ms=$(($(epoch_ms) - grown_topic_unchanged_ms))
    jq -n --argjson elapsed_ms "${elapsed_ms}" --argjson scan_seconds "${grown_topic_scan_seconds}" \
        '{elapsed_ms: $elapsed_ms, scan_ms: ($scan_seconds * 1000)}' >"${case_dir}/window.json"
    [[ "${grown_topic_broken}" == true ]] || ((elapsed_ms < grown_topic_scan_seconds * 1000)) \
        || grown_topic_fail observation "round 2 arrived ${elapsed_ms} ms after the topic grew, so a branch expiration scan may have come first"
}

# Sends the first orders once more, and new ones behind them. The deduplicator has to drop the former
# and let the latter through, and round 1 leaves the junction with them.
grown_topic_repeat() {
    local case_dir="$1"
    phase 'grown topic: the first orders once more'
    grown_topic_produce 3 "${grown_topic_next_count}"
    grown_topic_produce 4 "${grown_topic_next_count}"
    grown_topic_settle "${case_dir}" 'rounds 1 and 4' 2
}

# True once the parametrizer has the new partitions alone. FILE keeps the answer.
grown_topic_change_ended() {
    local file="$1"
    grown_topic_describe "${file}" || return 1
    jq -e --argjson next "${grown_topic_next_count}" '.partitions == $next and .previous == null' \
        "${file}.json" >/dev/null
}

# Judges the run into CASE_DIR/verdict.json and records each symptom as a finding.
grown_topic_verify() {
    local case_dir="$1"
    phase 'grown topic: verdict'
    failure_category=observation
    burst_load_placed_read "${grown_topic_input}" "${grown_topic_next_count}" "${case_dir}/accepted.ndjson" \
        || grown_topic_fail observation 'the accepted orders could not be read'
    burst_load_placed_read "${grown_topic_output}" "${grown_topic_next_count}" "${case_dir}/placed.ndjson" \
        || grown_topic_fail observation 'the delivered orders could not be read'
    jq -c '.record | select(.sequence != 3)' "${case_dir}/accepted.ndjson" >"${case_dir}/expected.ndjson"
    # What an order found in the row is not part of the order, and the verdict judges it on its own.
    jq -c '.record | del(.row_order)' "${case_dir}/placed.ndjson" >"${case_dir}/delivered.ndjson"
    local status=0
    "${script_dir}/verify-strict-delivery.sh" --output "${case_dir}/delivered.ndjson" \
        --result "${case_dir}/delivery.json" --source "orders=${case_dir}/expected.ndjson" \
        --negative-outcomes "${case_dir}/negative-outcomes-before.json" "${case_dir}/negative-outcomes-after.json" \
        >"${case_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || grown_topic_fail observation 'the delivery ledger could not be verified'
    jq -n --slurpfile steps "${case_dir}/steps.ndjson" --slurpfile delivery "${case_dir}/delivery.json" \
        --slurpfile placed "${case_dir}/placed.ndjson" \
        -f "${script_dir}/verify-grown-topic.jq" >"${case_dir}/verdict.json" \
        || grown_topic_fail observation 'could not judge the grown-topic evidence'
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/symptoms.json"
    local symptom
    while IFS= read -r symptom; do
        recovery_finding "${case_dir}" "${symptom}; see grown-topic/verdict.json"
    done < <(jq -r '.symptoms[] | .name
        + (if .customers then " of \(.customers) customers whose \(.placed_first) order came first" else "" end)
        + (if .step then " in \(.step)" else "" end)' "${case_dir}/verdict.json")
}

run_grown_topic() {
    local case_dir="${artifact_dir}/grown-topic"
    mkdir -p "${case_dir}"
    recovery_traffic_startup "${case_dir}"

    grown_topic_install "${case_dir}"
    phase 'grown topic: the first orders'
    grown_topic_produce 0 "${grown_topic_first_count}"
    grown_topic_settle "${case_dir}" 'round 0' 1
    [[ "${grown_topic_broken}" == false ]] \
        || grown_topic_fail product 'the first orders did not arrive; see grown-topic/settle.ndjson'

    grown_topic_grow_and_overtake "${case_dir}"
    [[ "${grown_topic_broken}" == true ]] || grown_topic_repeat "${case_dir}"
    local ended=true
    wait_for 'the change of the partition count ended' "${grown_topic_end_bound}" \
        grown_topic_change_ended "${case_dir}/ended" || ended=false
    grown_topic_record_step "${case_dir}" 'the growth' null "${ended}"
    sleep "${grown_topic_quiet_seconds}"
    grown_topic_negative_snapshot "${case_dir}" after

    grown_topic_verify "${case_dir}"
    recovery_final_boundary
    cp "${case_dir}/verdict.json" "${artifact_dir}/results/grown-topic-progress.json"
}
