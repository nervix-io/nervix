#!/usr/bin/env bash
set -euo pipefail

# Self-test of the grown-topic scenario: its option checks, its deployment, its record generator, the
# bursts whose records it places in partitions of their own, what it reads from a description of the
# parametrizer, and its strict verdict over synthetic ledgers. Every check runs without a container or
# a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'grown-topic self-test failed: %s\n' "$*" >&2
    exit 1
}

expect_setup_rejection() {
    local case_name="$1"
    local expected="$2"
    shift 2
    local status=0
    "$@" >"${tmp_dir}/setup-rejection.out" 2>&1 || status=$?
    [[ "${status}" -eq 2 ]] || fail "${case_name} returned ${status}, expected setup error 2"
    grep -Fq -- "${expected}" "${tmp_dir}/setup-rejection.out" \
        || fail "${case_name} did not explain the rejected option: $(cat "${tmp_dir}/setup-rejection.out")"
}

# --- Options -------------------------------------------------------------------------------------

grep -Fq 'grown-topic' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits grown-topic'
expect_setup_rejection 'grown-topic runs on one or three nodes' '--nodes must be 1 or 3' \
    "${chaos_dir}/run-baseline.sh" --scenario grown-topic --image fixture --nodes 2
expect_setup_rejection 'grown-topic takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario grown-topic --image fixture --nodes 1 --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'grown-topic names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario grown-topic --image fixture \
    --expect-failure forgotten-orders,lost-records

# --- The deployment ------------------------------------------------------------------------------

# The scenario script sources its helpers; only its own functions are under test here.
artifact_dir="${tmp_dir}"
run_id=run
script_dir="${chaos_dir}"
mkdir -p "${artifact_dir}"/{results,traffic,fixtures,case}
# shellcheck source=../grown-topic-scenario.sh
source "${chaos_dir}/grown-topic-scenario.sh"

env -i PATH="${PATH}" HOME="${HOME:-/tmp}" \
    NERVIX_IMAGE=fixture-image CHAOS_CLUSTER_ID=chaos-self-test CHAOS_RUN_ID=self-test CHAOS_PASSWORD=password \
    CHAOS_TLS_DIR="${tmp_dir}" CHAOS_KAFKA_IMAGE=kafka CHAOS_KCAT_IMAGE=kcat CHAOS_PROBE_IMAGE=probe-image \
    CHAOS_PYTHON_IMAGE=python CHAOS_POSTGRES_IMAGE=postgres CHAOS_BINDING_IMAGE=binding \
    CHAOS_SUBNET=10.213.7.0/24 CHAOS_DYNAMIC_RANGE=10.213.7.128/25 CHAOS_NODE_1_ADDRESS=10.213.7.11 \
    CHAOS_NODE_2_ADDRESS=10.213.7.12 CHAOS_NODE_3_ADDRESS=10.213.7.13 CHAOS_NODE_COUNT=3 \
    CHAOS_SCRIPT_DIR="${chaos_dir}" CHAOS_TRAFFIC_DIR="${tmp_dir}" CHAOS_LOAD_FILE="${tmp_dir}/load" \
    CHAOS_LOAD_INTERVAL_MS=1000 CHAOS_STATE_LOAD_FILE="${tmp_dir}/load" CHAOS_STATE_LOAD_INTERVAL_MS=1000 \
    CHAOS_PACED_LOAD_FILE="${tmp_dir}/load" CHAOS_PACED_LOAD_INTERVAL_MS=250 \
    CHAOS_LIFE_LOAD_FILE="${tmp_dir}/load" CHAOS_LIFE_LOAD_INTERVAL_MS=500 \
    CHAOS_SUBSCRIBED_LOAD_FILE="${tmp_dir}/load" CHAOS_SUBSCRIBED_LOAD_INTERVAL_MS=200 \
    CHAOS_ENDPOINT_DIR="${tmp_dir}" CHAOS_ENDPOINT_INTERVAL_MS=250 CHAOS_ANSWERS_DIR="${tmp_dir}" CHAOS_RETRY_DIR="${tmp_dir}" \
    docker compose -f "${chaos_dir}/compose.yaml" -f "${chaos_dir}/compose.grown-topic.yaml" \
    --profile three-node config --format json >"${tmp_dir}/deployment.json" \
    || fail 'the grown-topic overlay does not render'
jq -e --arg scan "${grown_topic_scan_seconds}s" '
    [.services | to_entries[] | select(.key | test("^nervix-[123]$")) | .value.environment] as $nodes
    | ($nodes | length) == 3
    and all($nodes[]; .NERVIX_RUNTIME_BRANCH_EXPIRATION_SCAN == $scan and has("NERVIX_NODE_ID"))
' "${tmp_dir}/deployment.json" >/dev/null \
    || fail 'the overlay does not give every node the scan the scenario judges its window by'

# --- The record generator ------------------------------------------------------------------------

for round in 0 1 2 3 4; do
    jq -nc --arg run_id run --argjson round "${round}" --argjson customers "${grown_topic_customers}" \
        --argjson partitions "${grown_topic_first_count}" \
        -f "${chaos_dir}/fixtures/generate-grown-topic.jq" >"${tmp_dir}/round-${round}.ndjson"
done
cat "${tmp_dir}"/round-[0-4].ndjson >"${tmp_dir}/accepted.ndjson"
jq -e -s '
    all(.partition == .record.read_from)
    and (map(.record.event_id) | unique | length) == 320
    and (map(.record) | group_by(.branch_name) | length == 64
        and all(map(.sequence) == [0, 1, 2, 3, 4] and .[3].order_name == .[0].order_name
            and (map(.order_name) | unique | length) == 4 and (map(.placed_first) | unique | length) == 1))
' "${tmp_dir}/accepted.ndjson" >/dev/null || fail 'a customer does not send its five orders, the first one twice'
# Every partition of the topic has customers whose newer order is placed first, and as many of the others.
jq -e -s '
    map(.record) | group_by(.branch_name)
    | map({first: .[0].placed_first, way: map(.read_from)})
    | group_by(.) | map(.[0] + {customers: length})
    | . == ([range(4) as $former | ($former + 4) as $new
        | {first: "newer", way: [$former, $new, $former, $new, $new], customers: 8},
          {first: "older", way: [$former, $former, $new, $former, $former], customers: 8}] | sort_by(.first, .way))
' "${tmp_dir}/accepted.ndjson" >/dev/null \
    || fail 'the customers do not take both ways between the partitions alike'
# The order that waits stays far below the batch of the junction, and each other one fills it alone.
batch_bytes="$(sed -n 's/.*MAX BATCH SIZE \([0-9]*\)B;$/\1/p' "${chaos_dir}/fixtures/grown-topic.plexus")"
[[ "${batch_bytes}" =~ ^[0-9]+$ ]] || fail 'the junction has no batch size'
jq -e -s --argjson batch "${batch_bytes}" '
    all(.[].record; (.content | length) as $content
        | if .sequence == 1 then $content < 16 else $content > $batch end)
' "${tmp_dir}/accepted.ndjson" >/dev/null || fail 'an order is too long to wait, or too short to pass'

# --- Placed bursts -------------------------------------------------------------------------------

# The container's shell and its kcat are this host's shell and a stand-in that keeps what it is given.
mkdir -p "${tmp_dir}/bin" "${tmp_dir}/topic"
cat >"${tmp_dir}/bin/kcat" <<'KCAT'
#!/bin/sh
[ "$1 $2 $3 $4 $5 $6" = '-b broker:9092 -P -t orders -p' ] || exit 1
[ ! -e "${KCAT_TOPIC}/refuse-$7" ] || exit 1
cat >>"${KCAT_TOPIC}/$7"
KCAT
chmod +x "${tmp_dir}/bin/kcat"
compose() {
    [[ "$1 $2 $3 $4 $5 $6 $7" == 'run --rm --no-deps -T --entrypoint /bin/sh kcat' ]] || return 1
    KCAT_TOPIC="${tmp_dir}/topic" PATH="${tmp_dir}/bin:${PATH}" /bin/sh "${@:8}"
}
broker_offset_query() {
    local partition file
    for partition in 0 1 2 3; do
        file="${tmp_dir}/topic/${partition}"
        printf 'orders:%s:%s\n' "${partition}" "$(cat "${file}" 2>/dev/null | wc -l)"
    done
}
epoch_ms() {
    printf '%s\n' "${now_ms:-0}"
}
update_manifest() {
    printf '%s\n' "$*" >>"${tmp_dir}/manifest.txt"
}
printf '%s\n' '{"partition":2,"record":{"event_id":"a","content":"tab\there"}}' \
    '{"partition":0,"record":{"event_id":"b","content":"back\\slash"}}' \
    '{"partition":2,"record":{"event_id":"c","content":"last"}}' >"${tmp_dir}/burst.ndjson"
burst_load_produce placed-orders orders "${tmp_dir}/burst.ndjson" placed 4 || fail 'a placed burst was refused'
jq -c 'select(.partition == 2) | .record' "${tmp_dir}/burst.ndjson" | cmp -s - "${tmp_dir}/topic/2" \
    || fail 'the records of one partition did not reach it unchanged and in their order'
jq -c 'select(.partition == 0) | .record' "${tmp_dir}/burst.ndjson" | cmp -s - "${tmp_dir}/topic/0" \
    || fail 'a record did not reach the partition its line names'
[[ "$(burst_load_placed_end orders 4)" == 3 ]] || fail 'the records of all partitions are not counted together'
! burst_load_placed_end orders 5 >/dev/null || fail 'a topic with other partitions than expected has an end'
jq -e '.arrival == "placed" and .payloads == 3 and .offset_before == 0 and .offset_after == 3 and .producer_exit == 0' \
    "${tmp_dir}/traffic/placed-orders-bursts.ndjson" >/dev/null || fail 'a placed burst keeps no record of itself'
: >"${tmp_dir}/topic/refuse-2"
! burst_load_produce placed-orders orders "${tmp_dir}/burst.ndjson" placed 4 2>/dev/null \
    || fail 'a burst with a partition that took nothing counted as produced'
unset -f compose broker_offset_query

# --- What a description says ---------------------------------------------------------------------

# A unit of the kind $1: its partition, and the customers it holds, claims, lets wait and has claimed.
unit() {
    printf '%s %s partition %s: owner=node-1 held=%s claiming=%s waiting=%s claimed=%s\n' \
        "$1" "${1}_name" "$2" "$3" "$4" "$5" "$6"
}
# Every unit after round 1: the new partitions took their customers over, but not yet what the
# deduplicator and the rows remember of them.
after_round_one() {
    local partition
    for partition in 0 1 2 3; do
        unit parametrizer "${partition}" 0 0 0 0
        unit deduplicator "${partition}" 16 0 0 0
        unit relay "${partition}" 16 0 0 0
    done
    for partition in 4 5 6 7; do
        unit parametrizer "${partition}" 0 0 0 8
        unit deduplicator "${partition}" 0 0 0 0
        unit relay "${partition}" 0 0 0 0
    done
}
run_cli() {
    cat "${tmp_dir}/description.txt"
    return "$(<"${tmp_dir}/description.status")"
}
# Lets the parametrizer answer with STATUS and the remaining lines.
answers() {
    printf '%s\n' "$1" >"${tmp_dir}/description.status"
    printf '%s\n' "${@:2}" >"${tmp_dir}/description.txt"
}
file="${tmp_dir}/case/description"
grown=('partitions: 8' 'external partitions: 8' 'partition epoch: 2' 'previous partitions: 4')

now_ms=100
answers 0 'partitions: 4' 'external partitions: 4' 'partition epoch: 1'
! grown_topic_followed "${file}" || fail 'a parametrizer with its first partitions followed the topic'
now_ms=200
answers 124 "${grown[@]}"
! grown_topic_followed "${file}" || fail 'a description that did not finish shows the new partitions'
now_ms=300
answers 0 "${grown[@]}"
grown_topic_followed "${file}" || fail 'a parametrizer with the new partitions does not follow the topic'
[[ "${grown_topic_unchanged_ms}" == 200 ]] \
    || fail "the change counts from ${grown_topic_unchanged_ms}, not from the last answer without it"

mapfile -t settled < <(after_round_one)
answers 0 "${grown[@]}" "${settled[@]}"
grown_topic_first_placed "${file}" || fail 'a parametrizer that placed every order of round 1 still places one'
grown_topic_remembers_as_before "${file}" || fail 'units that took nothing over changed their memory'
answers 0 "${grown[@]}" "${settled[@]/parametrizer parametrizer_name partition 5: owner=node-1 held=0 claiming=0 waiting=0 claimed=8/parametrizer parametrizer_name partition 5: owner=node-1 held=0 claiming=1 waiting=1 claimed=7}"
! grown_topic_first_placed "${file}" || fail 'a customer whom the new partition still takes over is placed'
answers 0 "${grown[@]}" "${settled[@]/parametrizer parametrizer_name partition 1: owner=node-1 held=0/parametrizer parametrizer_name partition 1: owner=node-1 held=1}"
! grown_topic_first_placed "${file}" || fail 'a customer whose older order has not been read is placed'
answers 0 "${grown[@]}" "${settled[@]/parametrizer parametrizer_name partition 5: owner=node-1 held=0 claiming=0 waiting=0 claimed=8/parametrizer parametrizer_name partition 5: owner=node-1 unavailable: no answer}"
! grown_topic_first_placed "${file}" || fail 'a unit that did not answer counts as settled'
answers 0 "${grown[@]}" "${settled[@]/deduplicator deduplicator_name partition 4: owner=node-1 held=0 claiming=0 waiting=0 claimed=0/deduplicator deduplicator_name partition 4: owner=node-1 held=0 claiming=0 waiting=0 claimed=1}"
grown_topic_first_placed "${file}" || fail 'the deduplicator decides whether round 1 is placed'
! grown_topic_remembers_as_before "${file}" || fail 'a memory that was handed over counts as untouched'
answers 0 "${grown[@]}" "${settled[@]/relay relay_name partition 6: owner=node-1 held=0 claiming=0/relay relay_name partition 6: owner=node-1 held=0 claiming=1}"
grown_topic_first_placed "${file}" || fail 'the rows decide whether round 1 is placed'
! grown_topic_remembers_as_before "${file}" || fail 'a row on its way to another partition counts as untouched'

answers 0 "${grown[@]}"
! grown_topic_change_ended "${file}" || fail 'a change that still has previous partitions ended'
answers 0 'partitions: 8' 'external partitions: 8' 'partition epoch: 2'
grown_topic_change_ended "${file}" || fail 'a change without previous partitions goes on'
answers 0 'partitions: 4' 'external partitions: 4' 'partition epoch: 1'
! grown_topic_change_ended "${file}" || fail 'a change that has not begun ended'

# --- The verdict ---------------------------------------------------------------------------------

# Judges the delivered orders PLACED after the steps the remaining arguments record.
verdict() {
    local placed="$1"
    shift
    printf '%s\n' "$@" >"${tmp_dir}/steps.ndjson"
    jq -c '.record | del(.row_order)' "${placed}" >"${tmp_dir}/delivered.ndjson"
    jq -c '.record | select(.sequence != 3)' "${tmp_dir}/accepted.ndjson" >"${tmp_dir}/expected.ndjson"
    local status=0
    "${chaos_dir}/verify-strict-delivery.sh" --output "${tmp_dir}/delivered.ndjson" \
        --result "${tmp_dir}/delivery.json" --source "orders=${tmp_dir}/expected.ndjson" \
        >"${tmp_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "the strict verdict could not judge ${placed}: $(cat "${tmp_dir}/delivery.txt")"
    jq -n --slurpfile steps "${tmp_dir}/steps.ndjson" --slurpfile delivery "${tmp_dir}/delivery.json" \
        --slurpfile placed "${placed}" -f "${chaos_dir}/verify-grown-topic.jq"
}
# The record of STEP, as the run writes it.
step() {
    rm -f "${tmp_dir}/case/steps.ndjson"
    grown_topic_record_step "${tmp_dir}/case" "$1" "$2" "$3"
    cat "${tmp_dir}/case/steps.ndjson"
}
healthy=("$(step 'round 0' true null)" "$(step 'round 2' true null)" "$(step 'rounds 1 and 4' true null)" \
    "$(step 'the growth' null true)")
# Every order as it is delivered while the customer's row is kept: the rounds 1 and 4 find the row of
# round 0. What the rounds that write a row find is left open, so they find none here.
jq -c '.record.row_order = (if .record.sequence == 0 or .record.sequence == 2 then "forgotten"
    else "order 0 of \(.record.branch_name | sub("-"; " "))" end)' \
    "${tmp_dir}/accepted.ndjson" >"${tmp_dir}/passed.ndjson"
jq -c 'select(.record.sequence != 3)' "${tmp_dir}/passed.ndjson" >"${tmp_dir}/exact.ndjson"

verdict "${tmp_dir}/exact.ndjson" "${healthy[@]}" \
    | jq -e '.scenario == "grown-topic" and .verdict_file == "grown-topic/verdict.json"
        and .verdict == "pass" and .symptoms == []' >/dev/null || fail 'the exact ledger did not pass'

# The defect: neither partition remembers a customer's first order, so all of them pass once more.
verdict "${tmp_dir}/passed.ndjson" "${healthy[@]}" \
    | jq -e '.verdict == "fail"
        and (.symptoms | map([.name, .placed_first, .customers]))
            == [["forgotten-orders", "newer", 32], ["forgotten-orders", "older", 32], ["unexpected-records", null, null]]' \
        >/dev/null || fail 'the customers Nervix forgot are not named by the order that came first'
# Only one of the two ways round loses the memory.
jq -c 'select(.record.sequence != 3 or .record.placed_first == "older")' "${tmp_dir}/passed.ndjson" \
    >"${tmp_dir}/forgotten-older.ndjson"
verdict "${tmp_dir}/forgotten-older.ndjson" "${healthy[@]}" \
    | jq -e '(.symptoms | map(select(.name == "forgotten-orders") | .placed_first)) == ["older"]' >/dev/null \
    || fail 'a memory lost one way round is blamed on both'

# The same defect in the rows. A customer who moved finds no row, and one who stayed finds the row that
# round 2 wrote in the other partition.
jq -c 'if .record.sequence != 1 and .record.sequence != 4 then .
    elif .record.placed_first == "newer" then .record.row_order = "forgotten"
    else .record.row_order |= sub("^order 0"; "order 2") end' "${tmp_dir}/exact.ndjson" >"${tmp_dir}/rowless.ndjson"
verdict "${tmp_dir}/rowless.ndjson" "${healthy[@]}" \
    | jq -e '.verdict == "fail"
        and (.symptoms | map([.name, .placed_first, .customers, .without_row]))
            == [["forgotten-rows", "newer", 32, 32], ["forgotten-rows", "older", 32, 0]]' \
        >/dev/null || fail 'the customers whose row is lost or replaced are not named'

head -n 1 "${tmp_dir}/exact.ndjson" | cat "${tmp_dir}/exact.ndjson" - >"${tmp_dir}/repeated.ndjson"
verdict "${tmp_dir}/repeated.ndjson" "${healthy[@]}" \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name)) == ["duplicate-records"]' >/dev/null \
    || fail 'an order delivered twice is not a duplicate-records symptom'

jq -c 'if .record.event_id == "run-grown-6-2" then .partition = 2 else . end' "${tmp_dir}/exact.ndjson" \
    >"${tmp_dir}/moved.ndjson"
verdict "${tmp_dir}/moved.ndjson" "${healthy[@]}" \
    | jq -e '.symptoms == [{name: "misplaced-records", event_ids: ["run-grown-6-2"]}]' >/dev/null \
    || fail 'an order that left another partition than it was read from is not named'

verdict "${tmp_dir}/exact.ndjson" "${healthy[@]:0:3}" "$(step 'the growth' null false)" \
    | jq -e '.verdict == "fail" and .symptoms == [{name: "change-not-ended", step: "the growth"}]' >/dev/null \
    || fail 'a change that never ends is not a symptom of its own'

jq -c 'select(.record.sequence < 1 or .record.sequence == 2)' "${tmp_dir}/exact.ndjson" >"${tmp_dir}/stalled.ndjson"
verdict "${tmp_dir}/stalled.ndjson" "${healthy[@]:0:2}" "$(step 'rounds 1 and 4' false null)" \
    | jq -e '.verdict == "fail"
        and (.symptoms | map([.name, .step])) == [["records-stalled", "rounds 1 and 4"], ["missing-records", null]]' \
        >/dev/null || fail 'orders that never arrive are not named by their stall and as missing'

printf 'grown-topic self-test passed\n'
