#!/usr/bin/env bash
set -euo pipefail

# Self-test of the twice-grown-topic scenario: its option checks, its record generator, what it
# reads from a description of the parametrizer across two growths (4 -> 8 -> 16), and its strict
# verdict over synthetic ledgers. Every check runs without a container or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'twice-grown-topic self-test failed: %s\n' "$*" >&2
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

grep -Fq 'twice-grown-topic' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits twice-grown-topic'
expect_setup_rejection 'twice-grown-topic runs on one or three nodes' '--nodes must be 1 or 3' \
    "${chaos_dir}/run-baseline.sh" --scenario twice-grown-topic --image fixture --nodes 2
expect_setup_rejection 'twice-grown-topic takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario twice-grown-topic --image fixture --nodes 1 --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'twice-grown-topic names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario twice-grown-topic --image fixture \
    --expect-failure forgotten-orders,lost-records

# --- The record generator ------------------------------------------------------------------------

artifact_dir="${tmp_dir}"
run_id=run
script_dir="${chaos_dir}"
mkdir -p "${artifact_dir}"/{results,traffic,fixtures,case}
# shellcheck source=../twice-grown-topic-scenario.sh
source "${chaos_dir}/twice-grown-topic-scenario.sh"

for round in 0 1 2 3 4 5; do
    jq -nc --arg run_id run --argjson round "${round}" --argjson customers "${twice_grown_customers}" \
        --argjson partitions "${twice_grown_first_count}" \
        -f "${chaos_dir}/fixtures/generate-twice-grown-topic.jq" >"${tmp_dir}/round-${round}.ndjson"
done
cat "${tmp_dir}"/round-[0-5].ndjson >"${tmp_dir}/accepted.ndjson"
jq -e -s '
    all(.partition == .record.read_from)
    and (map(.record.event_id) | unique | length) == 384
    and (map(.record) | group_by(.branch_name) | length == 64
        and all(map(.sequence) == [0, 1, 2, 3, 4, 2]
            and .[3].order_name == .[0].order_name
            and (map(.order_name) | unique | length) == 5))
' "${tmp_dir}/accepted.ndjson" >/dev/null || fail 'a customer does not send its six orders, repeating the first one'
# Every customer spans three partitions: p1 (round 0), p1+4 (rounds 1, 3, 4, 5), and p1+8 (round 2).
jq -e -s '
    map(.record) | group_by(.branch_name)
    | map(map(.read_from))
    | group_by(.) | map({way: .[0], customers: length})
    | . == ([range(4) as $p1 | {way: [$p1, $p1 + 4, $p1 + 8, $p1 + 4, $p1 + 4, $p1 + 4], customers: 16}]
        | sort_by(.way))
' "${tmp_dir}/accepted.ndjson" >/dev/null \
    || fail 'the customers do not span three partitions across the two growths'
batch_bytes="$(sed -n 's/.*MAX BATCH SIZE \([0-9]*\)B;$/\1/p' "${chaos_dir}/fixtures/grown-topic.plexus")"
[[ "${batch_bytes}" =~ ^[0-9]+$ ]] || fail 'the junction has no batch size'
jq -e -s --argjson batch "${batch_bytes}" '
    all(.[].record; (.content | length) as $content
        | if .sequence == 1 then $content < 16 else $content > $batch end)
' "${tmp_dir}/accepted.ndjson" >/dev/null || fail 'an order is too long to wait, or too short to pass'

# --- What a description says ---------------------------------------------------------------------

unit() {
    printf '%s %s partition %s: owner=node-1 held=%s claiming=%s waiting=%s claimed=%s\n' \
        "$1" "${1}_name" "$2" "$3" "$4" "$5" "$6"
}
after_round_one() {
    local partition
    for partition in 0 1 2 3; do
        unit parametrizer "${partition}" 0 0 0 0
        unit deduplicator "${partition}" 16 0 0 0
        unit relay "${partition}" 16 0 0 0
    done
    for partition in 4 5 6 7; do
        unit parametrizer "${partition}" 0 0 0 16
        unit deduplicator "${partition}" 0 0 0 0
        unit relay "${partition}" 0 0 0 0
    done
    for partition in 8 9 10 11 12 13 14 15; do
        unit parametrizer "${partition}" 0 0 0 0
        unit deduplicator "${partition}" 0 0 0 0
        unit relay "${partition}" 0 0 0 0
    done
}
epoch_ms() {
    printf '%s\n' "${now_ms:-0}"
}
run_cli() {
    cat "${tmp_dir}/description.txt"
    return "$(<"${tmp_dir}/description.status")"
}
answers() {
    printf '%s\n' "$1" >"${tmp_dir}/description.status"
    printf '%s\n' "${@:2}" >"${tmp_dir}/description.txt"
}
file="${tmp_dir}/case/description"
grown_first=('partitions: 8' 'external partitions: 8' 'partition epoch: 2' 'previous partitions: 4')
grown_second=('partitions: 16' 'external partitions: 16' 'partition epoch: 3' 'previous partitions: 8')

now_ms=100
answers 0 'partitions: 4' 'external partitions: 4' 'partition epoch: 1'
! twice_grown_followed "${file}" 4 8 || fail 'a parametrizer with 4 partitions followed the first growth'
now_ms=200
answers 0 "${grown_first[@]}"
twice_grown_followed "${file}" 4 8 || fail 'a parametrizer with 8 partitions did not follow the first growth'
! twice_grown_followed "${file}" 8 16 || fail 'a parametrizer with 8 partitions followed the second growth'
now_ms=300
answers 0 "${grown_second[@]}"
twice_grown_followed "${file}" 8 16 || fail 'a parametrizer with 16 partitions did not follow the second growth'
[[ "${twice_grown_unchanged_ms}" == 200 ]] \
    || fail "the second growth counts from ${twice_grown_unchanged_ms}, not 200"

mapfile -t settled < <(after_round_one)
answers 0 "${grown_second[@]}" "${settled[@]}"
twice_grown_first_placed "${file}" || fail 'a parametrizer that placed round 1 still places one'
twice_grown_remembers_as_before "${file}" || fail 'units that took nothing over changed their memory'
answers 0 "${grown_second[@]}" "${settled[@]/parametrizer parametrizer_name partition 5: owner=node-1 held=0 claiming=0 waiting=0 claimed=16/parametrizer parametrizer_name partition 5: owner=node-1 held=0 claiming=1 waiting=1 claimed=15}"
! twice_grown_first_placed "${file}" || fail 'a customer still being claimed by the second partition counts as placed'
answers 0 "${grown_second[@]}" "${settled[@]/deduplicator deduplicator_name partition 5: owner=node-1 held=0 claiming=0 waiting=0 claimed=0/deduplicator deduplicator_name partition 5: owner=node-1 held=0 claiming=0 waiting=0 claimed=1}"
twice_grown_first_placed "${file}" || fail 'the deduplicator decides whether round 1 is placed'
! twice_grown_remembers_as_before "${file}" || fail 'a deduplicator that already claimed counts as untouched'

answers 0 "${grown_second[@]}"
! twice_grown_change_ended "${file}" || fail 'a change that still has previous partitions ended'
answers 0 'partitions: 16' 'external partitions: 16' 'partition epoch: 3'
twice_grown_change_ended "${file}" || fail 'a change without previous partitions goes on'

# --- The verdict ---------------------------------------------------------------------------------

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
        --slurpfile placed "${placed}" -f "${chaos_dir}/verify-twice-grown-topic.jq"
}
step() {
    rm -f "${tmp_dir}/case/steps.ndjson"
    twice_grown_record_step "${tmp_dir}/case" "$1" "$2" "$3"
    cat "${tmp_dir}/case/steps.ndjson"
}
healthy=(
    "$(step 'round 0' true null)"
    "$(step 'round 2' true null)"
    "$(step 'rounds 1 and 4' true null)"
    "$(step 'round 5' true null)"
    "$(step 'the growth' null true)"
)
jq -c '.record.row_order = (if .record.sequence == 0 or .record.sequence == 2 then "forgotten"
    else "order 0 of \(.record.branch_name | sub("-"; " "))" end)' \
    "${tmp_dir}/accepted.ndjson" >"${tmp_dir}/passed.ndjson"
jq -c 'select(.record.sequence != 3)' "${tmp_dir}/passed.ndjson" >"${tmp_dir}/exact.ndjson"

verdict "${tmp_dir}/exact.ndjson" "${healthy[@]}" \
    | jq -e '.scenario == "twice-grown-topic" and .verdict_file == "twice-grown-topic/verdict.json"
        and .verdict == "pass" and .symptoms == []' >/dev/null || fail 'the exact ledger did not pass'

# The defect: third partition deletes the first partition's deduplicator state and steals its row.
jq -c 'if .record.sequence == 1 or .record.sequence == 4 then .record.row_order |= sub("^order 0"; "order 2") else . end' \
    "${tmp_dir}/passed.ndjson" >"${tmp_dir}/stolen.ndjson"
verdict "${tmp_dir}/stolen.ndjson" "${healthy[@]}" \
    | jq -e '.verdict == "fail"
        and (.symptoms | map([.name, .customers, .without_row]))
            == [["forgotten-orders", 64, null], ["forgotten-rows", 64, 0], ["unexpected-records", null, null]]' \
        >/dev/null || fail 'the stolen deduplicator state and rows were not reported'

# Missing rows without replacement report without_row = 64.
jq -c 'if .record.sequence == 1 or .record.sequence == 4 then .record.row_order = "forgotten" else . end' \
    "${tmp_dir}/exact.ndjson" >"${tmp_dir}/rowless.ndjson"
verdict "${tmp_dir}/rowless.ndjson" "${healthy[@]}" \
    | jq -e '.verdict == "fail"
        and (.symptoms | map([.name, .customers, .without_row])) == [["forgotten-rows", 64, 64]]' \
        >/dev/null || fail 'missing rows were not reported with without_row=64'

jq -c 'if .record.event_id == "run-twice-grown-6-2" then .partition = 2 else . end' "${tmp_dir}/exact.ndjson" \
    >"${tmp_dir}/moved.ndjson"
verdict "${tmp_dir}/moved.ndjson" "${healthy[@]}" \
    | jq -e '.symptoms == [{name: "misplaced-records", event_ids: ["run-twice-grown-6-2"]}]' >/dev/null \
    || fail 'an order that left another partition than it was read from is not named'

verdict "${tmp_dir}/exact.ndjson" "${healthy[@]:0:4}" "$(step 'the growth' null false)" \
    | jq -e '.verdict == "fail" and .symptoms == [{name: "change-not-ended", step: "the growth"}]' >/dev/null \
    || fail 'a change that never ends is not a symptom of its own'

printf 'twice-grown-topic self-test passed\n'
