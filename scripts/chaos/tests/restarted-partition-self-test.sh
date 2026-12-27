#!/usr/bin/env bash
set -euo pipefail

# Self-test of the restarted-partition scenario: its option checks, its record generator, what it
# reads from a description of the parametrizer, and its strict verdict over synthetic ledgers.
# Every check runs without a container or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'restarted-partition self-test failed: %s\n' "$*" >&2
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

grep -Fq 'restarted-partition' <<<"$("${chaos_dir}/chaos.sh" list)" \
    || fail 'scenario list omits restarted-partition'
expect_setup_rejection 'restarted-partition runs on one or three nodes' '--nodes must be 1 or 3' \
    "${chaos_dir}/run-baseline.sh" --scenario restarted-partition --image fixture --nodes 2
expect_setup_rejection 'restarted-partition takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario restarted-partition --image fixture --nodes 1 --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'restarted-partition names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario restarted-partition --image fixture \
    --expect-failure forgotten-orders,lost-records

# --- The record generator ------------------------------------------------------------------------

artifact_dir="${tmp_dir}"
run_id=run
script_dir="${chaos_dir}"
mkdir -p "${artifact_dir}"/{results,traffic,fixtures,case}
# shellcheck source=../restarted-partition-scenario.sh
source "${chaos_dir}/restarted-partition-scenario.sh"

for round in 0 1 2 3 4 5; do
    jq -nc --arg run_id run --argjson round "${round}" --argjson customers "${rp_customers}" \
        --argjson partitions "${rp_first_count}" \
        -f "${chaos_dir}/fixtures/generate-restarted-partition.jq" >"${tmp_dir}/round-${round}.ndjson"
done
cat "${tmp_dir}"/round-[0-5].ndjson >"${tmp_dir}/accepted.ndjson"
jq -e -s '
    all(.partition == .record.read_from)
    and (map(.record.event_id) | unique | length) == (64 * 5 + 4 * 2)
    and ([.[] | select(.record.placed_first == "newer") | .record] | group_by(.branch_name)
         | length == 64
         and all(map(.sequence) == [0, 1, 2, 3, 4]
                 and .[3].order_name == .[0].order_name
                 and (map(.order_name) | unique | length) == 4
                 and .[0].read_from < 4 and .[1].read_from == .[0].read_from + 4
                 and .[2].read_from == .[0].read_from
                 and .[3].read_from == .[1].read_from and .[4].read_from == .[1].read_from))
    and ([.[] | select(.record.placed_first == "anchor") | .record] | group_by(.branch_name)
         | length == 4
         and all(map(.sequence) == [0, 5]
                 and .[0].read_from < 4 and .[1].read_from == .[0].read_from + 4))
' "${tmp_dir}/accepted.ndjson" >/dev/null || fail 'the generated customer and anchor rounds do not match the scenario'
batch_bytes="$(sed -n 's/.*MAX BATCH SIZE \([0-9]*\)B;$/\1/p' "${chaos_dir}/fixtures/grown-topic.plexus")"
[[ "${batch_bytes}" =~ ^[0-9]+$ ]] || fail 'the junction has no batch size'
jq -e -s --argjson batch "${batch_bytes}" 'all(.[].record; (.content | length) > $batch)' \
    "${tmp_dir}/accepted.ndjson" >/dev/null || fail 'an order is too short to flush immediately'

# --- What a description says ---------------------------------------------------------------------

unit() {
    printf '%s %s partition %s: owner=node-1 held=%s claiming=%s waiting=%s claimed=%s\n' \
        "$1" "${1}_name" "$2" "$3" "$4" "$5" "$6"
}
settled_before_restart() {
    local partition
    for partition in 0 1 2 3; do
        unit parametrizer "${partition}" 1 0 0 0
        unit deduplicator "${partition}" 1 0 0 0
        unit relay "${partition}" 17 0 0 0
    done
    for partition in 4 5 6 7; do
        unit parametrizer "${partition}" 0 0 0 16
        unit deduplicator "${partition}" 0 0 0 16
        unit relay "${partition}" 0 0 0 0
    done
}
run_cli() {
    cat "${tmp_dir}/description.txt"
    return "$(<"${tmp_dir}/description.status")"
}
answers() {
    printf '%s\n' "$1" >"${tmp_dir}/description.status"
    printf '%s\n' "${@:2}" >"${tmp_dir}/description.txt"
}
epoch_ms() {
    printf '%s\n' "${now_ms:-0}"
}
file="${tmp_dir}/case/description"
grown=('partitions: 8' 'external partitions: 8' 'partition epoch: 2' 'previous partitions: 4')

mapfile -t settled < <(settled_before_restart)
answers 0 "${grown[@]}" "${settled[@]}"
rp_followed "${file}" || fail 'grown description was not recognized'
rp_moved_before_restart "${file}" || fail 'settled description was not recognized'
answers 0 "${grown[@]}" "${settled[@]/deduplicator deduplicator_name partition 6: owner=node-1 held=0 claiming=0 waiting=0 claimed=16/deduplicator deduplicator_name partition 6: owner=node-1 held=0 claiming=0 waiting=0 claimed=15}"
! rp_moved_before_restart "${file}" || fail 'unsettled deduplicator passed before-restart gate'
answers 0 'partitions: 8' 'external partitions: 8' 'partition epoch: 2'
rp_change_ended "${file}" || fail 'retired transition was not recognized'

# --- The verdict ---------------------------------------------------------------------------------

verdict() {
    local placed="$1"
    local after_restart="$2"
    shift 2
    printf '%s\n' "$@" >"${tmp_dir}/steps.ndjson"
    jq -c '.record | del(.row_order)' "${placed}" >"${tmp_dir}/delivered.ndjson"
    jq -c '.record | select(.sequence != 3)' "${tmp_dir}/accepted.ndjson" >"${tmp_dir}/expected.ndjson"
    local status=0
    "${chaos_dir}/verify-strict-delivery.sh" --output "${tmp_dir}/delivered.ndjson" \
        --result "${tmp_dir}/delivery.json" --source "orders=${tmp_dir}/expected.ndjson" \
        >"${tmp_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "the strict verdict could not judge ${placed}: $(cat "${tmp_dir}/delivery.txt")"
    jq -n --argjson first_count "${rp_first_count}" \
        --slurpfile steps "${tmp_dir}/steps.ndjson" \
        --slurpfile after_restart "${after_restart}" \
        --slurpfile delivery "${tmp_dir}/delivery.json" \
        --slurpfile placed "${placed}" \
        -f "${chaos_dir}/verify-restarted-partition.jq"
}
step() {
    rm -f "${tmp_dir}/case/steps.ndjson"
    rp_record_step "${tmp_dir}/case" "$1" "$2" "$3"
    cat "${tmp_dir}/case/steps.ndjson"
}
healthy=("$(step 'round 0' true null)" "$(step 'round 1' true null)" "$(step 'round 2' true null)" \
    "$(step 'round 4' true null)" "$(step 'round 5' true null)" "$(step 'the growth' null true)")
jq -n '{units: [range(4) as $u | {kind:"parametrizer",name:"by_grown_key",unit:$u,held:1},
                (range(4;8) as $u | {kind:"parametrizer",name:"by_grown_key",unit:$u,held:0})]}' \
    >"${tmp_dir}/after-clean.json"
jq -n '{units: [range(4;8) as $u | {kind:"parametrizer",name:"by_grown_key",unit:$u,held:16}]}' \
    >"${tmp_dir}/after-held.json"
jq -c '.record.row_order = (if .record.sequence == 0 or .record.sequence == 2 or .record.sequence == 5 then "forgotten"
    else "order 0 of \(.record.branch_name | sub("-"; " "))" end)' \
    "${tmp_dir}/accepted.ndjson" >"${tmp_dir}/passed.ndjson"
jq -c 'select(.record.sequence != 3)' "${tmp_dir}/passed.ndjson" >"${tmp_dir}/exact.ndjson"

verdict "${tmp_dir}/exact.ndjson" "${tmp_dir}/after-clean.json" "${healthy[@]}" \
    | jq -e '.scenario == "restarted-partition" and .verdict == "pass" and .symptoms == []' >/dev/null \
    || fail 'the exact ledger did not pass'

verdict "${tmp_dir}/passed.ndjson" "${tmp_dir}/after-held.json" "${healthy[@]}" \
    | jq -e '.verdict == "fail"
        and (.symptoms | map(.name)) == ["forgotten-orders", "held-after-restart", "unexpected-records"]
        and (.symptoms[0].customers == 64)
        and (.symptoms[1].units == 4 and .symptoms[1].total_held == 64)' >/dev/null \
    || fail 'the defect symptoms were not reported'

jq -c 'if .record.sequence == 4 then .record.row_order = "forgotten" else . end' \
    "${tmp_dir}/exact.ndjson" >"${tmp_dir}/rowless.ndjson"
verdict "${tmp_dir}/rowless.ndjson" "${tmp_dir}/after-clean.json" "${healthy[@]}" \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name)) == ["forgotten-rows"]
        and .symptoms[0].customers == 64 and .symptoms[0].without_row == 64' >/dev/null \
    || fail 'lost rows after restart were not reported'

jq -c 'if .record.event_id == "run-rp-c6-2" then .partition = 3 else . end' "${tmp_dir}/exact.ndjson" \
    >"${tmp_dir}/moved.ndjson"
verdict "${tmp_dir}/moved.ndjson" "${tmp_dir}/after-clean.json" "${healthy[@]}" \
    | jq -e '.symptoms == [{name: "misplaced-records", event_ids: ["run-rp-c6-2"]}]' >/dev/null \
    || fail 'misplaced record was not named'

printf 'restarted-partition self-test passed\n'
