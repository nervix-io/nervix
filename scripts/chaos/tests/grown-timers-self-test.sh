#!/usr/bin/env bash
set -euo pipefail

# Self-test of the grown-timers scenario: its option checks, its record generator, what it reads
# from a description of the parametrizer, and its strict verdict over synthetic ledgers. Every check
# runs without a container or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'grown-timers self-test failed: %s\n' "$*" >&2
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

grep -Fq 'grown-timers' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits grown-timers'
expect_setup_rejection 'grown-timers runs on one or three nodes' '--nodes must be 1 or 3' \
    "${chaos_dir}/run-baseline.sh" --scenario grown-timers --image fixture --nodes 2
expect_setup_rejection 'grown-timers takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario grown-timers --image fixture --nodes 1 --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'grown-timers names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario grown-timers --image fixture \
    --expect-failure forgotten-orders,lost-records

# --- The record generator ------------------------------------------------------------------------

artifact_dir="${tmp_dir}"
run_id=run
script_dir="${chaos_dir}"
mkdir -p "${artifact_dir}"/{results,traffic,fixtures,case}
# shellcheck source=../grown-timers-scenario.sh
source "${chaos_dir}/grown-timers-scenario.sh"

epoch_ms() { printf '100\n'; }

for round in 0 1 2; do
    jq -nc --arg run_id run --argjson round "${round}" --argjson customers "${grown_timers_customers}" \
        --argjson partitions "${grown_timers_first_count}" \
        -f "${chaos_dir}/fixtures/generate-grown-timers.jq" >"${tmp_dir}/round-${round}.ndjson"
done
cat "${tmp_dir}"/round-[0-2].ndjson >"${tmp_dir}/accepted.ndjson"
jq -e -s '
    all(.partition == .record.read_from)
    and (map(.record.event_id) | unique | length) == 128
    and (map(select(.record.sequence == 0)) | length) == 64
    and (map(select(.record.sequence == 1)) | length) == 32
    and (map(select(.record.sequence == 2)) | length) == 32
    and (map(select(.record.role == "moving")) | group_by(.record.branch_name) | length == 32
        and all(map(.record.sequence) == [0, 1, 2]
            and .[1].record.order_name == .[0].record.order_name
            and .[0].partition < 4 and .[1].partition == .[0].partition + 4
            and .[2].partition == .[1].partition))
    and (map(select(.record.role == "quiet")) | group_by(.record.branch_name) | length == 32
        and all(map(.record.sequence) == [0] and .[0].partition < 4))
' "${tmp_dir}/accepted.ndjson" >/dev/null || fail 'the record generator does not match the grown-timers rounds'

# --- The verdict ---------------------------------------------------------------------------------

jq -c '{partition: .partition, record: {event_id: .record.event_id, branch_name: .record.branch_name, sequence: 1000, order_name: .record.order_name, read_from: .record.read_from}}' \
    "${tmp_dir}/round-0.ndjson" >"${tmp_dir}/totals.ndjson"

verdict() {
    local placed="$1"
    local totals="$2"
    shift 2
    printf '%s\n' "$@" >"${tmp_dir}/steps.ndjson"
    jq -c '.record | del(.total_order)' "${placed}" >"${tmp_dir}/delivered.ndjson"
    jq -c '.record | select(.sequence != 1)' "${tmp_dir}/accepted.ndjson" >"${tmp_dir}/expected.ndjson"
    local status=0
    "${chaos_dir}/verify-strict-delivery.sh" --output "${tmp_dir}/delivered.ndjson" \
        --result "${tmp_dir}/delivery.json" --source "orders=${tmp_dir}/expected.ndjson" \
        >"${tmp_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "the strict verdict could not judge ${placed}: $(cat "${tmp_dir}/delivery.txt")"
    jq -n --slurpfile steps "${tmp_dir}/steps.ndjson" --slurpfile delivery "${tmp_dir}/delivery.json" \
        --slurpfile placed "${placed}" --slurpfile totals "${totals}" \
        -f "${chaos_dir}/verify-grown-timers.jq"
}
step() {
    rm -f "${tmp_dir}/case/steps.ndjson"
    grown_timers_record_step "${tmp_dir}/case" "$1" "$2" "$3"
    cat "${tmp_dir}/case/steps.ndjson"
}
healthy=("$(step 'round 0' true null)" "$(step 'window totals' true null)" "$(step 'round 2' true null)" \
    "$(step 'the growth' null true)")

jq -c '.record.total_order = (if .record.sequence == 0 then "forgotten"
    else "order 0 of \(.record.branch_name | sub("-"; " "))" end)' \
    "${tmp_dir}/accepted.ndjson" >"${tmp_dir}/with-repeats.ndjson"
jq -c 'select(.record.sequence != 1)' "${tmp_dir}/with-repeats.ndjson" >"${tmp_dir}/exact.ndjson"

verdict "${tmp_dir}/exact.ndjson" "${tmp_dir}/totals.ndjson" "${healthy[@]}" \
    | jq -e '.scenario == "grown-timers" and .verdict_file == "grown-timers/verdict.json"
        and .verdict == "pass" and .symptoms == []' >/dev/null || fail 'the exact ledger did not pass'

# The defect: repeated orders pass and materialized window totals are missing.
jq -c 'if .record.sequence == 2 then .record.total_order = "forgotten" else . end' \
    "${tmp_dir}/with-repeats.ndjson" >"${tmp_dir}/forgotten.ndjson"
verdict "${tmp_dir}/forgotten.ndjson" "${tmp_dir}/totals.ndjson" "${healthy[@]}" \
    | jq -e '.verdict == "fail"
        and (.symptoms | map([.name, .customers]))
            == [["forgotten-orders", 32], ["forgotten-rows", 32], ["unexpected-records", null]]' \
        >/dev/null || fail 'forgotten orders and rows are not named'

verdict "${tmp_dir}/exact.ndjson" "${tmp_dir}/totals.ndjson" "${healthy[@]:0:3}" "$(step 'the growth' null false)" \
    | jq -e '.verdict == "fail" and .symptoms == [{name: "change-not-ended", step: "the growth"}]' >/dev/null \
    || fail 'a transition that never ends is not named'

printf 'grown-timers self-test passed\n'
