#!/usr/bin/env bash
set -euo pipefail

# Self-test of the grown-topic-timers scenario: its option checks, its record generator, what it
# reads from a description of the parametrizer, and its strict verdict over synthetic ledgers.
# Every check runs without a container or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'grown-topic-timers self-test failed: %s\n' "$*" >&2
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

grep -Fq 'grown-topic-timers' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits grown-topic-timers'
expect_setup_rejection 'grown-topic-timers runs on one or three nodes' '--nodes must be 1 or 3' \
    "${chaos_dir}/run-baseline.sh" --scenario grown-topic-timers --image fixture --nodes 2
expect_setup_rejection 'grown-topic-timers takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario grown-topic-timers --image fixture --nodes 1 --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'grown-topic-timers names no symptom forgotten-rows' \
    "${chaos_dir}/run-baseline.sh" --scenario grown-topic-timers --image fixture \
    --expect-failure lost-window-totals,forgotten-rows

# --- The record generator ------------------------------------------------------------------------

artifact_dir="${tmp_dir}"
run_id=run
script_dir="${chaos_dir}"
mkdir -p "${artifact_dir}"/{results,traffic,fixtures,case}
# shellcheck source=../grown-topic-timers-scenario.sh
source "${chaos_dir}/grown-topic-timers-scenario.sh"

for round in 0 1; do
    jq -nc --arg run_id run --argjson round "${round}" --argjson customers "${grown_topic_timers_customers}" \
        --argjson partitions "${grown_topic_timers_first_count}" \
        -f "${chaos_dir}/fixtures/generate-grown-topic-timers.jq" >"${tmp_dir}/round-${round}.ndjson"
done
cat "${tmp_dir}"/round-[0-1].ndjson >"${tmp_dir}/accepted.ndjson"
jq -e -s '
    (map(.record.event_id) | unique | length) == 128
    and (map(.record) | group_by(.branch_name) | length == 64
        and all(map(.sequence) == [0, 1] and (map(.placed_first) | unique | length) == 1
            and (map(.expected_partition) | unique | length) == 1))
' "${tmp_dir}/accepted.ndjson" >/dev/null || fail 'a customer does not send its opening and moving orders'

batch_bytes="$(sed -n 's/.*MAX BATCH SIZE \([0-9]*\)B;$/\1/p' "${chaos_dir}/fixtures/grown-topic-timers.plexus")"
[[ "${batch_bytes}" =~ ^[0-9]+$ ]] || fail 'the junction has no batch size'
jq -e -s --argjson batch "${batch_bytes}" '
    all(.[].record; (.content | length) as $content
        | if .sequence == 1 then $content < 16 else $content > $batch end)
' "${tmp_dir}/accepted.ndjson" >/dev/null || fail 'an order is too long to wait, or too short to pass'

# --- The verdict ---------------------------------------------------------------------------------

epoch_ms() {
    printf '%s\n' "${now_ms:-0}"
}

jq -c '.record | select(.sequence == 0)
    | {event_id, branch_name, sequence, content: "total", placed_first, expected_partition, total: .amount}' \
    "${tmp_dir}/accepted.ndjson" >"${tmp_dir}/expected.ndjson"
jq -c '{partition: .expected_partition, record: .}' "${tmp_dir}/expected.ndjson" >"${tmp_dir}/exact.ndjson"

verdict() {
    local placed="$1"
    local window_json="$2"
    shift 2
    printf '%s\n' "$@" >"${tmp_dir}/steps.ndjson"
    printf '%s\n' "${window_json}" >"${tmp_dir}/window.json"
    jq -c '.record' "${placed}" >"${tmp_dir}/delivered.ndjson"
    local status=0
    "${chaos_dir}/verify-strict-delivery.sh" --output "${tmp_dir}/delivered.ndjson" \
        --result "${tmp_dir}/delivery.json" --source "totals=${tmp_dir}/expected.ndjson" \
        >"${tmp_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "the strict verdict could not judge ${placed}: $(cat "${tmp_dir}/delivery.txt")"
    jq -n --slurpfile steps "${tmp_dir}/steps.ndjson" --slurpfile delivery "${tmp_dir}/delivery.json" \
        --slurpfile expected "${tmp_dir}/expected.ndjson" --slurpfile placed "${placed}" \
        --slurpfile window "${tmp_dir}/window.json" \
        -f "${chaos_dir}/verify-grown-topic-timers.jq"
}
step() {
    rm -f "${tmp_dir}/case/steps.ndjson"
    grown_topic_timers_record_step "${tmp_dir}/case" "$1" "$2" "$3"
    cat "${tmp_dir}/case/steps.ndjson"
}
prompt_window='{"placed_elapsed_ms":6000,"totals_elapsed_ms":32000,"window_ms":30000,"scan_ms":60000,"delivered_after_scan":false}'
late_window='{"placed_elapsed_ms":6000,"totals_elapsed_ms":65000,"window_ms":30000,"scan_ms":60000,"delivered_after_scan":true}'
healthy=("$(step 'window totals' true null)" "$(step 'the growth' null true)")

verdict "${tmp_dir}/exact.ndjson" "${prompt_window}" "${healthy[@]}" \
    | jq -e '.scenario == "grown-topic-timers" and .verdict_file == "grown-topic-timers/verdict.json"
        and .verdict == "pass" and .symptoms == []' >/dev/null || fail 'the exact ledger did not pass'

# The defect: every moved customer ("newer") loses its window total.
jq -c 'select(.record.placed_first == "older")' "${tmp_dir}/exact.ndjson" >"${tmp_dir}/lost-moved.ndjson"
verdict "${tmp_dir}/lost-moved.ndjson" "${prompt_window}" "$(step 'window totals' false null)" "$(step 'the growth' null true)" \
    | jq -e '.verdict == "fail"
        and (.symptoms | map([.name, .placed_first, .customers]))
            == [["lost-window-totals", "newer", 32], ["records-stalled", null, null], ["missing-records", null, null]]' \
        >/dev/null || fail 'missing moved window totals are not reported as lost-window-totals'

# Totals that waited for the expiration scan fail with late-window-totals.
verdict "${tmp_dir}/exact.ndjson" "${late_window}" "${healthy[@]}" \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name)) == ["late-window-totals"]' \
        >/dev/null || fail 'totals delivered after the scan are not flagged late'

# A total delivered from the wrong partition fails with misplaced-records.
jq -c 'if .record.branch_name == "customer-0" then .partition = 0 else . end' "${tmp_dir}/exact.ndjson" \
    >"${tmp_dir}/misplaced.ndjson"
verdict "${tmp_dir}/misplaced.ndjson" "${prompt_window}" "${healthy[@]}" \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name)) == ["misplaced-records"]' \
        >/dev/null || fail 'a total delivered from the wrong partition is not flagged misplaced'

printf 'grown-topic-timers self-test passed\n'
