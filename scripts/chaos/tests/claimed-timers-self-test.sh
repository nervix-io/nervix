#!/usr/bin/env bash
set -euo pipefail

# Self-test of the claimed-timers scenario: its option checks, its load generator against the graph
# it feeds, the results it expects from accepted readings, and its strict verdict over synthetic
# ledgers. Every check runs without Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'claimed-timers self-test failed: %s\n' "$*" >&2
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

grep -Fq 'claimed-timers' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits claimed-timers'
expect_setup_rejection 'claimed-timers runs on three nodes' 'claimed-timers requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario claimed-timers --image fixture --nodes 1
expect_setup_rejection 'claimed-timers takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario claimed-timers --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'claimed-timers names no symptom readings-lost' \
    "${chaos_dir}/run-baseline.sh" --scenario claimed-timers --image fixture \
    --expect-failure unexpected-records,readings-lost

# --- The load ------------------------------------------------------------------------------------

jq -nc --arg run_id run --arg step first --argjson note_bytes 64 \
    -f "${chaos_dir}/fixtures/generate-claimed-timers.jq" >"${tmp_dir}/first.ndjson"
jq -nc --arg run_id run --arg step claim --argjson note_bytes 64 \
    -f "${chaos_dir}/fixtures/generate-claimed-timers.jq" >"${tmp_dir}/claim.ndjson"

jq -e -s '
    length == 84
    and all(.[]; .sequence == 0 and .value == 10 and (.note | length) == 64)
    and (map(.branch_name) | unique | length == 84)
' "${tmp_dir}/first.ndjson" >/dev/null || fail 'first step did not generate 84 distinct branches'

jq -e -s '
    length == 60
    and all(.[]; .sequence == 1 and .value == 20)
    and (map(.branch_name) | unique | length == 60)
' "${tmp_dir}/claim.ndjson" >/dev/null || fail 'claim step did not generate 60 moving branches'

(
    # shellcheck disable=SC2034
    script_dir="${chaos_dir}"
    # shellcheck disable=SC2034
    artifact_dir="${tmp_dir}/run"
    # shellcheck source=../claimed-timers-scenario.sh
    source "${chaos_dir}/claimed-timers-scenario.sh"
    graph="${chaos_dir}/fixtures/claimed-timers.plexus"
    grep -Fxq "  WIDTH $((claimed_timers_width_ms / 1000))s DURATION" "${graph}" \
        || fail "the graph does not declare the width of ${claimed_timers_width_ms} ms"
    limit="$(sed -En 's/^CREATE PARAMETRIZER .* MAX BRANCHES ([0-9]+) .*/\1/p' "${graph}")"
    [[ -n "${limit}" ]] && ((claimed_timers_first_count <= limit)) \
        || fail "280 branches do not fit the graph limit '${limit}'"
) || exit 1

# --- The expected results ------------------------------------------------------------------------

cat "${tmp_dir}/first.ndjson" "${tmp_dir}/claim.ndjson" >"${tmp_dir}/accepted.ndjson"
jq -sc -f "${chaos_dir}/claimed-timers-expected.jq" "${tmp_dir}/accepted.ndjson" >"${tmp_dir}/expected.ndjson"
jq -e -s '
    length == 84
    and ([.[] | select(.samples == 2 and .total == 30)] | length) == 60
    and ([.[] | select(.samples == 1 and .total == 10)] | length) == 24
' "${tmp_dir}/expected.ndjson" >/dev/null || fail 'expected results do not have 60 combined and 24 silent windows'

# --- The verdict ---------------------------------------------------------------------------------

printf '%s\n' '{"refused":false}' >"${tmp_dir}/move-ok.json"
printf '%s\n' '{"refused":true}' >"${tmp_dir}/move-refused.json"

verdict() {
    local observed="$1"
    local move="$2"
    local status=0
    "${chaos_dir}/verify-strict-delivery.sh" --output "${observed}" --result "${tmp_dir}/delivery.json" \
        --source "results=${tmp_dir}/expected.ndjson" >"${tmp_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "strict verdict failed for ${observed}: $(cat "${tmp_dir}/delivery.txt")"
    jq -n --slurpfile delivery "${tmp_dir}/delivery.json" --slurpfile move "${move}" \
        -f "${chaos_dir}/verify-claimed-timers.jq"
}

verdict "${tmp_dir}/expected.ndjson" "${tmp_dir}/move-ok.json" \
    | jq -e '. == {scenario: "claimed-timers", verdict_file: "claimed-timers/verdict.json", verdict: "pass", symptoms: []}' >/dev/null \
    || fail 'an exact ledger did not pass'

# A second, partial result (samples=1, total=10) emitted by the old partition's new server.
{
    cat "${tmp_dir}/expected.ndjson"
    jq -c -s '[.[] | select(.samples == 2)][:2][] | {event_id: .readings[0], branch_name, sequence: 0, content, samples: 1, total: 10, readings: [.readings[0]]}' \
        "${tmp_dir}/expected.ndjson"
} >"${tmp_dir}/partial.ndjson"
verdict "${tmp_dir}/partial.ndjson" "${tmp_dir}/move-ok.json" \
    | jq -e '.verdict == "fail" and .symptoms == [{name: "unexpected-records", count: 2}]' >/dev/null \
    || fail 'stale partial results were not reported as unexpected-records'

# A silent moving branch that never woke on the old partition's new server.
jq -c 'select(.samples == 2)' "${tmp_dir}/expected.ndjson" >"${tmp_dir}/missing-silent.ndjson"
verdict "${tmp_dir}/missing-silent.ndjson" "${tmp_dir}/move-ok.json" \
    | jq -e '.verdict == "fail" and .symptoms == [{name: "missing-records", sources: [{source: "results", count: 24}]}]' >/dev/null \
    || fail 'missing silent branches were not reported as missing-records'

verdict "${tmp_dir}/expected.ndjson" "${tmp_dir}/move-refused.json" \
    | jq -e '.verdict == "fail" and .symptoms == [{name: "move-refused", count: 1}]' >/dev/null \
    || fail 'a refused move was not reported as move-refused'

printf 'claimed-timers self-test passed\n'
