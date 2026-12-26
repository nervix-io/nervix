#!/usr/bin/env bash
set -euo pipefail

# Self-test of the correlator-comparison scenario: its option checks, its fixture generator, the
# expected pairs it derives from its sides' ledgers (expected-pairs.sh), the strict verdict of pairs
# with the correlator's reports as expected error events, and the verdict over how many comparison
# failures the correlator reported (verify-correlator-comparison.sh). The shared harness it uses has
# its own controls in correctness-harness-self-test.sh. Every check runs without Docker or a product
# image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'correlator-comparison self-test failed: %s\n' "$*" >&2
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

# Runs COMMAND..., which must exit STATUS.
expect_status() {
    local case_name="$1"
    local expected="$2"
    shift 2
    local status=0
    "$@" >"${tmp_dir}/status.out" 2>&1 || status=$?
    [[ "${status}" -eq "${expected}" ]] \
        || fail "${case_name} returned ${status}, expected ${expected}: $(cat "${tmp_dir}/status.out")"
}

# --- Options -------------------------------------------------------------------------------------

grep -Fq 'correlator-comparison' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits correlator-comparison'
expect_setup_rejection 'correlator-comparison takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario correlator-comparison --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'correlator-comparison names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario correlator-comparison --image fixture \
    --expect-failure missing-records,lost-records

# --- The fixture generator -----------------------------------------------------------------------

generate() {
    jq -nc --arg run_id run --arg side "$1" --argjson orders "$2" --argjson every "$3" \
        -f "${chaos_dir}/fixtures/generate-correlator-comparison.jq"
}
generate orders 3 2 >"${tmp_dir}/acked-orders.ndjson"
generate unacked_orders 3 2 >"${tmp_dir}/unacked-orders.ndjson"
generate payments 3 2 >"${tmp_dir}/payments.ndjson"
# The two order sources share one numbering: even order numbers are acknowledged, odd ones not.
jq -e -s '
    length == 4
    and (map(.sequence) == [0, 1, 4, 5])
    and (map(.branch_name) == ["alpha", "beta", "alpha", "beta"])
    and (map(.order_id) == ["order-0", "order-0", "order-2", "order-2"])
    and all(.source == "orders" and (.event_id | startswith("run-orders-")) and (has("units") | not))
' "${tmp_dir}/acked-orders.ndjson" >/dev/null \
    || fail 'the acknowledged orders are not those of even order numbers on both branches'
jq -e -s '
    length == 2
    and (map(.sequence) == [2, 3])
    and (map(.branch_name) == ["alpha", "beta"])
    and (map(.order_id) == ["order-1", "order-1"])
    and all(.source == "unacked_orders" and (.event_id | startswith("run-unacked_orders-")) and (has("units") | not))
' "${tmp_dir}/unacked-orders.ndjson" >/dev/null \
    || fail 'the orders without acknowledgements are not those of odd order numbers on both branches'
cat "${tmp_dir}/acked-orders.ndjson" "${tmp_dir}/unacked-orders.ndjson" >"${tmp_dir}/orders.ndjson"
# Every second order of a branch, 0 and 2, has a payment of zero units ahead of its own payment.
jq -e -s '
    length == 10
    and (map(.sequence) == [range(0; 10)])
    and (map([.branch_name, .order_id, .units > 0]) == [
        ["alpha", "order-0", false], ["alpha", "order-0", true],
        ["beta", "order-0", false], ["beta", "order-0", true],
        ["alpha", "order-1", true], ["beta", "order-1", true],
        ["alpha", "order-2", false], ["alpha", "order-2", true],
        ["beta", "order-2", false], ["beta", "order-2", true]])
    and all(.source == "payments" and (.event_id | startswith("run-payments-")))
    and all(select(.units > 0) | .amount / .units > 0)
' "${tmp_dir}/payments.ndjson" >/dev/null \
    || fail 'the payments do not hold one payment per order and a zero-unit payment ahead of every second order'
jq -e -s 'map(.event_id) | unique | length == 16' <(cat "${tmp_dir}/orders.ndjson" "${tmp_dir}/payments.ndjson") \
    >/dev/null || fail 'two sources share an event id'
expect_status 'an unknown side is refused' 5 generate refunds 1 1

# --- The expected pairs --------------------------------------------------------------------------

pairs() {
    "${chaos_dir}/expected-pairs.sh" --left "$1" --right "$2" --key order_id --fails-when units=0 \
        --output "${tmp_dir}/pairs.ndjson" --failures "${tmp_dir}/failures.ndjson"
}
expect_status 'the expected pairs are derived' 0 pairs "${tmp_dir}/orders.ndjson" "${tmp_dir}/payments.ndjson"
jq -e -s '
    length == 6
    and (map(.event_id) == ["run-orders-0+run-payments-1", "run-orders-1+run-payments-3",
                            "run-unacked_orders-2+run-payments-4", "run-unacked_orders-3+run-payments-5",
                            "run-orders-4+run-payments-7", "run-orders-5+run-payments-9"])
    and all(.content == ("left " + (.event_id | split("+")[0]) + " right " + (.event_id | split("+")[1])))
    and (map(.sequence) == [0, 1, 2, 3, 4, 5])
' "${tmp_dir}/pairs.ndjson" >/dev/null \
    || fail "the expected pairs are not one per order with its own payment: $(cat "${tmp_dir}/pairs.ndjson")"
jq -e -s 'map(.event_id) == ["run-payments-0", "run-payments-2", "run-payments-6", "run-payments-8"]' \
    "${tmp_dir}/failures.ndjson" >/dev/null || fail 'the payments of zero units were not listed as failing'

# MATCH EARLIEST: two waiting orders of one order_id, two payments for it, the earlier order first.
printf '%s\n' \
    '{"event_id":"l0","branch_name":"alpha","sequence":0,"order_id":"x"}' \
    '{"event_id":"l1","branch_name":"alpha","sequence":1,"order_id":"x"}' \
    '{"event_id":"l2","branch_name":"beta","sequence":2,"order_id":"x"}' >"${tmp_dir}/twin-orders.ndjson"
printf '%s\n' \
    '{"event_id":"r0","branch_name":"alpha","sequence":0,"order_id":"x","units":1}' \
    '{"event_id":"r1","branch_name":"alpha","sequence":1,"order_id":"x","units":1}' \
    '{"event_id":"r2","branch_name":"alpha","sequence":2,"order_id":"x","units":1}' >"${tmp_dir}/twin-payments.ndjson"
expect_status 'twin orders are paired earliest first' 0 \
    pairs "${tmp_dir}/twin-orders.ndjson" "${tmp_dir}/twin-payments.ndjson"
jq -e -s 'map(.event_id) == ["l0+r0", "l1+r1"]' "${tmp_dir}/pairs.ndjson" >/dev/null \
    || fail "the payments did not take the earliest waiting order of their branch: $(cat "${tmp_dir}/pairs.ndjson")"
expect_status 'an empty side cannot be paired' 2 pairs "${tmp_dir}/missing.ndjson" "${tmp_dir}/payments.ndjson"
expect_status 'a key is required' 2 "${chaos_dir}/expected-pairs.sh" --left "${tmp_dir}/orders.ndjson" \
    --right "${tmp_dir}/payments.ndjson" --output "${tmp_dir}/pairs.ndjson"

# --- The strict verdict with expected error events -----------------------------------------------

pairs "${tmp_dir}/orders.ndjson" "${tmp_dir}/payments.ndjson" >/dev/null
cp "${tmp_dir}/pairs.ndjson" "${tmp_dir}/output-exact.ndjson"
# The first zero-unit payment of alpha taken for a match: alpha's first order paired with it, and
# its other order taken away.
{
    jq -c 'select(.branch_name == "beta")' "${tmp_dir}/pairs.ndjson"
    printf '%s\n' '{"event_id":"run-orders-0+run-payments-0","branch_name":"alpha","sequence":0,"content":"left run-orders-0 right run-payments-0"}'
} >"${tmp_dir}/output-matched.ndjson"
printf '{"start_ns": 100, "end_ns": 900}\n' >"${tmp_dir}/window.json"
report="correlator 'chaos_correlate_settle' message error in domain 'chaos_correlate'"
observer() {
    local name="$1"
    shift
    {
        printf '50 observer: listening for events from relay chaos_observer_quiet\n'
        local line
        for line in "$@"; do printf '%s\n' "${line}"; done
    } >"${tmp_dir}/${name}.log"
}
observer events-expected "500 [events] runtime ${report}: correlator 'chaos_correlate_settle' CORRELATE BY RIGHT side error division_by_zero"
observer events-other "500 [events] runtime ${report}: correlator 'chaos_correlate_settle' CORRELATE BY RIGHT side error division_by_zero" \
    "600 [events] runtime emitter 'chaos_correlate_output' batch failure in domain 'chaos_correlate': refused"
strict() {
    "${chaos_dir}/verify-strict-delivery.sh" --output "$1" --result "$2" \
        --source "pairs=${tmp_dir}/pairs.ndjson" --events-window "${tmp_dir}/window.json" \
        --events "${tmp_dir}/$3.log" --expected-error-event "${report}"
}
expect_status 'the exact pairs with reported comparison failures pass' 0 \
    strict "${tmp_dir}/output-exact.ndjson" "${tmp_dir}/strict-pass.json" events-expected
jq -e '.error_events.count == 0 and .error_events.expected_count == 1' "${tmp_dir}/strict-pass.json" >/dev/null \
    || fail 'an expected report was not counted apart from the error events'
expect_status 'another error event beside the expected reports fails' 1 \
    strict "${tmp_dir}/output-exact.ndjson" "${tmp_dir}/strict-other.json" events-other
jq -e '[.symptoms[].name] == ["error-events"] and .error_events.count == 1' "${tmp_dir}/strict-other.json" \
    >/dev/null || fail 'an unexpected error event was not named'
expect_status 'a failed comparison taken for a match fails' 1 \
    strict "${tmp_dir}/output-matched.ndjson" "${tmp_dir}/strict-matched.json" events-expected
jq -e '[.symptoms[].name] == ["missing-records", "unexpected-records"]' "${tmp_dir}/strict-matched.json" \
    >/dev/null || fail "a wrong pair and the pairs it took away were not named: $(jq -c '[.symptoms[].name]' "${tmp_dir}/strict-matched.json")"
expect_status 'an expected error event needs the event window' 2 "${chaos_dir}/verify-strict-delivery.sh" \
    --output "${tmp_dir}/output-exact.ndjson" --result "${tmp_dir}/strict-usage.json" \
    --source "pairs=${tmp_dir}/pairs.ndjson" --expected-error-event "${report}"

# --- The comparison failures ---------------------------------------------------------------------

comparison() {
    "${chaos_dir}/verify-correlator-comparison.sh" --delivery "$1" --failures "${tmp_dir}/failures.ndjson" \
        --reported "$2" --result "${tmp_dir}/verdict.json"
}
expect_status 'every comparison failure reported once passes' 0 comparison "${tmp_dir}/strict-pass.json" 4
jq -e '.comparison_failures == {failing: 4, reported: 4}' "${tmp_dir}/verdict.json" >/dev/null \
    || fail 'the comparison failures were not recorded beside the verdict'
expect_status 'unreported comparison failures fail' 1 comparison "${tmp_dir}/strict-matched.json" 0
jq -e '[.symptoms[].name] == ["missing-records", "unexpected-records", "unreported-failures"]' \
    "${tmp_dir}/verdict.json" >/dev/null \
    || fail "the reproduction's symptoms were not named: $(jq -c '[.symptoms[].name]' "${tmp_dir}/verdict.json")"
expect_status 'more reported failures than failing payments fail' 1 comparison "${tmp_dir}/strict-pass.json" 5
jq -e '[.symptoms[].name] == ["unexpected-message-errors"]' "${tmp_dir}/verdict.json" >/dev/null \
    || fail 'extra reported failures were not named'
expect_status 'an unjudged delivery cannot be judged' 2 comparison "${tmp_dir}/none.json" 4
: >"${tmp_dir}/no-failures.ndjson"
expect_status 'a run that injected no failure cannot be judged' 2 \
    "${chaos_dir}/verify-correlator-comparison.sh" --delivery "${tmp_dir}/strict-pass.json" \
    --failures "${tmp_dir}/no-failures.ndjson" --reported 0 --result "${tmp_dir}/verdict.json"

printf 'correlator-comparison self-test passed\n'
