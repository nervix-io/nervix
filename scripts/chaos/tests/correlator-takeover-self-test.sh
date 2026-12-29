#!/usr/bin/env bash
set -euo pipefail

# Self-test of the correlator-takeover scenario: its option checks, its fixture generator, and its
# strict verdict over what the correlators held when their owner was killed
# (verify-correlator-takeover.sh), with the orders a source sent again as its one tolerance. The shared
# harness it uses has its own controls in correctness-harness-self-test.sh, and the pairs it expects in
# correlator-comparison-self-test.sh. Every check runs without Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'correlator-takeover self-test failed: %s\n' "$*" >&2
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

grep -Fq 'correlator-takeover' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits correlator-takeover'
expect_setup_rejection 'correlator-takeover takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario correlator-takeover --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'correlator-takeover names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario correlator-takeover --image fixture \
    --expect-failure missing-records,lost-records

# --- The fixture generator -----------------------------------------------------------------------

generate() {
    jq -nc --arg run_id run --arg side "$1" --argjson orders 3 --argjson unpaid 1 \
        -f "${chaos_dir}/fixtures/generate-correlator-takeover.jq"
}
for side in orders unacked_orders unpaid_orders payments; do
    generate "${side}" >"${tmp_dir}/${side}.ndjson"
done
# The two order sources share one numbering: even order numbers are acknowledged, odd ones not.
jq -e -s '
    (map(.sequence) == [0, 1, 4, 5])
    and (map(.branch_name) == ["alpha", "beta", "alpha", "beta"])
    and (map(.order_id) == ["order-0", "order-0", "order-2", "order-2"])
    and all(.source == "orders" and .event_id == "run-orders-\(.sequence)" and .content == "order \(.event_id)")
' "${tmp_dir}/orders.ndjson" >/dev/null \
    || fail 'the acknowledged orders are not those of even order numbers on both branches'
jq -e -s '
    (map(.sequence) == [2, 3])
    and (map(.branch_name) == ["alpha", "beta"])
    and (map(.order_id) == ["order-1", "order-1"])
    and all(.source == "unacked_orders" and .event_id == "run-unacked_orders-\(.sequence)")
' "${tmp_dir}/unacked_orders.ndjson" >/dev/null \
    || fail 'the orders without acknowledgements are not those of odd order numbers on both branches'
jq -e -s '
    (map(.branch_name) == ["alpha", "beta"]) and all(.order_id == "unpaid-0" and .source == "unpaid_orders")
' "${tmp_dir}/unpaid_orders.ndjson" >/dev/null || fail 'the unpaid orders are not one on each branch'
# Every first installment comes before every second one, each in the order of the orders.
jq -e -s '
    (map(.sequence) == [range(0; 12)])
    and (map(.installment) == [range(0; 6) | 1] + [range(0; 6) | 2])
    and ([.[0:6], .[6:12]] | all(map([.order_id, .branch_name]) == [
        ["order-0", "alpha"], ["order-0", "beta"], ["order-1", "alpha"],
        ["order-1", "beta"], ["order-2", "alpha"], ["order-2", "beta"]]))
' "${tmp_dir}/payments.ndjson" >/dev/null || fail 'the payments are not two installments of every order in turn'
jq -e -s 'map(.order_id) | any(startswith("unpaid")) | not' "${tmp_dir}/payments.ndjson" >/dev/null \
    || fail 'a payment names an unpaid order'
sides=("${tmp_dir}/orders.ndjson" "${tmp_dir}/unacked_orders.ndjson" "${tmp_dir}/unpaid_orders.ndjson"
    "${tmp_dir}/payments.ndjson")
jq -e -s 'length == 20 and (map(.event_id) | unique | length) == 20' "${sides[@]}" >/dev/null \
    || fail 'two records share an event id'
expect_status 'an unknown side is refused' 5 generate refunds

# --- The verdict ---------------------------------------------------------------------------------

# Prints the pair the correlator builds of the order ORDER and the payment of sequence PAYMENT.
pair() {
    jq -c --arg payment "run-payments-$2" 'select(.event_id == $order)
        | {event_id: (.event_id + "+" + $payment), branch_name, sequence,
           content: ("left " + .event_id + " right " + $payment)}' \
        --arg order "$1" "${tmp_dir}/orders.ndjson" "${tmp_dir}/unacked_orders.ndjson"
}
# Judges the output NAME.ndjson after a source sent RESENT records again.
judge() {
    "${chaos_dir}/verify-correlator-takeover.sh" --output "${tmp_dir}/$1.ndjson" \
        --orders "${tmp_dir}/orders.ndjson" --unacked-orders "${tmp_dir}/unacked_orders.ndjson" \
        --unpaid-orders "${tmp_dir}/unpaid_orders.ndjson" --payments "${tmp_dir}/payments.ndjson" \
        --resent "$2" --result "${tmp_dir}/$1-verdict.json"
}
# Requires the verdict of NAME.ndjson to hold the jq CONDITION.
expect_verdict() {
    local case_name="$1"
    local name="$2"
    local condition="$3"
    jq -e "${condition}" "${tmp_dir}/${name}-verdict.json" >/dev/null \
        || fail "${case_name}: $(jq -c '{verdict, symptoms, sources, second_matches, resent}' "${tmp_dir}/${name}-verdict.json")"
}

{
    pair run-orders-0 0; pair run-orders-1 1; pair run-orders-4 4; pair run-orders-5 5
} >"${tmp_dir}/acked-pairs.ndjson"
{
    pair run-unacked_orders-2 2; pair run-unacked_orders-3 3
} >"${tmp_dir}/unacked-pairs.ndjson"
cat "${tmp_dir}/acked-pairs.ndjson" "${tmp_dir}/unacked-pairs.ndjson" "${tmp_dir}/unpaid_orders.ndjson" \
    >"${tmp_dir}/exact.ndjson"
[[ "$(wc -l <"${tmp_dir}/exact.ndjson")" -eq 8 ]] || fail 'the exact output does not hold every result'
expect_status 'every order paired and every unpaid order reminded of passes' 0 judge exact 0
expect_verdict 'an exact output has no symptom' exact \
    '.verdict == "pass" and .symptoms == [] and .second_matches == 0
     and (.sources | map_values(.observed_records)) == {"acked-pairs": 4, "unacked-pairs": 2, "unpaid-orders": 2}'
expect_status 'records sent again that met nothing pass' 0 judge exact 4

# Two orders were sent again, and each of their copies met the second installment.
{ cat "${tmp_dir}/exact.ndjson"; pair run-orders-0 6; pair run-orders-5 11; } >"${tmp_dir}/resent.ndjson"
expect_status 'second matches of records sent again pass' 0 judge resent 4
expect_verdict 'the second matches are counted' resent '.verdict == "pass" and .second_matches == 2 and .resent == 4'
expect_status 'more second matches than records sent again fail' 1 judge resent 1
expect_verdict 'the unexplained second match is named' resent \
    '[.symptoms[] | {name, count}] == [{"name": "unexplained-second-matches", "count": 1}]'
{ cat "${tmp_dir}/resent.ndjson"; pair run-orders-0 6; } >"${tmp_dir}/repeated-second.ndjson"
expect_status 'a repeated second match fails' 1 judge repeated-second 4
expect_verdict 'the repeated second match is named' repeated-second \
    '[.symptoms[] | {name, sources: (.sources | map(.source))}] == [{"name": "duplicate-records", "sources": ["second-matches"]}]'

# An order whose source never sends again waited twice.
{ cat "${tmp_dir}/exact.ndjson"; pair run-unacked_orders-2 8; } >"${tmp_dir}/restored-twice.ndjson"
expect_status 'a second match of an order that was not sent again fails' 1 judge restored-twice 4
expect_verdict 'a second match without a second order is unexpected' restored-twice \
    '[.symptoms[].name] == ["unexpected-records"] and .second_matches == 0'

# What an image loses that keeps the waiting orders in their owner's memory alone.
cp "${tmp_dir}/acked-pairs.ndjson" "${tmp_dir}/lost.ndjson"
expect_status 'lost orders fail' 1 judge lost 4
expect_verdict 'the lost pairs and reminders are named' lost \
    '[.symptoms[] | {name, sources: (.sources | map(.source))}] == [{"name": "missing-records", "sources": ["unacked-pairs", "unpaid-orders"]}]'
{ cat "${tmp_dir}/exact.ndjson"; pair run-unacked_orders-2 2; } >"${tmp_dir}/twice.ndjson"
expect_status 'a pair that formed twice fails' 1 judge twice 4
expect_verdict 'the repeated pair is named' twice \
    '[.symptoms[] | {name, sources: (.sources | map(.source))}] == [{"name": "duplicate-records", "sources": ["unacked-pairs"]}]'
{ jq -c 'select(.sequence != 0 or .order_id != "unpaid-0")' "${tmp_dir}/exact.ndjson"
  jq -c 'select(.sequence == 0) | .branch_name = "beta"' "${tmp_dir}/unpaid_orders.ndjson"; } >"${tmp_dir}/moved.ndjson"
expect_status 'a reminder in another branch fails' 1 judge moved 0
expect_verdict 'the reminder that changed is named' moved \
    '[.symptoms[] | {name, sources: (.sources | map(.source))}] == [{"name": "changed-records", "sources": ["unpaid-orders"]}]'
: >"${tmp_dir}/empty.ndjson"
expect_status 'an empty output fails' 1 judge empty 0
expect_verdict 'an empty output misses everything' empty '[.symptoms[].name] == ["missing-records"]'

expect_status 'an output that was never read cannot be judged' 2 judge unread 0
jq -c 'select(.installment == 1)' "${tmp_dir}/payments.ndjson" >"${tmp_dir}/single.ndjson"
expect_status 'payments without second installments cannot be judged' 2 \
    "${chaos_dir}/verify-correlator-takeover.sh" --output "${tmp_dir}/exact.ndjson" \
    --orders "${tmp_dir}/orders.ndjson" --unacked-orders "${tmp_dir}/unacked_orders.ndjson" \
    --unpaid-orders "${tmp_dir}/unpaid_orders.ndjson" --payments "${tmp_dir}/single.ndjson" \
    --resent 0 --result "${tmp_dir}/single-verdict.json"
jq -c 'select(.order_id != "order-1")' "${tmp_dir}/payments.ndjson" >"${tmp_dir}/unpaid-order.ndjson"
expect_status 'an order without a payment cannot be judged' 2 \
    "${chaos_dir}/verify-correlator-takeover.sh" --output "${tmp_dir}/exact.ndjson" \
    --orders "${tmp_dir}/orders.ndjson" --unacked-orders "${tmp_dir}/unacked_orders.ndjson" \
    --unpaid-orders "${tmp_dir}/unpaid_orders.ndjson" --payments "${tmp_dir}/unpaid-order.ndjson" \
    --resent 0 --result "${tmp_dir}/unpaid-order-verdict.json"
expect_status 'the count of records sent again is a number' 2 judge exact some

printf 'correlator-takeover self-test passed\n'
