#!/usr/bin/env bash
set -euo pipefail

# Self-test of the state-defaults scenario: its option checks, the results it expects from the
# accepted readings, and its strict verdict on the ledger a correct image writes, on the ledgers an
# image leaves that refuses the batches needing both defaults or one of them, and on one whose
# default lost a value.
# The shared harness it uses has its own controls in correctness-harness-self-test.sh. Every check
# runs without Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'state-defaults self-test failed: %s\n' "$*" >&2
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

grep -Fq 'state-defaults' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits state-defaults'
expect_setup_rejection 'state-defaults runs on three nodes' 'state-defaults requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario state-defaults --image fixture --nodes 1
expect_setup_rejection 'state-defaults takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario state-defaults --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'state-defaults names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario state-defaults --image fixture \
    --expect-failure missing-records,lost-records

# --- The expected results ------------------------------------------------------------------------

for source in acked unacked; do
    jq -nc --arg run_id "run-${source}" --argjson count 3 -f "${chaos_dir}/fixtures/generate-baseline.jq" \
        >"${tmp_dir}/accepted-${source}.ndjson"
    jq -c -f "${chaos_dir}/state-defaults-expected.jq" "${tmp_dir}/accepted-${source}.ndjson" \
        >"${tmp_dir}/expected-${source}.ndjson"
done
jq -e -s '
    map([.event_id, .branch_name, .sequence]) == [
        ["run-acked-0-numbers", "alpha", 0], ["run-acked-0-nothing", "alpha", 0],
        ["run-acked-1-numbers", "beta", 1], ["run-acked-1-nothing", "beta", 1],
        ["run-acked-2-numbers", "gamma", 2], ["run-acked-2-nothing", "gamma", 2]]
    and all(.content == "chaos-baseline-payload-\(.sequence)")
    and (map(select(.label == "numbers")) | length == 3 and all([.level, .ratio, .unread] == [5, -0.5, -1]))
    and (map(select(.label == "nothing")) | length == 3 and all([.level, .ratio, .unread] == [0, 0, -1]))
' "${tmp_dir}/expected-acked.ndjson" >/dev/null \
    || fail "the results are not the accepted readings with each default's values: $(cat "${tmp_dir}/expected-acked.ndjson")"

# --- The verdict ---------------------------------------------------------------------------------

# One node's scrape of every negative-outcome counter, after the acknowledged source had to send
# FAILED payloads again.
scrape() {
    local failed="$1"
    local ingestor labels count outcome
    for ingestor in chaos_defaults_acked chaos_defaults_unacked; do
        labels="domain=\"chaos_defaults\",ingestor=\"${ingestor}\""
        for outcome in failed timed_out shutdown; do
            count=0
            [[ "${ingestor}/${outcome}" != chaos_defaults_acked/failed ]] || count="${failed}"
            printf 'nervix_ingestor_ack_outcomes_total{%s,outcome="%s"} %s\n' "${labels}" "${outcome}" "${count}"
        done
        printf 'nervix_ingestor_transport_acknowledgements_total{%s,operation="reject"} 0\n' "${labels}"
        printf 'nervix_ingestor_unconfirmed_stop_positions_total{%s} 0\n' "${labels}"
    done
    for outcome in records_failed unsent_records records_rejected; do
        printf 'nervix_emitter_%s_total{domain="chaos_defaults",emitter="chaos_defaults_output"} 0\n' "${outcome}"
    done
}
for failed in 0 7; do
    scrape "${failed}" >"${tmp_dir}/metrics-${failed}.txt"
    "${chaos_dir}/negative-outcomes.sh" snapshot --domain chaos_defaults \
        --ingestor chaos_defaults_acked --ingestor chaos_defaults_unacked --emitter chaos_defaults_output \
        --output "${tmp_dir}/outcomes-${failed}.json" "${tmp_dir}/metrics-${failed}.txt"
done
printf '{"start_ns": 200, "end_ns": 900}\n' >"${tmp_dir}/window.json"
printf '110 listening for events from relay '"'"'chaos_observer_quiet'"'"'. Press Ctrl-C to stop.\n' \
    >"${tmp_dir}/quiet.log"
{
    cat "${tmp_dir}/quiet.log"
    printf '300 [events] runtime ERROR: the junction could not use its materialized-state default\n'
} >"${tmp_dir}/refused.log"

# Judges OUTPUT, with FAILED payloads the acknowledged source had to send again and the observer's
# TRANSCRIPT, and requires the verdict and the names of its symptoms to be EXPECTED.
expect_verdict() {
    local case_name="$1"
    local output="$2"
    local failed="$3"
    local transcript="$4"
    local expected="$5"
    local status=0
    "${chaos_dir}/verify-strict-delivery.sh" --output "${output}" --result "${tmp_dir}/verdict.json" \
        --source "acked=${tmp_dir}/expected-acked.ndjson" --source "unacked=${tmp_dir}/expected-unacked.ndjson" \
        --negative-outcomes "${tmp_dir}/outcomes-0.json" "${tmp_dir}/outcomes-${failed}.json" \
        --events-window "${tmp_dir}/window.json" --events "${tmp_dir}/${transcript}.log" \
        >"${tmp_dir}/verdict.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "${case_name} could not be judged: $(cat "${tmp_dir}/verdict.txt")"
    jq -e --argjson expected "${expected}" '[.verdict, [.symptoms[].name]] == $expected' \
        "${tmp_dir}/verdict.json" >/dev/null \
        || fail "${case_name} was judged $(jq -c '[.verdict, [.symptoms[].name]]' "${tmp_dir}/verdict.json")"
}

cat "${tmp_dir}"/expected-{acked,unacked}.ndjson >"${tmp_dir}/complete.ndjson"
expect_verdict 'every result delivered once' "${tmp_dir}/complete.ndjson" 0 quiet '["pass", []]'

# An image that refuses every batch needing a default writes nothing: the source without
# acknowledgements lost its readings, and the acknowledged one keeps sending its own again.
: >"${tmp_dir}/nothing.ndjson"
expect_verdict 'every batch refused' "${tmp_dir}/nothing.ndjson" 7 refused \
    '["fail", ["missing-records", "negative-acknowledgements", "error-events"]]'
jq -e '.symptoms[0].sources == [{source: "acked", count: 6}, {source: "unacked", count: 6}]' \
    "${tmp_dir}/verdict.json" >/dev/null || fail 'the refused batches of both sources are not missing records'

# An image that refuses one of the two defaults cannot hide behind the results of the other.
for label in numbers nothing; do
    jq -c --arg label "${label}" 'select(.label != $label)' "${tmp_dir}/complete.ndjson" >"${tmp_dir}/half.ndjson"
    expect_verdict "the default with ${label} refused" "${tmp_dir}/half.ndjson" 7 refused \
        '["fail", ["missing-records", "negative-acknowledgements", "error-events"]]'
    jq -e '.symptoms[0].sources == [{source: "acked", count: 3}, {source: "unacked", count: 3}]' \
        "${tmp_dir}/verdict.json" >/dev/null || fail "the results the default with ${label} owes are not missing records"
done

# A default that arrives as null where it declared a number changed the result: the route writes 0.
jq -c 'if .event_id == "run-acked-1-numbers" then .level = 0 else . end' "${tmp_dir}/complete.ndjson" \
    >"${tmp_dir}/changed.ndjson"
expect_verdict 'a default that lost its number' "${tmp_dir}/changed.ndjson" 0 quiet '["fail", ["changed-records"]]'

{ cat "${tmp_dir}/complete.ndjson"; head -n 1 "${tmp_dir}/complete.ndjson"; } >"${tmp_dir}/repeated.ndjson"
expect_verdict 'a result delivered twice' "${tmp_dir}/repeated.ndjson" 0 quiet '["fail", ["duplicate-records"]]'

printf 'state-defaults self-test passed\n'
