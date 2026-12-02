#!/usr/bin/env bash
set -euo pipefail

# Self-test of the key-failures scenario: its option checks, its fixture generator, and the strict
# verdict with expected failures over the records the generator writes, the deduplicator's
# message-error counters and the error events that report the failures. The shared harness it uses
# has its own controls in correctness-harness-self-test.sh. Every check runs without Docker or a
# product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'key-failures self-test failed: %s\n' "$*" >&2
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

grep -Fq 'key-failures' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits key-failures'
expect_setup_rejection 'key-failures runs on three nodes' 'key-failures requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario key-failures --image fixture --nodes 1
expect_setup_rejection 'key-failures takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario key-failures --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'key-failures names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario key-failures --image fixture \
    --expect-failure failed-records-delivered,lost-records

# --- The fixture generator -----------------------------------------------------------------------

generate() {
    jq -nc --arg run_id run --arg source "$1" --argjson first "$2" --argjson count "$3" \
        --argjson failing_every "$4" -f "${chaos_dir}/fixtures/generate-key-failures.jq"
}
generate acked 0 6 0 >"${tmp_dir}/accepted-acked.ndjson"
generate unacked 1000 6 3 >"${tmp_dir}/accepted-unacked.ndjson"
jq -e -s '
    length == 6
    and (map(.sequence) == [0, 1, 2, 3, 4, 5])
    and all(.lane == "deliver" and .divisor == 1)
    and (map(.branch_name) == ["alpha", "beta", "alpha", "beta", "alpha", "beta"])
' "${tmp_dir}/accepted-acked.ndjson" >/dev/null \
    || fail 'the acknowledged source holds a record whose key fails, or its records do not alternate'
jq -e -s '
    (map(.sequence) == [1000, 1001, 1002, 1003, 1004, 1005])
    and (map(select(.lane == "failing")) | map(.sequence) == [1002, 1005])
    and (map(select(.lane == "failing")) | map(.branch_name) == ["alpha", "beta"])
    and all(if .lane == "failing" then .divisor == 0 else .divisor == 1 end)
' "${tmp_dir}/accepted-unacked.ndjson" >/dev/null \
    || fail 'every third record of the source without acknowledgements, on both branches, did not fail its key'
jq -e -s '
    (map(.event_id) | unique | length == 12)
    and (map(.content) | unique | length == 12)
    and (map(.sequence) | unique | length == 12)
    and all(. as $record | $record.event_id | startswith("run-\($record.source)-"))
' <(cat "${tmp_dir}/accepted-acked.ndjson" "${tmp_dir}/accepted-unacked.ndjson") >/dev/null \
    || fail 'the records do not carry unique event ids, contents and keys'

# --- The verdict ---------------------------------------------------------------------------------

jq -c 'select(.lane == "failing")' "${tmp_dir}/accepted-unacked.ndjson" >"${tmp_dir}/failing-unacked.ndjson"
jq -c 'select(.lane == "deliver")' "${tmp_dir}/accepted-acked.ndjson" "${tmp_dir}/accepted-unacked.ndjson" \
    >"${tmp_dir}/output-fixed.ndjson"
# The base revision's deduplicator gives every failing record of a branch the same empty key: the
# first failing record of each branch passes and the later ones are dropped as its repeats.
jq -c 'select(.lane == "deliver" or .sequence == 1002 or .sequence == 1005)' \
    "${tmp_dir}/accepted-acked.ndjson" "${tmp_dir}/accepted-unacked.ndjson" >"${tmp_dir}/output-shared-key.ndjson"
printf '# HELP nervix_build_info a deduplicator that counted no error exposes no series\nnervix_build_info{version="x"} 1\n' \
    >"${tmp_dir}/metrics-quiet.txt"
printf 'nervix_message_errors_total{class="evaluation",domain="chaos_keys",node="chaos_keys_dedup",node_kind="deduplicator",operation="deduplicate"} 2\n' \
    >"${tmp_dir}/metrics-reported.txt"
for scrape in quiet reported; do
    "${chaos_dir}/message-errors.sh" snapshot --domain chaos_keys --node deduplicator=chaos_keys_dedup \
        --output "${tmp_dir}/message-errors-${scrape}.json" "${tmp_dir}/metrics-${scrape}.txt"
done
report="deduplicator 'chaos_keys_dedup' message error in domain 'chaos_keys': deduplicator 'chaos_keys_dedup' DEDUPLICATE ON side error"
printf '{"start_ns": 200, "end_ns": 900}\n' >"${tmp_dir}/window.json"
for host in nervix-1 nervix-2 nervix-3; do
    {
        printf '100 created subscription '"'"'events_1'"'"' in domain '"'"'chaos_observer'"'"'\n'
        printf '110 listening for events from relay '"'"'chaos_observer_quiet'"'"'. Press Ctrl-C to stop.\n'
    } >"${tmp_dir}/quiet-${host}.log"
    {
        cat "${tmp_dir}/quiet-${host}.log"
        printf '300 [events] runtime ERROR: %s division_by_zero: integer division by zero at 4..21\n' "${report}"
        printf '310 [events] runtime ERROR: %s division_by_zero: integer division by zero at 4..21\n' "${report}"
    } >"${tmp_dir}/reported-${host}.log"
done
verdict() {
    local output="$1"
    local after="$2"
    local transcripts="$3"
    "${chaos_dir}/verify-strict-delivery.sh" --output "${output}" --result "${tmp_dir}/delivery.json" \
        --source "acked=${tmp_dir}/accepted-acked.ndjson" --source "unacked=${tmp_dir}/accepted-unacked.ndjson" \
        --expected-failures "unacked=${tmp_dir}/failing-unacked.ndjson" \
        --message-errors "${tmp_dir}/message-errors-quiet.json" "${after}" \
        --expected-error-event "${report}" \
        --events-window "${tmp_dir}/window.json" --events "${tmp_dir}/${transcripts}-nervix-1.log" \
        --events "${tmp_dir}/${transcripts}-nervix-2.log" --events "${tmp_dir}/${transcripts}-nervix-3.log"
}
expect_status 'the fixed deduplicator passes' 0 \
    verdict "${tmp_dir}/output-fixed.ndjson" "${tmp_dir}/message-errors-reported.json" reported
jq -e '.verdict == "pass" and .expected_failures.expected == 2 and .expected_failures.reported == 2
       and .error_events.expected_count == 6' "${tmp_dir}/delivery.json" >/dev/null \
    || fail "the fixed deduplicator did not pass cleanly: $(jq -c '.' "${tmp_dir}/delivery.json")"
expect_status 'the shared empty key fails' 1 \
    verdict "${tmp_dir}/output-shared-key.ndjson" "${tmp_dir}/message-errors-quiet.json" quiet
jq -e '[.symptoms[].name] == ["failed-records-delivered", "unreported-failures"]
       and .symptoms[0].sources == [{source: "unacked", count: 2}] and .symptoms[1].count == 2' \
    "${tmp_dir}/delivery.json" >/dev/null \
    || fail "the shared empty key was not named by its own symptoms: $(jq -c '.symptoms' "${tmp_dir}/delivery.json")"

printf 'key-failures self-test passed\n'
