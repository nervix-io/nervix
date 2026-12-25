#!/usr/bin/env bash
set -euo pipefail

# Self-test of the moved-partition scenario: its option checks, its record generator, how it reads
# where a drain moved the partition, when a run exercised what it is for, and its strict verdict
# over synthetic ledgers, counters and round records. Every check runs without Docker or a product
# image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'moved-partition self-test failed: %s\n' "$*" >&2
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

grep -Fq 'moved-partition' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits moved-partition'
expect_setup_rejection 'moved-partition moves a partition between nodes' 'moved-partition requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario moved-partition --image fixture --nodes 1
expect_setup_rejection 'moved-partition takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario moved-partition --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'moved-partition names no symptom lost-branches' \
    "${chaos_dir}/run-baseline.sh" --scenario moved-partition --image fixture \
    --expect-failure branches-forgotten,lost-branches

# --- The record generator ------------------------------------------------------------------------

payments() {
    jq -nc --arg run_id run --arg source "$1" --argjson round "$2" --argjson count 4 --argjson again "$3" \
        -f "${chaos_dir}/fixtures/generate-moved-partition.jq"
}
case_dir="${tmp_dir}/case"
mkdir -p "${case_dir}"
for source in ack no_ack; do
    { payments "${source}" 1 false; payments "${source}" 2 false; } >"${tmp_dir}/first-${source}.ndjson"
    { payments "${source}" 1 true; payments "${source}" 2 true; } >"${tmp_dir}/again-${source}.ndjson"
    cat "${tmp_dir}/first-${source}.ndjson" "${tmp_dir}/again-${source}.ndjson" \
        >"${case_dir}/accepted-${source}.ndjson"
done
cat "${tmp_dir}"/first-*.ndjson >"${tmp_dir}/first.ndjson"
cat "${tmp_dir}"/again-*.ndjson >"${tmp_dir}/again.ndjson"
jq -e -s 'length == 16 and (map(.branch_name) | unique | length) == 16 and all(.sequence == 1)' \
    "${tmp_dir}/first.ndjson" >/dev/null || fail 'a round does not name one new customer for each payment'
jq -e -s '(map(.event_id) | unique | length) == 32' "${case_dir}"/accepted-*.ndjson >/dev/null \
    || fail 'two payments share an event id'
jq -e -n --slurpfile first "${tmp_dir}/first.ndjson" --slurpfile again "${tmp_dir}/again.ndjson" \
    '($first | map([.branch_name, .sequence, .content])) == ($again | map([.branch_name, .sequence, .content]))' \
    >/dev/null || fail 'the second round of payments does not repeat the first'
jq -sc -f "${chaos_dir}/moved-partition-expected.jq" "${case_dir}/accepted-ack.ndjson" >"${tmp_dir}/expected.ndjson"
[[ "$(LC_ALL=C sort "${tmp_dir}/expected.ndjson")" == "$(LC_ALL=C sort "${tmp_dir}/first-ack.ndjson")" ]] \
    || fail 'the expected output is not the first payment of every customer'

# --- The move ------------------------------------------------------------------------------------

# The scenario script sources its helpers; only its own functions are under test here.
artifact_dir="${tmp_dir}"
run_id=run
scenario=moved-partition
script_dir="${chaos_dir}"
mkdir -p "${artifact_dir}/results"
# shellcheck source=../moved-partition-scenario.sh
source "${chaos_dir}/moved-partition-scenario.sh"

cat >"${tmp_dir}/drain.txt" <<'EOF'
drained node 'node-2' (moved 2 of 2 scheduled graph node(s))
quiesce level: ENTITY_PAUSE
- kind=relay name=chaos_records from=node-2 to=node-1 replicas=none promoted_replica=no
- kind=parametrizer name=by_moved_customer from=node-2 to=node-3 replicas=none promoted_replica=no
EOF
[[ "$(moved_partition_destination "${tmp_dir}/drain.txt")" == node-3 ]] \
    || fail 'the node a drain moved the partition to was not read from its answer'
printf '%s\n' "drained node 'node-2' (moved 0 of 1 scheduled graph node(s))" \
    '- kind=parametrizer name=by_moved_customer from=node-2 failed: no live schedulable raft voters remain' \
    >"${tmp_dir}/refused.txt"
[[ -z "$(moved_partition_destination "${tmp_dir}/refused.txt")" ]] \
    || fail 'a drain that moved nothing named a destination'

round_record() {
    jq -nc --argjson round "$1" --arg answer "$2" --arg to "$3" --argjson before "$4" --argjson after "$5" \
        '{round: $round, answer: $answer, from: "node-2", to: $to, produced: 8,
          delivered_before: $before, delivered_after: $after, elapsed_ms: 1}'
}
exercised() {
    printf '%s\n' "$@" >"${case_dir}/rounds.ndjson"
    moved_partition_exercised "${case_dir}"
}
exercised "$(round_record 1 succeeded node-3 1 5)" || fail 'a move among beginning branches did not count'
exercised "$(round_record 1 succeeded node-3 1 5)" "$(round_record 2 failed '' 6 6)" \
    || fail 'a refused drain kept the run from being judged'
! exercised "$(round_record 1 succeeded '' 1 5)" || fail 'a drain that left the partition in place counted'
! exercised "$(round_record 1 succeeded node-3 1 1)" || fail 'a move during which no branch began counted'
! exercised "$(round_record 1 succeeded node-3 1 8)" || fail 'a move that every branch preceded counted'

# --- The verdict ---------------------------------------------------------------------------------

# A scrape of the scenario's counters, REFUSED of them negative answers to the acknowledged source.
counters() {
    local refused="$1"
    local source outcome
    for source in ack no_ack; do
        local labels="domain=\"chaos_moved\",ingestor=\"moved_${source}\""
        for outcome in timed_out shutdown; do
            printf 'nervix_ingestor_ack_outcomes_total{%s,outcome="%s"} 0\n' "${labels}" "${outcome}"
        done
        printf 'nervix_ingestor_ack_outcomes_total{%s,outcome="failed"} %s\n' "${labels}" \
            "$([[ "${source}" == ack ]] && printf '%s' "${refused}" || printf 0)"
        printf 'nervix_ingestor_transport_acknowledgements_total{%s,operation="reject"} 0\n' "${labels}"
        printf 'nervix_ingestor_unconfirmed_stop_positions_total{%s} 0\n' "${labels}"
    done
    local family
    for family in records_failed unsent_records records_rejected; do
        printf 'nervix_emitter_%s_total{domain="chaos_moved",emitter="moved_out"} 0\n' "${family}"
    done
}
counters_snapshot() {
    counters "$2" >"${tmp_dir}/metrics.txt"
    "${chaos_dir}/negative-outcomes.sh" snapshot --domain "${moved_partition_domain}" \
        --ingestor moved_ack --ingestor moved_no_ack --emitter moved_out --output "$1" "${tmp_dir}/metrics.txt"
}
counters_snapshot "${case_dir}/negative-outcomes-before.json" 0
counters_snapshot "${case_dir}/negative-outcomes-after.json" 0

# The verdict over the DELIVERED payments and the round records that follow.
verdict() {
    cp "$1" "${case_dir}/delivered.ndjson"
    shift
    printf '%s\n' "$@" >"${case_dir}/rounds.ndjson"
    moved_partition_judge "${case_dir}" \
        || fail "the evidence could not be judged: $(cat "${case_dir}/delivery.txt")"
    cat "${case_dir}/verdict.json"
}
healthy="$(round_record 1 succeeded node-3 1 5)"

verdict "${tmp_dir}/first.ndjson" "${healthy}" \
    | jq -e '.verdict == "pass" and .symptoms == []' >/dev/null || fail 'the exact ledger did not pass'

# The defect: two customers' branches began at the old owner after it was copied. Their first
# payments had passed, and the second payment of each passes as if it were the first.
{ cat "${tmp_dir}/first.ndjson"; sed -n '2p;15p' "${tmp_dir}/again.ndjson"; } >"${tmp_dir}/forgotten.ndjson"
verdict "${tmp_dir}/forgotten.ndjson" "${healthy}" \
    | jq -e '.verdict == "fail" and .symptoms == [{name: "branches-forgotten", count: 2,
        branches: ["ack-1-1", "no_ack-2-2"]}]' >/dev/null \
    || fail 'two customers whose payment passed twice are not named as forgotten branches'

# The same defect met by a first payment on its way to the forgotten branch: the payment is refused,
# so only the second one passes.
{ sed 2d "${tmp_dir}/first.ndjson"; sed -n 2p "${tmp_dir}/again.ndjson"; } >"${tmp_dir}/refused.ndjson"
verdict "${tmp_dir}/refused.ndjson" "${healthy}" \
    | jq -e '.verdict == "fail" and .symptoms == [
        {name: "branches-forgotten", count: 1, branches: ["ack-1-1"]},
        {name: "missing-records", sources: [{source: "ack", count: 1}]}]' >/dev/null \
    || fail 'a customer whose second payment alone passed is not a forgotten branch and a missing payment'

sed '$d' "${tmp_dir}/first.ndjson" >"${tmp_dir}/missing.ndjson"
verdict "${tmp_dir}/missing.ndjson" "${healthy}" \
    | jq -e '.verdict == "fail" and .symptoms == [
        {name: "missing-records", sources: [{source: "no-ack", count: 1}]}]' >/dev/null \
    || fail 'a customer whose payment never passed is not a missing-records symptom'

# The same record delivered twice is the emitter's repeat, not a branch that forgot.
{ cat "${tmp_dir}/first.ndjson"; head -n 1 "${tmp_dir}/first.ndjson"; } >"${tmp_dir}/repeated.ndjson"
verdict "${tmp_dir}/repeated.ndjson" "${healthy}" \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name)) == ["duplicate-records"]' >/dev/null \
    || fail 'one payment delivered twice is not a duplicate-records symptom'

{ cat "${tmp_dir}/first.ndjson"; payments other 1 false | head -n 1; } >"${tmp_dir}/unexpected.ndjson"
verdict "${tmp_dir}/unexpected.ndjson" "${healthy}" \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name)) == ["unexpected-records"]' >/dev/null \
    || fail 'a payment no source accepted is not an unexpected-records symptom'

verdict "${tmp_dir}/first.ndjson" "${healthy}" "$(round_record 2 failed '' 6 6)" \
    | jq -e '.verdict == "fail" and .symptoms == [{name: "drains-refused", round: 2}]' >/dev/null \
    || fail 'a refused drain is not a symptom of its own'

counters_snapshot "${case_dir}/negative-outcomes-after.json" 1
verdict "${tmp_dir}/first.ndjson" "${healthy}" \
    | jq -e '.verdict == "fail" and (.symptoms | map({name, count})) == [
        {name: "negative-acknowledgements", count: 1}]' >/dev/null \
    || fail 'a payment a source had to send again is not a negative-acknowledgements symptom'

printf 'moved-partition self-test passed\n'
