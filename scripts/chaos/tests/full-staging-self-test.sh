#!/usr/bin/env bash
set -euo pipefail

# Self-test of the full-staging scenario: its option checks, its record generator, the placement it
# waits for, the reader of the relay's rows, the rows and answers it expects from the accepted
# records, and its strict verdict over synthetic evidence. Every check runs without Docker or a
# product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'full-staging self-test failed: %s\n' "$*" >&2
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

grep -Fq 'full-staging' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits full-staging'
expect_setup_rejection 'full-staging takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario full-staging --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'full-staging names no symptom readings-lost' \
    "${chaos_dir}/run-baseline.sh" --scenario full-staging --image fixture \
    --expect-failure rows-lost,readings-lost

# --- The record generator ------------------------------------------------------------------------

for step in first update after; do
    for kind in row lookup; do
        jq -nc --arg run_id run --arg step "${step}" --arg kind "${kind}" \
            -f "${chaos_dir}/fixtures/generate-full-staging.jq" >"${tmp_dir}/${step}-${kind}s.ndjson"
    done
done
jq -e -s '
    (map(.branch_name) | unique | length) == 32 and all(.sequence == 1 and .content == "first")
    and .[0] == {event_id: "run-row-branch-00-1", branch_name: "branch-00", sequence: 1, content: "first"}
    and .[31].branch_name == "branch-31"
' "${tmp_dir}/first-rows.ndjson" >/dev/null || fail 'the first step does not send a row for every branch'
jq -e -s '(map(.branch_name) | unique | length) == 32 and all(.sequence == 2)' \
    "${tmp_dir}/update-rows.ndjson" >/dev/null || fail 'the update step does not renew the row of every branch'
jq -e -s 'map(.event_id) == ["run-row-branch-00-3"]' "${tmp_dir}/after-rows.ndjson" >/dev/null \
    || fail 'the last step does not leave the rows of every other branch as they were before the restart'
for step in first update after; do
    jq -e -s 'length == 32 and (map(.branch_name) | unique | length) == 32' \
        "${tmp_dir}/${step}-lookups.ndjson" >/dev/null || fail "the ${step} step does not look every branch up"
done
cat "${tmp_dir}"/{first,update,after}-rows.ndjson >"${tmp_dir}/accepted-rows.ndjson"
cat "${tmp_dir}"/{first,update,after}-lookups.ndjson >"${tmp_dir}/accepted-lookups.ndjson"
cat "${tmp_dir}"/accepted-{rows,lookups}.ndjson \
    | jq -e -s '(map(.event_id) | unique | length) == (65 + 96)' >/dev/null \
    || fail 'two records share an event id'

# --- The placement -------------------------------------------------------------------------------

(
    # The rule reads one description, which the test writes in place of the CLI's answer.
    script_dir="${chaos_dir}"
    artifact_dir="${tmp_dir}"
    node_count=3
    # shellcheck source=../full-staging-scenario.sh
    source "${chaos_dir}/full-staging-scenario.sh"
    description="${tmp_dir}/description.txt"
    run_cli() {
        [[ "$1" == chaos_staging && "$2" == 'DESCRIBE RELAY staging_rows;' ]] || return 1
        cat "${description}"
    }
    # The relay's partitions on node-2, with partition 5 on OWNER.
    describe_partitions() {
        local owner="$1"
        printf '%s\n' 'relay: staging_rows' 'kind: RELAY' 'partitions: 8'
        local partition
        for partition in 0 1 2 3 4 6 7; do
            printf 'partition %s: owner=node-2 replicas=-\n' "${partition}"
        done
        printf 'partition 5: owner=%s replicas=-\n' "${owner}"
        # A count of rows is a line of the same partition and names no owner.
        printf 'partition 5: rows: 4\n'
    }
    [[ "$(full_staging_owner)" == node-2 ]] || fail 'three nodes do not place the relay on node-2'
    describe_partitions node-2 >"${description}"
    full_staging_placed node-2 "${tmp_dir}/placed.txt" || fail 'the placed relay is not taken as such'
    describe_partitions node-3 >"${description}"
    full_staging_placed node-2 "${tmp_dir}/placed.txt" && fail 'a relay with a partition elsewhere passes for placed'
    describe_partitions node-20 >"${description}"
    full_staging_placed node-2 "${tmp_dir}/placed.txt" && fail 'another node whose name begins alike passes for the owner'
    node_count=1
    [[ "$(full_staging_owner)" == node-1 ]] || fail 'one node does not own the relay'
    exit 0
) || exit 1

# --- The reader of the rows ----------------------------------------------------------------------

# The inspection answer that holds the ROWS file's records, with the jq FILTER applied to it.
inspection() {
    local rows="$1"
    local filter="$2"
    jq -s '{
        entity: {domain: "chaos_staging", kind: "Relay", name: "staging_rows"},
        outcome: "table", table: "record", continuation: null, rows: length,
        columns: ([{scope: "partition", name: "partition", type: "U32"},
                   {scope: "branch", name: "branch_name", type: "String"}]
            + (["event_id", "branch_name", "content"] | map({scope: "state", name: ., type: "String"}))
            + [{scope: "state", name: "sequence", type: "I64"},
               {scope: "state", name: "ingested_at_low_watermark", type: "Datetime"}]),
        frames: [{branch_key: null, rows: map([{type: "u32", value: 0},
            {type: "string", value: .branch_name}, {type: "string", value: .event_id},
            {type: "string", value: .branch_name}, {type: "string", value: .content},
            {type: "i64", value: .sequence}, {type: "datetime", value: 1}])}]
    }' "${rows}" | jq "${filter}"
}
read_rows() {
    jq -sc -f "${chaos_dir}/full-staging-rows.jq" 2>"${tmp_dir}/reader.txt"
}
inspection "${tmp_dir}/update-rows.ndjson" . | read_rows >"${tmp_dir}/read.ndjson" \
    || fail "the reader refuses a whole table: $(cat "${tmp_dir}/reader.txt")"
cmp -s "${tmp_dir}/update-rows.ndjson" "${tmp_dir}/read.ndjson" \
    || fail 'the reader does not return the rows the table holds'
: >"${tmp_dir}/no-rows.ndjson"
inspection "${tmp_dir}/no-rows.ndjson" . | read_rows >"${tmp_dir}/read.ndjson" \
    || fail 'the reader refuses an empty table'
[[ ! -s "${tmp_dir}/read.ndjson" ]] || fail 'the reader finds a row in an empty table'
# Each is an answer that does not show every row the relay holds.
declare -A unreadable=(
    ['a page with a continuation']='.continuation = "token"'
    ['a refused read']='.outcome = "refused"'
    ['the table of another relay']='.entity.name = "staging_lookups"'
    ['a page without a row it counts']='.frames[0].rows |= .[1:]'
    ['a row without one of its cells']='.frames[0].rows[0] |= .[1:]'
)
for case_name in "${!unreadable[@]}"; do
    inspection "${tmp_dir}/update-rows.ndjson" "${unreadable[${case_name}]}" | read_rows >/dev/null \
        && fail "${case_name} passes for the relay's rows"
done
read_rows </dev/null >/dev/null && fail 'no answer passes for an empty relay'

# --- The expected rows and answers ---------------------------------------------------------------

for ledger in rows answers; do
    jq -nc --arg ledger "${ledger}" --slurpfile rows "${tmp_dir}/accepted-rows.ndjson" \
        --slurpfile lookups "${tmp_dir}/accepted-lookups.ndjson" \
        -f "${chaos_dir}/full-staging-expected.jq" >"${tmp_dir}/expected-${ledger}.ndjson"
done
jq -e -s '
    length == 32 and .[0].event_id == "run-row-branch-00-3"
    and (.[1:] | all(.event_id == "run-row-\(.branch_name)-2" and .content == "update"))
' "${tmp_dir}/expected-rows.ndjson" >/dev/null \
    || fail 'the expected rows are not the newest accepted row of every branch'
jq -e -s '
    length == 96
    and all(.event_id == "run-lookup-\(.branch_name)-\(.sequence)")
    and (map(select(.sequence == 1)) | all(.content == "run-row-\(.branch_name)-1"))
    and (map(select(.sequence == 2)) | all(.content == "run-row-\(.branch_name)-2"))
    and (map(select(.sequence == 3)) | .[0].content == "run-row-branch-00-3"
        and (.[1:] | all(.content == "run-row-\(.branch_name)-2")))
' "${tmp_dir}/expected-answers.ndjson" >/dev/null \
    || fail 'a lookup is not expected to read the newest row of its own step or of an earlier one'

# --- The verdict ---------------------------------------------------------------------------------

# The verdict over the ROWS the relay holds and the ANSWERS the output holds.
verdict() {
    local rows="$1"
    local answers="$2"
    local ledger observed status
    for ledger in rows answers; do
        observed="${rows}"
        [[ "${ledger}" == rows ]] || observed="${answers}"
        status=0
        "${chaos_dir}/verify-ledger.sh" "${tmp_dir}/expected-${ledger}.ndjson" "${observed}" \
            "${tmp_dir}/${ledger}-verdict.json" >"${tmp_dir}/${ledger}-verdict.txt" 2>&1 || status=$?
        ((status <= 1)) || fail "verify-ledger could not judge ${observed}: $(cat "${tmp_dir}/${ledger}-verdict.txt")"
    done
    jq -n --slurpfile rows "${tmp_dir}/rows-verdict.json" --slurpfile answers "${tmp_dir}/answers-verdict.json" \
        -f "${chaos_dir}/verify-full-staging.jq"
}
rows="${tmp_dir}/expected-rows.ndjson"
answers="${tmp_dir}/expected-answers.ndjson"

verdict "${rows}" "${answers}" | jq -e '.verdict == "pass" and .symptoms == []' >/dev/null \
    || fail 'the exact ledgers did not pass'

# A partition whose last save was refused comes back without its rows.
jq -c 'select(.branch_name != "branch-07")' "${rows}" >"${tmp_dir}/row-gone.ndjson"
verdict "${tmp_dir}/row-gone.ndjson" "${answers}" | jq -e '
    .verdict == "fail" and .symptoms == [{name: "relay-rows"},
        {name: "rows-lost", records: ["run-row-branch-07-2"]}]
' >/dev/null || fail 'a branch without its row is not a rows-lost symptom'

# A partition that was saved once and never again comes back with the row of before.
jq -c 'if .branch_name == "branch-07" then .event_id = "run-row-branch-07-1" | .sequence = 1 | .content = "first"
       else . end' "${rows}" >"${tmp_dir}/row-older.ndjson"
verdict "${tmp_dir}/row-older.ndjson" "${answers}" | jq -e '
    .symptoms == [{name: "relay-rows"}, {name: "rows-lost", records: ["run-row-branch-07-2"]}]
' >/dev/null || fail 'a branch with an older row is not a rows-lost symptom'

verdict "${tmp_dir}/no-rows.ndjson" "${answers}" \
    | jq -e '.symptoms[1].name == "rows-lost" and (.symptoms[1].records | length) == 32' >/dev/null \
    || fail 'an empty relay does not lose the row of every branch'

# A lookup whose read was refused has no answer.
jq -c 'select(.event_id != "run-lookup-branch-09-1")' "${answers}" >"${tmp_dir}/answer-gone.ndjson"
verdict "${rows}" "${tmp_dir}/answer-gone.ndjson" | jq -e '
    .verdict == "fail" and .symptoms == [{name: "lookup-answers"},
        {name: "lookups-lost", records: ["run-lookup-branch-09-1"]}]
' >/dev/null || fail 'a lookup without an answer is not a lookups-lost symptom'

{ cat "${answers}"; head -1 "${answers}"; } >"${tmp_dir}/answer-twice.ndjson"
verdict "${rows}" "${tmp_dir}/answer-twice.ndjson" \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name) == ["lookup-answers"])' >/dev/null \
    || fail 'a lookup answered twice is not a lookup-answers symptom'

jq -c 'if .event_id == "run-lookup-branch-09-2" then .content = "run-row-branch-09-1" else . end' \
    "${answers}" >"${tmp_dir}/answer-older.ndjson"
verdict "${rows}" "${tmp_dir}/answer-older.ndjson" \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name) == ["lookup-answers"])' >/dev/null \
    || fail 'a lookup answered with an older row is not a lookup-answers symptom'

printf 'full-staging self-test passed\n'
