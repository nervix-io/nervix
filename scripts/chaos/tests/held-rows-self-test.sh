#!/usr/bin/env bash
set -euo pipefail

# Self-test of the held-rows scenario: its option checks, its burst generator, and its strict verdict
# over synthetic ledgers of both sources. Every check runs without Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'held-rows self-test failed: %s\n' "$*" >&2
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

grep -Fq 'held-rows' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits held-rows'
expect_setup_rejection 'held-rows runs on three nodes' 'held-rows requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario held-rows --image fixture --nodes 1
expect_setup_rejection 'held-rows kills one fixed owner' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario held-rows --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'held-rows names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario held-rows --image fixture \
    --expect-failure missing-records,lost-records

# --- The scenario's own functions ------------------------------------------------------------------

script_dir="${chaos_dir}"
artifact_dir="${tmp_dir}/artifacts"
run_id=run
scenario=held-rows
mkdir -p "${artifact_dir}/results"
# shellcheck source=../held-rows-scenario.sh
source "${chaos_dir}/held-rows-scenario.sh"

# --- The burst generator -------------------------------------------------------------------------

case_dir="${artifact_dir}/held-rows"
mkdir -p "${case_dir}"
for source in "${held_rows_sources[@]}"; do
    held_rows_fixture "${source}" "${case_dir}/accepted-${source}.ndjson"
done
jq -e -s --argjson per_branch "${held_rows_per_branch}" '
    length == 4 * $per_branch
    and (map(.event_id) | unique | length == 4 * $per_branch)
    and (group_by(.branch_name) | map({branch: .[0].branch_name, sequences: (map(.sequence) | sort)})
         == [{branch: "alpha", sequences: [range(0; 2 * $per_branch)]},
             {branch: "beta", sequences: [range(0; 2 * $per_branch)]}])
' "${case_dir}/accepted-ack.ndjson" "${case_dir}/accepted-no_ack.ndjson" >/dev/null \
    || fail 'the bursts do not fill the order of both branches once'
jq -e -s '
    (map(.branch_name) | .[0:4] == ["alpha", "beta", "alpha", "beta"])
    and (map(select(.branch_name == "alpha") | .sequence) as $arrivals
         | $arrivals != ($arrivals | sort) and all($arrivals[]; . % 2 == 1))
' "${case_dir}/accepted-no_ack.ndjson" >/dev/null \
    || fail 'a burst does not alternate its branches, arrives in order, or mixes the sources'

# --- The verdict ---------------------------------------------------------------------------------

# Writes to FILE what a reorderer that keeps every row releases: each branch in its order.
released() {
    jq -sc 'group_by(.branch_name)[] | sort_by(.sequence)[]' \
        "${case_dir}/accepted-ack.ndjson" "${case_dir}/accepted-no_ack.ndjson" >"$1"
}

# Judges the output FILE and requires its verdict to satisfy FILTER.
expect_verdict() {
    local case_name="$1"
    local output="$2"
    local filter="$3"
    held_rows_judge "${case_dir}" "${output}" || fail "${case_name}: the evidence could not be judged"
    jq -e "${filter}" "${case_dir}/verdict.json" >/dev/null \
        || fail "${case_name}: unexpected verdict $(jq -c '{verdict, symptoms, sent_again}' "${case_dir}/verdict.json")"
}

released "${tmp_dir}/exact.ndjson"
expect_verdict 'an exact release' "${tmp_dir}/exact.ndjson" '
    .verdict == "pass" and .symptoms == [] and .sent_again == {records: 0, repeated_deliveries: 0}
    and (.order | map(.branch) == ["alpha", "beta"])'

# Both deliveries of a notification sent again may leave together or apart.
jq -c 'if .source == "ack" and .sequence < 4 then ., . else . end' "${tmp_dir}/exact.ndjson" \
    >"${tmp_dir}/sent-again.ndjson"
jq -c 'select(.source == "ack" and .sequence == 10)' "${tmp_dir}/exact.ndjson" >>"${tmp_dir}/sent-again.ndjson"
expect_verdict 'notifications the acknowledged source sent again' "${tmp_dir}/sent-again.ndjson" '
    .verdict == "pass" and .sent_again == {records: 6, repeated_deliveries: 6}'

jq -c 'select(.source == "ack")' "${tmp_dir}/exact.ndjson" >"${tmp_dir}/lost.ndjson"
expect_verdict 'the loss of what only one node held' "${tmp_dir}/lost.ndjson" '
    .verdict == "fail" and .symptoms == [{name: "missing-records", sources: [{source: "no_ack", count: 500}]}]'

{ cat "${tmp_dir}/exact.ndjson"; jq -c 'select(.source == "no_ack" and .sequence == 1)' "${tmp_dir}/exact.ndjson"; } \
    >"${tmp_dir}/repeated.ndjson"
expect_verdict 'a repeat the source without acknowledgements cannot have sent' "${tmp_dir}/repeated.ndjson" '
    .verdict == "fail" and .symptoms == [{name: "duplicate-records", sources: [{source: "no_ack", count: 2}]}]'

jq -sc 'reverse[]' "${tmp_dir}/exact.ndjson" >"${tmp_dir}/unordered.ndjson"
expect_verdict 'a release out of order' "${tmp_dir}/unordered.ndjson" '
    .verdict == "fail" and (.symptoms | map(.name) == ["order-broken"])
    and (.symptoms[0].branches | map(.branch) == ["alpha", "beta"])'

jq -c 'if .event_id == "run-held-ack-beta-6" then .content = "other" else . end' "${tmp_dir}/exact.ndjson" \
    >"${tmp_dir}/changed.ndjson"
expect_verdict 'a changed notification' "${tmp_dir}/changed.ndjson" '
    .verdict == "fail" and .symptoms == [{name: "changed-records", sources: [{source: "ack", count: 1}]}]'

{ cat "${tmp_dir}/exact.ndjson"
    printf '{"event_id":"stray","source":"ack","branch_name":"alpha","sequence":9999,"content":"stray"}\n'
} >"${tmp_dir}/stray.ndjson"
expect_verdict 'a notification no source accepted' "${tmp_dir}/stray.ndjson" '
    .verdict == "fail" and .symptoms == [{name: "unexpected-records", count: 1}]'

: >"${tmp_dir}/nothing.ndjson"
expect_verdict 'an output that holds nothing' "${tmp_dir}/nothing.ndjson" '
    .verdict == "fail"
    and .symptoms == [{name: "missing-records", sources: [{source: "ack", count: 500}, {source: "no_ack", count: 500}]}]'

printf 'held-rows self-test passed\n'
