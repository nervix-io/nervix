#!/usr/bin/env bash
set -euo pipefail

# Self-test of the wasm-change-before-failover scenario: its option checks, its ungrouped fixture,
# its rounds, how it recognizes takeover, and its strict verdict over synthetic ledgers, through
# the functions that judge a run. Every check runs without Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'wasm-change-before-failover self-test failed: %s\n' "$*" >&2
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

# --- Options and fixture -------------------------------------------------------------------------

grep -Fq 'wasm-change-before-failover' <<<"$("${chaos_dir}/chaos.sh" list)" \
    || fail 'scenario list omits wasm-change-before-failover'
expect_setup_rejection 'wasm-change-before-failover needs a server for the copy' \
    'wasm-change-before-failover requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario wasm-change-before-failover --image fixture --nodes 1
expect_setup_rejection 'wasm-change-before-failover takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario wasm-change-before-failover --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'wasm-change-before-failover names no symptom processing-paused' \
    "${chaos_dir}/run-baseline.sh" --scenario wasm-change-before-failover --image fixture \
    --expect-failure guest-total-went-back,processing-paused

if grep -Fq 'REQUIRE COLOCATION' "${chaos_dir}/fixtures/wasm-change-before-failover.plexus"; then
    fail 'fixture must leave the WASM processor outside a colocation group'
fi

# --- The scenario's own functions ----------------------------------------------------------------

artifact_dir="${tmp_dir}"
run_id=run
script_dir="${chaos_dir}"
scenario=wasm-change-before-failover
case_dir="${tmp_dir}/wasm-change-before-failover"
mkdir -p "${artifact_dir}"/{fixtures,results,traffic} "${case_dir}"
# shellcheck source=../wasm-change-before-failover-scenario.sh
source "${chaos_dir}/wasm-change-before-failover-scenario.sh"
phase() { :; }

# --- The rounds ----------------------------------------------------------------------------------

for source in "${replica_loss_sources[@]}"; do
    for index in "${!replica_loss_bursts[@]}"; do
        replica_loss_fixture "${source}" "${replica_loss_bursts[index]}" "${index}"
        cat "$(replica_loss_fixture_file "${source}" "${replica_loss_bursts[index]}")"
    done >"${tmp_dir}/source-${source}.ndjson"
done
cat "${tmp_dir}"/source-{no_ack,ack}.ndjson >"${tmp_dir}/source.ndjson"
jq -e -s '(group_by(.branch_name) | map([.[0].branch_name, map(.sequence)]))
    == (["ack-a", "ack-b", "no_ack-a", "no_ack-b"] | map([., [range(24)]]))' \
    "${tmp_dir}/source.ndjson" >/dev/null || fail 'the rounds do not continue the sequence of each branch'

# --- Takeover check ------------------------------------------------------------------------------

replica_loss_cli() { printf '%s\n' 'owner: node-3' 'replicas: -'; }
change_before_failover_promoted node-3 "${case_dir}" "${tmp_dir}/promoted.txt" \
    || fail 'the server that took over was not recognized'
if change_before_failover_promoted node-2 "${case_dir}" "${tmp_dir}/promoted.txt"; then
    fail 'the lost server counts as the one that took over'
fi

# --- The verdict ---------------------------------------------------------------------------------

burst_load_accepted() { cp "${tmp_dir}/source-${1##*-failover-}.ndjson" "$3"; }
topic_end_offset() { wc -l <"${tmp_dir}/output.ndjson"; }
kcat() { jq -r '"1000 \(tojson)"' "${tmp_dir}/output.ndjson"; }
recovery_finding() { printf '%s\n' "$2" >>"${tmp_dir}/findings.txt"; }

counters() {
    jq -n --argjson failed "$2" '
        def zero: {value: 0, series: 1};
        def ingestor: {ack_failed: zero, ack_timed_out: zero, ack_shutdown: zero, transport_rejections: zero,
                       unconfirmed_stop_positions: zero};
        {domain: "chaos_replica_loss", metrics: [],
         ingestors: {replica_loss_no_ack: ingestor, replica_loss_ack: (ingestor | .ack_failed.value = $failed)},
         emitters: {replica_loss_out: {records_failed: zero, records_unsent: zero, records_rejected: zero}}}' \
        >"${case_dir}/negative-outcomes-$1.json"
}
counters before 0
counters loss 0
counters after 0
printf '{"op":"create","schema":"unused_change_1","at_ms":1000}\n' >"${case_dir}/schema-changes.ndjson"

expect_symptoms() {
    local output="$1"
    local symptoms="$2"
    local message="$3"
    cp "${output}" "${tmp_dir}/output.ndjson"
    : >"${tmp_dir}/findings.txt"
    change_before_failover_verify "${case_dir}" || fail "${message}: the run could not be judged"
    jq -e --argjson symptoms "${symptoms}" '
        .verdict == (if ($symptoms | length) == 0 then "pass" else "fail" end)
        and (.symptoms | map([.name, .branch])) == $symptoms' "${case_dir}/verdict.json" >/dev/null \
        || fail "${message}: $(jq -c '.symptoms' "${case_dir}/verdict.json")"
    [[ "$(wc -l <"${tmp_dir}/findings.txt")" -eq "$(jq length <<<"${symptoms}")" ]] \
        || fail "${message}: not every symptom is a finding"
}

# Every record counted once from 1..24 across owner loss and unrelated schema changes.
jq -c '. + {branch_count: (.sequence + 1)}' "${tmp_dir}/source.ndjson" >"${tmp_dir}/exact.ndjson"
expect_symptoms "${tmp_dir}/exact.ndjson" '[]' 'the exact ledger did not pass'
jq -e '.schema_changes == 1 and .branches == [{branch: "ack-a", records: 24, total: 24},
    {branch: "ack-b", records: 24, total: 24},
    {branch: "no_ack-a", records: 24, total: 24},
    {branch: "no_ack-b", records: 24, total: 24}]' "${case_dir}/verdict.json" >/dev/null \
    || fail "the verdict does not report the totals of the branches: $(jq -c . "${case_dir}/verdict.json")"

# The defect: after failover, every branch restarts at 1 instead of continuing at 9.
jq -c 'if .sequence >= 8 then .branch_count -= 8 else . end' \
    "${tmp_dir}/exact.ndjson" >"${tmp_dir}/reset-after-change.ndjson"
expect_symptoms "${tmp_dir}/reset-after-change.ndjson" \
    '[["guest-total-went-back", "ack-a"], ["guest-total-went-back", "ack-b"], ["guest-total-went-back", "no_ack-a"], ["guest-total-went-back", "no_ack-b"]]' \
    'a reset guest state after an unrelated change is not named'

# Missing schema changes during outage fails strictly.
: >"${case_dir}/schema-changes.ndjson"
expect_symptoms "${tmp_dir}/exact.ndjson" '[["no-change-during-outage", null]]' \
    'a run without any schema change during the outage is not flagged'
printf '{"op":"create","schema":"unused_change_1","at_ms":1000}\n' >"${case_dir}/schema-changes.ndjson"

# Duplicate and missing records and negative acknowledgements are caught.
counters loss 2
expect_symptoms "${tmp_dir}/exact.ndjson" '[["negative-acknowledgements", null]]' \
    'a refusal before owner loss is not named'
counters loss 0

printf 'wasm-change-before-failover self-test passed\n'
