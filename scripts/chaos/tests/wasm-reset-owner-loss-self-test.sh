#!/usr/bin/env bash
set -euo pipefail

# Self-test of the wasm-reset-owner-loss scenario: its option checks, its rounds, the resets it asks
# for, how it recognizes the server that took the processor over, and its strict verdict over
# synthetic ledgers, through the functions that judge a run. Every check runs without Docker or a
# product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'wasm-reset-owner-loss self-test failed: %s\n' "$*" >&2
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

grep -Fq 'wasm-reset-owner-loss' <<<"$("${chaos_dir}/chaos.sh" list)" \
    || fail 'scenario list omits wasm-reset-owner-loss'
expect_setup_rejection 'wasm-reset-owner-loss needs a server for the copy' \
    'wasm-reset-owner-loss requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario wasm-reset-owner-loss --image fixture --nodes 1
expect_setup_rejection 'wasm-reset-owner-loss takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario wasm-reset-owner-loss --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'wasm-reset-owner-loss names no symptom processing-paused' \
    "${chaos_dir}/run-baseline.sh" --scenario wasm-reset-owner-loss --image fixture \
    --expect-failure guest-total-went-back,processing-paused

# --- The scenario's own functions ----------------------------------------------------------------

# The scenario script sources its helpers; only its own functions are under test here.
artifact_dir="${tmp_dir}"
run_id=run
script_dir="${chaos_dir}"
scenario=wasm-reset-owner-loss
case_dir="${tmp_dir}/wasm-reset-owner-loss"
mkdir -p "${artifact_dir}"/{fixtures,results,traffic} "${case_dir}"
# shellcheck source=../wasm-reset-owner-loss-scenario.sh
source "${chaos_dir}/wasm-reset-owner-loss-scenario.sh"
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
    == (["ack-a", "ack-b", "no_ack-a", "no_ack-b"] | map([., [range(44)]]))' \
    "${tmp_dir}/source.ndjson" >/dev/null || fail 'the rounds do not continue the sequence of each branch'
jq -e -s 'all(.[]; .sequence < 32)' "$(replica_loss_fixture_file ack counted_8)" >/dev/null \
    && jq -e -s 'map(.sequence) | min == 32' "$(replica_loss_fixture_file ack fresh)" >/dev/null \
    || fail 'the reset does not come after 32 records of each branch'

# --- The resets and the takeover -----------------------------------------------------------------

burst_load_produce() {
    printf '%s %s %s\n' "$1" "$2" "$(cat "$3")" >>"${tmp_dir}/triggers.txt"
}
wait_for() { shift 2; "$@"; }
replica_loss_cli() {
    printf '%s\n' "$1" >>"${tmp_dir}/commands.txt"
    printf '{"outcome":"table","rows":1}\n'
}
reset_owner_loss_reset "${case_dir}" || fail 'the guest-requested resets did not run'
[[ "$(<"${tmp_dir}/commands.txt")" == "SHOW WASM PROCESSOR replica_loss_counter STATE header WHERE branch.branch_name = 'no_ack-a' AND state.generation >= 2 FORMAT JSON;
SHOW WASM PROCESSOR replica_loss_counter STATE header WHERE branch.branch_name = 'ack-a' AND state.generation >= 2 FORMAT JSON;" ]] \
    || fail "the resets do not check generation advancement for one branch of each source: $(<"${tmp_dir}/commands.txt")"
grep -Fq '"branch_name":"no_ack-a"' "${tmp_dir}/triggers.txt" \
    && grep -Fq '"branch_name":"ack-a"' "${tmp_dir}/triggers.txt" \
    && grep -Fq '"content":"__guest_reset__"' "${tmp_dir}/triggers.txt" \
    || fail "the guest reset triggers were not produced for both branches: $(<"${tmp_dir}/triggers.txt")"
replica_loss_cli() { return 1; }
if reset_owner_loss_reset "${case_dir}" 2>"${tmp_dir}/refused.txt"; then
    fail 'an unadvanced guest reset was accepted'
fi
grep -Fq 'the guest-requested reset of no_ack-a did not advance generation' "${tmp_dir}/refused.txt" || fail 'a failed guest reset is not named'

replica_loss_cli() { printf '%s\n' 'wasm processor: replica_loss_counter' 'owner: node-3' 'replicas: -'; }
reset_owner_loss_promoted node-3 "${tmp_dir}/promoted.txt" || fail 'the server that took over was not recognized'
if reset_owner_loss_promoted node-2 "${tmp_dir}/promoted.txt"; then
    fail 'the lost server counts as the one that took over'
fi

# --- The verdict ---------------------------------------------------------------------------------

# What a run reads from the broker and from its nodes, taken from files here.
burst_load_accepted() { cp "${tmp_dir}/source-${1##*-loss-}.ndjson" "$3"; }
topic_end_offset() { wc -l <"${tmp_dir}/output.ndjson"; }
kcat() { jq -r '"1000 \(tojson)"' "${tmp_dir}/output.ndjson"; }
recovery_finding() { printf '%s\n' "$2" >>"${tmp_dir}/findings.txt"; }

# Writes the counters of the graph's sources and emitter as snapshot LABEL, FAILED of them refused.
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

# Judges the records of OUTPUT, in its order, and requires exactly the SYMPTOMS, a JSON array of
# [name, branch].
expect_symptoms() {
    local output="$1"
    local symptoms="$2"
    local message="$3"
    cp "${output}" "${tmp_dir}/output.ndjson"
    : >"${tmp_dir}/findings.txt"
    reset_owner_loss_verify "${case_dir}" || fail "${message}: the run could not be judged"
    jq -e --argjson symptoms "${symptoms}" '
        .verdict == (if ($symptoms | length) == 0 then "pass" else "fail" end)
        and (.symptoms | map([.name, .branch])) == $symptoms' "${case_dir}/verdict.json" >/dev/null \
        || fail "${message}: $(jq -c '.symptoms' "${case_dir}/verdict.json")"
    [[ "$(wc -l <"${tmp_dir}/findings.txt")" -eq "$(jq length <<<"${symptoms}")" ]] \
        || fail "${message}: not every symptom is a finding"
}

# Every record counted once, and the reset branches counted from one again.
jq -c '. + {branch_count: (.sequence + 1)}
    | if (.branch_name | endswith("-a")) and .sequence >= 32 then .branch_count -= 32 else . end' \
    "${tmp_dir}/source.ndjson" >"${tmp_dir}/exact.ndjson"
expect_symptoms "${tmp_dir}/exact.ndjson" '[]' 'the exact ledger did not pass'
jq -e '.branches == [{branch: "ack-a", records: 44, reset_after: 32, total: 12},
    {branch: "ack-b", records: 44, reset_after: null, total: 44},
    {branch: "no_ack-a", records: 44, reset_after: 32, total: 12},
    {branch: "no_ack-b", records: 44, reset_after: null, total: 44}]' "${case_dir}/verdict.json" >/dev/null \
    || fail "the verdict does not report the totals of the branches: $(jq -c .branches "${case_dir}/verdict.json")"

# The defect: the server that took over held nothing of the new state, so the reset branches start
# at one a second time, and the round before the loss is no longer counted.
jq -c 'if (.branch_name | endswith("-a")) and .sequence >= 36 then .branch_count -= 4 else . end' \
    "${tmp_dir}/exact.ndjson" >"${tmp_dir}/fresh-lost.ndjson"
expect_symptoms "${tmp_dir}/fresh-lost.ndjson" \
    '[["guest-total-went-back", "ack-a"], ["guest-total-went-back", "no_ack-a"]]' \
    'a new state that was lost with its owner is not named'
jq -e '.symptoms[0].records[0] == {event_id: "run-replica-loss-ack-a-36", expected: 5, counted: 1}
    and (.symptoms[0].records | length) == 8' "${case_dir}/verdict.json" >/dev/null \
    || fail 'the verdict does not name the records counted from an empty state'

# The state the reset ended comes back with the server that took over.
jq -c 'if .branch_name == "no_ack-a" and .sequence >= 36 then .branch_count += 32 else . end' \
    "${tmp_dir}/exact.ndjson" >"${tmp_dir}/returned.ndjson"
expect_symptoms "${tmp_dir}/returned.ndjson" '[["reset-state-returned", "no_ack-a"]]' \
    'a state that returned after its reset is not named'

# A branch nobody reset loses what it counted.
jq -c 'if .branch_name == "ack-b" and .sequence >= 36 then .branch_count -= 36 else . end' \
    "${tmp_dir}/exact.ndjson" >"${tmp_dir}/other-lost.ndjson"
expect_symptoms "${tmp_dir}/other-lost.ndjson" '[["guest-total-went-back", "ack-b"]]' \
    'a branch without a reset that lost its state is not named'

# A record is counted twice, and leaves twice.
{
    jq -c 'if .branch_name == "no_ack-b" and .sequence >= 20 then .branch_count += 1 else . end' \
        "${tmp_dir}/exact.ndjson"
    jq -c 'select(.event_id == "run-replica-loss-no_ack-b-19") | .branch_count = 21' "${tmp_dir}/exact.ndjson"
} >"${tmp_dir}/counted-twice.ndjson"
expect_symptoms "${tmp_dir}/counted-twice.ndjson" \
    '[["records-counted-twice", "no_ack-b"], ["duplicate-records", null]]' \
    'a record counted twice is not named by its count and by its duplicate'

# The last record of a branch never arrives.
jq -c 'select(.event_id != "run-replica-loss-ack-b-43")' "${tmp_dir}/exact.ndjson" >"${tmp_dir}/missing.ndjson"
expect_symptoms "${tmp_dir}/missing.ndjson" '[["missing-records", null]]' 'a record that never arrived is not named'

# A source was told that its records failed, before the loss and after it.
counters loss 3
expect_symptoms "${tmp_dir}/exact.ndjson" '[["negative-acknowledgements", null]]' \
    'a refusal by the server that was lost later is not named'
counters loss 0
counters after 2
expect_symptoms "${tmp_dir}/exact.ndjson" '[["negative-acknowledgements", null]]' \
    'a refusal after the loss is not named'

printf 'wasm-reset-owner-loss self-test passed\n'
