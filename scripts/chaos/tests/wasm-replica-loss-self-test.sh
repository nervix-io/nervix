#!/usr/bin/env bash
set -euo pipefail

# Self-test of the wasm-replica-loss scenario: its option checks, its record generator, how it sends a
# burst, what it reads from a placement answer and from its bursts, and its strict verdict over
# synthetic ledgers. Every check runs without Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'wasm-replica-loss self-test failed: %s\n' "$*" >&2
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

grep -Fq 'wasm-replica-loss' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits wasm-replica-loss'
expect_setup_rejection 'wasm-replica-loss needs a server for the replica' 'wasm-replica-loss requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario wasm-replica-loss --image fixture --nodes 1
expect_setup_rejection 'wasm-replica-loss takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario wasm-replica-loss --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'wasm-replica-loss names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario wasm-replica-loss --image fixture \
    --expect-failure guest-total-went-back,lost-records

# --- The scenario's own readers ------------------------------------------------------------------

# The scenario script sources its helpers; only its own functions are under test here.
artifact_dir="${tmp_dir}"
run_id=run
script_dir="${chaos_dir}"
scenario=wasm-replica-loss
case_dir="${tmp_dir}/wasm-replica-loss"
mkdir -p "${artifact_dir}"/{fixtures,results,traffic} "${case_dir}"
# shellcheck source=../wasm-replica-loss-scenario.sh
source "${chaos_dir}/wasm-replica-loss-scenario.sh"

printf '%s\n' 'wasm processor: replica_loss_counter' 'owner: node-2' 'replicas: node-3' >"${tmp_dir}/placed.txt"
[[ "$(replica_loss_placement_value "${tmp_dir}/placed.txt" owner)" == node-2 \
    && "$(replica_loss_placement_value "${tmp_dir}/placed.txt" replicas)" == node-3 ]] \
    || fail 'the placement answer was not read'
[[ "$(replica_loss_host node-3)" == nervix-3 ]] || fail 'the service of a node was not named'

# --- The record generator ------------------------------------------------------------------------

for source in "${replica_loss_sources[@]}"; do
    for index in "${!replica_loss_bursts[@]}"; do
        replica_loss_fixture "${source}" "${replica_loss_bursts[index]}" "${index}"
    done
done
jq -e -s --argjson count "${replica_loss_burst_records}" '
    length == 2 * $count and (map(.branch_name) | unique) == ["no_ack-a", "no_ack-b"]
    and [range(length) as $at | .[$at].branch_name == ["no_ack-a", "no_ack-b"][$at % 2]] == [range(length) | true]
' "$(replica_loss_fixture_file no_ack before)" >/dev/null || fail 'a burst does not interleave the branches of its source'
for source in "${replica_loss_sources[@]}"; do
    for burst in "${replica_loss_bursts[@]}"; do cat "$(replica_loss_fixture_file "${source}" "${burst}")"; done \
        >"${case_dir}/accepted-${source}.ndjson"
done
cat "${case_dir}"/accepted-{no_ack,ack}.ndjson >"${case_dir}/accepted.ndjson"
jq -e -s --argjson records "$((replica_loss_burst_records * ${#replica_loss_bursts[@]}))" '
    group_by(.branch_name) | length == 4 and all(map(.sequence) == [range($records)])
' "${case_dir}/accepted.ndjson" >/dev/null || fail 'the bursts do not continue the sequence of each branch'
jq -e -s 'length == (map(.event_id) | unique | length)' "${case_dir}/accepted.ndjson" >/dev/null \
    || fail 'two records share an event id'

# --- Sending a burst -------------------------------------------------------------------------------

# Stands in for a producer. The first burst of a source has the manifest to itself, so no other
# producer may be under way. Every later burst ends only once both sources' producers are.
burst_load_produce() {
    local burst="${3##*-}"
    local under_way="${tmp_dir}/under-way-${burst%.ndjson}"
    mkdir -p "${under_way}/$1"
    local producers attempt
    for attempt in {1..100}; do
        producers=("${under_way}"/*)
        if [[ "${burst}" == before.ndjson ]]; then
            rmdir "${under_way}/$1"
            ((${#producers[@]} == 1))
            return
        fi
        ((${#producers[@]} < 2)) || return 0
        sleep 0.1
    done
    printf 'no other producer joined %s after %s looks\n' "$1" "${attempt}" >&2
    return 1
}
for burst in "${replica_loss_bursts[@]}"; do
    replica_loss_produce "${burst}" || fail "the ${burst} burst did not go to both sources the way its place asks"
done
((replica_loss_produced == ${#replica_loss_bursts[@]} * ${#replica_loss_branches[@]} * replica_loss_burst_records)) \
    || fail "the bursts count ${replica_loss_produced} records for each source"
burst_load_produce() { [[ "$1" != *-ack ]]; }
for burst in before lost; do
    status=0
    replica_loss_produce "${burst}" 2>"${tmp_dir}/produce.err" || status=$?
    ((status != 0)) || fail "a ${burst} burst that one source did not take was accepted"
    grep -Fq "the ${burst} burst was not produced to: ack" "${tmp_dir}/produce.err" \
        || fail "the source that did not take the ${burst} burst is not named: $(<"${tmp_dir}/produce.err")"
done

# --- The bursts of the outage --------------------------------------------------------------------

for source in "${replica_loss_sources[@]}"; do
    for index in "${!replica_loss_bursts[@]}"; do
        jq -nc --arg topic "$(replica_loss_input_topic "${source}")" \
            --arg fixture "fixtures/wasm-replica-loss-${source}-${replica_loss_bursts[index]}.ndjson" \
            --argjson ended_ms "$((100000 * (index + 1)))" '{topic: $topic, fixture: $fixture, ended_ms: $ended_ms}'
    done >"${artifact_dir}/traffic/$(replica_loss_load_name "${source}")-bursts.ndjson"
done
replica_loss_outage_ledger "${case_dir}" || fail 'the bursts of the outage were not read'
jq -e -s --argjson count "$((2 * replica_loss_burst_records))" '
    map([.burst, .topic, .ended_ms, (.event_ids | length)]) == [
        ["lost", "chaos_replica_loss_no_ack_input", 200000, $count],
        ["waiting", "chaos_replica_loss_no_ack_input", 300000, $count],
        ["lost", "chaos_replica_loss_ack_input", 200000, $count],
        ["waiting", "chaos_replica_loss_ack_input", 300000, $count]]
' "${case_dir}/outage.ndjson" >/dev/null || fail 'the outage ledger does not name its two bursts for each source'

# --- The verdict ---------------------------------------------------------------------------------

# Judges the output COUNTED holds: the records in its order, each with its count and the time it was
# published.
verdict() {
    local counted="$1"
    local status=0
    jq -c 'del(.published_ms, .branch_count)' "${counted}" >"${tmp_dir}/delivered.ndjson"
    "${chaos_dir}/verify-strict-delivery.sh" --output "${tmp_dir}/delivered.ndjson" \
        --result "${tmp_dir}/delivery.json" --source "no-ack=${case_dir}/accepted-no_ack.ndjson" \
        --source "ack=${case_dir}/accepted-ack.ndjson" >"${tmp_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "the strict verdict could not judge ${counted}: $(cat "${tmp_dir}/delivery.txt")"
    jq -n --argjson bound_ms "${replica_loss_delivery_bound_ms}" --slurpfile delivery "${tmp_dir}/delivery.json" \
        --slurpfile accepted "${case_dir}/accepted.ndjson" --slurpfile counted "${counted}" \
        --slurpfile outage "${case_dir}/outage.ndjson" -f "${chaos_dir}/verify-wasm-replica-loss.jq"
}
# Requires the verdict over COUNTED to name exactly the SYMPTOMS, a JSON array of [name, branch].
expect_symptoms() {
    local counted="$1"
    local symptoms="$2"
    local message="$3"
    verdict "${counted}" >"${tmp_dir}/verdict.json"
    jq -e --argjson symptoms "${symptoms}" '
        .verdict == (if ($symptoms | length) == 0 then "pass" else "fail" end)
        and (.symptoms | map([.name, .branch])) == $symptoms' "${tmp_dir}/verdict.json" >/dev/null \
        || fail "${message}: $(jq -c '.symptoms' "${tmp_dir}/verdict.json")"
}

# Every record counted once, and published 50 ms after the broker held its burst.
jq -c --argjson per_burst "${replica_loss_burst_records}" \
    '. + {branch_count: (.sequence + 1), published_ms: (100050 + 100000 * (.sequence / $per_burst | floor))}' \
    "${case_dir}/accepted.ndjson" >"${tmp_dir}/exact.ndjson"
expect_symptoms "${tmp_dir}/exact.ndjson" '[]' 'the exact ledger did not pass'
jq -e '.outage == {records: 320, longest_ms: 50, bound_ms: 10000}
    and (.branches | map([.branch, .accepted, .total])) == [["ack-a", 160, 160], ["ack-b", 160, 160],
        ["no_ack-a", 160, 160], ["no_ack-b", 160, 160]]' "${tmp_dir}/verdict.json" >/dev/null \
    || fail 'the verdict does not report the totals of the branches or how long the outage held a record'

# The defect, on a source without acknowledgements: the guest counted the first five records of the
# burst that found the replica gone, their output left, and the step was refused. Every later record
# of the branch is counted from the total before it.
jq -c 'if .branch_name == "no_ack-a" and .sequence >= 45 then .branch_count -= 5 else . end' \
    "${tmp_dir}/exact.ndjson" >"${tmp_dir}/taken-back.ndjson"
expect_symptoms "${tmp_dir}/taken-back.ndjson" \
    '[["guest-total-went-back", "no_ack-a"], ["records-missing-from-total", "no_ack-a"]]' \
    'records whose count was taken back are not named by the total that went back and the records it lost'
jq -e '.symptoms[0].steps == [{event_id: "run-replica-loss-no_ack-a-45", from: 45, to: 41}]
    and .symptoms[1].event_ids == [range(40; 45) | "run-replica-loss-no_ack-a-\(.)"]
    and .symptoms[1].total == 155' "${tmp_dir}/verdict.json" >/dev/null \
    || fail 'the verdict does not name the records the guest no longer counts'

# The defect, on an acknowledged source: the refused records are read again, so they are counted,
# and they leave a second time.
{
    jq -c 'select(.branch_name != "ack-b" or .sequence < 45)' "${tmp_dir}/exact.ndjson"
    jq -c 'select(.branch_name == "ack-b" and .sequence >= 40)' "${tmp_dir}/exact.ndjson"
} >"${tmp_dir}/read-again.ndjson"
expect_symptoms "${tmp_dir}/read-again.ndjson" '[["guest-total-went-back", "ack-b"], ["duplicate-records", null]]' \
    'records read again after a refusal are not named by the total that went back and their duplicates'

# A record that arrives twice and is counted twice.
{
    jq -c 'select(.branch_name != "ack-a")' "${tmp_dir}/exact.ndjson"
    jq -c 'select(.branch_name == "ack-a") | if .sequence >= 100 then .branch_count += 1 else . end' \
        "${tmp_dir}/exact.ndjson"
    jq -c 'select(.event_id == "run-replica-loss-ack-a-99") | .branch_count = 162' "${tmp_dir}/exact.ndjson"
} >"${tmp_dir}/counted-twice.ndjson"
expect_symptoms "${tmp_dir}/counted-twice.ndjson" '[["records-counted-twice", "ack-a"], ["duplicate-records", null]]' \
    'a record counted twice is not a symptom of its own'

# The last records of a branch never arrive.
jq -c 'select(.branch_name != "no_ack-b" or .sequence < 150)' "${tmp_dir}/exact.ndjson" >"${tmp_dir}/missing.ndjson"
expect_symptoms "${tmp_dir}/missing.ndjson" '[["records-missing-from-total", "no_ack-b"], ["missing-records", null]]' \
    'records that never arrived are not missing from the output and from the total'

# A whole branch never arrives.
jq -c 'select(.branch_name != "no_ack-b")' "${tmp_dir}/exact.ndjson" >"${tmp_dir}/silent.ndjson"
expect_symptoms "${tmp_dir}/silent.ndjson" '[["records-missing-from-total", "no_ack-b"], ["missing-records", null]]' \
    'a branch without output is not judged'

# Every record arrives once, the second burst of the outage only after the cluster gave the replica up.
jq -c 'if .published_ms == 300050 then .published_ms = 310001 else . end' "${tmp_dir}/exact.ndjson" \
    >"${tmp_dir}/paused.ndjson"
expect_symptoms "${tmp_dir}/paused.ndjson" '[["processing-paused", null]]' \
    'records that waited for the lost replica are not a symptom'

printf 'wasm-replica-loss self-test passed\n'
