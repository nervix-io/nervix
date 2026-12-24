#!/usr/bin/env bash
set -euo pipefail

# Self-test of the traded-keys scenario: its option checks, its record generator and the keys two
# partitions trade, the pairs it expects, when a change counts as ended, and its strict verdict over
# synthetic ledgers and change records. Every check runs without Docker or a product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'traded-keys self-test failed: %s\n' "$*" >&2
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

grep -Fq 'traded-keys' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits traded-keys'
expect_setup_rejection 'traded-keys runs on one or three nodes' '--nodes must be 1 or 3' \
    "${chaos_dir}/run-baseline.sh" --scenario traded-keys --image fixture --nodes 2
expect_setup_rejection 'traded-keys takes no fault' '--fault applies only to' \
    "${chaos_dir}/run-baseline.sh" --scenario traded-keys --image fixture --nodes 1 --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'traded-keys names no symptom lost-records' \
    "${chaos_dir}/run-baseline.sh" --scenario traded-keys --image fixture \
    --expect-failure records-stalled,lost-records

# --- The record generator ------------------------------------------------------------------------

# The count in force when each reading of a customer is sent.
counts=(4 6 6 4)
readings() {
    local source="$1"
    local sequence="$2"
    local customers="$3"
    jq -nc --arg run_id run --arg source "${source}" --arg customers "${customers}" \
        --argjson sequence "${sequence}" --argjson partitions "${counts[sequence]}" \
        -f "${chaos_dir}/fixtures/generate-traded-keys.jq"
}
! readings ack 0 some >/dev/null 2>&1 || fail 'the generator accepted customers it does not know'
for source in ack no_ack; do
    for sequence in 0 1 2 3; do
        readings "${source}" "${sequence}" all >"${tmp_dir}/${source}-${sequence}.ndjson"
    done
    for customers in early late; do
        readings "${source}" 1 "${customers}" >"${tmp_dir}/${source}-1-${customers}.ndjson"
    done
    cat "${tmp_dir}/${source}"-[0-3].ndjson >"${tmp_dir}/accepted-${source}.ndjson"
    jq -e -s '(map(.event_id) | unique | length) == 768 and (map(.branch_name) | unique | length) == 192
        and (group_by(.branch_name) | all(map(.sequence) == [0, 1, 2, 3]))' \
        "${tmp_dir}/accepted-${source}.ndjson" >/dev/null \
        || fail "the ${source} source does not send 192 customers four readings each"
    cmp -s <(sort "${tmp_dir}/${source}-1.ndjson") <(sort "${tmp_dir}/${source}"-1-{early,late}.ndjson) \
        || fail "the early and the late customers of the ${source} source are not all its customers once"
    # Both pairs of partitions trade keys in the first change, and trade them back in the second one.
    jq -e -s '
        def ways($first): group_by(.branch_name)
            | map("\(.[$first].placed_in)-\(.[$first + 1].placed_in)")
            | group_by(.) | map({(.[0]): length}) | add;
        ways(0) == {"0-0": 16, "1-1": 16, "2-2": 16, "3-3": 16, "0-2": 16, "2-0": 16, "1-3": 16, "3-1": 16,
                    "0-4": 16, "2-4": 16, "1-5": 16, "3-5": 16}
        and ways(2) == {"0-0": 16, "1-1": 16, "2-2": 16, "3-3": 16, "0-2": 16, "2-0": 16, "1-3": 16, "3-1": 16,
                        "4-0": 16, "4-2": 16, "5-1": 16, "5-3": 16}' \
        "${tmp_dir}/accepted-${source}.ndjson" >/dev/null \
        || fail "the customers of the ${source} source do not take every way between the two counts alike"
    # Partitions look for the late keys at the same moment, so many of those have to go both ways.
    jq -e -s --slurpfile before "${tmp_dir}/${source}-0.ndjson" '
        ($before | map({(.branch_name): .placed_in}) | add) as $former
        | map("\($former[.branch_name])-\(.placed_in)") as $ways
        | all(("0-2", "2-0", "1-3", "3-1"); . as $way | ($ways | map(select(. == $way)) | length) == 12)' \
        "${tmp_dir}/${source}-1-late.ndjson" >/dev/null \
        || fail "too few late customers of the ${source} source move between two partitions both ways"
done
cat "${tmp_dir}"/{ack,no_ack}-[0-3].ndjson >"${tmp_dir}/accepted.ndjson"

# --- The expected pairs --------------------------------------------------------------------------

expected_pairs() {
    jq -sc -f "${chaos_dir}/traded-keys-expected.jq" "$@"
}
expected_pairs "${tmp_dir}/accepted.ndjson" >"${tmp_dir}/expected-pairs.ndjson"
jq -e -s 'length == 768 and all(.samples == 2)
    and (map(select(.branch_name == "ack-6")) | map([.content, .event_id]))
        == [["run-traded-ack-6-0", "run-traded-ack-6-1"], ["run-traded-ack-6-2", "run-traded-ack-6-3"]]' \
    "${tmp_dir}/expected-pairs.ndjson" >/dev/null || fail 'the pairs do not span the changes'
[[ -z "$(expected_pairs "${tmp_dir}/ack-0.ndjson")" ]] || fail 'an open window counts as a pair'

# --- The end of a change --------------------------------------------------------------------------

# The scenario script sources its helpers; only its own functions are under test here.
artifact_dir="${tmp_dir}"
scenario=traded-keys
run_id=run
script_dir="${chaos_dir}"
mkdir -p "${artifact_dir}/results"
# shellcheck source=../traded-keys-scenario.sh
source "${chaos_dir}/traded-keys-scenario.sh"

run_cli() {
    cat "${tmp_dir}/description.txt"
    return "$(<"${tmp_dir}/description.status")"
}
ended() {
    printf '%s\n' "$2" >"${tmp_dir}/description.status"
    printf '%s\n' "${@:3}" >"${tmp_dir}/description.txt"
    traded_keys_change_ended "$1" "${tmp_dir}/answer.txt"
}
ended 6 0 'partitions: 6' 'partition epoch: 2' || fail 'a change that retired did not count as ended'
! ended 6 0 'partitions: 6' 'partition epoch: 2' 'previous partitions: 4' \
    || fail 'a change that still has previous partitions counted as ended'
! ended 6 0 'partitions: 4' 'partition epoch: 1' || fail 'a change that has not begun counted as ended'
! ended 6 124 'partitions: 6' || fail 'a description that did not finish counted as an ended change'

# --- The readings a run waits for ----------------------------------------------------------------

mkdir -p "${tmp_dir}/case" "${artifact_dir}/fixtures"
burst_load_produce() {
    printf '%s %s %s\n' "$1" "$2" "$(wc -l <"$3")" >>"${tmp_dir}/produced.txt"
}
traded_keys_readings_end() {
    printf '%s\n' "${delivered_readings}"
}
topic_end_offset() {
    printf '%s\n' "${delivered_pairs}"
}
now_ms=0
epoch_ms() {
    printf '%s\n' "${now_ms}"
}
traded_keys_produce 4 all
traded_keys_sequence=1
traded_keys_produce 6 early
[[ "$(<"${tmp_dir}/produced.txt")" == 'traded-keys-ack chaos_traded_ack_input 192
traded-keys-no_ack chaos_traded_no_ack_input 192
traded-keys-ack chaos_traded_ack_input 48
traded-keys-no_ack chaos_traded_no_ack_input 48' ]] || fail "the run sent other readings: $(<"${tmp_dir}/produced.txt")"
delivered_readings=480
delivered_pairs=96
traded_keys_delivered "${tmp_dir}/case" || fail 'a run whose readings and pairs all arrived goes on waiting'
delivered_pairs=95
! traded_keys_delivered "${tmp_dir}/case" || fail 'a run did not wait for its last pair'
delivered_readings=479
delivered_pairs=96
! traded_keys_delivered "${tmp_dir}/case" || fail 'a run did not wait for its last reading'
jq -e -s 'map([.readings, .expected_readings, .pairs, .expected_pairs])
    == [[480, 480, 96, 96], [480, 480, 95, 96], [479, 480, 96, 96]]' "${tmp_dir}/case/settle.ndjson" >/dev/null \
    || fail 'the run did not record what it waited for'

# The late customers wait for the rest of their time, and not at all once it passed.
sleep() {
    printf '%s\n' "$1" >>"${tmp_dir}/slept.txt"
}
now_ms=1000
traded_keys_wait_for_late 1000
now_ms=20500
traded_keys_wait_for_late 1000
now_ms=41000
traded_keys_wait_for_late 1000
unset -f sleep
[[ "$(<"${tmp_dir}/slept.txt")" == $'40\n21' ]] \
    || fail "the late customers waited $(tr '\n' ' ' <"${tmp_dir}/slept.txt")seconds"

# --- The placement the run relies on --------------------------------------------------------------

placed() {
    jq -c '{partition: .placed_in, record: .}' "$@"
}
placed "${tmp_dir}/accepted.ndjson" >"${tmp_dir}/case/placed.ndjson"
traded_keys_placed_as_expected "${tmp_dir}/case" || fail 'keys in their own partitions were refused'
placed "${tmp_dir}/ack-1.ndjson" >"${tmp_dir}/case/placed.ndjson"
! traded_keys_placed_as_expected "${tmp_dir}/case" || fail 'a run without a reading before its change was accepted'
jq -c '{partition: ((.placed_in + 1) % 4), record: .}' "${tmp_dir}/ack-0.ndjson" >"${tmp_dir}/case/placed.ndjson"
! traded_keys_placed_as_expected "${tmp_dir}/case" || fail 'keys in other partitions were accepted'

# --- The verdict ---------------------------------------------------------------------------------

# The record of change NUMBER, as the run writes it.
change_record() {
    rm -f "${tmp_dir}/steps.ndjson"
    traded_keys_record_step "${tmp_dir}" "change $1" "$2" "$3" 0
    cat "${tmp_dir}/steps.ndjson"
}
# Judges the delivered readings PLACED and the pairs PAIRS against the accepted readings, which
# ACK and NO_ACK hold, after the changes the remaining arguments record.
verdict() {
    local placed="$1"
    local pairs="$2"
    local ack="$3"
    local no_ack="$4"
    shift 4
    printf '%s\n' "$@" >"${tmp_dir}/steps.ndjson"
    jq -c '.record' "${placed}" >"${tmp_dir}/delivered.ndjson"
    local status=0
    "${chaos_dir}/verify-strict-delivery.sh" --output "${tmp_dir}/delivered.ndjson" \
        --result "${tmp_dir}/delivery.json" --source "ack=${ack}" --source "no-ack=${no_ack}" \
        >"${tmp_dir}/delivery.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "the strict verdict could not judge ${placed}: $(cat "${tmp_dir}/delivery.txt")"
    expected_pairs "${ack}" "${no_ack}" >"${tmp_dir}/judged-pairs.ndjson"
    status=0
    "${chaos_dir}/verify-ledger.sh" "${tmp_dir}/judged-pairs.ndjson" "${pairs}" "${tmp_dir}/pairs.json" \
        >"${tmp_dir}/pairs.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "the ledger verifier could not judge ${pairs}: $(cat "${tmp_dir}/pairs.txt")"
    jq -n --arg scenario "${scenario}" --slurpfile steps "${tmp_dir}/steps.ndjson" \
        --slurpfile delivery "${tmp_dir}/delivery.json" --slurpfile placed "${placed}" \
        --slurpfile pairs "${tmp_dir}/pairs.json" \
        -f "${chaos_dir}/verify-traded-keys.jq"
}
ack="${tmp_dir}/accepted-ack.ndjson"
no_ack="${tmp_dir}/accepted-no_ack.ndjson"
healthy=("$(change_record 1 true true)" "$(change_record 2 true true)")
placed "${tmp_dir}/accepted.ndjson" >"${tmp_dir}/placed.ndjson"

verdict "${tmp_dir}/placed.ndjson" "${tmp_dir}/expected-pairs.ndjson" "${ack}" "${no_ack}" "${healthy[@]}" \
    | jq -e '.scenario == "traded-keys" and .verdict_file == "traded-keys/verdict.json"
        and .verdict == "pass" and .symptoms == []' >/dev/null \
    || fail 'the exact ledgers did not pass'

# The defect: two partitions wait for each other, so no reading of a late customer arrives, their
# windows stay open and the change never ends.
cat "${tmp_dir}"/ack-[01].ndjson >"${tmp_dir}/stalled-ack.ndjson"
cat "${tmp_dir}"/no_ack-[01].ndjson >"${tmp_dir}/stalled-no_ack.ndjson"
placed "${tmp_dir}"/{ack,no_ack}-{0,1-early}.ndjson >"${tmp_dir}/stalled-placed.ndjson"
expected_pairs "${tmp_dir}"/{ack,no_ack}-{0,1-early}.ndjson >"${tmp_dir}/early-pairs.ndjson"
verdict "${tmp_dir}/stalled-placed.ndjson" "${tmp_dir}/early-pairs.ndjson" "${tmp_dir}/stalled-ack.ndjson" \
    "${tmp_dir}/stalled-no_ack.ndjson" "$(change_record 1 false false)" \
    | jq -e '.verdict == "fail"
        and (.symptoms | map([.name, .step])) == [["records-stalled", "change 1"],
            ["change-not-ended", "change 1"], ["missing-records", null], ["window-results", null]]
        and (.symptoms[2].sources | map(.count)) == [144, 144]' >/dev/null \
    || fail 'partitions that wait for each other are not named by the stall, the open change and what is missing'

verdict "${tmp_dir}/placed.ndjson" "${tmp_dir}/expected-pairs.ndjson" "${ack}" "${no_ack}" \
    "$(change_record 1 true true)" "$(change_record 2 true false)" \
    | jq -e '.verdict == "fail"
        and (.symptoms | map([.name, .step])) == [["change-not-ended", "change 2"]]' >/dev/null \
    || fail 'a change that delivers everything and never ends is not a symptom of its own'

{ cat "${tmp_dir}/placed.ndjson"; head -n 1 "${tmp_dir}/placed.ndjson"; } >"${tmp_dir}/repeated.ndjson"
verdict "${tmp_dir}/repeated.ndjson" "${tmp_dir}/expected-pairs.ndjson" "${ack}" "${no_ack}" "${healthy[@]}" \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name)) == ["duplicate-records"]' >/dev/null \
    || fail 'a reading delivered twice is not a duplicate-records symptom'

jq -c 'if .record.event_id == "run-traded-ack-6-1" then .partition = 2 else . end' \
    "${tmp_dir}/placed.ndjson" >"${tmp_dir}/former-partition.ndjson"
verdict "${tmp_dir}/former-partition.ndjson" "${tmp_dir}/expected-pairs.ndjson" "${ack}" "${no_ack}" "${healthy[@]}" \
    | jq -e '.verdict == "fail"
        and .symptoms == [{name: "misplaced-records", event_ids: ["run-traded-ack-6-1"]}]' >/dev/null \
    || fail 'a reading that left its former partition after the change is not named'

# A window whose row did not follow its key begins again with the reading after the change.
jq -c 'if .event_id == "run-traded-ack-6-1"
       then .content = "run-traded-ack-6-1" | .event_id = "run-traded-ack-6-2" | .sequence = 2 else . end' \
    "${tmp_dir}/expected-pairs.ndjson" >"${tmp_dir}/restarted-pairs.ndjson"
verdict "${tmp_dir}/placed.ndjson" "${tmp_dir}/restarted-pairs.ndjson" "${ack}" "${no_ack}" "${healthy[@]}" \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name)) == ["window-results"]' >/dev/null \
    || fail 'a window that lost its row in the change is not a window-results symptom'

printf 'traded-keys self-test passed\n'
