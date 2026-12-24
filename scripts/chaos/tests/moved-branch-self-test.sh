#!/usr/bin/env bash
set -euo pipefail

# Self-test of the moved-branch scenario: its option checks, its record generator, the moves it waits
# for before the crash and after it, the results it expects from the accepted records, the readings it
# names as lost, and its strict verdict over synthetic ledgers. Every check runs without Docker or a
# product image.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'moved-branch self-test failed: %s\n' "$*" >&2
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

grep -Fq 'moved-branch' <<<"$("${chaos_dir}/chaos.sh" list)" || fail 'scenario list omits moved-branch'
expect_setup_rejection 'moved-branch rejects other faults' \
    '--fault for moved-branch must be none or follower-link' \
    "${chaos_dir}/run-baseline.sh" --scenario moved-branch --image fixture --fault owner-crash
expect_setup_rejection 'an expected failure names a symptom of the scenario' \
    'moved-branch names no symptom returning-row-lost' \
    "${chaos_dir}/run-baseline.sh" --scenario moved-branch --image fixture \
    --expect-failure readings-lost,returning-row-lost

# --- The record generator ------------------------------------------------------------------------

for step in first move completion; do
    jq -nc --arg run_id run --arg step "${step}" -f "${chaos_dir}/fixtures/generate-moved-branch.jq" \
        >"${tmp_dir}/${step}.ndjson"
done
jq -e -s 'map([.branch_name, .sequence]) == [["beta", 1], ["gamma", 1], ["delta", 1], ["alpha", 1], ["acme", 1]]' \
    "${tmp_dir}/first.ndjson" >/dev/null || fail 'the first step does not start every branch'
jq -e -s 'map([.branch_name, .sequence]) == [["beta", 2], ["gamma", 2], ["delta", 2]]' \
    "${tmp_dir}/move.ndjson" >/dev/null || fail 'the move step does not leave alpha and acme silent'
jq -e -s '
    map([.branch_name, .sequence])[:7]
        == [["beta", 3], ["gamma", 3], ["delta", 3], ["alpha", 2], ["acme", 2], ["beta", 4], ["gamma", 4]]
    and (group_by(.branch_name) | map({(.[0].branch_name): map(.sequence)}) | add)
        == {acme: [2, 3], alpha: [2, 3], beta: [3, 4, 5], delta: [3, 4, 5], gamma: [3, 4, 5]}
' "${tmp_dir}/completion.ndjson" >/dev/null || fail 'the completion step does not continue every branch in turn'
cat "${tmp_dir}"/{first,move,completion}.ndjson >"${tmp_dir}/accepted.ndjson"
jq -e -s '(map(.event_id) | unique | length) == 21 and all(.value == .sequence)
    and .[0].event_id == "run-moved-beta-1"' "${tmp_dir}/accepted.ndjson" >/dev/null \
    || fail 'two records share an event id, or a value is not its sequence'

# --- The moves -----------------------------------------------------------------------------------

(
    # The rules read one description, which the test writes in place of the CLI's answer.
    script_dir="${chaos_dir}"
    artifact_dir="${tmp_dir}"
    # shellcheck source=../moved-branch-scenario.sh
    source "${chaos_dir}/moved-branch-scenario.sh"
    description="${tmp_dir}/description.txt"
    run_cli() {
        [[ "$1" == chaos_moved && "$2" == 'DESCRIBE PARAMETRIZER by_moved_key;' ]] || return 1
        cat "${description}"
    }
    # The window's partitions with the COUNTS of partition CHANGED in place of the settled ones.
    describe_moves() {
        local changed="$1"
        local counts="$2"
        printf '%s\n' 'parametrizer: by_moved_key' 'partitions: 8' 'partition epoch: 2' 'previous partitions: 4'
        local partition settled
        for partition in 0 1 2 3 4 5 6 7; do
            settled="${moved_branch_counts[${partition}]:-held=0 claiming=0 waiting=0 claimed=0}"
            if [[ "${partition}" == "${changed}" ]]; then
                settled="${counts}"
            fi
            printf 'window_processor moved_window partition %s: owner=node-1 %s\n' "${partition}" "${settled}"
        done
    }
    taken_over() {
        moved_branch_taken_over "${tmp_dir}/taken-over.txt"
    }

    describe_moves none '' >"${description}"
    taken_over || fail 'the settled moves are not taken as such'
    describe_moves 7 'held=0 claiming=0 waiting=0 claimed=1' >"${description}"
    taken_over && fail 'one branch of two in partition 7 passes for both'
    describe_moves 4 'held=0 claiming=0 waiting=1 claimed=1' >"${description}"
    taken_over && fail 'a reading that still waits for its branch passes for a settled move'
    describe_moves 3 'held=1 claiming=0 waiting=0 claimed=0' >"${description}"
    taken_over && fail 'a former partition that still holds a branch passes for one that gave it up'
    describe_moves 2 'held=0 claiming=0 waiting=0 claimed=0' >"${description}"
    taken_over && fail 'alpha may move before the crash'
    describe_moves none '' | grep -v '^previous partitions' >"${description}"
    taken_over && fail 'a change that finished passes for an open one'

    finished() {
        moved_branch_change_finished "${tmp_dir}/finished.txt"
    }
    finished || fail 'a parametrizer without previous partitions still changes'
    describe_moves none '' >"${description}"
    finished && fail 'a change with previous partitions passes for a finished one'
    printf '%s\n' 'partitions: 4' 'partition epoch: 1' >"${description}"
    finished && fail 'a change that never began passes for a finished one'
    run_cli() {
        return 1
    }
    finished && fail 'a refused description passes for a finished change'
    exit 0
) || exit 1

# --- The expected results ------------------------------------------------------------------------

results() {
    jq -sc -f "${chaos_dir}/window-readings-expected.jq"
}
results <"${tmp_dir}/accepted.ndjson" >"${tmp_dir}/expected.ndjson"
jq -e -s '
    map({branch_name, sequence, samples, total, readings: (.readings | length)})
    == [("acme", "alpha", "beta", "delta", "gamma")
        | {branch_name: ., sequence: 3, samples: 3, total: 6, readings: 3}]
' "${tmp_dir}/expected.ndjson" >/dev/null \
    || fail 'the expected results are not the first three readings of every branch'

# --- The verdict ---------------------------------------------------------------------------------

# The verdict over the OBSERVED results, after a change that FINISHED or not.
verdict() {
    local observed="$1"
    local finished="$2"
    local status=0
    "${chaos_dir}/verify-ledger.sh" "${tmp_dir}/expected.ndjson" "${observed}" "${tmp_dir}/ledger.json" \
        >"${tmp_dir}/ledger.txt" 2>&1 || status=$?
    ((status <= 1)) || fail "verify-ledger could not judge ${observed}: $(cat "${tmp_dir}/ledger.txt")"
    jq -nc --slurpfile accepted "${tmp_dir}/accepted.ndjson" --slurpfile totals "${observed}" \
        -f "${chaos_dir}/window-readings-lost.jq" >"${tmp_dir}/lost.json"
    jq -n --argjson finished "${finished}" '{finished: $finished}' >"${tmp_dir}/change.json"
    jq -n --slurpfile totals "${tmp_dir}/ledger.json" --slurpfile lost "${tmp_dir}/lost.json" \
        --slurpfile change "${tmp_dir}/change.json" -f "${chaos_dir}/verify-moved-branch.jq"
}

verdict "${tmp_dir}/expected.ndjson" true | jq -e '.verdict == "pass" and .symptoms == []' >/dev/null \
    || fail 'the exact ledger did not pass'

# New partitions that asked the former ones for the windows again went on without the readings they
# had added.
jq -c 'select(.event_id | test("^run-moved-(beta|gamma|delta)-2$") | not)' "${tmp_dir}/accepted.ndjson" \
    | results >"${tmp_dir}/claimed-again.ndjson"
verdict "${tmp_dir}/claimed-again.ndjson" true | jq -e '
    .verdict == "fail" and .symptoms == [{name: "window-results"},
        {name: "readings-lost", readings: ["run-moved-beta-2", "run-moved-gamma-2", "run-moved-delta-2"]}]
' >/dev/null || fail 'the lost readings are not named by window-results and readings-lost'

# A new partition that started beta from nothing went on without both earlier readings.
jq -c 'select(.event_id | test("^run-moved-beta-[12]$") | not)' "${tmp_dir}/accepted.ndjson" \
    | results >"${tmp_dir}/started-empty.ndjson"
verdict "${tmp_dir}/started-empty.ndjson" true | jq -e '
    .symptoms == [{name: "window-results"},
        {name: "readings-lost", readings: ["run-moved-beta-1", "run-moved-beta-2"]}]
' >/dev/null || fail 'a branch that started from nothing does not name both its lost readings'

{ cat "${tmp_dir}/expected.ndjson"; head -1 "${tmp_dir}/expected.ndjson"; } >"${tmp_dir}/duplicate.ndjson"
verdict "${tmp_dir}/duplicate.ndjson" true \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name) == ["window-results"])' >/dev/null \
    || fail 'a result produced twice is not a window-results symptom'

jq -c 'if .branch_name == "acme" then .total += 1 else . end' "${tmp_dir}/expected.ndjson" \
    >"${tmp_dir}/changed.ndjson"
verdict "${tmp_dir}/changed.ndjson" true \
    | jq -e '.verdict == "fail" and (.symptoms | map(.name) == ["window-results"])' >/dev/null \
    || fail 'a result whose total differs from its readings is not a window-results symptom'

verdict "${tmp_dir}/expected.ndjson" false \
    | jq -e '.verdict == "fail" and .symptoms == [{name: "change-unfinished"}]' >/dev/null \
    || fail 'a partition change that never finished is not a change-unfinished symptom'

printf 'moved-branch self-test passed\n'
