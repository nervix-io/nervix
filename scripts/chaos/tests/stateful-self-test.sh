#!/usr/bin/env bash
set -euo pipefail

# Self-test of the stateful and domain-time scenarios: their option checks, every processor verdict
# of verify-state-evidence.sh and every clock and window verdict of verify-clock-evidence.sh on
# passing evidence, on wrong-branch state and content, on incorrect restoration, on the permitted
# replay and volatile deviations, and on evidence that does not exercise the contract.

chaos_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
state="${chaos_dir}/verify-state-evidence.sh"
clock="${chaos_dir}/verify-clock-evidence.sh"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fail() {
    printf 'stateful self-test failed: %s\n' "$*" >&2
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
        || fail "${case_name} did not explain the rejected option"
}

# Runs a verifier that must accept its evidence.
expect_pass() {
    local case_name="$1"
    shift
    "$@" >"${tmp_dir}/pass.out" 2>&1 \
        || fail "${case_name} was rejected: $(cat "${tmp_dir}/pass.out")"
}

# Runs a verifier that must reject its evidence with verdict 1 and name FAILURE among its failures.
expect_failure() {
    local case_name="$1"
    local failure="$2"
    local result="$3"
    shift 3
    local status=0
    "$@" >"${tmp_dir}/failure.out" 2>&1 || status=$?
    [[ "${status}" -eq 1 ]] || fail "${case_name} returned ${status}, expected verdict 1"
    jq -e --arg failure "${failure}" 'any(.failures[]; contains($failure))' "${result}" >/dev/null \
        || fail "${case_name} did not report '${failure}': $(jq -c '.failures' "${result}")"
}

list_output="$("${chaos_dir}/chaos.sh" list)"
for scenario in stateful domain-time; do
    grep -Fq "${scenario}" <<<"${list_output}" || fail "scenario list omits ${scenario}"
done
expect_setup_rejection 'stateful fault is validated' '--fault for stateful must be none, owner-crash' \
    "${chaos_dir}/run-baseline.sh" --scenario stateful --image fixture --fault voter-crash
expect_setup_rejection 'domain-time fault is validated' '--fault for domain-time must be none, voter-crash' \
    "${chaos_dir}/run-baseline.sh" --scenario domain-time --image fixture --fault owner-crash
expect_setup_rejection 'one node supports only restart faults' 'owner-crash requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario stateful --image fixture --nodes 1 --fault owner-crash
expect_setup_rejection 'one node rejects voter rotations' 'voter-stop requires --nodes 3' \
    "${chaos_dir}/run-baseline.sh" --scenario domain-time --image fixture --nodes 1 --fault voter-stop
expect_setup_rejection 'other scenarios reject --fault' '--fault applies only to stateful, repartition, moved-branch, database-failure, endpoints, binding-endpoints, lifetimes, domain-time, backup-fault and restore-fault' \
    "${chaos_dir}/run-baseline.sh" --scenario baseline --image fixture --fault none
expect_setup_rejection 'other scenarios reject state partitions' '--state-partitions applies only to stateful' \
    "${chaos_dir}/run-baseline.sh" --scenario baseline --image fixture --state-partitions 4
expect_setup_rejection 'the stateful fixture bounds its partition choices' '--state-partitions must be 1 or 4' \
    "${chaos_dir}/run-baseline.sh" --scenario stateful --image fixture --state-partitions 2

(
    script_dir="${chaos_dir}"
    artifact_dir="${tmp_dir}/domain-round"
    domain_time_case_dir="${artifact_dir}/domain-time"
    scenario=domain-time
    # shellcheck source=../domain-time-scenario.sh
    source "${chaos_dir}/domain-time-scenario.sh"
    node_hosts=(nervix-1 nervix-2 nervix-3)
    node_count=3
    phase() { :; }
    wait_for() { shift 2; "$@"; }
    cluster_settled_and_connected() { :; }
    check_support_containers() { :; }
    cli_command() { printf '%s\n' "$1" >>"${tmp_dir}/domain-preparation.txt"; }
    domain_time_place() { printf 'place %s\n' "$1" >>"${tmp_dir}/domain-preparation.txt"; }
    node_fault_pause() { printf 'pause %s\n' "$2" >>"${tmp_dir}/domain-preparation.txt"; }
    node_fault_stop() { printf 'stop %s\n' "$2" >>"${tmp_dir}/domain-preparation.txt"; }
    domain_time_recover() { :; }

    fault=voter-pause
    domain_time_voter_round 1 nervix-1 30
    [[ "$(<"${tmp_dir}/domain-preparation.txt")" == $'DRAIN NODE node-1;\nUNCORDON NODE node-1;\nplace node-2\npause nervix-1' ]] \
        || fail 'the clock test did not move all ownership off the voter before pausing it'

    : >"${tmp_dir}/domain-preparation.txt"
    fault=voter-stop
    domain_time_voter_round 1 nervix-1 8
    [[ "$(<"${tmp_dir}/domain-preparation.txt")" == $'place node-1\nstop nervix-1' ]] \
        || fail 'the graceful stop did not start with the paced graph on the stopped voter'
)

# One hundred and twenty stateful records: sequences below 52 precede the milestone, 52 through 59
# form the volatile interval and the rest were produced after recovery. Each branch then holds 26
# rows at the milestone, two of them in an open window of 12.
input="${tmp_dir}/input.ndjson"
jq -nc --arg run_id self --argjson count 120 -f "${chaos_dir}/fixtures/generate-stateful.jq" >"${input}"
boundaries() {
    local fault="$1"
    local unique="$2"
    local windows="$3"
    local enriched="$4"
    local counted="$5"
    local output="$6"
    jq -n --arg fault "${fault}" --argjson unique "${unique}" --argjson windows "${windows}" \
        --argjson enriched "${enriched}" --argjson counted "${counted}" '
        {fault: $fault, milestone_records: 52, recovered_records: 60,
         pre_fault_outputs: {chaos_unique_output: $unique, chaos_window_output: $windows,
                             chaos_enriched_output: $enriched, chaos_counted_output: $counted},
         profiles: {loaded: 1, milestone: 2, volatile: 3}}' >"${output}"
}

# The exact outputs of a run without a fault.
jq -c -s '
    (map({key: (.branch_name + "/" + .dedup_key), value: .sequence}) | group_by(.key)
     | map({key: .[0].key, value: (map(.value) | min)}) | from_entries) as $first
    | .[] | select(.sequence == $first[.branch_name + "/" + .dedup_key])' "${input}" >"${tmp_dir}/unique.ndjson"
jq -c -s '
    group_by(.branch_name)[] | sort_by(.branch_index) | . as $rows
    | range(0; (length / 12 | floor)) as $window
    | $rows[($window * 12):($window * 12 + 12)]
    | {branch_name: .[0].branch_name, records: length, first_index: .[0].branch_index,
       last_index: .[-1].branch_index,
       membership: (map(pow(4; .branch_index % 24)) | add), sequence_sum: (map(.sequence) | add),
       sequences: map(.sequence), sequence_vector: map(.sequence),
       first_sequence: .[0].sequence, last_sequence: .[-1].sequence}' \
    "${input}" >"${tmp_dir}/windows-by-branch.ndjson"
jq -c -s 'sort_by(.last_index, .branch_name)[]' "${tmp_dir}/windows-by-branch.ndjson" >"${tmp_dir}/windows.ndjson"
jq -c '. + {profile_branch: .branch_name, profile_version: (if .sequence < 40 then 1 else 2 end)}' \
    "${input}" >"${tmp_dir}/enriched.ndjson"
jq -c '. + {branch_count: .branch_index}' "${input}" >"${tmp_dir}/counted.ndjson"
# The stateful inferencer counts the rows each branch's state reflects, one output per row.
jq -c '{branch_name, score: [.branch_index]}' "${input}" >"${tmp_dir}/inferred.ndjson"
unique_count="$(wc -l <"${tmp_dir}/unique.ndjson")"
boundaries none "${unique_count}" 10 120 120 "${tmp_dir}/none.json"
for mode in dedup window enrich counter inferencer; do
    case "${mode}" in
        dedup) output="${tmp_dir}/unique.ndjson" ;;
        window) output="${tmp_dir}/windows.ndjson" ;;
        enrich) output="${tmp_dir}/enriched.ndjson" ;;
        counter) output="${tmp_dir}/counted.ndjson" ;;
        inferencer) output="${tmp_dir}/inferred.ndjson" ;;
    esac
    expect_pass "exact ${mode} output without a fault" "${state}" "${mode}" --input "${input}" \
        --output "${output}" --boundaries "${tmp_dir}/none.json" --result "${tmp_dir}/${mode}.json"
done

# Outputs emitted before a fault at sequence 56: every record below it, and the windows that closed.
pre_unique="$(jq -s 'map(select(.sequence < 56)) | length' "${tmp_dir}/unique.ndjson")"
boundaries owner-crash "${pre_unique}" 4 56 56 "${tmp_dir}/crash.json"

# Deduplicator verdicts.
expect_pass 'deduplicator output after a fault' "${state}" dedup --input "${input}" \
    --output "${tmp_dir}/unique.ndjson" --boundaries "${tmp_dir}/crash.json" --result "${tmp_dir}/dedup.json"
jq -e '.durability.later_occurrences_of_milestone_keys_after_recovery > 0' "${tmp_dir}/dedup.json" >/dev/null \
    || fail 'the deduplicator verdict did not count the milestone keys probed after recovery'
jq -c 'if .event_id == "self-state-10" then .branch_name = "beta" else . end' "${tmp_dir}/unique.ndjson" \
    >"${tmp_dir}/dedup-wrong-branch.ndjson"
expect_failure 'deduplicator output of the wrong branch' 'wrong content or branch' "${tmp_dir}/dedup.json" \
    "${state}" dedup --input "${input}" --output "${tmp_dir}/dedup-wrong-branch.ndjson" \
    --boundaries "${tmp_dir}/crash.json" --result "${tmp_dir}/dedup.json"
jq -c 'select(.event_id != "self-state-3")' "${tmp_dir}/unique.ndjson" >"${tmp_dir}/dedup-missing.ndjson"
expect_failure 'deduplicator lost a first occurrence' 'first occurrences missing' "${tmp_dir}/dedup.json" \
    "${state}" dedup --input "${input}" --output "${tmp_dir}/dedup-missing.ndjson" \
    --boundaries "${tmp_dir}/crash.json" --result "${tmp_dir}/dedup.json"
# Sequence 78 is alpha's index 40, whose key alpha first used at index 17, before the milestone.
{ cat "${tmp_dir}/unique.ndjson"; jq -c 'select(.sequence == 78)' "${input}"; } >"${tmp_dir}/dedup-forgotten.ndjson"
expect_failure 'deduplicator forgot a key durable at the milestone' 'seen before the milestone passed' \
    "${tmp_dir}/dedup.json" "${state}" dedup --input "${input}" --output "${tmp_dir}/dedup-forgotten.ndjson" \
    --boundaries "${tmp_dir}/crash.json" --result "${tmp_dir}/dedup.json"
# Sequence 86 is alpha's index 44, whose key alpha first used at index 41, after recovery.
{ cat "${tmp_dir}/unique.ndjson"; jq -c 'select(.sequence == 86)' "${input}"; } >"${tmp_dir}/dedup-recovered.ndjson"
expect_failure 'deduplicator forgot a key first seen after recovery' 'first seen after recovery passed' \
    "${tmp_dir}/dedup.json" "${state}" dedup --input "${input}" --output "${tmp_dir}/dedup-recovered.ndjson" \
    --boundaries "${tmp_dir}/crash.json" --result "${tmp_dir}/dedup.json"
# Sequence 62 is alpha's index 32, whose key alpha first used at index 29, sequence 56: volatile.
{ cat "${tmp_dir}/unique.ndjson"; jq -c 'select(.sequence == 62)' "${input}"; } >"${tmp_dir}/dedup-volatile.ndjson"
expect_pass 'deduplicator forgot a key of the volatile interval' "${state}" dedup --input "${input}" \
    --output "${tmp_dir}/dedup-volatile.ndjson" --boundaries "${tmp_dir}/crash.json" --result "${tmp_dir}/dedup.json"
jq -e '.volatile_reemissions == 1' "${tmp_dir}/dedup.json" >/dev/null \
    || fail 'the deduplicator verdict did not count the volatile re-emission separately'
{ cat "${tmp_dir}/unique.ndjson"; jq -c 'select(.sequence == 56)' "${tmp_dir}/unique.ndjson"; } \
    >"${tmp_dir}/dedup-replay.ndjson"
expect_pass 'deduplicator replayed a record after the fault' "${state}" dedup --input "${input}" \
    --output "${tmp_dir}/dedup-replay.ndjson" --boundaries "${tmp_dir}/crash.json" --result "${tmp_dir}/dedup.json"
jq -e '.replay_duplicates.records == 1' "${tmp_dir}/dedup.json" >/dev/null \
    || fail 'the deduplicator verdict did not count the replay duplicate separately'
expect_failure 'deduplicator replayed a record without a fault' 'emitted twice while no fault' \
    "${tmp_dir}/dedup.json" "${state}" dedup --input "${input}" --output "${tmp_dir}/dedup-replay.ndjson" \
    --boundaries "${tmp_dir}/none.json" --result "${tmp_dir}/dedup.json"
jq -c 'select(.sequence < 60)' "${input}" >"${tmp_dir}/input-short.ndjson"
jq -c 'select(.sequence < 60)' "${tmp_dir}/unique.ndjson" >"${tmp_dir}/unique-short.ndjson"
expect_failure 'deduplicator run without a probe after recovery' 'durability is unverified' \
    "${tmp_dir}/dedup.json" "${state}" dedup --input "${tmp_dir}/input-short.ndjson" \
    --output "${tmp_dir}/unique-short.ndjson" --boundaries "${tmp_dir}/crash.json" --result "${tmp_dir}/dedup.json"

# Window verdicts. Alpha's window of indexes 25 through 36 held 25 and 26 open at the milestone.
expect_pass 'window output after a fault' "${state}" window --input "${input}" \
    --output "${tmp_dir}/windows.ndjson" --boundaries "${tmp_dir}/crash.json" --result "${tmp_dir}/window.json"
jq -e '.durability.rows_open_at_milestone == 4 and .durability.restored_after_fault == 4' \
    "${tmp_dir}/window.json" >/dev/null || fail 'the window verdict did not cite the rows open at the milestone'
window_edit() {
    local filter="$1"
    local output="$2"
    jq -c --argjson input "$(jq -s '.' "${input}")" "${filter}" "${tmp_dir}/windows.ndjson" >"${output}"
}
window_edit 'if .branch_name == "alpha" and .first_index == 25
             then .sequences |= reverse else . end' "${tmp_dir}/window-reversed-list.ndjson"
expect_failure 'window collected its rows in reverse order' 'collected sequence' \
    "${tmp_dir}/window.json" "${state}" window --input "${input}" \
    --output "${tmp_dir}/window-reversed-list.ndjson" --boundaries "${tmp_dir}/crash.json" \
    --result "${tmp_dir}/window.json"
for corruption in '.sequences = .sequences[1:]' '.sequences = null' '.sequences[5] += 1' '.sequences = 7'; do
    window_edit "if .branch_name == \"alpha\" and .first_index == 25 then ${corruption} else . end" \
        "${tmp_dir}/window-corrupt-list.ndjson"
    expect_failure "window collected sequence corruption: ${corruption}" 'collected sequence' \
        "${tmp_dir}/window.json" "${state}" window --input "${input}" \
        --output "${tmp_dir}/window-corrupt-list.ndjson" --boundaries "${tmp_dir}/crash.json" \
        --result "${tmp_dir}/window.json"
done
# Alpha's index 31 is sequence 60; beta's index 31 is 61. Swapping the row leaves the membership.
window_edit 'if .branch_name == "alpha" and .first_index == 25 then .sequence_sum += 1 else . end' \
    "${tmp_dir}/window-wrong-branch.ndjson"
expect_failure 'window aggregated a row of the other branch' 'another branch or a wrong sum' \
    "${tmp_dir}/window.json" "${state}" window --input "${input}" --output "${tmp_dir}/window-wrong-branch.ndjson" \
    --boundaries "${tmp_dir}/crash.json" --result "${tmp_dir}/window.json"
# Index 25 of alpha, sequence 48, aggregated twice: once restored and once more, outside a replay.
window_edit 'if .branch_name == "alpha" and .first_index == 25
             then .membership += pow(4; 25 % 24) | .sequence_sum += 48 | .records += 1 | .last_index = 36
             else . end' "${tmp_dir}/window-double.ndjson"
expect_failure 'window aggregated a pre-milestone row twice' 'aggregated more than once' \
    "${tmp_dir}/window.json" "${state}" window --input "${input}" --output "${tmp_dir}/window-double.ndjson" \
    --boundaries "${tmp_dir}/crash.json" --result "${tmp_dir}/window.json"
# Index 25 of alpha lost from the restored window: the window closes one row later instead.
window_edit 'if .branch_name == "alpha" and .first_index == 25
             then .membership -= pow(4; 25 % 24) | .sequence_sum -= 48 | .first_index = 26
                  | .membership += pow(4; 37 % 24) | .sequence_sum += 72 | .last_index = 37
             elif .branch_name == "alpha" and .first_index == 37
             then .membership -= pow(4; 37 % 24) | .sequence_sum -= 72 | .first_index = 38
                  | .membership += pow(4; 49 % 24) | .sequence_sum += 96 | .last_index = 49
             elif .branch_name == "alpha" and .first_index == 49
             then .membership -= pow(4; 49 % 24) | .sequence_sum -= 96 | .first_index = 50
             else . end' "${tmp_dir}/window-lost.ndjson"
jq -c 'if .branch_name == "alpha" and .first_index == 50 then .records = 12 | .last_index = 61
       | .membership += pow(4; 61 % 24) | .sequence_sum += 120 else . end' "${tmp_dir}/window-lost.ndjson" \
    >"${tmp_dir}/window-lost-closed.ndjson"
jq -c 'select(.sequence < 120)' "${input}" >"${tmp_dir}/input-window-lost.ndjson"
jq -nc --arg run_id self --argjson count 122 -f "${chaos_dir}/fixtures/generate-stateful.jq" \
    >"${tmp_dir}/input-window-lost.ndjson"
expect_failure 'window lost a row admitted before the milestone' 'admitted before the milestone were lost' \
    "${tmp_dir}/window.json" "${state}" window --input "${tmp_dir}/input-window-lost.ndjson" \
    --output "${tmp_dir}/window-lost-closed.ndjson" --boundaries "${tmp_dir}/crash.json" --result "${tmp_dir}/window.json"
# Index 27 of alpha, sequence 52, replayed into its window: a volatile row may be aggregated twice.
window_edit 'if .branch_name == "alpha" and .first_index == 25
             then .membership += pow(4; 27 % 24) | .sequence_sum += 52 | .records += 1 else . end' \
    "${tmp_dir}/window-replay.ndjson"
jq -c 'if .records == 13 then .records = 12 | .membership -= pow(4; 36 % 24) | .sequence_sum -= 70
       | .last_index = 35 else . end' "${tmp_dir}/window-replay.ndjson" >"${tmp_dir}/window-replay-12.ndjson"
jq -c 'if .branch_name == "alpha" and .first_index == 25
       then .sequences = ([48, 50, 52, 52] + [range(54; 70; 2)])
       elif .branch_name == "alpha" and .first_index == 37
       then .first_index = 36 | .membership += pow(4; 36 % 24) - pow(4; 48 % 24) | .sequence_sum += 70 - 94
            | .sequences = [range(70; 94; 2)]
            | .last_index = 47
       elif .branch_name == "alpha" and .first_index == 49
       then .first_index = 48 | .membership += pow(4; 48 % 24) - pow(4; 60 % 24) | .sequence_sum += 94 - 118
            | .last_index = 59 | .sequences = [range(94; 118; 2)]
       else . end
       | .sequence_vector = .sequences | .first_sequence = .sequences[0] | .last_sequence = .sequences[-1]' \
    "${tmp_dir}/window-replay-12.ndjson" >"${tmp_dir}/window-replay-shifted.ndjson"
expect_pass 'window replayed a row of the volatile interval' "${state}" window --input "${input}" \
    --output "${tmp_dir}/window-replay-shifted.ndjson" --boundaries "${tmp_dir}/crash.json" \
    --result "${tmp_dir}/window.json"
jq -e '.replay_duplicates.rows == 1' "${tmp_dir}/window.json" >/dev/null \
    || fail 'the window verdict did not count the replayed volatile row separately'
# A restored prefix can already contain two volatile inputs when their source replays both.
# Their second appearances follow that prefix; sorting every occurrence would reject valid state.
window_edit 'if .branch_name == "alpha" and .first_index == 25
             then .membership += pow(4; 27 % 24) + pow(4; 28 % 24) - pow(4; 35 % 24) - pow(4; 36 % 24)
                  | .sequence_sum += 52 + 54 - 68 - 70 | .last_index = 34
                  | .sequences = ([48, 50, 52, 54, 52, 54] + [range(56; 68; 2)])
             elif .branch_name == "alpha" and .first_index == 37
             then .membership += pow(4; 35 % 24) + pow(4; 36 % 24) - pow(4; 47 % 24) - pow(4; 48 % 24)
                  | .sequence_sum += 68 + 70 - 92 - 94 | .first_index = 35 | .last_index = 46
                  | .sequences = [range(68; 92; 2)]
             elif .branch_name == "alpha" and .first_index == 49
             then .membership += pow(4; 47 % 24) + pow(4; 48 % 24) - pow(4; 59 % 24) - pow(4; 60 % 24)
                  | .sequence_sum += 92 + 94 - 116 - 118 | .first_index = 47 | .last_index = 58
                  | .sequences = [range(92; 116; 2)]
             else . end
             | .sequence_vector = .sequences | .first_sequence = .sequences[0] | .last_sequence = .sequences[-1]' \
    "${tmp_dir}/window-replayed-prefix.ndjson"
expect_pass 'window retained a prefix before two volatile inputs replayed' "${state}" window --input "${input}" \
    --output "${tmp_dir}/window-replayed-prefix.ndjson" --boundaries "${tmp_dir}/crash.json" \
    --result "${tmp_dir}/window.json"
jq -e '.replay_duplicates.rows == 2' "${tmp_dir}/window.json" >/dev/null \
    || fail 'the window verdict did not count both replayed volatile inputs'
# A replay can cross a window boundary: the next window keeps its tail before the prefix repeats.
jq -c -s '
    . as $input
    | [$input[] | select(.branch_name == "alpha")] as $alpha
    | [[$alpha[] | .,
          (if .sequence == 58 then range(0; 3) | $alpha[] | select(.sequence >= 52 and .sequence <= 58)
           else empty end)],
       [$input[] | select(.branch_name == "beta")]][] as $branch
    | range(0; ($branch | length); 12) as $start
    | $branch[$start:$start + 12]
    | {branch_name: .[0].branch_name, records: length,
       first_index: (map(.branch_index) | min), last_index: (map(.branch_index) | max),
       membership: (map(pow(4; .branch_index % 24)) | add), sequence_sum: (map(.sequence) | add),
       sequences: map(.sequence), sequence_vector: map(.sequence),
       first_sequence: .[0].sequence, last_sequence: .[-1].sequence}' \
    "${input}" >"${tmp_dir}/window-replay-across-boundary.ndjson"
jq -c -s 'sort_by(.last_index, .branch_name)[]' "${tmp_dir}/window-replay-across-boundary.ndjson" \
    >"${tmp_dir}/window-replay-across-boundary-ordered.ndjson"
expect_pass 'window retained a tail before a volatile prefix replay crossed its boundary' \
    "${state}" window --input "${input}" --output "${tmp_dir}/window-replay-across-boundary-ordered.ndjson" \
    --boundaries "${tmp_dir}/crash.json" --result "${tmp_dir}/window.json"
jq -e '.replay_duplicates.rows == 12' "${tmp_dir}/window.json" >/dev/null \
    || fail 'the boundary replay verdict did not count all repeated volatile inputs'
# Keep the multiset and endpoints, but exchange two interior rows of the replayed prefix.
jq -c 'if .branch_name == "alpha" and .sequences[0] == 56 and .sequences[2] == 52
       then .sequences[2] = 54 | .sequences[3] = 52 else . end' \
    "${tmp_dir}/window-replay-across-boundary-ordered.ndjson" >"${tmp_dir}/window-replay-reordered.ndjson"
expect_failure 'window reordered interior rows of a replayed prefix' 'collected sequence' \
    "${tmp_dir}/window.json" "${state}" window --input "${input}" \
    --output "${tmp_dir}/window-replay-reordered.ndjson" --boundaries "${tmp_dir}/crash.json" \
    --result "${tmp_dir}/window.json"
for corruption in '.sequence_vector[5] += 1' '.first_sequence += 1' '.last_sequence += 1' \
    '.sequences = (.sequences[1:] + .sequences[:1]) | .sequence_vector = .sequences'; do
    window_edit "if .branch_name == \"alpha\" and .first_index == 25 then ${corruption} else . end" \
        "${tmp_dir}/window-order-probe-corrupt.ndjson"
    expect_failure "window order probe corruption: ${corruption}" 'collected sequence' \
        "${tmp_dir}/window.json" "${state}" window --input "${input}" \
        --output "${tmp_dir}/window-order-probe-corrupt.ndjson" --boundaries "${tmp_dir}/crash.json" \
        --result "${tmp_dir}/window.json"
done
window_edit 'if .branch_name == "beta" and .first_index == 13 then .last_index = 40 else . end' \
    "${tmp_dir}/window-undecodable.ndjson"
expect_failure 'window membership that cannot be decoded' 'cannot be decoded' \
    "${tmp_dir}/window.json" "${state}" window --input "${input}" --output "${tmp_dir}/window-undecodable.ndjson" \
    --boundaries "${tmp_dir}/crash.json" --result "${tmp_dir}/window.json"
boundaries owner-crash "${pre_unique}" 6 56 56 "${tmp_dir}/crash-late.json"
expect_failure 'window open at the milestone closed before the fault' 'closed before the fault' \
    "${tmp_dir}/window.json" "${state}" window --input "${input}" --output "${tmp_dir}/windows.ndjson" \
    --boundaries "${tmp_dir}/crash-late.json" --result "${tmp_dir}/window.json"

# Materialized relay verdicts.
expect_pass 'enrichment after a fault' "${state}" enrich --input "${input}" \
    --output "${tmp_dir}/enriched.ndjson" --boundaries "${tmp_dir}/crash.json" --result "${tmp_dir}/enrich.json"
jq -c 'if .event_id == "self-state-70" then .profile_branch = "beta" else . end' "${tmp_dir}/enriched.ndjson" \
    >"${tmp_dir}/enrich-wrong-branch.ndjson"
expect_failure "enrichment with another branch's state" "another branch's materialized state" \
    "${tmp_dir}/enrich.json" "${state}" enrich --input "${input}" --output "${tmp_dir}/enrich-wrong-branch.ndjson" \
    --boundaries "${tmp_dir}/crash.json" --result "${tmp_dir}/enrich.json"
jq -c 'if .sequence == 80 then .profile_branch = "none" | .profile_version = 0 else . end' \
    "${tmp_dir}/enriched.ndjson" >"${tmp_dir}/enrich-default.ndjson"
expect_failure 'enrichment that fell back to the default' 'default instead of materialized state' \
    "${tmp_dir}/enrich.json" "${state}" enrich --input "${input}" --output "${tmp_dir}/enrich-default.ndjson" \
    --boundaries "${tmp_dir}/crash.json" --result "${tmp_dir}/enrich.json"
jq -c 'if .sequence >= 70 then .profile_version = 1 else . end' "${tmp_dir}/enriched.ndjson" \
    >"${tmp_dir}/enrich-regressed.ndjson"
expect_failure 'materialized state restored below the milestone' 'regressed below the version durable' \
    "${tmp_dir}/enrich.json" "${state}" enrich --input "${input}" --output "${tmp_dir}/enrich-regressed.ndjson" \
    --boundaries "${tmp_dir}/crash.json" --result "${tmp_dir}/enrich.json"
jq -c 'if .sequence >= 54 and .sequence < 66 then .profile_version = 3 else . end' "${tmp_dir}/enriched.ndjson" \
    >"${tmp_dir}/enrich-volatile.ndjson"
expect_pass 'materialized state lost its volatile version' "${state}" enrich --input "${input}" \
    --output "${tmp_dir}/enrich-volatile.ndjson" --boundaries "${tmp_dir}/crash.json" --result "${tmp_dir}/enrich.json"
jq -c 'select(.event_id != "self-state-90")' "${tmp_dir}/enriched.ndjson" >"${tmp_dir}/enrich-missing.ndjson"
expect_failure 'enrichment lost an accepted record' 'missing from the enriched output' \
    "${tmp_dir}/enrich.json" "${state}" enrich --input "${input}" --output "${tmp_dir}/enrich-missing.ndjson" \
    --boundaries "${tmp_dir}/crash.json" --result "${tmp_dir}/enrich.json"

# WASM processor verdicts.
expect_pass 'guest counts after a fault' "${state}" counter --input "${input}" \
    --output "${tmp_dir}/counted.ndjson" --boundaries "${tmp_dir}/crash.json" --result "${tmp_dir}/counter.json"
jq -c 'if .branch_name == "alpha" and .sequence >= 60 then .branch_count = .branch_index - 30 else . end' \
    "${tmp_dir}/counted.ndjson" >"${tmp_dir}/counter-reset.ndjson"
expect_failure 'guest state reset after the fault' 'state durable at the milestone was lost' \
    "${tmp_dir}/counter.json" "${state}" counter --input "${input}" --output "${tmp_dir}/counter-reset.ndjson" \
    --boundaries "${tmp_dir}/crash.json" --result "${tmp_dir}/counter.json"
jq -e '.state_loss == {reported: [], silent: ["alpha"]}' "${tmp_dir}/counter.json" >/dev/null \
    || fail 'the guest verdict did not call an unreported loss silent'
# The restored copy holds the 26 records of each branch before the milestone and none of the four
# after it, so the first record after recovery, a branch's index 31, counts 27.
jq -c 'if .sequence >= 60 then .branch_count = .branch_index - 4 else . end' "${tmp_dir}/counted.ndjson" \
    >"${tmp_dir}/counter-older-copy.ndjson"
expect_pass 'guest continued from the copy made at the milestone' "${state}" counter --input "${input}" \
    --output "${tmp_dir}/counter-older-copy.ndjson" --boundaries "${tmp_dir}/crash.json" --result "${tmp_dir}/counter.json"
jq -e '.count_excess_after_recovery == {alpha: -4, beta: -4} and .state_loss == {reported: [], silent: []}
       and .durability.milestone_records == {alpha: 26, beta: 26}' "${tmp_dir}/counter.json" >/dev/null \
    || fail 'the guest verdict did not report the changes a copy skipped apart from lost state'
expect_failure 'guest continued from an older copy without a fault' 'differed from the branch index while no fault' \
    "${tmp_dir}/counter.json" "${state}" counter --input "${input}" --output "${tmp_dir}/counter-older-copy.ndjson" \
    --boundaries "${tmp_dir}/none.json" --result "${tmp_dir}/counter.json"
# One count less in one branch means its copy missed a record from before the milestone.
jq -c 'if .sequence >= 60 then .branch_count = .branch_index - (if .branch_name == "beta" then 5 else 4 end)
       else . end' "${tmp_dir}/counted.ndjson" >"${tmp_dir}/counter-stale-copy.ndjson"
expect_failure 'guest continued from a copy older than the milestone' 'state durable at the milestone was lost' \
    "${tmp_dir}/counter.json" "${state}" counter --input "${input}" --output "${tmp_dir}/counter-stale-copy.ndjson" \
    --boundaries "${tmp_dir}/crash.json" --result "${tmp_dir}/counter.json"
jq -e '.state_loss == {reported: [], silent: ["beta"]}' "${tmp_dir}/counter.json" >/dev/null \
    || fail 'the guest verdict did not name the one branch whose copy missed a durable record'
# A replayed volatile record counts at least one above the milestone.
jq -c 'if .sequence >= 56 and .sequence < 60 then .branch_count = 26
       elif .sequence >= 60 then .branch_count = .branch_index - 4 else . end' "${tmp_dir}/counted.ndjson" \
    >"${tmp_dir}/counter-uncounted-replay.ndjson"
expect_failure 'guest emitted a replayed record without counting it' 'state durable at the milestone was lost' \
    "${tmp_dir}/counter.json" "${state}" counter --input "${input}" --output "${tmp_dir}/counter-uncounted-replay.ndjson" \
    --boundaries "${tmp_dir}/crash.json" --result "${tmp_dir}/counter.json"
# A record after recovery that never reached the state leaves every later count one short.
jq -c 'if .branch_name == "alpha" and .sequence >= 60 then .branch_count = .branch_index - 4
       else . end | if .branch_name == "alpha" and .sequence >= 80 then .branch_count -= 1 else . end' \
    "${tmp_dir}/counted.ndjson" >"${tmp_dir}/counter-later-loss.ndjson"
expect_failure 'guest lost a record produced after recovery' 'did not advance by one per record' \
    "${tmp_dir}/counter.json" "${state}" counter --input "${input}" --output "${tmp_dir}/counter-later-loss.ndjson" \
    --boundaries "${tmp_dir}/crash.json" --result "${tmp_dir}/counter.json"
jq -c 'if .sequence >= 56 then .branch_count = .branch_index + 2 else . end' "${tmp_dir}/counted.ndjson" \
    >"${tmp_dir}/counter-replayed.ndjson"
expect_pass 'guest counted replayed volatile input again' "${state}" counter --input "${input}" \
    --output "${tmp_dir}/counter-replayed.ndjson" --boundaries "${tmp_dir}/crash.json" --result "${tmp_dir}/counter.json"
jq -e '.count_excess_after_recovery.alpha == 2' "${tmp_dir}/counter.json" >/dev/null \
    || fail 'the guest verdict did not report the replays counted again after recovery'
# Each of the two volatile inputs is applied three times, then each recovered input once.
# The complete output exposes every callback here; both branches continue two counts ahead.
jq '.recovered_records = 54 | .pre_fault_outputs.chaos_counted_output = 52' \
    "${tmp_dir}/crash.json" >"${tmp_dir}/counter-repeated-boundaries.json"
jq -c -s '. as $rows
    | ($rows[] | select(.sequence < 52)),
      (range(0; 3) as $delivery | $rows[] | select(.sequence >= 52 and .sequence < 54)
       | .branch_count += $delivery),
      ($rows[] | select(.sequence >= 54) | .branch_count += 2)' \
    "${tmp_dir}/counted.ndjson" >"${tmp_dir}/counter-repeated.ndjson"
expect_pass 'guest applied each volatile input three times' "${state}" counter --input "${input}" \
    --output "${tmp_dir}/counter-repeated.ndjson" --boundaries "${tmp_dir}/counter-repeated-boundaries.json" \
    --result "${tmp_dir}/counter.json"
jq -e '.replay_duplicates == {records: 4, events: 2}
       and .count_excess_after_recovery == {alpha: 2, beta: 2}' "${tmp_dir}/counter.json" >/dev/null \
    || fail 'the guest verdict did not retain every repeated input and its count excess'
# A copy can hold callbacks whose outputs were not observed before the fault.
jq -c 'if .sequence >= 56 then .branch_count = .branch_index + 5 else . end' "${tmp_dir}/counted.ndjson" \
    >"${tmp_dir}/counter-unobserved.ndjson"
expect_pass 'guest copy held repeated callbacks without observed outputs' "${state}" counter \
    --input "${input}" --output "${tmp_dir}/counter-unobserved.ndjson" \
    --boundaries "${tmp_dir}/crash.json" --result "${tmp_dir}/counter.json"
jq -e '.replay_duplicates == {records: 0, events: 0}
       and .count_excess_after_recovery == {alpha: 5, beta: 5}' "${tmp_dir}/counter.json" >/dev/null \
    || fail 'the guest verdict confused observed replays with the count excess of a copy'
expect_failure 'guest count changed without a fault' 'differed from the branch index while no fault' \
    "${tmp_dir}/counter.json" "${state}" counter --input "${input}" --output "${tmp_dir}/counter-unobserved.ndjson" \
    --boundaries "${tmp_dir}/none.json" --result "${tmp_dir}/counter.json"
jq -c 'if .sequence == 100 then .branch_count += 1 else . end' "${tmp_dir}/counter-repeated.ndjson" \
    >"${tmp_dir}/counter-repeated-unsteady.ndjson"
expect_failure 'guest skipped a count after repeated delivery recovered' 'did not advance by one per record' \
    "${tmp_dir}/counter.json" "${state}" counter --input "${input}" \
    --output "${tmp_dir}/counter-repeated-unsteady.ndjson" \
    --boundaries "${tmp_dir}/counter-repeated-boundaries.json" --result "${tmp_dir}/counter.json"
jq -e '.failures == ["guest counts after recovery did not advance by one per record"]' \
    "${tmp_dir}/counter.json" >/dev/null || fail 'the repeated-delivery control failed for an unexpected reason'
jq -c 'if .sequence == 20 then .branch_count += 1 else . end' "${tmp_dir}/counted.ndjson" \
    >"${tmp_dir}/counter-inexact.ndjson"
expect_failure 'guest count wrong before the fault' 'differed from the branch index while no fault' \
    "${tmp_dir}/counter.json" "${state}" counter --input "${input}" --output "${tmp_dir}/counter-inexact.ndjson" \
    --boundaries "${tmp_dir}/crash.json" --result "${tmp_dir}/counter.json"
jq -c 'if .sequence == 100 then .branch_count += 1 else . end' "${tmp_dir}/counted.ndjson" \
    >"${tmp_dir}/counter-unsteady.ndjson"
expect_failure 'guest counts after recovery skipped' 'did not advance by one per record' \
    "${tmp_dir}/counter.json" "${state}" counter --input "${input}" --output "${tmp_dir}/counter-unsteady.ndjson" \
    --boundaries "${tmp_dir}/crash.json" --result "${tmp_dir}/counter.json"
jq -c 'if .event_id == "self-state-44" then .content = "tampered" else . end' "${tmp_dir}/counted.ndjson" \
    >"${tmp_dir}/counter-content.ndjson"
expect_failure 'guest output with changed content' 'wrong content or branch' \
    "${tmp_dir}/counter.json" "${state}" counter --input "${input}" --output "${tmp_dir}/counter-content.ndjson" \
    --boundaries "${tmp_dir}/crash.json" --result "${tmp_dir}/counter.json"
status=0
"${state}" counter --input "${input}" --output "${tmp_dir}/counted.ndjson" \
    --boundaries "${tmp_dir}/missing.json" --result "${tmp_dir}/counter.json" >/dev/null 2>&1 || status=$?
[[ "${status}" -eq 2 ]] || fail "missing boundaries returned ${status}, expected usage error 2"

# Inferencer verdicts. Before the fault at sequence 56 each branch counted its first 28 rows, 26 of
# them before the milestone and 30 admitted before recovery; 30 more follow recovery.
jq '.pre_fault_outputs.chaos_inferred_output = 56' "${tmp_dir}/crash.json" >"${tmp_dir}/inferred-crash.json"
inferencer_verdict() {
    local output="$1"
    local bounds="$2"
    shift 2
    "${state}" inferencer --input "${1:-${input}}" --output "${output}" --boundaries "${bounds}" \
        --result "${tmp_dir}/inferencer.json"
}
expect_pass 'inferencer counts that continue through a fault' \
    inferencer_verdict "${tmp_dir}/inferred.ndjson" "${tmp_dir}/inferred-crash.json"
jq -e '.restored_counts == {alpha: [], beta: []} and .durability.milestone_records == {alpha: 26, beta: 26}' \
    "${tmp_dir}/inferencer.json" >/dev/null || fail 'the inferencer verdict reported a restoration it did not see'
# The checkpoint at the milestone restores 26 per branch, and the two volatile rows of each branch
# that the source redelivers count again from there.
jq -c '{branch_name, score: [(if .sequence >= 56 then .branch_index - 2 else .branch_index end)]}' "${input}" \
    >"${tmp_dir}/inferred-restored.ndjson"
expect_pass 'inferencer continued from the milestone checkpoint' \
    inferencer_verdict "${tmp_dir}/inferred-restored.ndjson" "${tmp_dir}/inferred-crash.json"
jq -e '.restored_counts == {alpha: [26], beta: [26]} and .count_excess == {alpha: -2, beta: -2}' \
    "${tmp_dir}/inferencer.json" >/dev/null || fail 'the inferencer verdict did not cite the restored counts'
jq -c '{branch_name, score: [(if .sequence >= 56 then .branch_index - 28 else .branch_index end)]}' "${input}" \
    >"${tmp_dir}/inferred-reset.ndjson"
expect_failure 'inferencer state reset after the fault' 'state durable at the milestone was lost' \
    "${tmp_dir}/inferencer.json" inferencer_verdict "${tmp_dir}/inferred-reset.ndjson" "${tmp_dir}/inferred-crash.json"
jq -c '{branch_name, score: [(if .sequence >= 56 then .branch_index + 6 else .branch_index end)]}' "${input}" \
    >"${tmp_dir}/inferred-above.ndjson"
# The checkpoint can include repeated volatile admissions whose outputs were lost at the fault.
expect_pass 'inferencer checkpoint already counted volatile redeliveries with unobserved outputs' \
    inferencer_verdict "${tmp_dir}/inferred-above.ndjson" "${tmp_dir}/inferred-crash.json"
jq -e '.restored_counts == {alpha: [34], beta: [34]} and .count_excess == {alpha: 6, beta: 6}' \
    "${tmp_dir}/inferencer.json" >/dev/null || fail 'the inferencer verdict did not retain the replay count excess'
# A partitioned owner crash promotes each unit on its own survivor, and each survivor applies the
# failover by itself. The survivor that promoted a branch's inferencer partition continues from the
# count its replica held, RESTORED, and routes the branch's output to the survivor that took over the
# emitter. Until that survivor has installed the emitter it refuses every routed batch, and the source
# redelivers each refused row. Every attempt advances the count, but only an admitted attempt
# reaches the output. Alpha's two volatile rows are refused together six times before both pass.
# Beta's pass on the sixth attempt for its first row and on the seventh for its second, which
# leaves two breaks. A refused delivery after recovery, the third argument, is refused once more.
inferred_through_refused_failover() {
    local restored="$1"
    local output="$2"
    local refused_after_recovery="${3:-none}"
    jq -c -s --argjson restored "${restored}" --arg refused_after_recovery "${refused_after_recovery}" '
        def refused($row): {row: $row, admitted: false};
        def admitted($row): {row: $row, admitted: true};
        def scores($attempts):
            reduce $attempts[] as $attempt ({count: $restored, scores: []};
                .count += 1
                | if $attempt.admitted then .scores += [.count] else . end)
            | .scores;
        [.[] | select(.sequence < 56) | {branch_name, score: [.branch_index]}] as $before
        | [group_by(.branch_name)[]
           | .[0].branch_name as $branch
           | [.[] | select(.sequence >= 56 and .sequence < 60) | .branch_index] as $volatile
           | [.[] | select(.sequence >= 60) | .branch_index] as $recovered
           | (if $branch == "alpha" then
                [range(0; 6) | $volatile[] | refused(.)] + [$volatile[] | admitted(.)]
              else
                [range(0; 5) | $volatile[] | refused(.)]
                + [admitted($volatile[0]), refused($volatile[1]), admitted($volatile[1])]
              end) as $failover
           | [$recovered[] as $row
              | if $branch == $refused_after_recovery and $row == $recovered[-1]
                then refused($row), admitted($row)
                else admitted($row) end] as $after_recovery
           | scores($failover + $after_recovery)[]
           | {branch_name: $branch, score: [.]}] as $after
        | ($before + $after)[]' "${input}" >"${output}"
}
inferred_through_refused_failover 28 "${tmp_dir}/inferred-refused.ndjson"
expect_pass 'inferencer counted rows refused while a survivor installed the failover again' \
    inferencer_verdict "${tmp_dir}/inferred-refused.ndjson" "${tmp_dir}/inferred-crash.json"
jq -e '.restored_counts == {alpha: [40], beta: [38, 40]} and .count_excess == {alpha: 12, beta: 11}' \
    "${tmp_dir}/inferencer.json" >/dev/null \
    || fail 'the inferencer verdict did not report the counts of the refused redeliveries'
inferred_through_refused_failover 0 "${tmp_dir}/inferred-refused-reset.ndjson"
expect_failure 'inferencer state reset while a survivor refused its redeliveries' \
    'state durable at the milestone was lost' "${tmp_dir}/inferencer.json" \
    inferencer_verdict "${tmp_dir}/inferred-refused-reset.ndjson" "${tmp_dir}/inferred-crash.json"
expect_failure 'inferencer counted refused redeliveries again without a fault' \
    'differed from its record count while no fault' "${tmp_dir}/inferencer.json" \
    inferencer_verdict "${tmp_dir}/inferred-refused.ndjson" "${tmp_dir}/none.json"
inferred_through_refused_failover 28 "${tmp_dir}/inferred-refused-late.ndjson" alpha
expect_failure 'inferencer delivery refused after recovery' 'did not advance by one per record' \
    "${tmp_dir}/inferencer.json" \
    inferencer_verdict "${tmp_dir}/inferred-refused-late.ndjson" "${tmp_dir}/inferred-crash.json"
jq -c 'if .branch_name == "alpha" and .score[0] >= 48 then .score[0] += 1 else . end' \
    "${tmp_dir}/inferred-restored.ndjson" >"${tmp_dir}/inferred-skipped.ndjson"
expect_failure 'inferencer counts after recovery skipped' 'did not advance by one per record' \
    "${tmp_dir}/inferencer.json" inferencer_verdict "${tmp_dir}/inferred-skipped.ndjson" "${tmp_dir}/inferred-crash.json"
# One output delivered twice in a row is a replay; before the fault it is a violation.
jq -c -s '.[] | ., select(.branch_name == "alpha" and .score == [10])' "${tmp_dir}/inferred-restored.ndjson" \
    >"${tmp_dir}/inferred-replay-before.ndjson"
jq '.pre_fault_outputs.chaos_inferred_output = 57' "${tmp_dir}/crash.json" >"${tmp_dir}/inferred-crash-57.json"
expect_failure 'inferencer replayed an output before the fault' 'emitted twice while no fault' \
    "${tmp_dir}/inferencer.json" inferencer_verdict "${tmp_dir}/inferred-replay-before.ndjson" \
    "${tmp_dir}/inferred-crash-57.json"
jq -c -s '.[] | ., select(.branch_name == "alpha" and .score == [40])' "${tmp_dir}/inferred-restored.ndjson" \
    >"${tmp_dir}/inferred-replay-after.ndjson"
expect_pass 'inferencer replayed an output after the fault' \
    inferencer_verdict "${tmp_dir}/inferred-replay-after.ndjson" "${tmp_dir}/inferred-crash.json"
jq -e '.replay_duplicates == {outputs: 1, after_fault: 1}' "${tmp_dir}/inferencer.json" >/dev/null \
    || fail 'the inferencer verdict did not count the replay after the fault separately'
expect_failure 'inferencer replayed an output without a fault' 'emitted twice while no fault' \
    "${tmp_dir}/inferencer.json" inferencer_verdict "${tmp_dir}/inferred-replay-after.ndjson" "${tmp_dir}/none.json"
jq -c -s '.[:-1][]' "${tmp_dir}/inferred.ndjson" >"${tmp_dir}/inferred-lost.ndjson"
expect_failure 'inferencer lost its last count without a fault' 'differed from its record count while no fault' \
    "${tmp_dir}/inferencer.json" inferencer_verdict "${tmp_dir}/inferred-lost.ndjson" "${tmp_dir}/none.json"
jq '.pre_fault_outputs.chaos_inferred_output = 40' "${tmp_dir}/crash.json" >"${tmp_dir}/inferred-crash-40.json"
expect_failure 'inferencer left milestone rows uncounted before the fault' 'had no count before the fault' \
    "${tmp_dir}/inferencer.json" inferencer_verdict "${tmp_dir}/inferred-restored.ndjson" \
    "${tmp_dir}/inferred-crash-40.json"
jq -c 'if .branch_name == "beta" and .score == [12] then .score = [12, 0] else . end' \
    "${tmp_dir}/inferred-restored.ndjson" >"${tmp_dir}/inferred-malformed.ndjson"
expect_failure 'inferencer output that is not one count' 'not one whole, positive count' \
    "${tmp_dir}/inferencer.json" inferencer_verdict "${tmp_dir}/inferred-malformed.ndjson" "${tmp_dir}/inferred-crash.json"
jq -c -s '.[:60][]' "${tmp_dir}/inferred-restored.ndjson" >"${tmp_dir}/inferred-short.ndjson"
expect_failure 'inferencer run without a count after recovery' 'durability is unverified' \
    "${tmp_dir}/inferencer.json" inferencer_verdict "${tmp_dir}/inferred-short.ndjson" "${tmp_dir}/inferred-crash.json" \
    "${tmp_dir}/input-short.ndjson"

# Reported resets. The fault begins at sequence 56, alpha's index 29 and beta's sequence 57. Alpha's
# holder came back through forced recovery without a replica and reported its state reset, so alpha
# starts again as a new branch from index 29; beta keeps its state.
reset_boundaries() {
    local source="$1"
    local resets="$2"
    local output="$3"
    jq --argjson resets "${resets}" '. + {fault_records: 56, resets: $resets}' "${source}" >"${output}"
}
expect_reset_loss() {
    local case_name="$1"
    local component="$2"
    local result="$3"
    jq -e --arg component "${component}" \
        '.state_loss == {reported: ["alpha"], silent: []} and .reported_reset.branches == ["alpha"]' \
        "${result}" >/dev/null || fail "${case_name} did not report alpha's ${component} loss as reported: $(jq -c '.state_loss' "${result}")"
}
status=0
reset_boundaries "${tmp_dir}/crash.json" '{"deduplicator":["alpha"]}' "${tmp_dir}/reset-unbounded.json"
jq 'del(.fault_records)' "${tmp_dir}/reset-unbounded.json" >"${tmp_dir}/reset-without-fault.json"
"${state}" dedup --input "${input}" --output "${tmp_dir}/unique.ndjson" \
    --boundaries "${tmp_dir}/reset-without-fault.json" --result "${tmp_dir}/dedup.json" >/dev/null 2>&1 || status=$?
[[ "${status}" -eq 2 ]] || fail "resets without the fault boundary returned ${status}, expected usage error 2"
status=0
reset_boundaries "${tmp_dir}/crash.json" '{"relay":["alpha"]}' "${tmp_dir}/reset-unknown.json"
"${state}" dedup --input "${input}" --output "${tmp_dir}/unique.ndjson" \
    --boundaries "${tmp_dir}/reset-unknown.json" --result "${tmp_dir}/dedup.json" >/dev/null 2>&1 || status=$?
[[ "${status}" -eq 2 ]] || fail "a reset of an unknown component returned ${status}, expected usage error 2"

# A deduplicator that forgot alpha's keys at the fault emits each key again on its first occurrence
# after it. Alpha's index 40, sequence 78, repeats the key of index 17 from before the milestone.
reset_dedup() {
    jq -c -s '
        def emitted($records):
            reduce $records[] as $record ({seen: {}, out: []};
                if .seen[$record.dedup_key] then . else .seen[$record.dedup_key] = true | .out += [$record] end)
            | .out;
        (emitted(map(select(.branch_name == "alpha" and .sequence < 56)))
         + emitted(map(select(.branch_name == "alpha" and .sequence >= 56)))
         + emitted(map(select(.branch_name == "beta"))))
        | sort_by(.sequence)[]' "$1"
}
reset_dedup "${input}" >"${tmp_dir}/dedup-reset.ndjson"
reset_boundaries "${tmp_dir}/crash.json" '{"deduplicator":["alpha"]}' "${tmp_dir}/reset-dedup.json"
expect_pass 'deduplicator forgot the keys of a reported reset' "${state}" dedup --input "${input}" \
    --output "${tmp_dir}/dedup-reset.ndjson" --boundaries "${tmp_dir}/reset-dedup.json" --result "${tmp_dir}/dedup.json"
expect_reset_loss 'deduplicator reset' deduplicator "${tmp_dir}/dedup.json"
expect_failure 'deduplicator forgot its keys without a reported reset' 'seen before the milestone passed' \
    "${tmp_dir}/dedup.json" "${state}" dedup --input "${input}" --output "${tmp_dir}/dedup-reset.ndjson" \
    --boundaries "${tmp_dir}/crash.json" --result "${tmp_dir}/dedup.json"
jq -e '.state_loss == {reported: [], silent: ["alpha"]}' "${tmp_dir}/dedup.json" >/dev/null \
    || fail 'the deduplicator verdict did not call an unreported loss silent'
reset_boundaries "${tmp_dir}/crash.json" '{"deduplicator":["alpha","beta"]}' "${tmp_dir}/reset-dedup-both.json"
expect_failure 'deduplicator remembered the keys of a reported reset' 'still remembered the keys' \
    "${tmp_dir}/dedup.json" "${state}" dedup --input "${input}" --output "${tmp_dir}/dedup-reset.ndjson" \
    --boundaries "${tmp_dir}/reset-dedup-both.json" --result "${tmp_dir}/dedup.json"
# With 200 records alpha's index 96, sequence 190, repeats the key of index 17 once more. The new
# state learned it again at index 40, so a second pass forgot it twice.
input_long="${tmp_dir}/input-long.ndjson"
jq -nc --arg run_id self --argjson count 200 -f "${chaos_dir}/fixtures/generate-stateful.jq" >"${input_long}"
reset_dedup "${input_long}" >"${tmp_dir}/dedup-reset-long.ndjson"
jq -c -s --slurpfile input "${input_long}" \
    '(. + [$input[] | select(.sequence == 190)]) | unique_by(.event_id) | sort_by(.sequence)[]' \
    "${tmp_dir}/dedup-reset-long.ndjson" >"${tmp_dir}/dedup-forgotten-twice.ndjson"
jq -e -s 'any(.[]; .sequence == 190) and any(.[]; .sequence == 78)' "${tmp_dir}/dedup-forgotten-twice.ndjson" \
    >/dev/null || fail 'the forgotten-twice fixture lost one of its two occurrences'
jq -e -s 'any(.[]; .sequence == 190) | not' "${tmp_dir}/dedup-reset-long.ndjson" >/dev/null \
    || fail 'the long reset fixture already passed sequence 190'
jq --argjson pre "$(jq -s 'map(select(.sequence < 56)) | length' "${tmp_dir}/dedup-reset-long.ndjson")" \
    '.pre_fault_outputs.chaos_unique_output = $pre' "${tmp_dir}/reset-dedup.json" >"${tmp_dir}/reset-dedup-long.json"
expect_pass 'deduplicator learned a forgotten key again' "${state}" dedup --input "${input_long}" \
    --output "${tmp_dir}/dedup-reset-long.ndjson" --boundaries "${tmp_dir}/reset-dedup-long.json" \
    --result "${tmp_dir}/dedup.json"
expect_failure 'deduplicator forgot a key of a reported reset twice' 'passed again after the deduplicator had seen it' \
    "${tmp_dir}/dedup.json" "${state}" dedup --input "${input_long}" \
    --output "${tmp_dir}/dedup-forgotten-twice.ndjson" --boundaries "${tmp_dir}/reset-dedup-long.json" \
    --result "${tmp_dir}/dedup.json"
# A deduplicator that suppressed a key's first occurrence after the fault still remembered it, so a
# later pass of the key is no reset's: alpha's sequence 78 is held back and 190 passes instead.
jq -c -s --slurpfile input "${input_long}" \
    '([.[] | select(.sequence != 78)] + [$input[] | select(.sequence == 190)]) | unique_by(.event_id) | sort_by(.sequence)[]' \
    "${tmp_dir}/dedup-reset-long.ndjson" >"${tmp_dir}/dedup-remembered-then-passed.ndjson"
expect_failure 'deduplicator remembered a key of a reported reset and passed it later' \
    'still remembered some of the keys' "${tmp_dir}/dedup.json" "${state}" dedup --input "${input_long}" \
    --output "${tmp_dir}/dedup-remembered-then-passed.ndjson" --boundaries "${tmp_dir}/reset-dedup-long.json" \
    --result "${tmp_dir}/dedup.json"
jq -e '.checks.forgotten_twice_after_reset == 1' "${tmp_dir}/dedup.json" >/dev/null \
    || fail 'the deduplicator verdict did not count the later pass of a remembered key'
# Recovery may end after a key's first occurrence after the fault. The reset is judged by that
# occurrence, not by the key's later ones after recovery, which the new state must suppress.
jq '.recovered_records = 170' "${tmp_dir}/reset-dedup-long.json" >"${tmp_dir}/reset-dedup-late-recovery.json"
expect_pass 'deduplicator reset judged by the first occurrences after the fault' "${state}" dedup \
    --input "${input_long}" --output "${tmp_dir}/dedup-reset-long.ndjson" \
    --boundaries "${tmp_dir}/reset-dedup-late-recovery.json" --result "${tmp_dir}/dedup.json"

# A window that lost alpha's open rows 25 through 28 at the fault aggregates from index 29 on.
jq -c -s '
    def windows($rows):
        [range(0; ($rows | length / 12 | floor)) as $window | $rows[($window * 12):($window * 12 + 12)]
         | {branch_name: .[0].branch_name, records: length, first_index: .[0].branch_index,
            last_index: .[-1].branch_index, membership: (map(pow(4; .branch_index % 24)) | add),
            sequence_sum: (map(.sequence) | add), sequences: map(.sequence), sequence_vector: map(.sequence),
            first_sequence: .[0].sequence, last_sequence: .[-1].sequence}];
    (map(select(.branch_name == "alpha")) | sort_by(.branch_index)) as $alpha
    | (windows($alpha | map(select(.sequence < 56))) + windows($alpha | map(select(.sequence >= 56)))
       + windows(map(select(.branch_name == "beta")) | sort_by(.branch_index)))
    | sort_by(.last_index, .branch_name)[]' "${input}" >"${tmp_dir}/window-reset.ndjson"
reset_boundaries "${tmp_dir}/crash.json" '{"window_processor":["alpha"]}' "${tmp_dir}/reset-window.json"
expect_pass 'window lost the open rows of a reported reset' "${state}" window --input "${input}" \
    --output "${tmp_dir}/window-reset.ndjson" --boundaries "${tmp_dir}/reset-window.json" --result "${tmp_dir}/window.json"
expect_reset_loss 'window reset' window_processor "${tmp_dir}/window.json"
jq -e '.reported_reset.evidence == [{branch_name: "alpha", lost_at_reset: 4}]' "${tmp_dir}/window.json" >/dev/null \
    || fail 'the window verdict did not count the four rows lost at the reset'
expect_failure 'window lost its open rows without a reported reset' 'admitted before the milestone were lost' \
    "${tmp_dir}/window.json" "${state}" window --input "${input}" --output "${tmp_dir}/window-reset.ndjson" \
    --boundaries "${tmp_dir}/crash.json" --result "${tmp_dir}/window.json"
reset_boundaries "${tmp_dir}/crash.json" '{"window_processor":["alpha","beta"]}' "${tmp_dir}/reset-window-both.json"
expect_failure 'window kept the rows of a reported reset' 'window kept the rows it held' \
    "${tmp_dir}/window.json" "${state}" window --input "${input}" --output "${tmp_dir}/window-reset.ndjson" \
    --boundaries "${tmp_dir}/reset-window-both.json" --result "${tmp_dir}/window.json"
# A window published before the fault was already emitted, so a reset cannot excuse its rows:
# without alpha's first window, rows 1 to 12, the loss is silent.
jq -c -s '.[] | select((.branch_name == "alpha" and .first_index == 1) | not)' \
    "${tmp_dir}/window-reset.ndjson" >"${tmp_dir}/window-reset-lost-published.ndjson"
jq --argjson pre "$(jq -s 'map(select(.last_sequence < 56)) | length' "${tmp_dir}/window-reset-lost-published.ndjson")" \
    '.pre_fault_outputs.chaos_window_output = $pre' "${tmp_dir}/reset-window.json" \
    >"${tmp_dir}/reset-window-lost-published.json"
expect_failure 'window lost a window published before a reported reset' 'admitted before the milestone were lost' \
    "${tmp_dir}/window.json" "${state}" window --input "${input}" \
    --output "${tmp_dir}/window-reset-lost-published.ndjson" \
    --boundaries "${tmp_dir}/reset-window-lost-published.json" --result "${tmp_dir}/window.json"

# A materialized relay that lost alpha's row enriches alpha with the default after the fault.
jq -c 'if .branch_name == "alpha" and .sequence >= 56 then .profile_branch = "none" | .profile_version = 0 else . end' \
    "${tmp_dir}/enriched.ndjson" >"${tmp_dir}/enrich-reset.ndjson"
reset_boundaries "${tmp_dir}/crash.json" '{"materialized_relay":["alpha"]}' "${tmp_dir}/reset-enrich.json"
expect_pass 'enrichment with the default after a reported reset' "${state}" enrich --input "${input}" \
    --output "${tmp_dir}/enrich-reset.ndjson" --boundaries "${tmp_dir}/reset-enrich.json" --result "${tmp_dir}/enrich.json"
expect_reset_loss 'materialized relay reset' materialized_relay "${tmp_dir}/enrich.json"
expect_failure 'enrichment with the default without a reported reset' 'default instead of materialized state' \
    "${tmp_dir}/enrich.json" "${state}" enrich --input "${input}" --output "${tmp_dir}/enrich-reset.ndjson" \
    --boundaries "${tmp_dir}/crash.json" --result "${tmp_dir}/enrich.json"
reset_boundaries "${tmp_dir}/crash.json" '{"materialized_relay":["alpha","beta"]}' "${tmp_dir}/reset-enrich-both.json"
expect_failure 'materialized relay kept the row of a reported reset' 'kept the row it held' \
    "${tmp_dir}/enrich.json" "${state}" enrich --input "${input}" --output "${tmp_dir}/enrich-reset.ndjson" \
    --boundaries "${tmp_dir}/reset-enrich-both.json" --result "${tmp_dir}/enrich.json"

# A guest whose state was reset counts alpha from one again at index 29.
jq -c 'if .branch_name == "alpha" and .sequence >= 56 then .branch_count = .branch_index - 28 else . end' \
    "${tmp_dir}/counted.ndjson" >"${tmp_dir}/counter-reset.ndjson"
reset_boundaries "${tmp_dir}/crash.json" '{"wasm_processor":["alpha"]}' "${tmp_dir}/reset-counter.json"
expect_pass 'guest counted again from one after a reported reset' "${state}" counter --input "${input}" \
    --output "${tmp_dir}/counter-reset.ndjson" --boundaries "${tmp_dir}/reset-counter.json" --result "${tmp_dir}/counter.json"
expect_reset_loss 'guest reset' wasm_processor "${tmp_dir}/counter.json"
expect_failure 'guest state reset without a reported reset' 'state durable at the milestone was lost' \
    "${tmp_dir}/counter.json" "${state}" counter --input "${input}" --output "${tmp_dir}/counter-reset.ndjson" \
    --boundaries "${tmp_dir}/crash.json" --result "${tmp_dir}/counter.json"
reset_boundaries "${tmp_dir}/crash.json" '{"wasm_processor":["alpha","beta"]}' "${tmp_dir}/reset-counter-both.json"
expect_failure 'guest kept the state of a reported reset' 'guest count kept the state' \
    "${tmp_dir}/counter.json" "${state}" counter --input "${input}" --output "${tmp_dir}/counter-reset.ndjson" \
    --boundaries "${tmp_dir}/reset-counter-both.json" --result "${tmp_dir}/counter.json"
# Alpha's index 29 never reached the new guest state, so index 30 counts one instead of two.
jq -c 'if .branch_name == "alpha" and .sequence >= 56
       then .branch_count = ([.branch_index - 29, 1] | max) else . end' \
    "${tmp_dir}/counted.ndjson" >"${tmp_dir}/counter-reset-lost.ndjson"
expect_failure 'guest lost a record after a reported reset' 'fell below the records since the fault' \
    "${tmp_dir}/counter.json" "${state}" counter --input "${input}" --output "${tmp_dir}/counter-reset-lost.ndjson" \
    --boundaries "${tmp_dir}/reset-counter.json" --result "${tmp_dir}/counter.json"

# An inferencer whose state was reset continues alpha from zero at index 29.
jq -c '{branch_name, score: [(if .branch_name == "alpha" and .sequence >= 56 then .branch_index - 28
                              else .branch_index end)]}' "${input}" >"${tmp_dir}/inferred-alpha-reset.ndjson"
reset_boundaries "${tmp_dir}/inferred-crash.json" '{"inferencer":["alpha"]}' "${tmp_dir}/reset-inferencer.json"
expect_pass 'inferencer continued from zero after a reported reset' \
    inferencer_verdict "${tmp_dir}/inferred-alpha-reset.ndjson" "${tmp_dir}/reset-inferencer.json"
expect_reset_loss 'inferencer reset' inferencer "${tmp_dir}/inferencer.json"
expect_failure 'inferencer state reset without a reported reset' 'state durable at the milestone was lost' \
    "${tmp_dir}/inferencer.json" inferencer_verdict "${tmp_dir}/inferred-alpha-reset.ndjson" "${tmp_dir}/inferred-crash.json"
expect_failure 'inferencer reset of a branch whose reset was not reported' 'state durable at the milestone was lost' \
    "${tmp_dir}/inferencer.json" inferencer_verdict "${tmp_dir}/inferred-reset.ndjson" "${tmp_dir}/reset-inferencer.json"
reset_boundaries "${tmp_dir}/inferred-crash.json" '{"inferencer":["alpha","beta"]}' "${tmp_dir}/reset-inferencer-both.json"
expect_failure 'inferencer kept the state of a reported reset' 'inferencer kept the state' \
    "${tmp_dir}/inferencer.json" inferencer_verdict "${tmp_dir}/inferred-alpha-reset.ndjson" \
    "${tmp_dir}/reset-inferencer-both.json"

# Partitioned emitter verdicts. Growing four partitions to eight moves alpha from partition 2 to 6
# and beta from 0 to 4; the fault at sequence 56 began after each branch published its first 28
# records through its previous partition.
partitioned_ledger() {
    jq -c -s '
        def place($record):
            if $record.branch_name == "alpha" then (if $record.sequence < 56 then 2 else 6 end)
            else (if $record.sequence < 56 then 0 else 4 end) end;
        map({partition: place(.), record: .}) | group_by(.partition)
        | map(to_entries | map(.value + {offset: .key})) | flatten | sort_by(.partition, .offset)[]' "$1"
}
partitioned_ledger "${tmp_dir}/counted.ndjson" >"${tmp_dir}/partitioned.ndjson"
jq '. + {partitioned_output: {pre_fault_offsets: {"0": 28, "2": 28, "4": 0, "6": 0},
                              destinations: {alpha: [2, 6], beta: [0, 4]}}}' \
    "${tmp_dir}/crash.json" >"${tmp_dir}/partitioned-crash.json"
partitioned_verdict() {
    "${state}" partitioned --input "${input}" --output "$1" --boundaries "${2:-${tmp_dir}/partitioned-crash.json}" \
        --result "${tmp_dir}/partitioned.json"
}
expect_pass 'partitioned output that moved each branch in order' partitioned_verdict "${tmp_dir}/partitioned.ndjson"
jq -e '.branches == [{branch_name: "alpha", destinations: [2, 6],
                      published: [{partition: 2, records: 28, first_sequence: 0, last_sequence: 54},
                                  {partition: 6, records: 32, first_sequence: 56, last_sequence: 118}],
                      out_of_order: []},
                     {branch_name: "beta", destinations: [0, 4],
                      published: [{partition: 0, records: 28, first_sequence: 1, last_sequence: 55},
                                  {partition: 4, records: 32, first_sequence: 57, last_sequence: 119}],
                      out_of_order: []}]' "${tmp_dir}/partitioned.json" >/dev/null \
    || fail "the partitioned verdict did not describe each branch's partitions: $(jq -c '.branches' "${tmp_dir}/partitioned.json")"
status=0
"${state}" partitioned --input "${input}" --output "${tmp_dir}/partitioned.ndjson" --boundaries "${tmp_dir}/crash.json" \
    --result "${tmp_dir}/partitioned.json" >/dev/null 2>&1 || status=$?
[[ "${status}" -eq 2 ]] || fail "a partitioned verdict without a layout returned ${status}, expected usage error 2"
status=0
jq -c '{partition, record}' "${tmp_dir}/partitioned.ndjson" >"${tmp_dir}/partitioned-no-offsets.ndjson"
"${state}" partitioned --input "${input}" --output "${tmp_dir}/partitioned-no-offsets.ndjson" \
    --boundaries "${tmp_dir}/partitioned-crash.json" --result "${tmp_dir}/partitioned.json" >/dev/null 2>&1 || status=$?
[[ "${status}" -eq 2 ]] || fail "a partitioned ledger without offsets returned ${status}, expected usage error 2"
# Alpha's sequences 60 and 62 exchanged inside partition 6.
jq -c 'if .record.sequence == 60 then .offset = 3 elif .record.sequence == 62 then .offset = 2 else . end' \
    "${tmp_dir}/partitioned.ndjson" >"${tmp_dir}/partitioned-swapped.ndjson"
expect_failure 'partitioned output reordered a branch inside its partition' 'out of source order' \
    "${tmp_dir}/partitioned.json" partitioned_verdict "${tmp_dir}/partitioned-swapped.ndjson"
# Alpha's sequence 58 published through partition 2 after the move had begun publishing 56 through 6.
jq -c 'if .record.sequence == 58 then .partition = 2 | .offset = 28 else . end' \
    "${tmp_dir}/partitioned.ndjson" >"${tmp_dir}/partitioned-late-holder.ndjson"
expect_failure 'partitioned output published through the previous partition after the move' 'out of source order' \
    "${tmp_dir}/partitioned.json" partitioned_verdict "${tmp_dir}/partitioned-late-holder.ndjson"
jq -c 'if .record.sequence == 61 then .partition = 6 | .offset = 100 else . end' \
    "${tmp_dir}/partitioned.ndjson" >"${tmp_dir}/partitioned-misplaced.ndjson"
expect_failure 'partitioned output of a branch in another branch'"'"'s partition' 'neither partition count places' \
    "${tmp_dir}/partitioned.json" partitioned_verdict "${tmp_dir}/partitioned-misplaced.ndjson"
jq -c 'select(.record.sequence != 70)' "${tmp_dir}/partitioned.ndjson" >"${tmp_dir}/partitioned-missing.ndjson"
expect_failure 'partitioned output lost a record' 'missing from the partitioned output' \
    "${tmp_dir}/partitioned.json" partitioned_verdict "${tmp_dir}/partitioned-missing.ndjson"
jq -c -s '. + [.[] | select(.record.sequence == 60) | .offset = 100] | .[]' "${tmp_dir}/partitioned.ndjson" \
    >"${tmp_dir}/partitioned-replayed.ndjson"
expect_pass 'partitioned output replayed a record after the fault' \
    partitioned_verdict "${tmp_dir}/partitioned-replayed.ndjson"
jq -c -s '. + [.[] | select(.record.sequence == 10) | .offset = 27.5] | .[]' "${tmp_dir}/partitioned.ndjson" \
    >"${tmp_dir}/partitioned-replayed-early.ndjson"
expect_failure 'partitioned output replayed a record before the fault' 'emitted twice while no fault' \
    "${tmp_dir}/partitioned.json" partitioned_verdict "${tmp_dir}/partitioned-replayed-early.ndjson"
jq -c 'if .record.branch_name == "alpha" then .partition = 2 | .offset = .record.branch_index - 1 else . end' \
    "${tmp_dir}/partitioned.ndjson" >"${tmp_dir}/partitioned-unmoved.ndjson"
expect_failure 'partitioned output never published a moving branch through its new partition' 'move is unverified' \
    "${tmp_dir}/partitioned.json" partitioned_verdict "${tmp_dir}/partitioned-unmoved.ndjson"

# Clock verdicts over three observers, one tick every 250 ms of physical time from a mapping at
# rate 4 and period 1 s. Rounds fault nervix-1, nervix-2 and nervix-3 in turn; removing nervix-2
# stalls every tick for 12 seconds.
origin_seconds=1790000000
start_ms=1791000000000
clock_line() {
    local ms="$1"
    local id="$2"
    local lead_ms="${3:-0}"
    local authority_ms="${4:-${ms}}"
    local boundary_seconds=$((origin_seconds + id - 1))
    local logical_ms=$((250 + (id - 1) * 1000 + lead_ms))
    printf '%d%06d [events] domain clock [chaos_paced] tick: generation 1, id %d, boundary %s, authority UTC %s, node logical %s\n' \
        "${ms}" 0 "${id}" \
        "$(date -u -d "@${boundary_seconds}" +%Y-%m-%dT%H:%M:%S).250Z" \
        "$(date -u -d "@$((authority_ms / 1000))" +%Y-%m-%dT%H:%M:%S).$(printf '%03d' $((authority_ms % 1000)))Z" \
        "$(date -u -d "@$((origin_seconds + logical_ms / 1000))" +%Y-%m-%dT%H:%M:%S).$(printf '%03d' $((logical_ms % 1000)))Z"
}
attach_line() {
    local ms="$1"
    printf '%d%06d attached to the clock of domain '"'"'chaos_paced'"'"': generation 1, paced: period 1s, skew 1s, logical origin %s.250Z, UTC anchor %s, time rate 4\n' \
        "${ms}" 0 "$(date -u -d "@${origin_seconds}" +%Y-%m-%dT%H:%M:%S)" \
        "$(date -u -d "@$((start_ms / 1000))" +%Y-%m-%dT%H:%M:%S)Z"
}
write_observer() {
    local output="$1"
    local stall_from_ms="$2"
    local stall_to_ms="$3"
    jq -nr --argjson start "${start_ms}" --argjson origin "${origin_seconds}" \
        --argjson from "${stall_from_ms}" --argjson to "${stall_to_ms}" '
        def at($seconds; $fraction): $seconds | todate | sub("Z$"; "." + $fraction + "Z");
        def at_ms($ms): at($ms / 1000 | floor; ("00" + ($ms % 1000 | tostring))[-3:]);
        def stamp($ms): ($ms | tostring) + "000000";
        (stamp($start) + " attached to the clock of domain '"'"'chaos_paced'"'"': generation 1, paced: period 1s, skew 1s, logical origin "
         + at($origin; "250") + ", UTC anchor " + at_ms($start) + ", time rate 4"),
        (range(0; 480) as $step | ($start + $step * 250) as $ms
         | select(($ms > $from and $ms < $to) | not)
         | ($step + 1) as $id
         | stamp($ms) + " [events] domain clock [chaos_paced] tick: generation 1, id " + ($id | tostring)
           + ", boundary " + at($origin + $id - 1; "250")
           + ", authority UTC " + at_ms($ms)
           + ", node logical " + at($origin + $id - 1; "250"))' >"${output}"
}
write_rounds() {
    local output="$1"
    : >"${output}"
    local ordinal
    for ordinal in 1 2 3; do
        local since=$((start_ms + ordinal * 30000))
        jq -nc --argjson ordinal "${ordinal}" --arg target "nervix-${ordinal}" \
            --argjson since "${since}" '
            {ordinal: $ordinal, kind: "crash", target: $target, graph_node: "node-1",
             relocation_started_ns: (($since - 5000) * 1000000), relocation_completed_ns: (($since - 4000) * 1000000),
             fault_since_ns: ($since * 1000000), fault_ended_ns: (($since + 8000) * 1000000),
             recovered_ns: (($since + 20000) * 1000000), stop_ms: null}' >>"${output}"
    done
}
write_rounds "${tmp_dir}/rounds.ndjson"
stall_from=$((start_ms + 60000))
stall_to=$((start_ms + 72000))
for host in nervix-1 nervix-2 nervix-3; do
    write_observer "${tmp_dir}/clock-${host}.log" "${stall_from}" "${stall_to}"
done
clock_args=(--observer "nervix-1=${tmp_dir}/clock-nervix-1.log" --observer "nervix-2=${tmp_dir}/clock-nervix-2.log"
    --observer "nervix-3=${tmp_dir}/clock-nervix-3.log" --period-ms 1000 --rate 4)
expect_pass 'clock through a voter rotation that removed the authority' "${clock}" clock "${clock_args[@]}" \
    --rounds "${tmp_dir}/rounds.ndjson" --fault voter-crash --result "${tmp_dir}/clock.json"
jq -e '.authority_rounds == [2] and (.authority_losses | length) == 2' "${tmp_dir}/clock.json" >/dev/null \
    || fail "the clock verdict did not attribute the authority stall to round 2: $(jq -c '.authority_rounds' "${tmp_dir}/clock.json")"
# The survivors reported nervix-2 unavailable 5 seconds into its 12-second stall: replaced in time.
jq -c --argjson marked $((stall_from + 5000)) --argjson ended $((stall_from + 18000)) \
    'if .ordinal == 2 then .unavailable_ms = $marked | .fault_ended_ns = ($ended * 1000000) else . end' \
    "${tmp_dir}/rounds.ndjson" >"${tmp_dir}/rounds-marked.ndjson"
expect_pass 'clock authority replaced soon after its node was reported unavailable' "${clock}" clock \
    "${clock_args[@]}" --rounds "${tmp_dir}/rounds-marked.ndjson" --fault voter-crash --result "${tmp_dir}/clock.json"
# Reported unavailable one second into the stall, the authority stayed stalled 11 more seconds.
jq -c --argjson marked $((stall_from + 1000)) --argjson ended $((stall_from + 18000)) \
    'if .ordinal == 2 then .unavailable_ms = $marked | .fault_ended_ns = ($ended * 1000000) else . end' \
    "${tmp_dir}/rounds.ndjson" >"${tmp_dir}/rounds-marked.ndjson"
expect_failure 'clock authority not replaced after its node was reported unavailable' 'no other voter took the clock over' \
    "${tmp_dir}/clock.json" "${clock}" clock "${clock_args[@]}" --rounds "${tmp_dir}/rounds-marked.ndjson" \
    --fault voter-crash --result "${tmp_dir}/clock.json"
# Ticks continued after the availability observation, then a four-second stall began later in the
# same recovery round. The replacement bound measures the stalled interval after that observation.
jq -c --argjson marked $((start_ms + 62000)) --argjson ended $((start_ms + 88000)) \
    --argjson recovered $((start_ms + 89000)) \
    'if .ordinal == 2 then .unavailable_ms = $marked | .fault_ended_ns = ($ended * 1000000)
     | .recovered_ns = ($recovered * 1000000) else . end' \
    "${tmp_dir}/rounds.ndjson" >"${tmp_dir}/rounds-marked.ndjson"
for host in nervix-1 nervix-2 nervix-3; do
    write_observer "${tmp_dir}/clock-${host}.log" $((start_ms + 70000)) $((start_ms + 74000))
done
expect_pass 'clock kept ticking before a later bounded stall' "${clock}" clock "${clock_args[@]}" \
    --rounds "${tmp_dir}/rounds-marked.ndjson" --fault voter-crash --result "${tmp_dir}/clock.json"
for host in nervix-1 nervix-2 nervix-3; do
    write_observer "${tmp_dir}/clock-${host}.log" $((start_ms + 70000)) $((start_ms + 82000))
done
expect_failure 'a later clock stall exceeded the replacement bound' 'no other voter took the clock over' \
    "${tmp_dir}/clock.json" "${clock}" clock "${clock_args[@]}" --rounds "${tmp_dir}/rounds-marked.ndjson" \
    --fault voter-crash --result "${tmp_dir}/clock.json"
# Ticks already demonstrated recovery while the voter was absent. Its return can install another
# authority and wait for runtime readiness; this later gap still has the 60-second authority bound.
jq -c --argjson ended $((start_ms + 70250)) \
    'if .ordinal == 2 then .fault_ended_ns = ($ended * 1000000) else . end' \
    "${tmp_dir}/rounds-marked.ndjson" >"${tmp_dir}/rounds-returned.ndjson"
expect_pass 'clock authority installation after a voter returned' "${clock}" clock "${clock_args[@]}" \
    --rounds "${tmp_dir}/rounds-returned.ndjson" --fault voter-crash --result "${tmp_dir}/clock.json"
for host in nervix-1 nervix-2 nervix-3; do
    write_observer "${tmp_dir}/clock-${host}.log" 0 0
done
expect_failure 'voter rotation that never stalled the ticks' 'authority recovery is unverified' \
    "${tmp_dir}/clock.json" "${clock}" clock "${clock_args[@]}" --rounds "${tmp_dir}/rounds.ndjson" \
    --fault voter-crash --result "${tmp_dir}/clock.json"
: >"${tmp_dir}/no-rounds.ndjson"
expect_pass 'clock without a fault' "${clock}" clock "${clock_args[@]}" --rounds "${tmp_dir}/no-rounds.ndjson" \
    --fault none --result "${tmp_dir}/clock.json"
write_observer "${tmp_dir}/clock-nervix-2.log" $((start_ms + 10000)) $((start_ms + 15000))
expect_failure 'ticks stalled while no fault was held' 'stalled while no fault was held' \
    "${tmp_dir}/clock.json" "${clock}" clock "${clock_args[@]}" --rounds "${tmp_dir}/no-rounds.ndjson" \
    --fault none --result "${tmp_dir}/clock.json"
write_observer "${tmp_dir}/clock-nervix-2.log" 0 0
sed '3s/generation 1, id 2,/generation 2, id 2,/' "${tmp_dir}/clock-nervix-1.log" >"${tmp_dir}/clock-generation.log"
expect_failure 'tick of another generation' 'another generation' "${tmp_dir}/clock.json" \
    "${clock}" clock --observer "nervix-1=${tmp_dir}/clock-generation.log" --period-ms 1000 --rate 4 \
    --rounds "${tmp_dir}/no-rounds.ndjson" --fault none --result "${tmp_dir}/clock.json"
sed '4s/\.250Z, authority/.750Z, authority/' "${tmp_dir}/clock-nervix-1.log" >"${tmp_dir}/clock-grid.log"
expect_failure 'tick off the period grid' 'left the period grid' "${tmp_dir}/clock.json" \
    "${clock}" clock --observer "nervix-1=${tmp_dir}/clock-grid.log" --period-ms 1000 --rate 4 \
    --rounds "${tmp_dir}/no-rounds.ndjson" --fault none --result "${tmp_dir}/clock.json"
{ head -n 40 "${tmp_dir}/clock-nervix-1.log"; clock_line $((start_ms + 9800)) 20 0 $((start_ms + 4750)); } >"${tmp_dir}/clock-decreasing.log"
expect_failure 'tick ids going back within an attachment' 'did not increase' "${tmp_dir}/clock.json" \
    "${clock}" clock --observer "nervix-1=${tmp_dir}/clock-decreasing.log" --period-ms 1000 --rate 4 \
    --rounds "${tmp_dir}/no-rounds.ndjson" --fault none --result "${tmp_dir}/clock.json"
{ attach_line "${start_ms}"; clock_line $((start_ms + 250)) 2 -500; } >"${tmp_dir}/clock-ahead.log"
expect_failure 'tick ahead of the serving node' 'outside the mapping' "${tmp_dir}/clock.json" \
    "${clock}" clock --observer "nervix-1=${tmp_dir}/clock-ahead.log" --period-ms 1000 --rate 4 \
    --rounds "${tmp_dir}/no-rounds.ndjson" --fault none --result "${tmp_dir}/clock.json"
# Accepted progress can be sampled before a process pause and its serving reading after it.
# The independent receipt timestamp bounds the reading; tick age does not bound it.
{ attach_line "${start_ms}"; clock_line $((start_ms + 30250)) 2 120000 $((start_ms + 250)); } \
    >"${tmp_dir}/clock-delayed-progress.log"
expect_pass 'a delayed accepted tick with a current serving snapshot' "${clock}" clock \
    --observer "nervix-1=${tmp_dir}/clock-delayed-progress.log" --period-ms 1000 --rate 4 \
    --rounds "${tmp_dir}/no-rounds.ndjson" --fault none --result "${tmp_dir}/clock.json"
jq -e '.ticks == 1 and .misprojected == []' "${tmp_dir}/clock.json" >/dev/null \
    || fail 'the delayed accepted tick was not checked'
{ attach_line "${start_ms}"; clock_line $((start_ms + 30250)) 2 0 $((start_ms + 250)); } \
    >"${tmp_dir}/clock-delayed-frame.log"
expect_pass 'a delayed frame with its earlier serving snapshot' "${clock}" clock \
    --observer "nervix-1=${tmp_dir}/clock-delayed-frame.log" --period-ms 1000 --rate 4 \
    --rounds "${tmp_dir}/no-rounds.ndjson" --fault none --result "${tmp_dir}/clock.json"
{ attach_line "${start_ms}"; clock_line $((start_ms + 30250)) 2 121000 $((start_ms + 250)); } \
    >"${tmp_dir}/clock-delayed-misprojection.log"
expect_failure 'a delayed tick whose serving reading exceeds the receipt projection' 'outside the mapping' \
    "${tmp_dir}/clock.json" "${clock}" clock \
    --observer "nervix-1=${tmp_dir}/clock-delayed-misprojection.log" --period-ms 1000 --rate 4 \
    --rounds "${tmp_dir}/no-rounds.ndjson" --fault none --result "${tmp_dir}/clock.json"
{ attach_line "${start_ms}"; clock_line $((start_ms + 250)) 2 1000; } \
    >"${tmp_dir}/clock-misprojection.log"
expect_failure 'a serving reading one logical second ahead of the receipt projection' 'outside the mapping' \
    "${tmp_dir}/clock.json" "${clock}" clock \
    --observer "nervix-1=${tmp_dir}/clock-misprojection.log" --period-ms 1000 --rate 4 \
    --rounds "${tmp_dir}/no-rounds.ndjson" --fault none --result "${tmp_dir}/clock.json"
{ attach_line "${start_ms}"; clock_line $((start_ms + 30250)) 122 0 $((start_ms + 250)); } \
    >"${tmp_dir}/clock-authority-misprojection.log"
expect_failure 'a boundary not yet reached at the authority UTC observation' 'outside the mapping' \
    "${tmp_dir}/clock.json" "${clock}" clock \
    --observer "nervix-1=${tmp_dir}/clock-authority-misprojection.log" --period-ms 1000 --rate 4 \
    --rounds "${tmp_dir}/no-rounds.ndjson" --fault none --result "${tmp_dir}/clock.json"
{ attach_line "${start_ms}"; clock_line $((start_ms + 30250)) 2 0 $((start_ms + 1250)); } \
    >"${tmp_dir}/clock-serving-behind-authority.log"
expect_failure 'a serving reading before the authority projection but after the boundary' 'outside the mapping' \
    "${tmp_dir}/clock.json" "${clock}" clock \
    --observer "nervix-1=${tmp_dir}/clock-serving-behind-authority.log" --period-ms 1000 --rate 4 \
    --rounds "${tmp_dir}/no-rounds.ndjson" --fault none --result "${tmp_dir}/clock.json"
{ cat "${tmp_dir}/clock-nervix-1.log"; printf '%d%06d [events] domain clock [chaos_paced]: generation 1, paced: period 1s, skew 1s, logical origin 2026-01-01T00:00:00Z, UTC anchor 2026-09-01T00:00:00Z, time rate 4\n' $((start_ms + 200000)) 0; } \
    >"${tmp_dir}/clock-remapped.log"
expect_failure 're-attached clock with another mapping' 'another generation or mapping' "${tmp_dir}/clock.json" \
    "${clock}" clock --observer "nervix-1=${tmp_dir}/clock-remapped.log" --period-ms 1000 --rate 4 \
    --rounds "${tmp_dir}/no-rounds.ndjson" --fault none --result "${tmp_dir}/clock.json"

# Window verdicts against the clock verdict of the rotation that removed the authority.
for host in nervix-1 nervix-2 nervix-3; do
    write_observer "${tmp_dir}/clock-${host}.log" "${stall_from}" "${stall_to}"
done
"${clock}" clock "${clock_args[@]}" --rounds "${tmp_dir}/rounds.ndjson" --fault voter-crash \
    --result "${tmp_dir}/clock-rotation.json" >/dev/null 2>&1 || fail 'the rotation clock evidence was rejected'
write_windows() {
    local output="$1"
    local span_ms="$2"
    local skip_from="$3"
    local skip_to="$4"
    jq -nr --argjson start "${start_ms}" --argjson origin "${origin_seconds}" --argjson span "${span_ms}" \
        --argjson from "${skip_from}" --argjson to "${skip_to}" '
        def at($ms): (($ms / 1000 | floor) | todate | sub("Z$"; "")) + "."
            + ("000000000" + (($ms % 1000) * 1000000 | tostring))[-9:] + "+00:00";
        range(0; 60) as $step | ($start + $step * 2000) as $ms
        | select(($ms >= $from and $ms <= $to) | not)
        | (($origin + ($ms / 1000 | floor)) * 1000) as $opened
        | (["alpha", 0], ["beta", 1]) as [$branch, $offset]
        | ($ms | tostring) + " "
          + ({branch_name: $branch, records: 4, first_sequence: ($step * 8 + $offset),
              last_sequence: ($step * 8 + $offset + 6), opened_at: at($opened),
              closed_at: at($opened + $span)} | tojson)' >"${output}"
}
window_args=(--rounds "${tmp_dir}/rounds.ndjson" --clock "${tmp_dir}/clock-rotation.json" --fault voter-crash
    --width-ms 8000 --rate 4)
write_windows "${tmp_dir}/windows.log" 8020 0 0
expect_pass 'paced windows through an authority stall' "${clock}" windows --output "${tmp_dir}/windows.log" \
    "${window_args[@]}" --result "${tmp_dir}/windows.json"
jq -e '.closed_during_authority_losses | length == 2 and all(.[]; .windows_closed > 0)' "${tmp_dir}/windows.json" \
    >/dev/null || fail 'the window verdict did not count windows closed during the authority stall'
write_windows "${tmp_dir}/windows-early.log" 7900 0 0
expect_failure 'paced windows closed early' 'before their logical width' "${tmp_dir}/windows.json" \
    "${clock}" windows --output "${tmp_dir}/windows-early.log" "${window_args[@]}" --result "${tmp_dir}/windows.json"
write_windows "${tmp_dir}/windows-late.log" 20000 0 0
expect_failure 'paced windows closed late away from any move' 'later than the lateness bound' \
    "${tmp_dir}/windows.json" "${clock}" windows --output "${tmp_dir}/windows-late.log" "${window_args[@]}" \
    --result "${tmp_dir}/windows.json"
write_windows "${tmp_dir}/windows-stopped.log" 8020 "${stall_from}" "${stall_to}"
expect_failure 'logical deadlines stopped with the ticks' 'stopped while an authority stall' \
    "${tmp_dir}/windows.json" "${clock}" windows --output "${tmp_dir}/windows-stopped.log" "${window_args[@]}" \
    --result "${tmp_dir}/windows.json"
# A graceful stop of the authority that also owned the graph: the graph's own outage excuses the
# windows that did not close during the stall.
jq -c 'if .ordinal == 2 then .kind = "stop" | .graph_node = "node-2" else . end' "${tmp_dir}/rounds.ndjson" \
    >"${tmp_dir}/rounds-stop.ndjson"
"${clock}" clock "${clock_args[@]}" --rounds "${tmp_dir}/rounds-stop.ndjson" --fault voter-stop \
    --result "${tmp_dir}/clock-stop.json" >/dev/null 2>&1 || fail 'the stop rotation clock evidence was rejected'
expect_pass 'paced windows paused while the stopped authority owned the graph' "${clock}" windows \
    --output "${tmp_dir}/windows-stopped.log" --rounds "${tmp_dir}/rounds-stop.ndjson" \
    --clock "${tmp_dir}/clock-stop.json" --fault voter-stop --width-ms 8000 --rate 4 --result "${tmp_dir}/windows.json"
jq -e '.closed_during_authority_losses | length == 2 and all(.[]; .graph_down and .windows_closed == 0)' \
    "${tmp_dir}/windows.json" >/dev/null || fail 'the window verdict did not excuse the stall of the graph'"'"'s own node'
sed '5s/"first_sequence":16,/"first_sequence":17,/' "${tmp_dir}/windows.log" >"${tmp_dir}/windows-mixed.log"
expect_failure 'paced window with rows of both branches' 'mixed rows of the two branches' \
    "${tmp_dir}/windows.json" "${clock}" windows --output "${tmp_dir}/windows-mixed.log" "${window_args[@]}" \
    --result "${tmp_dir}/windows.json"

script_dir="${chaos_dir}"
artifact_dir="${tmp_dir}/partition-placement"
mkdir -p "${artifact_dir}/results"
# shellcheck source=../stateful-scenario.sh
source "${chaos_dir}/stateful-scenario.sh"
# shellcheck source=materialized-profile-controls.sh
source "${chaos_dir}/tests/materialized-profile-controls.sh"
check_materialized_profile_reader stateful
[[ "${recovery_graph_models[branch-chaos_state_branch]}" == 'SHOW CREATE PARAMETRIZER chaos_state_branch;' ]] \
    || fail 'the stateful branch is absent from the before/after graph comparison'
printf 'owner: node-1\nreplicas: node-2\n' >"${tmp_dir}/single-description.txt"
stateful_entity_placement "${tmp_dir}/single-description.txt" \
    | jq -e '.owner == "node-1" and .replicas == "node-2" and .units == []' >/dev/null \
    || fail 'the single-unit placement was not preserved'
cat >"${tmp_dir}/partition-description.txt" <<'EOF'
partitions: 4
partition 0: owner=node-1 replicas=node-3
partition 1: owner=node-2 replicas=node-3
partition 2: owner=node-1 replicas=node-2
partition 3: owner=node-2 replicas=node-1
EOF
stateful_entity_placement "${tmp_dir}/partition-description.txt" \
    | jq -e '.owner == "-" and (.units | map(.unit)) == [0,1,2,3]
        and .units[0].owner == "node-1" and .units[1].owner == "node-2"' >/dev/null \
    || fail 'partition placement lost a unit or conflated its owners'
# DESCRIBE INFERENCER writes each execution unit's owner and replicas, then the state that owner
# reports. A partition prefixes each of these lines with its label, and a single unit writes them
# unprefixed. The indented definition is never read as placement.
inferencer_description() {
    cat <<'EOF'
inferencer: chaos_running
resource: chaos_running_model@1
file: models/running_sum.onnx
working memory: released
execution: per message
state bytes per branch: 8
definition:
  CREATE INFERENCER chaos_running
    FROM chaos_state_records
    ATTACHED
    USING RESOURCE chaos_running_model VERSION 1
    FILE 'models/running_sum.onnx'
    WORKING MEMORY RELEASED
EOF
}
# Writes one unit's lines, each prefixed with PREFIX: empty for a single unit, `partition N ` for a
# partition.
inferencer_unit() {
    printf '%sowner: %s\n%sreplicas: %s\n' "$1" "$2" "$1" "$3"
    printf '%sbranches: 1\n%sstate bytes: 8\n' "$1" "$1"
    printf '%spublished revision: 41\n%spersisted revision: 40\n' "$1" "$1"
}
{ inferencer_description; inferencer_unit '' node-2 node-3; } >"${tmp_dir}/inferencer-single.txt"
printf 'replica node-3 replicated revision: 40\n' >>"${tmp_dir}/inferencer-single.txt"
stateful_entity_placement "${tmp_dir}/inferencer-single.txt" \
    | jq -e '.owner == "node-2" and .replicas == "node-3" and .units == []' >/dev/null \
    || fail 'the inferencer single-unit placement was not read from its unit lines'
{
    inferencer_description
    inferencer_unit 'partition 0 ' node-1 node-3
    inferencer_unit 'partition 1 ' node-2 node-3
    inferencer_unit 'partition 2 ' node-1 'node-2, node-3'
    inferencer_unit 'partition 3 ' node-2 node-1
} >"${tmp_dir}/inferencer-partitions.txt"
stateful_entity_placement "${tmp_dir}/inferencer-partitions.txt" \
    | jq -e '.owner == "-" and (.units | map(.unit)) == [0,1,2,3]
        and .units[0].owner == "node-1" and .units[1].owner == "node-2"
        and .units[2].replicas == "node-2, node-3"' >/dev/null \
    || fail 'the inferencer partition placement lost a unit or conflated its owners'
# On one node a unit has no replicas, and a unit without an execution node names no owner; the
# product writes `-` for each.
{
    inferencer_description
    printf 'owner: -\nreplicas: -\n'
    printf '%s: unavailable (owner_unavailable)\n' branches 'state bytes' 'published revision' \
        'persisted revision'
} >"${tmp_dir}/inferencer-unowned.txt"
stateful_entity_placement "${tmp_dir}/inferencer-unowned.txt" \
    | jq -e '.owner == "-" and .replicas == "-" and .units == []' >/dev/null \
    || fail 'an inferencer unit without an execution node or replicas was misread'
{
    inferencer_description
    inferencer_unit 'partition 0 ' - -
    inferencer_unit 'partition 1 ' node-2 node-3
} >"${tmp_dir}/inferencer-partly-unowned.txt"
stateful_entity_placement "${tmp_dir}/inferencer-partly-unowned.txt" \
    | jq -e '.owner == "-" and .units[0].owner == "-" and .units[0].replicas == "-"
        and .units[1].owner == "node-2" and .units[1].replicas == "node-3"' >/dev/null \
    || fail 'an inferencer partition without an execution node or replicas was misread'
inferencer_description >"${tmp_dir}/inferencer-unscheduled.txt"
stateful_entity_placement "${tmp_dir}/inferencer-unscheduled.txt" \
    | jq -e '.owner == null and .units == []' >/dev/null \
    || fail 'an unscheduled inferencer was given an owner'
{
    inferencer_description
    inferencer_unit 'partition 0 ' node-1 node-3
    inferencer_unit 'instance 0 ' node-1 node-3
} >"${tmp_dir}/inferencer-unreadable.txt"
stateful_entity_placement "${tmp_dir}/inferencer-unreadable.txt" \
    | jq -e '.owner == "-" and .units == []' >/dev/null \
    || fail 'an inferencer unit the reader cannot place was dropped instead of withholding the owner'

# The placement read DESCRIBEs every stateful entity in one batch, the inferencer included, and the
# inferencer's units decide where the stateful work is, as every other entity's units do. Every
# other entity answers from OTHERS_OWNER here, and the ingestors from node-1.
(
    node_hosts=(nervix-1 nervix-2 nervix-3)
    stateful_partitions=4
    others_owner=node-2
    inferencer_answer=''
    admin_cli_batch() {
        local output_dir="$3"
        shift 4
        mkdir -p "${output_dir}"
        while [[ "$#" -ge 2 ]]; do
            printf '%s\n' "$2" >>"${output_dir}/statements.txt"
            case "$2" in
                'DESCRIBE INFERENCER chaos_running;') cp "${inferencer_answer}" "${output_dir}/$1.txt" ;;
                'DESCRIBE INGESTOR '*) printf 'owner: node-1\nreplicas: -\n' >"${output_dir}/$1.txt" ;;
                'DESCRIBE EMITTER '*) printf 'owner: %s\nreplicas: -\n' "${others_owner}" >"${output_dir}/$1.txt" ;;
                *)
                    printf 'partitions: 4\n' >"${output_dir}/$1.txt"
                    printf "partition %d: owner=${others_owner} replicas=-\n" 0 1 2 3 >>"${output_dir}/$1.txt"
                    ;;
            esac
            printf '0\n' >"${output_dir}/$1.status"
            shift 2
        done
    }
    # Writes a DESCRIBE INFERENCER answer to FILE with one partition unit per OWNER, in order.
    inferencer_partitions() {
        local file="$1"
        shift
        local unit=0
        local owner
        inferencer_description >"${file}"
        for owner in "$@"; do
            inferencer_unit "partition ${unit} " "${owner}" - >>"${file}"
            unit=$((unit + 1))
        done
        inferencer_answer="${file}"
    }
    inferencer_partitions "${tmp_dir}/inferencer-on-owner.txt" node-2 node-2 node-2 node-2
    stateful_placed_on node-2 node-1 "${tmp_dir}/placed-on-owner" \
        || fail 'the stateful work was not placed on its owner with the inferencer read from DESCRIBE'
    grep -Fxq 'DESCRIBE INFERENCER chaos_running;' "${tmp_dir}/placed-on-owner/statements.txt" \
        || fail 'the placement read did not DESCRIBE the inferencer'
    inferencer_partitions "${tmp_dir}/inferencer-partly-elsewhere.txt" node-2 node-2 node-2 node-3
    if stateful_placed_on node-2 node-1 "${tmp_dir}/placed-partly-elsewhere"; then
        fail 'the stateful work was placed on its owner while an inferencer unit ran elsewhere'
    fi
    others_owner=node-3
    inferencer_partitions "${tmp_dir}/inferencer-moved.txt" node-3 node-1 node-3 node-1
    stateful_moved_off node-2 nervix-1 "${tmp_dir}/moved-off" \
        || fail 'the stateful work did not count as moved off once every inferencer unit had left'
    inferencer_partitions "${tmp_dir}/inferencer-left-behind.txt" node-3 node-2 node-3 node-1
    if stateful_moved_off node-2 nervix-1 "${tmp_dir}/moved-off-left-behind"; then
        fail 'the stateful work counted as moved off while an inferencer unit stayed on the faulted owner'
    fi
) || exit 1

# The milestone's look at the guest's saves: both branches, each in a partition of its own, with their
# newest save on its owner's disk and on every replica the deployment assigns.
# shellcheck source=wasm-state-records-controls.sh
source "${chaos_dir}/tests/wasm-state-records-controls.sh"
stateful_partitions=4
CHAOS_REPLICA_COUNT=1
copied_saves='[{"partition": 0, "branch_name": "beta", "published_revision": 7, "persisted_revision": 7, "confirmed_replicas": 1},
    {"partition": 2, "branch_name": "alpha", "published_revision": 7, "persisted_revision": 7, "confirmed_replicas": 1}]'
saves_answer="${tmp_dir}/saves-answer.json"
saves_evidence="${tmp_dir}/saves-evidence.json"
saves_status=0
domain_cli_command() {
    [[ "$1" == 'SHOW WASM PROCESSOR chaos_counter STATE header FORMAT JSON;' \
        && "${2:-}" == "${tmp_dir}/saves-evidence.stderr" ]] || return 1
    cat "${saves_answer}"
    return "${saves_status}"
}
wasm_header_answer "${copied_saves}" >"${saves_answer}"
stateful_guest_saves_copied nervix-1 "${saves_evidence}" \
    || fail 'the partition milestone refused two active units whose saves were copied'
# Requires the milestone to refuse the copied saves changed by SAVES, in an answer changed by ANSWER.
expect_saves_not_copied() {
    local case_name="$1"
    wasm_header_answer "$(jq -c "$2" <<<"${copied_saves}")" "${3:-.}" >"${saves_answer}"
    if stateful_guest_saves_copied nervix-1 "${saves_evidence}"; then
        fail "the milestone accepted ${case_name}"
    fi
}
expect_saves_not_copied 'a sibling save its replica does not hold yet' '.[1].confirmed_replicas = 0'
expect_saves_not_copied 'a save without its assigned replica' '.[1] |= (.confirmed_replicas = 0 | .replica_count = 0)'
expect_saves_not_copied "a save its owner's disk does not hold yet" '.[0].persisted_revision = 6'
expect_saves_not_copied 'a branch that saved nothing' '.[0] |= del(.published_revision, .persisted_revision)'
expect_saves_not_copied 'a guest whose latest save failed' '.[0].latest_save_failed = true'
expect_saves_not_copied 'one branch alone' '.[:1]'
expect_saves_not_copied 'both branches in one partition' '.[1].partition = 0'
expect_saves_not_copied 'a table that left branches unread' . '.continuation = "more-branches"'
# A refused read fails the command. It is sampled again, and the last good answer never stands in for it.
wasm_header_answer "${copied_saves}" >"${saves_answer}"
stateful_guest_saves_copied nervix-1 "${saves_evidence}" || fail 'the milestone refused copied saves'
saves_status=1
if stateful_guest_saves_copied nervix-1 "${saves_evidence}"; then
    fail 'the milestone accepted a refused state read'
fi
saves_status=0
check_unreadable_header_tables "${saves_answer}" stateful_guest_saves_copied nervix-1 "${saves_evidence}"
stateful_partitions=1
wasm_header_answer "$(jq -c '.[1].partition = 0' <<<"${copied_saves}")" >"${saves_answer}"
stateful_guest_saves_copied nervix-1 "${saves_evidence}" \
    || fail 'the milestone of an undivided processor refused copied saves'

# The whole milestone, whose record the durability verdicts cite.
(
    phase() { :; }
    wait_for() {
        shift 2
        "$@"
    }
    sleep() { :; }
    epoch_ms() { printf '1000\n'; }
    stateful_source_reached() { :; }
    stateful_hold_after() { :; }
    stateful_source_end() { printf '%s\n' "${stateful_milestone_records}"; }
    stateful_load_running() { :; }
    stateful_group_committed() { :; }
    topic_end_offset() { printf '4\n'; }
    stateful_profiles_at() { printf '[{"version": %s}]\n' "$1" >"$3.json"; }
    domain_cli_command() {
        case "$1" in
            'SYNC DURABLE TO ALL REPLICAS CANCEL AFTER 60s;') printf 'every partition reached the level\n' ;;
            'SHOW WASM PROCESSOR chaos_counter STATE header FORMAT JSON;') cat "${saves_answer}" ;;
            *) return 1 ;;
        esac
    }
    node_hosts=(nervix-1 nervix-2 nervix-3)
    stateful_milestone "${tmp_dir}/whole-milestone" || fail 'the milestone of a healthy cluster was refused'
    jq -e '.source_records == 100 and .sync.level == "DURABLE TO ALL REPLICAS"
        and .outputs == {chaos_unique_output: 4, chaos_window_output: 4, chaos_enriched_output: 4,
                         chaos_counted_output: 4, chaos_inferred_output: 4}
        and .materialized_profiles == [{version: 2}]
        and (.wasm_saves | map([.branch_name, .partition, .published_revision, .persisted_revision,
                                .confirmed_replicas, .replica_count, .latest_save_failed]))
            == [["beta", 0, 7, 7, 1, 1, false], ["alpha", 0, 7, 7, 1, 1, false]]' \
        "${tmp_dir}/whole-milestone/milestone.json" >/dev/null \
        || fail "the milestone does not record what it saw: $(cat "${tmp_dir}/whole-milestone/milestone.json")"
) || exit 1

# The milestone's SYNC: the strictest level the deployment's replicas allow, the answer kept as
# evidence, and a statement that did not reach its level.
domain_cli_command() {
    printf '%s\n' "$1"
    [[ "${sync_reached}" == true ]]
}
for sync_case in '1|DURABLE TO ALL REPLICAS' '0|DURABLE TO OWNER'; do
    CHAOS_REPLICA_COUNT="${sync_case%%|*}"
    sync_reached=true
    stateful_sync "$(stateful_milestone_level)" "${tmp_dir}/sync.txt" \
        || fail "a SYNC that reached its level was refused with ${CHAOS_REPLICA_COUNT} replicas"
    [[ "$(<"${tmp_dir}/sync.txt")" == "SYNC ${sync_case#*|} CANCEL AFTER 60s;" ]] \
        || fail "with ${CHAOS_REPLICA_COUNT} replicas the milestone sent: $(<"${tmp_dir}/sync.txt")"
    sync_reached=false
    if stateful_sync "$(stateful_milestone_level)" "${tmp_dir}/sync.txt"; then
        fail 'the milestone accepted a SYNC that did not reach its level'
    fi
done
printf 'stateful and domain-time self-test passed\n'
