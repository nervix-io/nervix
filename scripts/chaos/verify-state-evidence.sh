#!/usr/bin/env bash
set -euo pipefail

# Decides the processor verdicts of the stateful scenario from external ledgers: the stateful
# records the source accepted, each processor's Kafka output in offset order, and the boundaries
# the runner observed around its fault. Every mode writes its verdict to --result and exits 1 when
# the evidence contradicts the contract it checks or does not exercise it.
#
# Records are classified by their source sequence. Those below `milestone_records` were accepted,
# acknowledged and processed before the held durability milestone; those from `milestone_records`
# below `recovered_records` were produced between the milestone and the end of the fault's
# recovery, the permitted volatile interval; later ones were produced after recovery. An output is
# "before the fault" when its offset is below the processor's entry in `pre_fault_outputs`. With
# fault `none`, the run had no fault and every deviation is a violation.
#
# The optional `resets` names, by state component (`deduplicator`, `window_processor`,
# `materialized_relay`, `wasm_processor`, `inferencer`), the branches whose state the run saw
# reported as reset: the unit that held the branch's state when the fault began came back through
# forced recovery with `state_recovery=reset` for that component. `fault_records`, the source end
# when the fault began, is then required. A reported branch may lose the state it held when the
# fault began and must then behave as a new branch from its first record after the fault; every
# other branch must keep its state, and a loss there is silent. Each verdict reports the branches
# that lost state as `state_loss.reported` or `state_loss.silent`, and fails a reported reset that
# its output does not show, since such a run did not exercise a genuine loss.

usage() {
    cat >&2 <<'EOF'
usage:
  verify-state-evidence.sh dedup|window|enrich|counter|inferencer|partitioned --input FILE
      --output FILE --boundaries FILE --result FILE

dedup requires every first occurrence of a key in its branch to be emitted, a later occurrence to
pass only when its key was first seen in the volatile interval, and identical replays only after a
fault.

window decodes each 12-row window's membership and requires its array and vector to agree at every
position, with independent FIRST/LAST anchors and exactly that membership. Source order is required
outside the volatile replay interval; a retained tail can precede a redelivered prefix inside it.
Its rows must belong to its branch with the sums it reports, every row outside
the volatile interval must be aggregated exactly once, and each row admitted before the milestone
must survive the fault.

enrich requires every record to be emitted with its own branch's materialized profile, never the
default, and with at least the version durable at the milestone once the milestone has passed.

counter requires each record's guest count to equal its branch index before the fault. After it a
branch may continue from the newest copy of its guest's state, which skips the changes made since
that copy, but the copy must hold every record before the milestone, and every record produced after
recovery must advance the count by exactly one. Volatile inputs may be replayed repeatedly,
including when the restored copy already reflects them; the output ledger does not bound the
resulting count excess.

partitioned reads the counted records an INSTANCES PER PARTITION emitter published with PARTITION FROM
BRANCH, one {"partition", "offset", "record"} line each, against the boundaries' partitioned_output:
each branch's destination partitions, the one its previous partition count places it in first, and
each partition's end offset when the fault began. Every accepted record must be published, only to
its branch's partitions, a moving branch through both, and each branch's first occurrences must
follow its source order across them. Replays are permitted only after a fault.

A branch reported as reset, through --boundaries resets, may lose what it held when the fault began:
dedup lets a key first seen before the milestone pass once more after the fault, window loses the
rows still open then, enrich enriches with the default or an older version after the fault, counter
counts again from one at the first record after the fault and never fewer than the records since,
and inferencer continues from a count of zero. Every other rule still holds, and the reset must
show in the output.

inferencer reads each branch's running count, the one-element score the stateful inferencer emits
per admitted record, in output order. An output equal to its branch's previous output is a replay
of that output. Without a fault every branch counts 1, 2, 3 and so on up to its accepted records,
with no replay. With a fault, every output before it counts the same way, and covers at least the
branch's records before the milestone. After the fault a branch may continue from a restored
count C, its first count then C + 1: C must hold every record before the milestone. A periodic
checkpoint skips the updates after it, and redeliveries can already be counted in the checkpoint,
including callbacks whose outputs were not observed. A survivor that refuses a routed output
before it has started its consumer leaves the row counted, and the source redelivers the row,
which counts again on every attempt. Failover is at least once, so distinct source records do not
bound C.
Every count after the fault that does not
follow its branch's previous count by one, including an output a former owner delivered before its
fence took effect, starts again from such a C. The counts that end the run advance by one per
output through at least as many outputs as the branch has records after recovery.
EOF
}

fail_usage() {
    printf '%s\n' "$*" >&2
    usage
    exit 2
}

mode="${1:-}"
[[ -n "${mode}" ]] || fail_usage 'a verifier mode is required'
shift
input=""
output=""
boundaries=""
result=""
while [[ "$#" -gt 0 ]]; do
    case "$1" in
        --input | --output | --boundaries | --result)
            [[ "$#" -ge 2 ]] || fail_usage "$1 requires a value"
            case "$1" in
                --input) input="$2" ;;
                --output) output="$2" ;;
                --boundaries) boundaries="$2" ;;
                --result) result="$2" ;;
            esac
            shift 2
            ;;
        *) fail_usage "unknown ${mode} argument: $1" ;;
    esac
done
[[ -n "${result}" ]] || fail_usage '--result is required'
[[ -s "${input}" ]] || fail_usage "the accepted stateful input is missing or empty: ${input}"
[[ -f "${output}" ]] || fail_usage "the processor output ledger is missing: ${output}"
[[ -s "${boundaries}" ]] || fail_usage "the observed boundaries are missing: ${boundaries}"
jq -e '
    (.fault | type == "string")
    and (.milestone_records | type == "number")
    and (.recovered_records | type == "number")
    and .recovered_records >= .milestone_records
    and (.pre_fault_outputs | type == "object")
    and (.profiles.milestone | type == "number")
    and (.profiles.volatile | type == "number")
    and ((.resets // {}) | type == "object"
         and all(to_entries[]; (.key | IN("deduplicator", "window_processor", "materialized_relay",
                                          "wasm_processor", "inferencer"))
                               and (.value | type == "array" and all(.[]; type == "string"))))
    and (if ([(.resets // {})[][]] | length) > 0
         then .fault != "none" and (.fault_records | type == "number")
              and .fault_records >= .milestone_records and .fault_records <= .recovered_records
         else true end)
' "${boundaries}" >/dev/null 2>&1 || fail_usage "the boundaries do not match their contract: ${boundaries}"
jq -e -s 'all(.[]; (.event_id | type == "string") and (.branch_name | type == "string")
    and (.sequence | type == "number") and (.branch_index | type == "number")
    and (.dedup_key | type == "string") and (.content | type == "string"))' "${input}" >/dev/null 2>&1 \
    || fail_usage "the accepted stateful input does not match the fixture contract: ${input}"
mkdir -p "$(dirname "${result}")"

# Shared definitions: the class of a source sequence and the record each event names.
# The dollars in this jq program are jq variables, not shell expansion.
# shellcheck disable=SC2016
common='
    ($bounds[0]) as $b
    | ($b.fault == "none") as $strict
    | ($b.resets // {}) as $resets
    | ($input | map(.branch_name) | unique) as $branches
    | def class($sequence):
        if $sequence < $b.milestone_records then "milestone"
        elif $sequence < $b.recovered_records then "volatile"
        else "recovered" end;
      # True when the run saw the state of COMPONENT reported as reset for BRANCH.
      def reset($component; $branch): any(($resets[$component] // [])[]; . == $branch);
      # The branches of COMPONENT reported as reset, and every other branch.
      def reset_branches($component): [$branches[] | select(reset($component; .))];
      def kept_branches($component): [$branches[] | select(reset($component; .) | not)];
      # Sorts the branches that lost state by whether a reset of COMPONENT was reported for them.
      def state_loss($component; $lost):
        ($lost | unique) as $names
        | {reported: [$names[] | select(reset($component; .))],
           silent: [$names[] | select(reset($component; .) | not)]};
      ($input | map({key: .event_id, value: .}) | from_entries) as $by_id
'

finish_verdict() {
    if [[ "$(jq -r '.verdict' "${result}")" != pass ]]; then
        printf '%s verdict failed: %s\n' "${mode}" "$(jq -c '.failures' "${result}")" >&2
        exit 1
    fi
}

dedup() {
    jq -n --slurpfile input "${input}" --slurpfile output "${output}" \
        --slurpfile bounds "${boundaries}" "${common}"'
        | ($b.pre_fault_outputs.chaos_unique_output // 0) as $pre
        | ($input | group_by([.branch_name, .dedup_key])
           | map({key: (.[0].branch_name + "/" + .[0].dedup_key), value: (map(.sequence) | min)})
           | from_entries) as $first
        | def first_sequence($record): $first[$record.branch_name + "/" + $record.dedup_key];
          # The first occurrence of each key at or after the fault: the one a reset deduplicator,
          # which forgot every key it saw before the fault, lets pass and learns the key from.
          (if $b.fault_records == null then {} else
             ($input | map(select(.sequence >= $b.fault_records)) | group_by([.branch_name, .dedup_key])
              | map({key: (.[0].branch_name + "/" + .[0].dedup_key), value: (map(.sequence) | min)})
              | from_entries) end) as $after_fault
        | def first_after_fault($record): $after_fault[$record.branch_name + "/" + $record.dedup_key];
          [$input[] | select(.sequence == first_sequence(.)) | .event_id] as $expected
        | [$output | to_entries[] | {offset: .key, record: .value}] as $rows
        | ([$output[].event_id] | unique) as $observed
        | [$rows[] | select($by_id[.record.event_id] == null) | .record] as $unexpected
        | [$rows[] | select($by_id[.record.event_id] != null and $by_id[.record.event_id] != .record)
           | {offset, observed: .record, expected: $by_id[.record.event_id]}] as $incorrect
        | [$expected[] | select(. as $id | $observed | bsearch($id) < 0)] as $missing
        | [$rows[] | select($by_id[.record.event_id] == .record)
           | . as $row | $by_id[$row.record.event_id] as $record
           | first_sequence($record) as $first_sequence
           | select($record.sequence != $first_sequence)
           | {offset, event_id: $record.event_id, branch_name: $record.branch_name,
              dedup_key: $record.dedup_key, sequence: $record.sequence, first_sequence: $first_sequence,
              class: (if $strict or .offset < $pre then "passed_without_a_fault"
                      elif reset("deduplicator"; $record.branch_name) and $first_sequence < $b.fault_records then
                        (if $record.sequence == first_after_fault($record) then "reset_key_forgotten"
                         else "reset_key_passed_twice" end)
                      elif class($first_sequence) == "milestone" then "milestone_key_forgotten"
                      elif class($first_sequence) == "volatile" then "volatile"
                      else "recovered_key_forgotten" end)}] as $passed
        | [$rows | group_by(.record.event_id)[] | select(length > 1)
           | {event_id: .[0].record.event_id, count: length,
              before_fault: (map(select(.offset < $pre)) | length)}] as $replays
        | [$input[] | select(.sequence >= $b.recovered_records)
           | select(.sequence != first_sequence(.) and class(first_sequence(.)) == "milestone")] as $probes
        | [$probes[] | select(.event_id as $id | $observed | bsearch($id) >= 0)] as $probes_passed
        | ([$passed[] | select(.class == "milestone_key_forgotten" or .class == "recovered_key_forgotten"
                                or .class == "passed_without_a_fault")]) as $violating_passes
        | ([$replays[] | select($strict or .before_fault > 1)]) as $violating_replays
        # A reset branch forgets the keys it saw before the fault once: the first later occurrence
        # of such a key passes and teaches the new state the key again, so no later one may pass.
        | [[$passed[] | select(.class == "reset_key_passed_twice")]
           | group_by([.branch_name, .dedup_key])[]
           | {branch_name: .[0].branch_name, dedup_key: .[0].dedup_key,
              event_ids: (map(.event_id) | unique)}] as $forgotten_twice
        # Every key a reset branch saw before the fault must pass on its first occurrence after it.
        | [$input[] | select(reset("deduplicator"; .branch_name) and first_sequence(.) < $b.fault_records
                             and .sequence == first_after_fault(.))] as $reset_probes
        | [reset_branches("deduplicator")[] as $branch
           | {branch_name: $branch,
              probes: ([$reset_probes[] | select(.branch_name == $branch)] | length),
              passed: ([$reset_probes[] | select(.branch_name == $branch)
                        | select(.event_id as $id | $observed | bsearch($id) >= 0)] | length)}] as $reset_evidence
        | {
            missing_first_occurrences: ($missing | length),
            unexpected_records: ($unexpected | length),
            incorrect_content: ($incorrect | length),
            duplicates_passed_outside_the_volatile_interval: ($violating_passes | length),
            replays_without_a_fault: ($violating_replays | length),
            milestone_keys_probed_after_recovery: (if $strict then null else ($probes | length) end)
          } as $counts
        | [
            (if ($missing | length) > 0 then "first occurrences missing from the output" else empty end),
            (if ($unexpected | length) > 0 then "output records the source never accepted" else empty end),
            (if ($incorrect | length) > 0 then "output records with wrong content or branch" else empty end),
            (if ($violating_passes | map(select(.class == "milestone_key_forgotten")) | length) > 0
             then "a duplicate of a key seen before the milestone passed after the fault" else empty end),
            (if ($violating_passes | map(select(.class == "recovered_key_forgotten")) | length) > 0
             then "a duplicate of a key first seen after recovery passed" else empty end),
            (if ($violating_passes | map(select(.class == "passed_without_a_fault")) | length) > 0
             then "a duplicate key passed while no fault had occurred" else empty end),
            (if ($violating_replays | length) > 0 then "records were emitted twice while no fault had occurred" else empty end),
            (if ($strict | not) and ($probes | length) == 0
             then "no duplicate of a pre-milestone key arrived after recovery, so durability is unverified" else empty end),
            (if ($forgotten_twice | length) > 0
             then "a key forgotten at the reported reset passed again after the deduplicator had seen it once more" else empty end),
            (if ($reset_evidence | map(select(.probes == 0)) | length) > 0
             then "no key seen before the reported reset arrived again after the fault, so the reset is unverified" else empty end),
            (if ($reset_evidence | map(select(.probes > 0 and .passed == 0)) | length) > 0
             then "a reset was reported but the deduplicator still remembered the keys it saw before the fault" else empty end),
            (if ($reset_evidence | map(select(.passed > 0 and .passed < .probes)) | length) > 0
             then "a reset was reported but the deduplicator still remembered some of the keys it saw before the fault" else empty end)
          ] as $failures
        | {
            processor: "deduplicator",
            verdict: (if ($failures | length) == 0 then "pass" else "fail" end),
            fault: $b.fault,
            input_records: ($input | length),
            output_records: ($output | length),
            expected_first_occurrences: ($expected | length),
            checks: ($counts + {forgotten_twice_after_reset: ($forgotten_twice | length)}),
            replay_duplicates: {records: ([$replays[].count - 1] | add // 0), events: ($replays | length)},
            volatile_reemissions: ([$passed[] | select(.class == "volatile")] | length),
            durability: (if $strict then null else
              {milestone: "source acknowledged and committed, outputs stable, held for the configured publication intervals",
               milestone_records: $b.milestone_records,
               later_occurrences_of_milestone_keys_after_recovery: ($probes | length),
               of_which_passed: ($probes_passed | length)} end),
            reported_reset: {branches: reset_branches("deduplicator"), evidence: $reset_evidence,
                             keys_passed_again: ([$passed[] | select(.class == "reset_key_forgotten")] | length)},
            state_loss: state_loss("deduplicator";
              [$passed[] | select(.class == "milestone_key_forgotten" or .class == "reset_key_forgotten")
               | .branch_name]),
            missing_ids: $missing,
            unexpected: $unexpected,
            incorrect: $incorrect,
            passed_duplicates: $passed,
            replays: $replays,
            failures: $failures
          }' >"${result}"
    finish_verdict
}

window() {
    jq -n --slurpfile input "${input}" --slurpfile output "${output}" \
        --slurpfile bounds "${boundaries}" "${common}"'
        | ($b.pre_fault_outputs.chaos_window_output // 0) as $pre
        | ($input | map({key: (.branch_name + "/" + (.branch_index | tostring)), value: .})
           | from_entries) as $at
        # A window reports the sum of 4 to the power of each row index modulo 24, so each base-4
        # digit counts how often one index inside a 24-index span was aggregated.
        | def members($window):
            [range(0; 24) as $position
             | ((($window.membership / pow(4; $position)) | floor) % 4) as $count
             | select($count > 0)
             | {index: ($window.first_index + (($position - ($window.first_index % 24) + 24) % 24)),
                count: $count}];
          def first_occurrences:
            reduce .[] as $value ([]; if index($value) == null then . + [$value] else . end);
          [$output | to_entries[] | .key as $offset | .value as $window
           | members($window) as $members
           | ($members | map(.count) | add // 0) as $decoded
           | [$members[] | $at[$window.branch_name + "/" + (.index | tostring)] as $record
              | . + {record: $record}] as $resolved
           | [($resolved | sort_by(.index))[] | .record.sequence as $sequence
              | range(0; .count) | $sequence] as $expected_sequence
           | {offset: $offset, branch_name: $window.branch_name, records: $window.records,
              first_index: $window.first_index, last_index: $window.last_index,
              decodable: (($window.last_index - $window.first_index) < 24 and $decoded == $window.records
                          and (($members | map(.index) | min) == $window.first_index)
                          and (($members | map(.index) | max) == $window.last_index)),
              own_branch: (all($resolved[]; .record != null and .record.branch_name == $window.branch_name)),
              # Array and vector projections retain the same order, anchored independently by
              # FIRST and LAST. Source order is known outside the replay interval; inside it a
              # retained tail can precede a redelivered prefix, even across window boundaries.
              sequence_matches: (if ($window.sequences | type) == "array" then
                ($window.sequences | length) == 12
                and ($window.sequence_vector | type) == "array"
                and $window.sequences == $window.sequence_vector
                and $window.sequences[0] == $window.first_sequence
                and $window.sequences[-1] == $window.last_sequence
                and ($window.sequences | sort) == $expected_sequence
                and (if $strict or $offset < $pre
                        or all($resolved[]; class(.record.sequence) != "volatile")
                     then ($window.sequences | first_occurrences) == ($expected_sequence | unique)
                     else true end)
                else false end),
              sequences: $window.sequences,
              sequence_vector: $window.sequence_vector,
              first_sequence: $window.first_sequence, last_sequence: $window.last_sequence,
              sum_matches: ((if all($resolved[]; .record != null)
                             then ($resolved | map(.count * .record.sequence) | add) else null end) == $window.sequence_sum),
              members: ($resolved | map({index, count, sequence: .record.sequence}))}] as $windows
        | ($windows | map(select(.decodable and .own_branch and .sum_matches))) as $valid
        | [$windows[] | select(.decodable | not)] as $undecodable
        | [$windows[] | select(.decodable and ((.own_branch | not) or (.sum_matches | not)))] as $wrong
        | [$windows[] | select(.records != 12)] as $wrong_size
        | [$windows[] | select(.sequence_matches | not)] as $wrong_sequence
        | [$windows[] | select(.offset < $pre)
           | select((.members | length) != 12 or any(.members[]; .count != 1)
                    or ((.first_index - 1) % 12) != 0 or .last_index != .first_index + 11)] as $inexact_before_fault
        | ($valid | map(.members[] as $member | {key: (.branch_name + "/" + ($member.index | tostring)),
                                                  count: $member.count, after_fault: (.offset >= $pre)})
           | group_by(.key) | map({key: .[0].key, value: {count: (map(.count) | add),
                                  after_fault: any(.[]; .after_fault)}}) | from_entries) as $coverage
        | ($valid | group_by(.branch_name) | map({key: .[0].branch_name, value: (map(.last_index) | max)})
           | from_entries) as $closed_through
        | ($valid | map(select(.offset < $pre)) | group_by(.branch_name)
           | map({key: .[0].branch_name, value: (map(.last_index) | max)}) | from_entries) as $published_before_fault
        | [$input[] | select(.branch_index <= ($closed_through[.branch_name] // 0))
           | . as $record | ($coverage[$record.branch_name + "/" + ($record.branch_index | tostring)]) as $seen
           | {event_id, branch_name, branch_index, sequence, class: class(.sequence),
              count: ($seen.count // 0), after_fault: ($seen.after_fault // false),
              # A reported reset loses the rows its window held when the fault began: those after
              # the last window of the branch published before the fault.
              before_reset: (reset("window_processor"; .branch_name) and .sequence < $b.fault_records
                             and .branch_index > ($published_before_fault[.branch_name] // 0))}] as $rows
        | [$rows[] | select(.count == 0)] as $lost
        | [$rows[] | select(.count > 1)] as $repeated
        | [$lost[] | select(($strict or .class != "volatile") and (.before_reset | not))] as $violating_losses
        | [reset_branches("window_processor")[] as $branch
           | {branch_name: $branch,
              lost_at_reset: ([$lost[] | select(.branch_name == $branch and .before_reset)] | length)}] as $reset_evidence
        | [$repeated[] | select($strict or .class != "volatile")] as $violating_repeats
        # Rows of the window still open at the milestone: their window must close after the fault.
        | ($input | map(select(.sequence < $b.milestone_records)) | group_by(.branch_name)
           | map({key: .[0].branch_name, value: (map(.branch_index) | max)}) | from_entries) as $milestone_index
        | [$rows[] | select(.class == "milestone"
                            and .branch_index > ((($milestone_index[.branch_name] // 0) / 12 | floor) * 12))] as $open_at_milestone
        | [$open_at_milestone[] | select(.count == 1 and .after_fault)] as $restored_rows
        | [$open_at_milestone[] | select(.count >= 1 and (.after_fault | not))] as $closed_before_fault
        | [
            (if ($undecodable | length) > 0 then "windows whose membership cannot be decoded" else empty end),
            (if ($wrong | length) > 0 then "windows with rows of another branch or a wrong sum" else empty end),
            (if ($wrong_size | length) > 0 then "windows that did not aggregate exactly 12 rows" else empty end),
            (if ($wrong_sequence | length) > 0 then "windows whose collected sequence disagrees with ordered membership" else empty end),
            (if ($inexact_before_fault | length) > 0 then "windows before the fault that were not 12 consecutive rows" else empty end),
            (if ($violating_losses | map(select(.class == "milestone")) | length) > 0
             then "rows admitted before the milestone were lost from the restored window" else empty end),
            (if ($violating_losses | map(select(.class != "milestone")) | length) > 0
             then "rows outside the volatile interval were never aggregated" else empty end),
            (if ($violating_repeats | length) > 0
             then "rows outside the volatile interval were aggregated more than once" else empty end),
            (if ($strict | not) and ($open_at_milestone | length) == 0
             then "no row was open in a window at the milestone, so window durability is unverified" else empty end),
            (if ($strict | not) and ($closed_before_fault | length) > 0
             then "the windows open at the milestone closed before the fault, so window durability is unverified" else empty end),
            (if ($reset_evidence | map(select(.lost_at_reset == 0)) | length) > 0
             then "a reset was reported but the window kept the rows it held when the fault began" else empty end)
          ] as $failures
        | {
            processor: "window",
            verdict: (if ($failures | length) == 0 then "pass" else "fail" end),
            fault: $b.fault,
            input_records: ($input | length),
            windows: ($windows | length),
            checks: {undecodable: ($undecodable | length), wrong_branch_or_sum: ($wrong | length),
                     wrong_size: ($wrong_size | length), wrong_sequence: ($wrong_sequence | length),
                     inexact_before_fault: ($inexact_before_fault | length),
                     lost_outside_volatile_interval: ($violating_losses | length),
                     repeated_outside_volatile_interval: ($violating_repeats | length)},
            volatile_losses: ([$lost[] | select(.class == "volatile" and (.before_reset | not))] | length),
            replay_duplicates: {rows: ([$repeated[] | select(.class == "volatile") | .count - 1] | add // 0)},
            durability: (if $strict then null else
              {milestone: "source acknowledged and committed, outputs stable, held for the configured publication intervals",
               rows_open_at_milestone: ($open_at_milestone | length),
               restored_after_fault: ($restored_rows | length)} end),
            reported_reset: {branches: reset_branches("window_processor"), evidence: $reset_evidence},
            state_loss: state_loss("window_processor";
              [$lost[] | select(.before_reset or .class == "milestone") | .branch_name]),
            undecodable: $undecodable,
            wrong: $wrong,
            wrong_sequence: $wrong_sequence,
            inexact_before_fault: $inexact_before_fault,
            lost: $lost,
            repeated: $repeated,
            failures: $failures
          }' >"${result}"
    finish_verdict
}

enrich() {
    jq -n --slurpfile input "${input}" --slurpfile output "${output}" \
        --slurpfile bounds "${boundaries}" "${common}"'
        | ($b.pre_fault_outputs.chaos_enriched_output // 0) as $pre
        | [$output | to_entries[] | {offset: .key, record: .value}] as $rows
        | ([$output[].event_id] | unique) as $observed
        | [$rows[] | select($by_id[.record.event_id] == null) | .record] as $unexpected
        | [$rows[] | select($by_id[.record.event_id] != null)
           | select((.record | del(.profile_branch, .profile_version)) != $by_id[.record.event_id])
           | {offset, observed: .record}] as $incorrect
        | [$rows[] | select($by_id[.record.event_id] != null) | . as $row
           | $by_id[$row.record.event_id] as $record
           | {offset, event_id: $record.event_id, branch_name: $record.branch_name,
              sequence: $record.sequence, class: class($record.sequence),
              profile_branch: $row.record.profile_branch, version: $row.record.profile_version,
              # After a reported reset the branch may read the default or an older version.
              after_reset: (reset("materialized_relay"; $record.branch_name) and .offset >= $pre)}] as $enriched
        | [$enriched[] | select(.after_reset and (.version == 0 or .profile_branch == "none"
                                                 or .version < $b.profiles.milestone))] as $lost_at_reset
        | [$enriched[] | select((.version == 0 or .profile_branch == "none") and (.after_reset | not))] as $defaults
        | [$enriched[] | select(.version > 0 and .profile_branch != "none" and .profile_branch != .branch_name)] as $wrong_branch
        | [$enriched[] | select(.version < 0 or .version > $b.profiles.volatile)] as $unknown_versions
        | [$enriched[] | select(.version > 0 and .sequence >= $b.milestone_records and .version < $b.profiles.milestone
                                and (.after_reset | not))] as $regressed
        | [reset_branches("materialized_relay")[] as $branch
           | {branch_name: $branch,
              enriched_below_milestone_after_reset: ([$lost_at_reset[] | select(.branch_name == $branch)] | length)}]
          as $reset_evidence
        | [$input[].event_id | select(. as $id | $observed | bsearch($id) < 0)] as $missing
        | [$enriched | group_by(.event_id)[] | select(length > 1)
           | {event_id: .[0].event_id, count: length, before_fault: (map(select(.offset < $pre)) | length)}] as $replays
        | [$replays[] | select($strict or .before_fault > 1)] as $violating_replays
        # Before the fault, and throughout a run without one, each branch sees its profile versions
        # in source order without going back.
        | [$enriched | map(select($strict or .offset < $pre)) | group_by(.branch_name)[]
           | sort_by(.sequence) | . as $ordered
           | range(1; length) as $i | select($ordered[$i].version < $ordered[$i - 1].version)
           | $ordered[$i]] as $went_back
        | [$enriched[] | select(.class == "recovered" and .version >= $b.profiles.milestone
                                and (reset("materialized_relay"; .branch_name) | not))] as $recovered
        | [
            (if ($unexpected | length) > 0 then "output records the source never accepted" else empty end),
            (if ($incorrect | length) > 0 then "output records with wrong content" else empty end),
            (if ($missing | length) > 0 then "accepted records missing from the enriched output" else empty end),
            (if ($defaults | length) > 0 then "records enriched with the default instead of materialized state" else empty end),
            (if ($wrong_branch | length) > 0 then "records enriched with another branch'"'"'s materialized state" else empty end),
            (if ($unknown_versions | length) > 0 then "records enriched with a profile version that was never published" else empty end),
            (if ($regressed | length) > 0 then "materialized state regressed below the version durable at the milestone" else empty end),
            (if ($went_back | length) > 0 then "a branch'"'"'s profile version went back while no fault had occurred" else empty end),
            (if ($violating_replays | length) > 0 then "records were emitted twice while no fault had occurred" else empty end),
            (if ($strict | not) and ($recovered | length) == 0 and (kept_branches("materialized_relay") | length) > 0
             then "no record produced after recovery was enriched, so durability is unverified" else empty end),
            (if ($reset_evidence | map(select(.enriched_below_milestone_after_reset == 0)) | length) > 0
             then "a reset was reported but the materialized relay kept the row it held when the fault began" else empty end)
          ] as $failures
        | {
            processor: "materialized relay",
            verdict: (if ($failures | length) == 0 then "pass" else "fail" end),
            fault: $b.fault,
            input_records: ($input | length),
            output_records: ($output | length),
            checks: {missing: ($missing | length), unexpected: ($unexpected | length),
                     incorrect_content: ($incorrect | length), defaults: ($defaults | length),
                     wrong_branch: ($wrong_branch | length), unknown_versions: ($unknown_versions | length),
                     regressed_below_milestone: ($regressed | length), went_back: ($went_back | length),
                     replays_without_a_fault: ($violating_replays | length)},
            versions_after_recovery: ([$enriched[] | select(.class == "recovered") | .version]
                                      | group_by(.) | map({key: (.[0] | tostring), value: length}) | from_entries),
            replay_duplicates: {records: ([$replays[].count - 1] | add // 0), events: ($replays | length)},
            durability: (if $strict then null else
              {milestone: "both branches showed the milestone profile version in the materialized relay, held for the configured publication intervals",
               milestone_version: $b.profiles.milestone,
               records_after_recovery_at_or_above_it: ($recovered | length)} end),
            reported_reset: {branches: reset_branches("materialized_relay"), evidence: $reset_evidence},
            state_loss: state_loss("materialized_relay";
              [($defaults[], $regressed[], $lost_at_reset[]) | .branch_name]),
            missing_ids: $missing,
            unexpected: $unexpected,
            incorrect: $incorrect,
            defaults: $defaults,
            wrong_branch: $wrong_branch,
            regressed: $regressed,
            went_back: $went_back,
            replays: $replays,
            failures: $failures
          }' >"${result}"
    finish_verdict
}

counter() {
    jq -n --slurpfile input "${input}" --slurpfile output "${output}" \
        --slurpfile bounds "${boundaries}" "${common}"'
        | ($b.pre_fault_outputs.chaos_counted_output // 0) as $pre
        | [$output | to_entries[] | {offset: .key, record: .value}] as $rows
        | ([$output[].event_id] | unique) as $observed
        | [$rows[] | select($by_id[.record.event_id] == null) | .record] as $unexpected
        | [$rows[] | select($by_id[.record.event_id] != null)
           | select((.record | del(.branch_count)) != $by_id[.record.event_id])
           | {offset, observed: .record}] as $incorrect
        # The branch index of each branch'"'"'s first record at or after the fault: a reported reset
        # counts again from one there.
        | ($input | group_by(.branch_name)
           | map({key: .[0].branch_name,
                  value: ([.[] | select(.sequence >= ($b.fault_records // $b.recovered_records)) | .branch_index]
                          | min)})
           | from_entries) as $restart_index
        # The records of each branch the milestone made durable, and those before its first record
        # produced after recovery.
        | ($input | group_by(.branch_name)
           | map({key: .[0].branch_name,
                  value: {durable: (map(select(class(.sequence) == "milestone")) | length),
                          unrecovered: (map(select(class(.sequence) != "recovered")) | length)}})
           | from_entries) as $before
        | [$rows[] | select($by_id[.record.event_id] != null) | . as $row
           | $by_id[$row.record.event_id] as $record
           | $before[$record.branch_name] as $branch
           | {offset, event_id: $record.event_id, branch_name: $record.branch_name,
              branch_index: $record.branch_index, sequence: $record.sequence,
              class: class($record.sequence), count: $row.record.branch_count,
              excess: ($row.record.branch_count - $record.branch_index),
              # What a guest restored after the fault counts at least: the records durable at the
              # milestone, this one, and every one since recovery before it.
              least_after_fault: ($branch.durable + ([$record.branch_index - $branch.unrecovered, 1] | max)),
              after_fault: (($strict | not) and .offset >= $pre),
              after_reset: (reset("wasm_processor"; $record.branch_name) and .offset >= $pre)}
           | if .after_reset
             then . + {since_reset: (.branch_index - ($restart_index[.branch_name] // .branch_index) + 1)}
             else . end] as $counted
        | [$counted[] | select(.after_fault and (.after_reset | not) and .count < .least_after_fault)] as $below
        # After a reported reset the guest counts every record from the restart at least once.
        | [$counted[] | select(.after_reset and .count < .since_reset)] as $below_reset
        | [reset_branches("wasm_processor")[] as $branch
           | {branch_name: $branch, restart_index: $restart_index[$branch],
              # A guest that kept its state counts above the records durable at the milestone.
              counted_below_milestone_after_reset: ([$counted[] | select(.branch_name == $branch and .after_reset
                                                                         and .count <= $before[$branch].durable)] | length)}]
          as $reset_evidence
        | [$counted[] | select(($strict or .offset < $pre) and .excess != 0)] as $inexact
        | [$counted | map(select(.class == "recovered")) | group_by(.branch_name)[]
           | select((map(.excess) | unique | length) > 1)
           | {branch_name: .[0].branch_name, excesses: (map(.excess) | unique)}] as $unsteady
        | [$input[].event_id | select(. as $id | $observed | bsearch($id) < 0)] as $missing
        | [$counted | group_by(.event_id)[] | select(length > 1)
           | {event_id: .[0].event_id, count: length, counts: map(.count),
              before_fault: (map(select(.offset < $pre)) | length)}] as $replays
        | [$replays[] | select($strict or .before_fault > 1)] as $violating_replays
        | [$counted[] | select(.class == "recovered")] as $recovered
        | [
            (if ($unexpected | length) > 0 then "output records the source never accepted" else empty end),
            (if ($incorrect | length) > 0 then "output records with wrong content or branch" else empty end),
            (if ($missing | length) > 0 then "accepted records missing from the guest output" else empty end),
            (if ($below | length) > 0 then "a guest count after the fault fell below the records durable at the milestone and since recovery: state durable at the milestone was lost" else empty end),
            (if ($inexact | length) > 0 then "a guest count differed from the branch index while no fault had occurred" else empty end),
            (if ($unsteady | length) > 0 then "guest counts after recovery did not advance by one per record" else empty end),
            (if ($violating_replays | length) > 0 then "records were emitted twice while no fault had occurred" else empty end),
            (if ($strict | not) and ($recovered | length) == 0
             then "no record produced after recovery was counted, so durability is unverified" else empty end),
            (if ($below_reset | length) > 0
             then "a guest count after the reported reset fell below the records since the fault: input after the reset was lost from guest state" else empty end),
            (if ($reset_evidence | map(select(.counted_below_milestone_after_reset == 0)) | length) > 0
             then "a reset was reported but the guest count kept the state it held when the fault began" else empty end)
          ] as $failures
        | {
            processor: "wasm processor",
            verdict: (if ($failures | length) == 0 then "pass" else "fail" end),
            fault: $b.fault,
            input_records: ($input | length),
            output_records: ($output | length),
            checks: {missing: ($missing | length), unexpected: ($unexpected | length),
                     incorrect_content: ($incorrect | length), below_durable_state: ($below | length),
                     below_records_since_reset: ($below_reset | length),
                     inexact_without_a_fault: ($inexact | length),
                     unsteady_after_recovery: ($unsteady | length),
                     replays_without_a_fault: ($violating_replays | length)},
            reported_reset: {branches: reset_branches("wasm_processor"), evidence: $reset_evidence},
            state_loss: state_loss("wasm_processor";
              [$below[].branch_name,
               ($reset_evidence[] | select(.counted_below_milestone_after_reset > 0) | .branch_name)]),
            # Above zero, replays were counted again; below zero, the restored copy skipped changes.
            count_excess_after_recovery: ($recovered | group_by(.branch_name)
                                          | map({key: .[0].branch_name, value: (map(.excess) | max)})
                                          | from_entries),
            replay_duplicates: {records: ([$replays[].count - 1] | add // 0), events: ($replays | length)},
            durability: (if $strict then null else
              {milestone: "every record before the milestone is reflected in the guest count restored after the fault",
               milestone_records: ($before | map_values(.durable)),
               counted_after_recovery: ($recovered | length)} end),
            missing_ids: $missing,
            unexpected: $unexpected,
            incorrect: $incorrect,
            below: $below,
            inexact: $inexact,
            unsteady: $unsteady,
            replays: $replays,
            failures: $failures
          }' >"${result}"
    finish_verdict
}

inferencer() {
    jq -n --slurpfile input "${input}" --slurpfile output "${output}" \
        --slurpfile bounds "${boundaries}" "${common}"'
        | ($b.pre_fault_outputs.chaos_inferred_output // 0) as $pre
        | ($input | map(.branch_name) | unique) as $branches
        | [$output | to_entries[] | {offset: .key, record: .value}] as $rows
        # An output names an accepted branch and carries one whole, positive count.
        | def well_formed($record):
            ($record | type) == "object"
            and ($record | keys) == ["branch_name", "score"]
            and ($record.branch_name | type) == "string"
            and any($branches[]; . == $record.branch_name)
            and ($record.score | type) == "array"
            and ($record.score | length) == 1
            and ($record.score[0] | type) == "number"
            and $record.score[0] >= 1
            and ($record.score[0] | floor) == $record.score[0];
          [$rows[] | select(well_formed(.record) | not)] as $malformed
        | [$branches[] as $branch
           | [$rows[] | select(well_formed(.record) and .record.branch_name == $branch)
              | {offset, count: .record.score[0], before_fault: ($strict or .offset < $pre)}] as $observed
           # An output equal to the previous output of its branch is that output delivered again.
           | [$observed | to_entries[] | select(.key > 0 and .value.count == $observed[.key - 1].count)
              | .value] as $replays
           | [$observed | to_entries[] | select(.key == 0 or .value.count != $observed[.key - 1].count)
              | .value] as $counts
           | [$counts | to_entries[] | select(.key > 0 and .value.count != $counts[.key - 1].count + 1)
              | {index: .key, offset: .value.offset, from: $counts[.key - 1].count, to: .value.count,
                 before_fault: .value.before_fault}] as $breaks
           # The counts after the last break advance by one per output through the end of the run.
           | ($counts[(if ($breaks | length) == 0 then 0 else $breaks[-1].index end):]) as $final_run
           | ($input | map(select(.branch_name == $branch))) as $records
           | {branch_name: $branch,
              records: ($records | length),
              milestone_records: ($records | map(select(class(.sequence) == "milestone")) | length),
              distinct_records_before_recovery: ($records | map(select(class(.sequence) != "recovered")) | length),
              recovered_records: ($records | map(select(class(.sequence) == "recovered")) | length),
              outputs: ($observed | length),
              counted_before_fault: ($counts | map(select(.before_fault)) | length),
              first_count: ($counts[0].count // null),
              first_count_before_fault: ($counts[0].before_fault // false),
              final_count: ($counts[-1].count // null),
              replays: $replays,
              breaks: $breaks,
              final_run_length: ($final_run | length),
              counted_after_fault: ($counts | map(select(.before_fault | not)) | length)}] as $per_branch
        | [$per_branch[] | select(.first_count_before_fault and .first_count != 1)] as $wrong_start
        | [$per_branch[] | .branch_name as $branch | .breaks[] | select(.before_fault)
           | . + {branch_name: $branch}] as $broken_before_fault
        | [$per_branch[] | select($strict and .final_count != .records)] as $inexact_totals
        | [$per_branch[] | .branch_name as $branch | .replays[] | select(.before_fault)
           | . + {branch_name: $branch}] as $violating_replays
        | [$per_branch[] | select(($strict | not) and .counted_before_fault < .milestone_records)] as $uncovered_milestone
        # Each break after the fault continues from a restored count, one below the count it lands on.
        | [$per_branch[] | . as $branch | .breaks[] | select(.before_fault | not)
           | {branch_name: $branch.branch_name, offset, restored: (.to - 1),
              milestone_records: $branch.milestone_records,
              distinct_records_before_recovery: $branch.distinct_records_before_recovery,
              # A reported reset continues from the initial zero state.
              reset: (reset("inferencer"; $branch.branch_name) and .to == 1)}] as $restorations
        | [$restorations[] | select(.restored < .milestone_records and (.reset | not))] as $below_milestone
        | [reset_branches("inferencer")[] as $branch
           | {branch_name: $branch,
              continued_from_zero: ([$restorations[] | select(.branch_name == $branch and .reset)] | length)}]
          as $reset_evidence
        | [$per_branch[] | select(($strict | not) and .final_run_length < .recovered_records)] as $unsteady
        | [$per_branch[] | select(($strict | not) and (.recovered_records == 0 or .counted_after_fault == 0))] as $unexercised
        | [
            (if ($malformed | length) > 0
             then "output records that are not one whole, positive count of an accepted branch" else empty end),
            (if (($wrong_start | length) > 0 or ($broken_before_fault | length) > 0 or ($inexact_totals | length) > 0)
             then "a branch count differed from its record count while no fault had occurred" else empty end),
            (if ($violating_replays | length) > 0 then "outputs were emitted twice while no fault had occurred" else empty end),
            (if ($uncovered_milestone | length) > 0
             then "records acknowledged by the milestone had no count before the fault" else empty end),
            (if ($below_milestone | length) > 0
             then "a branch count after the fault fell below the records durable at the milestone: state durable at the milestone was lost" else empty end),
            (if ($unsteady | length) > 0
             then "branch counts after recovery did not advance by one per record" else empty end),
            (if ($unexercised | length) > 0
             then "no record produced after recovery was counted, so durability is unverified" else empty end),
            (if ($reset_evidence | map(select(.continued_from_zero == 0)) | length) > 0
             then "a reset was reported but the inferencer kept the state it held when the fault began" else empty end)
          ] as $failures
        | {
            processor: "inferencer",
            verdict: (if ($failures | length) == 0 then "pass" else "fail" end),
            fault: $b.fault,
            input_records: ($input | length),
            output_records: ($output | length),
            checks: {malformed: ($malformed | length), wrong_first_count: ($wrong_start | length),
                     broken_without_a_fault: ($broken_before_fault | length),
                     inexact_totals_without_a_fault: ($inexact_totals | length),
                     replays_without_a_fault: ($violating_replays | length),
                     milestone_records_uncounted_before_the_fault: ($uncovered_milestone | length),
                     restored_below_milestone: ($below_milestone | length),
                     unsteady_after_recovery: ($unsteady | length)},
            restored_counts: ($per_branch | map({key: .branch_name,
                                                 value: [.breaks[] | select(.before_fault | not) | .to - 1]})
                              | from_entries),
            final_counts: ($per_branch | map({key: .branch_name, value: .final_count}) | from_entries),
            count_excess: ($per_branch | map({key: .branch_name,
                                              value: (if .final_count == null then null else .final_count - .records end)})
                           | from_entries),
            replay_duplicates: {outputs: ([$per_branch[].replays | length] | add // 0),
                                after_fault: ([$per_branch[].replays[] | select(.before_fault | not)] | length)},
            reported_reset: {branches: reset_branches("inferencer"), evidence: $reset_evidence},
            state_loss: state_loss("inferencer";
              [$restorations[] | select(.restored < .milestone_records) | .branch_name]),
            durability: (if $strict then null else
              {milestone: "source acknowledged and committed, outputs stable, held for the configured publication intervals",
               milestone_records: ($per_branch | map({key: .branch_name, value: .milestone_records}) | from_entries),
               counted_after_fault: ($per_branch | map({key: .branch_name, value: .counted_after_fault}) | from_entries),
               advancing_through_the_end: ($per_branch | map({key: .branch_name, value: .final_run_length})
                                           | from_entries)} end),
            branches: $per_branch,
            malformed: $malformed,
            restorations: $restorations,
            failures: $failures
          }' >"${result}"
    finish_verdict
}

partitioned() {
    jq -e '(.partitioned_output.pre_fault_offsets | type == "object"
            and all(to_entries[]; (.key | test("^[0-9]+$")) and (.value | type == "number")))
           and (.partitioned_output.destinations | type == "object"
                and all(.[]; type == "array" and length >= 1 and length <= 2
                             and all(.[]; type == "number")))' "${boundaries}" >/dev/null 2>&1 \
        || fail_usage "the boundaries name no partitioned output: ${boundaries}"
    jq -e -s 'all(.[]; (.partition | type == "number") and (.offset | type == "number")
                       and (.record | type == "object"))' "${output}" >/dev/null 2>&1 \
        || fail_usage "the partitioned output ledger does not name the partition and offset of each record: ${output}"
    jq -n --slurpfile input "${input}" --slurpfile output "${output}" \
        --slurpfile bounds "${boundaries}" "${common}"'
        | $b.partitioned_output as $layout
        | [$output | sort_by(.partition, .offset)[]
           | . + {expected: $by_id[.record.event_id],
                  before_fault: ($strict or .offset < ($layout.pre_fault_offsets[.partition | tostring] // 0))}]
          as $rows
        | [$rows[] | select(.expected == null) | {partition, offset, record}] as $unexpected
        | [$rows[] | select(.expected != null and (.record | del(.branch_count)) != .expected)
           | {partition, offset, observed: .record}] as $incorrect
        | [$rows[] | select(.expected != null) | . as $row
           | select(($layout.destinations[$row.expected.branch_name] // []) | index([$row.partition]) == null)
           | {partition, offset, branch_name: .expected.branch_name, event_id: .expected.event_id}] as $misplaced
        | ([$rows[].record.event_id] | unique) as $observed
        | [$input[].event_id | select(. as $id | $observed | bsearch($id) < 0)] as $missing
        | [$rows | group_by(.record.event_id)[] | select(length > 1)
           | {event_id: .[0].record.event_id, count: length,
              before_fault: (map(select(.before_fault)) | length)}] as $replays
        | [$replays[] | select($strict or .before_fault > 1)] as $violating_replays
        # A branch publishes through the partition of its previous partition first, then through the
        # partition of its current one; its first occurrences follow its source order across both.
        | [$branches[] as $branch
           | ($layout.destinations[$branch] // []) as $destinations
           | [$destinations[] as $partition
              | $rows[] | select(.expected != null and .expected.branch_name == $branch and .partition == $partition)]
             as $published
           | (reduce $published[] as $row ({seen: {}, firsts: []};
                if .seen[$row.record.event_id] then .
                else .seen[$row.record.event_id] = true | .firsts += [$row] end) | .firsts) as $firsts
           | {branch_name: $branch, destinations: $destinations,
              published: [$destinations[] as $partition
                           | {partition: $partition,
                              records: ([$published[] | select(.partition == $partition)] | length),
                              first_sequence: ([$published[] | select(.partition == $partition)
                                                | .expected.sequence] | min),
                              last_sequence: ([$published[] | select(.partition == $partition)
                                               | .expected.sequence] | max)}],
              out_of_order: [range(1; $firsts | length) as $at
                             | select($firsts[$at].expected.sequence <= $firsts[$at - 1].expected.sequence)
                             | {partition: $firsts[$at].partition, offset: $firsts[$at].offset,
                                sequence: $firsts[$at].expected.sequence,
                                after_sequence: $firsts[$at - 1].expected.sequence}]}] as $per_branch
        | [$per_branch[] | .branch_name as $branch | .out_of_order[] | . + {branch_name: $branch}] as $out_of_order
        | [$per_branch[] | select((.destinations | length) == 2 and any(.published[]; .records == 0))] as $unmoved
        | [
            (if ($unexpected | length) > 0 then "output records the source never accepted" else empty end),
            (if ($incorrect | length) > 0 then "output records with wrong content or branch" else empty end),
            (if ($missing | length) > 0 then "accepted records missing from the partitioned output" else empty end),
            (if ($misplaced | length) > 0
             then "records published to a partition that neither partition count places their branch in" else empty end),
            (if ($out_of_order | length) > 0
             then "a branch'"'"'s records reached its partitions out of source order" else empty end),
            (if ($violating_replays | length) > 0 then "records were emitted twice while no fault had occurred" else empty end),
            (if ($unmoved | length) > 0
             then "a moving branch was not published through both of its partitions, so its move is unverified" else empty end)
          ] as $failures
        | {
            processor: "partitioned emitter",
            verdict: (if ($failures | length) == 0 then "pass" else "fail" end),
            fault: $b.fault,
            input_records: ($input | length),
            output_records: ($output | length),
            checks: {missing: ($missing | length), unexpected: ($unexpected | length),
                     incorrect_content: ($incorrect | length), misplaced: ($misplaced | length),
                     out_of_order: ($out_of_order | length),
                     replays_without_a_fault: ($violating_replays | length),
                     moves_unpublished: ($unmoved | length)},
            branches: $per_branch,
            replay_duplicates: {records: ([$replays[].count - 1] | add // 0), events: ($replays | length)},
            missing_ids: $missing,
            unexpected: $unexpected,
            incorrect: $incorrect,
            misplaced: $misplaced,
            out_of_order: $out_of_order,
            replays: $replays,
            failures: $failures
          }' >"${result}"
    finish_verdict
}

case "${mode}" in
    dedup) dedup ;;
    window) window ;;
    enrich) enrich ;;
    counter) counter ;;
    inferencer) inferencer ;;
    partitioned) partitioned ;;
    -h | --help) usage; exit 0 ;;
    *) fail_usage "unknown verifier mode: ${mode}" ;;
esac
