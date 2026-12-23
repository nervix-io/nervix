# The reset-guest-copy verdict over the domain $domain, kept in $verdict_file. It judges the records
# the source accepted ($accepted), the same records as the domain delivered them, each with the count
# its guest gave it ($delivered), and the strict verdict of that output (verify-strict-delivery.sh,
# $delivery). $reset_after is how many records each branch had before the guest's state was reset, or
# null in a domain without a reset. $lost_after is how many it had before the owner was lost, or null
# while that owner still runs. $recovery is what the cluster status says of the guest's recovery,
# which the verdict only repeats.
#
# The guest must count each record as its number within its branch, less the records before the reset.
# When it counts the first record after the loss lower, it went on without state it had saved. Every
# other count that differs is a change, and so is a later one that does not go on from the lost state.
# Counts are judged only in $branches. The verdict lists the counts of every other branch beside them.
def count_of($record):
    $record - (if $reset_after != null and $record > $reset_after then $reset_after else 0 end);
def after_loss: $lost_after != null and .record > $lost_after;
($delivered | group_by(.event_id) | map({key: .[0].event_id, value: map(.branch_count)}) | from_entries)
    as $shown
| [$accepted | map(select(.branch_name | IN($branches[]))) | group_by(.branch_name)[]
   | {branch: .[0].branch_name,
      records: [sort_by(.branch_index)[]
                | {record: .branch_index, expected: count_of(.branch_index),
                   shown: ($shown[.event_id] // [])[]}]}] as $counted
| [
    $counted[]
    | .branch as $branch
    | first((.records[] | select(after_loss)), null) as $next
    | (if $next != null and $next.shown < $next.expected then $next.shown - $next.expected else 0 end)
      as $lost
    | (if $lost == 0 then empty else
          {name: "guest-state-lost", branch: $branch, saved_count: count_of($lost_after),
           expected_count: $next.expected, shown_count: $next.shown} end),
      ([.records[] | select(.shown != .expected + (if after_loss then $lost else 0 end))]
       | if length == 0 then empty
         else {name: "guest-count-changed", branch: $branch, records: .} end)
  ] + $delivery[0].symptoms
| {scenario: "reset-guest-copy", domain: $domain, verdict_file: $verdict_file,
   verdict: (if length == 0 then "pass" else "fail" end),
   branches: [$counted[] | {branch, expected_counts: [.records[].expected],
                            shown_counts: [.records[].shown]}],
   other_counts: [$delivered[] | select(.branch_name | IN($branches[]) | not)
                  | {branch: .branch_name, shown_count: .branch_count}],
   recovery: $recovery, symptoms: .}
