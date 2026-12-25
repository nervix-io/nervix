# The wasm-replica-loss verdict from the strict delivery verdict of the output without its counts
# ($delivery), every accepted record ($accepted), every output record in the order the output holds
# them ($counted, each with the published_ms of its Kafka record), and the bursts the run sent while
# the replica was gone ($outage, each with its event_ids and the ended_ms at which the broker held
# them all). $bound_ms is the longest a record of those bursts may take to reach the output.
#
# The guest counts the records of its branch, and every output record carries the count after it. The
# n-th output record of a branch therefore carries n, and the last one carries what the branch
# accepted. A count that isn't above the one before it means the guest continued from an earlier
# state. The records of the final total are then those no later count matches or falls below: any
# other record was counted, and its count was taken back.
def branch_totals:
    group_by(.branch_name) | map(
        . as $rows
        | (reduce range(length - 1; -1; -1) as $at ({lowest: null, kept: []};
            if .lowest == null or $rows[$at].branch_count < .lowest
            then {lowest: $rows[$at].branch_count, kept: (.kept + [$rows[$at].event_id])} else . end)
           | .kept) as $kept
        | {branch: $rows[0].branch_name, total: $rows[-1].branch_count, kept: $kept,
           went_back: [range(1; length) as $at
                       | select($rows[$at].branch_count <= $rows[$at - 1].branch_count)
                       | {event_id: $rows[$at].event_id, from: $rows[$at - 1].branch_count,
                          to: $rows[$at].branch_count}]});
($counted | branch_totals | map({key: .branch, value: .}) | from_entries) as $totals
| ($accepted | group_by(.branch_name) | map(
    .[0].branch_name as $name
    | ($totals[$name] // {branch: $name, total: 0, kept: [], went_back: []}) as $total
    | {branch: $name, accepted: length, total: $total.total, went_back: $total.went_back,
       missing_ids: (map(.event_id) - $total.kept),
       repeated: ([$total.total - length, ($total.kept | length) - ($total.kept | unique | length)] | max)}
   )) as $branches
| ($counted | group_by(.event_id) | map({key: .[0].event_id, value: (map(.published_ms) | min)})
   | from_entries) as $published
| [$outage[] as $burst
   | $burst.event_ids[]
   | $published[.] // empty
   | . - $burst.ended_ms] as $delays
| (if ($delays | length) == 0 then null else ($delays | max) end) as $longest
| [
    ($branches[] | select((.went_back | length) > 0)
     | {name: "guest-total-went-back", branch, steps: .went_back}),
    ($branches[] | select((.missing_ids | length) > 0)
     | {name: "records-missing-from-total", branch, count: (.missing_ids | length),
        accepted, total, event_ids: .missing_ids}),
    ($branches[] | select(.repeated > 0)
     | {name: "records-counted-twice", branch, count: .repeated, accepted, total}),
    (if $longest != null and $longest > $bound_ms
     then {name: "processing-paused", longest_ms: $longest, bound_ms: $bound_ms} else empty end),
    $delivery[0].symptoms[]
  ] as $symptoms
| {scenario: "wasm-replica-loss", verdict_file: "wasm-replica-loss/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms,
   branches: ($branches | map({branch, accepted, total})),
   outage: {records: ($delays | length), longest_ms: $longest, bound_ms: $bound_ms}}
