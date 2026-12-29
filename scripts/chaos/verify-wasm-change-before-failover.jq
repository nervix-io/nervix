# The wasm-change-before-failover verdict from the strict delivery verdict of the output without
# its counts ($delivery), the negative outcomes the lost server counted before its loss
# ($lost_server), every output record ($counted), and the unrelated schema changes committed while
# the owner was lost ($changes).
#
# The guest counts the records of its branch, and every output record carries the count after it.
# The record with sequence n is the (n + 1)-th of its branch, so it must carry n + 1 across the
# owner loss and unrelated schema changes. A count below that means the guest went on from an
# earlier state or from none (such as a premature generation bump discarding the surviving replica
# copies). A count above it means the guest counted a record twice.
[$counted[]
 | {event_id, branch: .branch_name, counted: .branch_count, expected: (.sequence + 1)}] as $records
| def symptoms($name; wrong):
    [$records[] | select(wrong)] | group_by(.branch)[]
    | {name: $name, branch: .[0].branch, records: map({event_id, expected, counted})};
[
    symptoms("guest-total-went-back"; .counted < .expected),
    symptoms("records-counted-twice"; .counted > .expected),
    (select(($changes | length) == 0) | {name: "no-change-during-outage"}),
    ($lost_server[0]
     | (select(.negative_acknowledgements > 0)
        | {name: "negative-acknowledgements", count: .negative_acknowledgements, server: "lost"}),
       (select(.emitter_failures > 0)
        | {name: "emitter-failures", count: .emitter_failures, server: "lost"})),
    $delivery[0].symptoms[]
  ] as $symptoms
| {scenario: "wasm-change-before-failover", verdict_file: "wasm-change-before-failover/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   schema_changes: ($changes | length),
   symptoms: $symptoms,
   branches: ($records | group_by(.branch) | map({
     branch: .[0].branch, records: length, total: .[-1].counted}))}
