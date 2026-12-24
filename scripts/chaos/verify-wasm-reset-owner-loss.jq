# The wasm-reset-owner-loss verdict from the strict delivery verdict of the output without its counts
# ($delivery), the negative outcomes the lost server counted before its loss ($lost_server), and
# every output record ($counted). $reset names the branches an operator reset, each once
# $records_before of its records had been counted.
#
# The guest counts the records of its branch, and every output record carries the count after it. The
# record with sequence n is the (n + 1)-th of its branch, so it carries n + 1, and a reset branch
# starts again at one with the first record after its reset. A count below that means the guest went
# on from an earlier state or from none. A count above it means that the guest counted a record twice
# or, after a reset, that it still counts what the reset ended.
[$counted[]
 | .branch_name as $branch
 | (any($reset[]; . == $branch) and .sequence >= $records_before) as $after_reset
 | {event_id, branch: $branch, after_reset: $after_reset, counted: .branch_count,
    expected: (.sequence + 1 - (if $after_reset then $records_before else 0 end))}] as $records
| def symptoms($name; wrong):
    [$records[] | select(wrong)] | group_by(.branch)[]
    | {name: $name, branch: .[0].branch, records: map({event_id, expected, counted})};
[
    symptoms("guest-total-went-back"; .counted < .expected),
    symptoms("reset-state-returned"; .counted > .expected and .after_reset),
    symptoms("records-counted-twice"; .counted > .expected and (.after_reset | not)),
    ($lost_server[0]
     | (select(.negative_acknowledgements > 0)
        | {name: "negative-acknowledgements", count: .negative_acknowledgements, server: "lost"}),
       (select(.emitter_failures > 0)
        | {name: "emitter-failures", count: .emitter_failures, server: "lost"})),
    $delivery[0].symptoms[]
  ] as $symptoms
| {scenario: "wasm-reset-owner-loss", verdict_file: "wasm-reset-owner-loss/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms,
   branches: ($records | group_by(.branch) | map({
     branch: .[0].branch, records: length,
     reset_after: (if any(.[]; .after_reset) then $records_before else null end),
     total: .[-1].counted}))}
