# The twice-grown-topic verdict from the record of every step the run made ($steps), the strict
# delivery verdict of the orders ($delivery) and every delivered order with the partition it left
# ($placed).
#
# A customer is forgotten where the repeated order (sequence 3 in the second partition) passed the
# deduplicator, and where an order of rounds 1 or 4 in the second partition did not find the row
# that round 0 wrote in the first partition.
def customers: map(.branch_name) | unique;
def forgotten($name; $orders; more):
    $orders | if length == 0 then empty
    else {name: $name, placed_first: "second", customers: (customers | length)} + more
      + {examples: (customers[:10])}
    end;
[$placed[].record] as $delivered
| ($delivered | map(select(.sequence == 0) | {(.branch_name): .order_name}) | add // {}) as $first
| [
    forgotten("forgotten-orders"; $delivered | map(select(.sequence == 3)); {}),
    forgotten("forgotten-rows";
        $delivered | map(select((.sequence == 1 or .sequence == 4) and .row_order != $first[.branch_name]));
        {without_row: (map(select(.row_order == "forgotten")) | customers | length)}),
    ($steps[] | select(.delivered == false) | {name: "records-stalled", step: .step}),
    ($steps[] | select(.ended == false) | {name: "change-not-ended", step: .step}),
    $delivery[0].symptoms[],
    ([$placed[] | select(.partition != .record.read_from) | .record.event_id]
     | if length > 0 then {name: "misplaced-records", event_ids: .} else empty end)
] as $symptoms
| {scenario: "twice-grown-topic", verdict_file: "twice-grown-topic/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
