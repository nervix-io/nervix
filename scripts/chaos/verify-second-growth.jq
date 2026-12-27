# The second-growth verdict from the record of every step the run made ($steps), the strict
# delivery verdict of the orders ($delivery), and every delivered order with the partition it left
# ($placed).
#
# After the second growth, P_third must continue from P_mid (the new-partitioning branch from the
# first growth):
# - For "newer" customers (P_mid claimed in epoch 2 > P_old begun fresh): P_mid remembers order 0
#   (so round 3 must be dropped) and holds row order 1 (which round 4 must read).
# - For "older" customers (P_mid begun fresh in epoch 2 > P_old retained from epoch 1): P_mid
#   remembers order 2 (so round 3 must be dropped) and holds row order 2 (which round 4 must read).
def customers: map(.branch_name) | unique;
def forgotten($name; $orders; more):
    $orders | group_by(.placed_first)[]
    | {name: $name, placed_first: .[0].placed_first, customers: (customers | length)} + more
      + {examples: customers[:10]};
[$placed[].record] as $delivered
| ($delivered | map(select(.sequence == 1) | {(.branch_name): .order_name}) | add // {}) as $round1
| ($delivered | map(select(.sequence == 2) | {(.branch_name): .order_name}) | add // {}) as $round2
| [
    forgotten("forgotten-orders"; $delivered | map(select(.sequence == 3)); {}),
    forgotten("forgotten-rows";
        $delivered | map(select(.sequence == 4 and .row_order != (
            if .placed_first == "newer" then $round1[.branch_name] else $round2[.branch_name] end
        )));
        {without_row: (map(select(.row_order == "forgotten")) | customers | length)}),
    ($steps[] | select(.delivered == false) | {name: "records-stalled", step: .step}),
    ($steps[] | select(.ended == false) | {name: "change-not-ended", step: .step}),
    $delivery[0].symptoms[],
    ([$placed[] | select(.partition != .record.read_from) | .record.event_id]
     | if length > 0 then {name: "misplaced-records", event_ids: .} else empty end)
] as $symptoms
| {scenario: "second-growth", verdict_file: "second-growth/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
