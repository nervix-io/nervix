# The grown-topic verdict from the record of every step the run made ($steps), the strict delivery
# verdict of the orders ($delivery) and every delivered order with the partition it left ($placed).
#
# A customer is forgotten where the repeated order passed the deduplicator, and where an order of the
# rounds 1 and 4 did not find the row that round 0 wrote. Such an order either found no row, and
# `without_row` counts those customers, or the one round 2 wrote in the customer's other partition. The
# orders of the rounds 0 and 2 write rows themselves and may read before or after that, so what they
# found says nothing. placed_first says which of the customer's two orders the parametrizer placed first
# after the topic grew: the newer one, so the new partition took the customer over, or the older one, so
# the customer stayed in the former partition.
def customers: map(.branch_name) | unique;
# Names the customers of the $orders one way round lost, with what `more` says about them.
def forgotten($name; $orders; more):
    $orders | group_by(.placed_first)[]
    | {name: $name, placed_first: .[0].placed_first, customers: (customers | length)} + more
      + {examples: customers[:10]};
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
| {scenario: "grown-topic", verdict_file: "grown-topic/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
