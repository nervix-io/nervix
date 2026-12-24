# The grown-topic verdict from the record of every step the run made ($steps), the strict delivery
# verdict of the orders ($delivery) and every delivered order with the partition it left ($placed).
#
# A customer whose repeated order passed the deduplicator was forgotten. placed_first says which of the
# customer's two orders the parametrizer placed first after the topic grew: the newer one, so the new
# partition took the customer over, or the older one, so the customer stayed in the former partition.
[
    ([$placed[].record | select(.sequence == 3)] | group_by(.placed_first)[]
     | (map(.branch_name) | unique) as $customers
     | {name: "forgotten-orders", placed_first: .[0].placed_first, customers: ($customers | length),
        examples: $customers[:10]}),
    ($steps[] | select(.delivered == false) | {name: "records-stalled", step: .step}),
    ($steps[] | select(.ended == false) | {name: "change-not-ended", step: .step}),
    $delivery[0].symptoms[],
    ([$placed[] | select(.partition != .record.read_from) | .record.event_id]
     | if length > 0 then {name: "misplaced-records", event_ids: .} else empty end)
] as $symptoms
| {scenario: "grown-topic", verdict_file: "grown-topic/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
