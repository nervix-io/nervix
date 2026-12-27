# The grown-timers verdict from the record of every step ($steps), the strict delivery verdict of
# the orders ($delivery), every delivered order with the partition it left ($placed), and every
# delivered window total with the partition it left ($totals).
#
# A moving customer is forgotten where its repeated order (sequence 1) passed the deduplicator, or
# where its follow-up order (sequence 2) did not find the materialized window total written when its
# pre-growth window closed.
def customers: map(.branch_name) | unique;
[$placed[].record] as $delivered
| [$totals[].record] as $window_totals
| ($delivered | map(select(.sequence == 0) | {(.branch_name): .order_name}) | add // {}) as $first
| ($delivered | map(select(.sequence == 1))) as $repeated
| ($delivered | map(select(.sequence == 2 and .total_order != $first[.branch_name]))) as $missing_rows
| [
    (if ($repeated | length) > 0 then
        {name: "forgotten-orders", customers: ($repeated | customers | length),
         examples: ($repeated | customers[:10])}
     else empty end),
    (if ($missing_rows | length) > 0 then
        {name: "forgotten-rows", customers: ($missing_rows | customers | length),
         without_row: ($missing_rows | map(select(.total_order == "forgotten")) | customers | length),
         examples: ($missing_rows | customers[:10])}
     else empty end),
    (if ($window_totals | map(.branch_name) | unique | length) != ($first | length) then
        {name: "missing-window-totals",
         expected: ($first | length),
         received: ($window_totals | map(.branch_name) | unique | length)}
     else empty end),
    ($steps[] | select(.delivered == false) | {name: "records-stalled", step: .step}),
    ($steps[] | select(.ended == false) | {name: "change-not-ended", step: .step}),
    $delivery[0].symptoms[],
    ([$placed[] | select(.partition != .record.read_from) | .record.event_id]
     | if length > 0 then {name: "misplaced-records", event_ids: .} else empty end),
    ([$totals[] | select(.partition != .record.read_from) | .record.event_id]
     | if length > 0 then {name: "misplaced-totals", event_ids: .} else empty end)
] as $symptoms
| {scenario: "grown-timers", verdict_file: "grown-timers/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
