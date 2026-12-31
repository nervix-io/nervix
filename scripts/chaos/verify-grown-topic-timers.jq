# The grown-topic-timers verdict from the record of every step ($steps), the strict delivery verdict
# of the window totals ($delivery), every expected window total ($expected), every delivered window
# total with the partition it left ($placed), and the timing observation ($window).
#
# A customer's owed total is lost when its round-0 window total never arrives in the output topic.
# Grouping missing totals by placed_first separates moved customers ("newer") from customers that
# stayed in their former partition ("older").
def customers: map(.branch_name) | unique;
($placed | map(.record.event_id) | INDEX(.)) as $seen
| ($expected | map(select($seen[.event_id] == null))) as $missing_expected
| [
    ($missing_expected | group_by(.placed_first)[]
     | {name: "lost-window-totals", placed_first: .[0].placed_first,
        customers: (customers | length), examples: customers[:10]}),
    (if ($window[0].delivered_after_scan // false) then
        {name: "late-window-totals", elapsed_ms: $window[0].totals_elapsed_ms,
         scan_ms: $window[0].scan_ms}
     else empty end),
    ($steps[] | select(.delivered == false) | {name: "records-stalled", step: .step}),
    ($steps[] | select(.ended == false) | {name: "change-not-ended", step: .step}),
    $delivery[0].symptoms[],
    ([$placed[] | select(.partition != .record.expected_partition) | .record.event_id]
     | if length > 0 then {name: "misplaced-records", event_ids: .} else empty end)
] as $symptoms
| {scenario: "grown-topic-timers", verdict_file: "grown-topic-timers/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
