# The traded-keys verdict from the record of every change the run made ($changes), the strict delivery
# verdict of the readings ($delivery), every delivered reading with the partition it left ($placed),
# and the verify-ledger result of the windows' pairs ($pairs). A pair begins before a change and ends
# after it, so a window whose rows did not follow their key shows as a wrong or missing pair.
[
    ($changes[] | select(.delivered | not) | {name: "records-stalled", change: .change}),
    ($changes[] | select(.ended | not) | {name: "change-not-ended", change: .change}),
    $delivery[0].symptoms[],
    ([$placed[] | select(.partition != .record.placed_in) | .record.event_id]
     | if length > 0 then {name: "misplaced-records", event_ids: .} else empty end),
    if $pairs[0].verdict != "pass" then {name: "window-results"} else empty end
] as $symptoms
| {scenario: "traded-keys", verdict_file: "traded-keys/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
