# The verdict of $scenario, traded-keys or new-keys, from the record of every step the run made
# ($steps), the strict delivery verdict of the readings ($delivery), every delivered reading with the
# partition it left ($placed), and the verify-ledger result of the windows' pairs ($pairs). In
# traded-keys a pair begins before a change and ends after it, so a window whose rows did not follow
# their key shows as a wrong or missing pair.
[
    ($steps[] | select(.delivered == false) | {name: "records-stalled", step: .step}),
    ($steps[] | select(.ended == false) | {name: "change-not-ended", step: .step}),
    $delivery[0].symptoms[],
    ([$placed[] | select(.partition != .record.placed_in) | .record.event_id]
     | if length > 0 then {name: "misplaced-records", event_ids: .} else empty end),
    if $pairs[0].verdict != "pass" then {name: "window-results"} else empty end
] as $symptoms
| {scenario: $scenario, verdict_file: "\($scenario)/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
