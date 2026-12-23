# The paused-subscriber verdict from the strict delivery verdicts of the rows the client received
# ($subscriber) and of the records the emitter delivered ($emitter), both over the source's ledger, and
# the lines in which the client reported a gap in its subscription or its end ($notices). The client's
# symptoms keep the names of the strict verdict. The emitter's carry a prefix: a record both lack was
# lost by the graph, and one only the client lacks was lost on its way to the subscription.
($notices | split("\n") | map(select(length > 0))) as $gaps
| [
    (if ($gaps | length) > 0
     then {name: "subscription-notices", count: ($gaps | length), notices: $gaps[:20]}
     else empty end),
    $subscriber[0].symptoms[],
    ($emitter[0].symptoms[] | .name = "emitter-" + .name)
] as $symptoms
| {scenario: "paused-subscriber", verdict_file: "paused-subscriber/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
