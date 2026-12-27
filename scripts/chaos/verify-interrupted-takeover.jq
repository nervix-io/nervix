# The interrupted-takeover verdict from what SHOW CLUSTER STATUS reported after the destination took
# the deduplicator over ($takeover: one object with state_recovery and resets), the repeated
# payments the output holds ($repeats), and the strict delivery verdict of the rest of the output
# against the first payment of each number ($delivery). Every repeated payment is one the
# deduplicator had seen before its owner was lost.
($repeats | map(.sequence) | unique) as $forgotten
| [
    if $takeover[0].state_recovery == "reset" then
        {name: "takeover-reset", state_recovery: $takeover[0].state_recovery,
         resets: ($takeover[0].resets // [])}
    else empty end,
    if ($forgotten | length) > 0 then
        {name: "payments-forgotten", count: ($forgotten | length), payments: $forgotten[:20]}
    else empty end,
    $delivery[0].symptoms[]
] as $symptoms
| {scenario: "interrupted-takeover", verdict_file: "interrupted-takeover/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
