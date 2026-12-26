# The stale-claim verdict from the repeated payments the output holds ($repeats) and the strict
# delivery verdict of the rest of the output against the first payment of each number ($delivery).
# Every repeated payment is one the deduplicator had seen on the leader after takeover, copied to
# the returned claimant as a replica, and then lost when the stale claim overwrote that newer copy.
($repeats | map(.sequence) | unique) as $forgotten
| [
    if ($forgotten | length) > 0 then
        {name: "payments-forgotten", count: ($forgotten | length), payments: $forgotten[:20]}
    else empty end,
    $delivery[0].symptoms[]
] as $symptoms
| {scenario: "stale-claim", verdict_file: "stale-claim/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
