# The interrupted-copy verdict from what became of the replica's copy ($copy: one object that says
# how many copies were cut, how many bytes the replica received once no fault was left, how many a
# whole copy has at least, and whether it received that many), the repeated payments the output holds
# ($repeats), and the strict delivery verdict of the rest of the output against the first payment of
# each number ($delivery). Every repeated payment is one the deduplicator had seen before its node
# was lost.
($repeats | map(.sequence) | unique) as $forgotten
| [
    if $copy[0].whole then empty
    else {name: "copy-abandoned", cuts: $copy[0].cuts, received_bytes: $copy[0].received_bytes,
          state_bytes: $copy[0].state_bytes} end,
    if ($forgotten | length) > 0 then
        {name: "payments-forgotten", count: ($forgotten | length), payments: $forgotten[:20]}
    else empty end,
    $delivery[0].symptoms[]
] as $symptoms
| {scenario: "interrupted-copy", verdict_file: "interrupted-copy/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
