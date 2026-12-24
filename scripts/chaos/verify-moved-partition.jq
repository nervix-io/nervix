# The moved-partition verdict from the repeated payments the output holds ($repeats), the strict
# delivery verdict of the rest of the output against the first payment of every customer ($delivery),
# and the record of every round ($rounds), one object for each: whether its DRAIN NODE succeeded.
# Every repeated payment belongs to a customer whose branch was forgotten with what it had seen.
($repeats | map(.branch_name) | unique) as $forgotten
| [
    if ($forgotten | length) > 0 then
        {name: "branches-forgotten", count: ($forgotten | length), branches: $forgotten[:20]}
    else empty end,
    ($rounds[] | select(.answer == "failed") | {name: "drains-refused", round: .round}),
    $delivery[0].symptoms[]
] as $symptoms
| {scenario: "moved-partition", verdict_file: "moved-partition/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
