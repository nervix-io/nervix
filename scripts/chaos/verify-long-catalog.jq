# The long-catalog verdict from the repeated payments the output holds ($repeats) and the strict
# delivery verdict of the rest of the output against the first payment of each customer and sequence
# ($delivery). Every repeated payment is one whose branch the replacement replica left unread past
# the catch-up page limit and forgot once it took over from the lost owner.
($repeats | map(.branch_name) | unique) as $forgotten
| [
    if ($forgotten | length) > 0 then
        {name: "branches-forgotten", count: ($forgotten | length), branches: $forgotten[:20]}
    else empty end,
    $delivery[0].symptoms[]
] as $symptoms
| {scenario: "long-catalog", verdict_file: "long-catalog/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
