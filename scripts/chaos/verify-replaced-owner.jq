# The replaced-owner verdict from the result ledger's verify-ledger result ($totals), which compares
# every field of every result, and the readings the window passed over ($lost).
[
    if $totals[0].verdict != "pass" then {name: "window-results"} else empty end,
    if ($lost[0] | length) > 0 then {name: "readings-lost", readings: $lost[0]} else empty end
] as $symptoms
| {scenario: "replaced-owner", verdict_file: "replaced-owner/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
