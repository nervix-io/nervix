# The verdict of a scenario ($scenario) that judges a window by its results alone: the result
# ledger's verify-ledger result ($totals), which compares every field of every result, and the
# readings the window passed over ($lost).
[
    if $totals[0].verdict != "pass" then {name: "window-results"} else empty end,
    if ($lost[0] | length) > 0 then {name: "readings-lost", readings: $lost[0]} else empty end
] as $symptoms
| {scenario: $scenario, verdict_file: "\($scenario)/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
