# The window-terminal verdict from the result ledger's verify-ledger result ($totals), which compares
# every field of every result, and the negative-outcome comparison of the segment before the restart
# ($outcomes).
[
    if $totals[0].verdict != "pass" then {name: "window-results"} else empty end,
    if $outcomes[0].negative_acknowledgements > 0 then {name: "negative-acknowledgements"}
        else empty end,
    if $outcomes[0].emitter_failures > 0 then {name: "emitter-failures"} else empty end
] as $symptoms
| {scenario: "window-terminal", verdict_file: "window-terminal/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
