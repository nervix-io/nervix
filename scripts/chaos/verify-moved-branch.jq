# The moved-branch verdict from the result ledger's verify-ledger result ($totals), which compares
# every field of every result, the readings the window passed over ($lost), and whether the partition
# change finished after every moving branch had sent a reading ($change).
[
    if $totals[0].verdict != "pass" then {name: "window-results"} else empty end,
    if ($lost[0] | length) > 0 then {name: "readings-lost", readings: $lost[0]} else empty end,
    if $change[0].finished | not then {name: "change-unfinished"} else empty end
] as $symptoms
| {scenario: "moved-branch", verdict_file: "moved-branch/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
