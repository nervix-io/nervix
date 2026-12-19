# The returning-branch verdict from the result ledger's verify-ledger result ($totals), which
# compares every field of every result, and whether a result holds the reading acme's returning
# branch saved before the crash ($returning: its event id, and whether a result starts with it).
[
    if $totals[0].verdict != "pass" then {name: "window-results"} else empty end,
    if $returning[0].kept | not then
        {name: "returning-row-lost", event_id: $returning[0].event_id}
    else empty end
] as $symptoms
| {scenario: "returning-branch", verdict_file: "returning-branch/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
