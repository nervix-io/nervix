# The replaced-replica verdict over the domain $domain, kept in $verdict_file, from the verify-ledger
# result of the results its window produced ($totals), which compares every field of every result, and
# from the readings that window passed over ($lost).
[
    if $totals[0].verdict != "pass" then {name: "window-results"} else empty end,
    if ($lost[0] | length) > 0 then {name: "readings-lost", readings: $lost[0]} else empty end
] as $symptoms
| {scenario: "replaced-replica", domain: $domain, verdict_file: $verdict_file,
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
