# The moved-timers verdict from the strict delivery verdict of the window's results ($delivery), whose
# only source, results, holds the results the accepted readings make, and from the run's moves
# ($moves). A result that both the former and the new server of the window sent is a duplicate-records
# symptom.
($moves | map(select(.refused))) as $refused
| [
    $delivery[0].symptoms[],
    if ($refused | length) > 0 then {name: "moves-refused", count: ($refused | length),
        rounds: ($refused | map(.round))} else empty end
] as $symptoms
| {scenario: "moved-timers", verdict_file: "moved-timers/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
