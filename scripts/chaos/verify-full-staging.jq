# The full-staging verdict from two verify-ledger results, which compare every field of every record:
# the rows the materialized relay holds at the end ($rows), and the answers of the lookups ($answers).
# rows-lost names the accepted rows the relay should hold and does not, and lookups-lost the lookups
# that were never answered.
[
    if $rows[0].verdict != "pass" then {name: "relay-rows"} else empty end,
    if ($rows[0].missing_ids | length) > 0
        then {name: "rows-lost", records: $rows[0].missing_ids} else empty end,
    if $answers[0].verdict != "pass" then {name: "lookup-answers"} else empty end,
    if ($answers[0].missing_ids | length) > 0
        then {name: "lookups-lost", records: $answers[0].missing_ids} else empty end
] as $symptoms
| {scenario: "full-staging", verdict_file: "full-staging/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
