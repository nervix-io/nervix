# The stopped-confirmations verdict from the strict delivery verdict of the whole run ($delivery), the
# record of every STOP and START the run made ($statements) and where the source stood after every STOP
# that succeeded ($positions): the end of its topic and the offset its consumer group committed, null
# while it committed none. A STOP delivers every record the source took in, so the source must have
# confirmed its topic to the end once the STOP has answered. Positions it did not confirm are a
# symptom of their own, beside the records a START then delivers again.
($positions | map(select(.committed != .end))) as $unconfirmed
| [
    ($statements[] | select(.exit_code != 0) | {name: "statement-refused", statement: .statement}),
    ($statements[] | select(.kind == "STOP" and .exit_code == 0 and (.finished | not))
     | {name: "stop-reported-cut", statement: .statement}),
    (if ($unconfirmed | length) > 0
     then {name: "unconfirmed-positions", count: ($unconfirmed | map(.end - (.committed // 0)) | add),
           statements: ($unconfirmed | map(.statement))}
     else empty end),
    $delivery[0].symptoms[]
] as $symptoms
| {scenario: "stopped-confirmations", verdict_file: "stopped-confirmations/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
