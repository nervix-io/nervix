# The observed-handoff verdict from the strict delivery verdict of the output ($delivery) and the
# record of every change the run made ($changes), one object for each: what its statement answered,
# whether it was committed, and whether the burst sent after it arrived. A change that was refused
# before its commit changes nothing and is no symptom; the scenario counts it apart.
[
    ($changes[] | select(.committed and .answer == "failed") | {name: "change-reported-failed", change: .change}),
    ($changes[] | select(.committed and (.delivered | not)) | {name: "records-stalled", change: .change}),
    $delivery[0].symptoms[]
] as $symptoms
| {scenario: "observed-handoff", verdict_file: "observed-handoff/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
