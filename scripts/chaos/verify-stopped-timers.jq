# The stopped-timers verdict from the strict delivery verdict of the window's results ($delivery),
# whose only source, results, holds the results the accepted readings make, and from the record of
# every STOP and START the run made ($statements). A result that falls due between a STOP's last
# confirmation and teardown, enters the slow junction and is cut on teardown appears as both a
# stop-reported-cut symptom and missing-records after START.
[
    ($statements[] | select(.exit_code != 0) | {name: "statement-refused", statement: .statement}),
    ($statements[] | select(.kind == "STOP" and .exit_code == 0 and (.finished | not))
     | {name: "stop-reported-cut", statement: .statement}),
    $delivery[0].symptoms[]
] as $symptoms
| {scenario: "stopped-timers", verdict_file: "stopped-timers/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
