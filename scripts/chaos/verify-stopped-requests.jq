# The stopped-requests verdict from the strict delivery verdict of the output over the records whose
# requests were answered completed ($delivery), the endpoint's answers ($answers) and the record of
# every STOP and START the run made ($statements). Nothing is wrong with any record and nothing
# fails, so a request the endpoint admitted has one right answer: completed. One answered that its
# processing failed, or that its outcome is unknown, is a symptom of its own, as is a request that
# ended without an answer, an answer of any other kind, a statement that failed and a STOP whose
# answer does not say that every message in motion finished. A request the endpoint refused, because
# its domain was stopping, stopped or not serving yet after a START, is no symptom.
def listed($name; $sequences):
    if ($sequences | length) > 0
    then {name: $name, count: ($sequences | length), sequences: $sequences[:20]}
    else empty end;
[
    ($statements[] | select(.exit_code != 0) | {name: "statement-refused", statement: .statement}),
    ($statements[] | select(.kind == "STOP" and .exit_code == 0 and (.finished | not))
     | {name: "stop-reported-cut", statement: .statement}),
    listed("failed-answers"; $answers[0].failed),
    listed("unknown-answers"; $answers[0].unknown),
    listed("unanswered-requests"; $answers[0].unanswered),
    (if ($answers[0].unexpected | length) > 0
     then {name: "unexpected-answers", count: ($answers[0].unexpected | length),
           statuses: ([$answers[0].unexpected[].status] | unique)}
     else empty end),
    $delivery[0].symptoms[]
] as $symptoms
| {scenario: "stopped-requests", verdict_file: "stopped-requests/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
