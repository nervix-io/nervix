# The paused-endpoint verdict from the strict delivery verdict of the output over the records the
# endpoint took ($delivery), the endpoint's answers to the client's posts ($answers) and the record of
# every statement the run made ($statements). A post answered 404 met no route for an endpoint that
# exists throughout, and one answered 503 was refused while the pause buffer had room: each is a
# symptom of its own, as is a post that ended without an answer, an answer of any other status and a
# statement that failed.
def listed($name; $sequences):
    if ($sequences | length) > 0
    then {name: $name, count: ($sequences | length), sequences: $sequences[:20]}
    else empty end;
[
    ($statements[] | select(.exit_code != 0) | {name: "statement-refused", statement: .statement}),
    listed("refused-not-found"; $answers[0].not_found),
    listed("refused-unavailable"; $answers[0].unavailable),
    listed("unanswered-posts"; $answers[0].unanswered),
    (if ($answers[0].unexpected | length) > 0
     then {name: "unexpected-answers", count: ($answers[0].unexpected | length),
           statuses: ([$answers[0].unexpected[].status] | unique)}
     else empty end),
    $delivery[0].symptoms[]
] as $symptoms
| {scenario: "paused-endpoint", verdict_file: "paused-endpoint/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
