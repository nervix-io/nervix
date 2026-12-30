# The snowflake-appends verdict from the endpoint's answers ($answers), what both tables hold against
# the records of the posts ($rows), what the front's ledger says about the inserts ($writes), the
# record of every planned step ($steps) and how many log lines show an access token ($tokens). Nothing
# is wrong with any record, and every answer that breaks belongs to an insert its emitter can ask
# about or send again. So a request the endpoint let in has one right answer, completed, both tables
# hold its record once, and at the end the emitters know how each of their inserts ended. A refusal is
# right only while the domain stops, is stopped or starts. Every statement has to succeed, a STOP has
# to say that every message in motion finished, and the node that was stopped has to end on its own
# with status zero.
def listed($name; $sequences):
    if ($sequences | length) > 0
    then {name: $name, count: ($sequences | length), sequences: ($sequences | sort)[:20]}
    else empty end;
def seen($name; $values):
    if ($values | length) > 0
    then {name: $name, count: ($values | length), first: $values[:5]}
    else empty end;
[
    ($steps[] | select(.kind != "restart" and .exit_code != 0) | {name: "statement-refused", step, text}),
    ($steps[] | select((.kind == "stop" or .kind == "end") and .exit_code == 0 and (.finished | not))
     | {name: "stop-reported-cut", step}),
    ($steps[] | select(.kind == "restart" and .exit_code != 0)
     | {name: "node-stop-failed", step, text, exit_code}),
    listed("failed-answers"; $answers[0].failed),
    listed("unknown-answers"; $answers[0].unknown),
    listed("unanswered-requests"; $answers[0].unanswered),
    seen("unexpected-answers"; $answers[0].unexpected),
    listed("refused-outside-stop"; $answers[0].refused_outside_stop),
    ($rows[0] | to_entries[] | .key as $table | .value
     | (listed("missing-rows"; .missing), listed("duplicate-rows"; .duplicate),
        listed("changed-rows"; .changed), listed("unexpected-rows"; .unexpected))
     | . + {table: $table}),
    seen("unsettled-writes"; $writes[0].unsettled),
    seen("request-id-reused"; $writes[0].reused_request_ids),
    seen("revoked-token-used"; $writes[0].refused_tokens),
    seen("unexpected-statements"; $writes[0].unexpected_statements),
    seen("leaked-tokens"; [$tokens[] | select(.lines > 0)])
] as $symptoms
| {scenario: "snowflake-appends", verdict_file: "snowflake-appends/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
