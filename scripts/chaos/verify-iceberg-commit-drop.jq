# The iceberg-commit-drop verdict from the endpoint's answers to the client's posts ($answers), what
# the table's current snapshot holds after the drop ($table), the drop's own answer ($drop) and the
# number of records the client posted ($expected). The catalog applied the commit of every record
# before the drop, so a post answered 503 told its sender that a record the table holds failed: the
# defect this scenario reproduces. Every post must end with an answer, a post the client recorded no
# end for included. The table must hold each record once, and the drop must discard none of them,
# since none was waiting any more.
def listed($name; $sequences):
    if ($sequences | length) > 0
    then {name: $name, count: ($sequences | length), sequences: $sequences[:20]}
    else empty end;
($table[0].total_records) as $held
| ([range(1; $expected + 1)]
   - [$answers[0].completed[], $answers[0].refused[], $answers[0].unanswered[],
      $answers[0].unexpected[].sequence]) as $unrecorded
| [
    (if $held >= $expected then listed("committed-records-refused"; $answers[0].refused) else empty end),
    listed("unanswered-posts"; $answers[0].unanswered + $unrecorded | sort),
    (if ($answers[0].unexpected | length) > 0
     then {name: "unexpected-answers", count: ($answers[0].unexpected | length),
           statuses: ([$answers[0].unexpected[].status] | unique)}
     else empty end),
    (if $held < $expected then {name: "missing-records", count: ($expected - $held), held: $held} else empty end),
    (if $held > $expected then {name: "duplicate-records", count: ($held - $expected), held: $held} else empty end),
    (if $drop[0].exit_code != 0 then {name: "drop-refused", exit_code: $drop[0].exit_code} else empty end),
    (if $drop[0].exit_code == 0 and ($drop[0].discarded_nothing | not)
     then {name: "committed-records-discarded", undelivered: $drop[0].undelivered,
           discarded: $drop[0].discarded}
     else empty end)
  ] as $symptoms
| {scenario: "iceberg-commit-drop", verdict_file: "iceberg-commit-drop/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   expected: $expected, held: $held,
   symptoms: $symptoms}
