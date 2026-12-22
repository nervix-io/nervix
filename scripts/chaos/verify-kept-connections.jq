# The kept-connections verdict from the strict delivery verdict of the output over the records the
# endpoint took ($delivery), what became of every connection and frame ($frames), the records of the
# output in its order ($delivered) and the record of every statement the run made ($statements).
#
# The endpoint and an ingestor that answers exist throughout, and the pause buffer always has room, so
# no connection may end before its client closes it, no upgrade may be refused and every frame must be
# answered `completed`. An answer that says a frame failed although its record arrived is a symptom of
# its own: the client was told something untrue. So is another order than the one a connection sent
# the records of a branch in.
def listed($name; $sequences):
    if ($sequences | length) > 0
    then {name: $name, count: ($sequences | length), sequences: $sequences[:20]}
    else empty end;
# The records, in the order they were sent, that arrived before the one sent before them.
def overtaking: . as $records | [range(1; length) | select($records[. - 1].at > $records[.].at) | $records[.].sequence];
# Where each record arrived first, and its branch.
(reduce ($delivered | to_entries[]) as $record ({};
    ($record.value.sequence | tostring) as $sequence
    | if has($sequence) then . else .[$sequence] = {at: $record.key} + $record.value end)) as $arrived
| def arrived: $arrived[tostring] != null;
  $frames[0] as $run
| [
    ($statements[] | select(.exit_code != 0) | {name: "statement-refused", statement: .statement}),
    (if ($run.connections.ended_by_endpoint | length) > 0
     then {name: "connection-closed", count: ($run.connections.ended_by_endpoint | length),
           codes: ([$run.connections.ended_by_endpoint[].code] | unique)}
     else empty end),
    (if ($run.refused_upgrades | length) > 0
     then {name: "upgrade-refused", count: ($run.refused_upgrades | length),
           statuses: ([$run.refused_upgrades[].status] | unique)}
     else empty end),
    listed("failed-but-delivered"; [$run.failed[].sequence | select(arrived)]),
    listed("failed-frames"; [$run.failed[].sequence | select(arrived | not)]),
    listed("unanswered-frames"; $run.unanswered),
    listed("reordered-records"; [$run.sent[] | map($arrived[tostring] // empty)
        | group_by(.branch_name)[] | overtaking[]]),
    $delivery[0].symptoms[]
] as $symptoms
| {scenario: "kept-connections", verdict_file: "kept-connections/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
