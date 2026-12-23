# The kept-connections verdict from the strict delivery verdict of the output over the records the
# endpoints took ($delivery), what became of every connection, frame and post ($frames), the records of
# the output in its order ($delivered) and the record of every statement ($statements) and alteration
# ($alterations) the run made.
#
# The endpoints and an ingestor of each exist throughout, and the pause buffers always have room. So no
# connection may end before its client closes it, no upgrade and no post may be refused, and every frame
# must be answered `completed`. The one exception is a pair of frames the endpoint called off: it may
# close that connection, as long as it delivers neither frame. An answer that says a frame failed
# although its record arrived is a symptom of its own, and so is a refusal of a record that arrived: the
# client was told something untrue, and a client that sends the record again has it delivered twice. So
# is another order than the one a connection or a posting worker sent the records of a branch in.
#
# An alteration may be refused because the deadline the run gave its pause passed while the domain still
# drained. Nothing changed then.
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
  # Closing a connection with 1013, as refusing a post, says that the endpoint did not take the record.
  def refused_yet_arrived: .code == 1013 and (.sequence | arrived);
  $frames[0] as $run
| [
    ($statements[] | select(.exit_code != 0) | {name: "statement-refused", statement: .statement}),
    ($alterations[] | select(.exit_code != 0 and (.expired | not)) | {name: "alteration-refused", statement: .statement}),
    (if ($run.connections.ended_by_endpoint | length) > 0
     then {name: "connection-closed", count: ($run.connections.ended_by_endpoint | length),
           codes: ([$run.connections.ended_by_endpoint[].code] | unique)}
     else empty end),
    (if ($run.refused_upgrades | length) > 0
     then {name: "upgrade-refused", count: ($run.refused_upgrades | length),
           statuses: ([$run.refused_upgrades[].status] | unique)}
     else empty end),
    (if ($run.refused_posts | length) > 0
     then {name: "post-refused", count: ($run.refused_posts | length),
           statuses: ([$run.refused_posts[].status] | unique)}
     else empty end),
    listed("failed-but-delivered"; [$run.failed[].sequence | select(arrived)]),
    listed("failed-frames"; [$run.failed[].sequence | select(arrived | not)]),
    listed("refused-but-delivered"; [($run.unanswered[] | select(refused_yet_arrived) | .sequence),
                                     ($run.called_off[], $run.refused_posts[].sequence | select(arrived))]),
    listed("unanswered-frames"; [$run.unanswered[] | select(refused_yet_arrived | not) | .sequence]),
    listed("unanswered-posts"; $run.unanswered_posts),
    listed("reordered-records"; [$run.sent[] | map($arrived[tostring] // empty)
        | group_by(.branch_name)[] | overtaking[]]),
    $delivery[0].symptoms[]
] as $symptoms
| {scenario: "kept-connections", verdict_file: "kept-connections/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
