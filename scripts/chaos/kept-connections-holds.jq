# One alteration of a kept-connections run on one node, read from the node's log lines (the raw input):
# when the pause of $ingestor began and ended there, and when its copy stopped and the next one started,
# in milliseconds of the epoch. An alteration engages its pause in stages that overlap, so the pause
# begins with the first of them and ends with the last. A moment the log does not show is null. The node
# writes its fields as key="value" or as JSON.
#
# `outlasted` says that the pause ended after the copy stopped and before the next one started. The node
# says that a copy started up to a millisecond after the copy is there, so such a pause has to end
# clearly before that.
def at: capture("(?<second>[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2})\\.(?<fraction>[0-9]+)Z")
    | (.second + "Z" | fromdateiso8601) * 1000 + ((.fraction + "00")[:3] | tonumber);
[inputs | select(test("ingestor[\"=:]+" + $ingestor + "\""))] as $lines
| def moments($message): $lines | map(select(contains($message)) | at);
  {statement: $statement, host: $host, limit_ms: $limit_ms,
   entered_ms: moments("ingestor entered quiesce")[0], stopped_ms: moments("stopped ingestor instance")[0],
   left_ms: moments("ingestor left quiesce")[-1], started_ms: moments("started ingestor instance")[0]}
  | .outlasted = (.stopped_ms != null and .left_ms != null and .started_ms != null
                  and .stopped_ms < .left_ms and .left_ms + 2 < .started_ms)
