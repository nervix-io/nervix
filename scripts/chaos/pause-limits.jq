# One alteration that pause-limits.sh made, read from what every node logged about it (the raw input, one
# file node-HOST-NUMBER.log for each of $hosts): on each node, when the pause of $ingestor began and
# ended, and when its copy stopped and the next one started, in milliseconds of the epoch. An
# alteration engages its pause in stages that overlap, so the pause begins with the first of them and
# ends with the last. A moment the log does not show is null. The node writes its fields as key="value"
# or as JSON.
#
# `outlasted` says that the limit ended the pause while the node had no copy of the ingestor. The
# alteration itself ends the pause only after every node that runs the ingestor has started its next
# copy: all of them for an endpoint's ingestor, its owner alone for one that reads a broker. So a pause
# that ended after its node stopped the copy and before any node started one was ended by its limit.
# While the start on a node that stopped its copy is not known, no pause counts.
def at: capture("(?<second>[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2})\\.(?<fraction>[0-9]+)Z")
    | (.second + "Z" | fromdateiso8601) * 1000 + ("0." + .fraction | tonumber) * 1000;
[inputs | select(test("ingestor[\"=:]+" + $ingestor + "\""))
 | {host: (input_filename | capture("node-(?<host>[^/]+)-[0-9]+\\.log$").host), line: .}] as $lines
| [$hosts[] as $host
   | def moments($message): $lines | map(select(.host == $host and (.line | contains($message))) | .line | at);
     {statement: $statement, host: $host, limit_ms: $limit_ms,
      entered_ms: moments("ingestor entered quiesce")[0], stopped_ms: moments("stopped ingestor instance")[0],
      left_ms: moments("ingestor left quiesce")[-1], started_ms: moments("started ingestor instance")[0]}]
| (if all(.[]; .stopped_ms == null or .started_ms != null) then map(.started_ms | values) | min else null end) as $first_start
| .[]
| .outlasted = ($first_start != null and .stopped_ms != null and .left_ms != null
                and .stopped_ms < .left_ms and .left_ms < $first_start)
