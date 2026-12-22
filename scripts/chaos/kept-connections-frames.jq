# What became of every connection and frame of a kept-connections run, read from the client's ledger
# (the slurped input) and the statements the run made ($statements).
#
# A frame is `taken` once the endpoint said so: it answered the frame `completed`, or it answers no
# frame and read them all before the client's own close ended the connection. A frame answered with any
# other outcome is `failed`. A frame whose connection ended before its answer is `unanswered`, and one
# on a connection the endpoint ended without answering any is `uncertain`: it may have been taken.

# A connection is one worker's, numbered in the order the worker opened them.
def connection: "\(.worker)-\(.connection)";
def keyed: map({key: ., value: true}) | from_entries;
# How often each value of F occurs among the input.
def counted(f): group_by(f) | map({key: (.[0] | f | tostring), value: length}) | from_entries;

[.[] | select(.kind == "frame")] as $frames
| [.[] | select(.kind == "opened")] as $opened
| [.[] | select(.kind == "closed" and .by == "endpoint")] as $ended
| ([.[] | select(.kind == "closed" and .by == "client") | connection] | keyed) as $whole
| ($opened | map(select(.status == 101) | {key: connection, value: .at_ms}) | from_entries) as $open_since
| ($frames | map(.mode) | unique) as $modes
# The frames in motion during a statement.
| def during($statement): .started_ms <= $statement.answered_ms and .at_ms >= $statement.requested_ms;
# Whether a connection to the answering endpoint was open before a statement and its client then went
# on with it: a frame it sent after the statement, or the endpoint's end of it, says so. $until is
# when the next statement began.
  def held_before($statement): .mode == "answered" and $open_since[connection] < $statement.requested_ms;
  def met_a_held_connection($statement; $until):
      any($frames[]; held_before($statement) and .started_ms > $statement.answered_ms and .started_ms < $until)
      or any($ended[]; held_before($statement) and .at_ms >= $statement.requested_ms and .at_ms < $until);
{
  frames: ($frames | length),
  by_mode: ($frames | counted(.mode)),
  answers: ($frames | map(select(.mode != "streamed")) | counted(.outcome)),
  connections: {
    opened: ($opened | map(select(.status == 101)) | counted(.mode)),
    ended_by_endpoint: ($ended | map({worker, mode, target, connection, code, reason, at_ms}))},
  refused_upgrades: [$opened[] | select(.status != 101) | {worker, mode, target, connection, status, error, at_ms}],
  taken: [$frames[] | select(.outcome == "completed" or (.mode == "streamed" and $whole[connection])) | .sequence],
  failed: [$frames[] | select(.outcome != null and .outcome != "completed") | {sequence, outcome, cause}],
  unanswered: [$frames[] | select(.mode != "streamed" and .outcome == null) | .sequence],
  uncertain: [$frames[] | select(.mode == "streamed" and ($whole[connection] | not)) | .sequence],
  # The frames of each connection, in the order it sent them.
  sent: ($frames | group_by(connection) | map(map(.sequence))),
  statements_without_frames: [$statements[] | . as $statement
      | select(any($modes[]; . as $mode | any($frames[]; .mode == $mode and during($statement)) | not)) | .statement],
  drops_without_connections: [range($statements | length) as $index | $statements[$index]
      | select(.exit_code == 0 and (.text | contains("DROP INGESTOR"))) | . as $statement
      | ($statements[$index + 1].requested_ms // infinite) as $until
      | select(met_a_held_connection($statement; $until) | not) | .statement]
}
