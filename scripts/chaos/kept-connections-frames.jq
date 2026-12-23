# What became of every connection, frame and post of a kept-connections run, read from the client's
# ledger (the slurped input), what the run did meanwhile, its statements ($statements) and its
# alterations ($alterations), and the pauses of the alterations on every node ($holds).
#
# A record is `taken` once an endpoint said so: it answered the frame `completed`, it answered the post
# 202, or it answers no frame and read them all before the client's own close ended the connection. A
# frame answered with any other outcome is `failed`. A frame whose connection the endpoint ended before
# it answered is `unanswered`, with the code of that end. A frame on a connection the endpoint ended
# without answering any is `uncertain`: it may have been taken.
#
# An `ahead` worker sends the second of two frames before the answer to the first. While every ingestor
# lets the first one wait for a statement, the endpoint calls it off: it closes the connection with
# 1013, which says that it took neither. Both frames of such a pair are `called_off`.

# A connection is one worker's, numbered in the order the worker opened them. A worker that posts has
# none.
def connection: "\(.worker)-\(.connection)";
def keyed: map({key: ., value: true}) | from_entries;
# How often each value of F occurs among the input.
def counted(f): group_by(f) | map({key: (.[0] | f | tostring), value: length}) | from_entries;

[.[] | select(.kind == "frame")] as $frames
| [.[] | select(.kind == "post")] as $posts
| [.[] | select(.kind == "opened")] as $opened
| [.[] | select(.kind == "closed" and .by == "endpoint")] as $ended
| ([.[] | select(.kind == "closed" and .by == "client") | connection] | keyed) as $whole
| ($ended | map({key: connection, value: .code}) | from_entries) as $code
| ($opened | map(select(.status == 101) | {key: connection, value: .at_ms}) | from_entries) as $open_since
| ($frames + $posts) as $traffic
| ($traffic | map(.mode) | unique) as $modes
# The frames and posts in motion during a statement.
| def during($statement): .started_ms <= $statement.answered_ms and .at_ms >= $statement.requested_ms;
  def during_any: . as $frame | any($statements[], $alterations[]; . as $statement | $frame | during($statement));
  [$frames[] | select(.mode != "streamed" and .outcome == null) | . + {code: $code[connection]}] as $unanswered
| ([$unanswered[] | select(.mode == "ahead" and .code == 1013)] | group_by(connection)
   | map(select(length == 2 and (.[0] | during_any)) | .[0] | connection) | keyed) as $called_off
# Whether a connection to the answering endpoint was open before a statement and its client then went
# on with it: a frame it sent after the statement, or the endpoint's end of it, says so. $until is
# when the next statement began.
| def held_before($statement): .mode == "answered" and $open_since[connection] < $statement.requested_ms;
  def met_a_held_connection($statement; $until):
      any($frames[]; held_before($statement) and .started_ms > $statement.answered_ms and .started_ms < $until)
      or any($ended[]; held_before($statement) and .at_ms >= $statement.requested_ms and .at_ms < $until);
{
  frames: ($frames | length),
  by_mode: ($traffic | counted(.mode)),
  answers: ($frames | map(select(.mode != "streamed")) | counted(.outcome)),
  posts: ($posts | counted(.status)),
  connections: {
    opened: ($opened | map(select(.status == 101)) | counted(.mode)),
    called_off: ($called_off | length),
    ended_by_endpoint: ($ended | map(select($called_off[connection] | not)
                                     | {worker, mode, target, connection, code, reason, at_ms}))},
  refused_upgrades: [$opened[] | select(.status != 101) | {worker, mode, target, connection, status, error, at_ms}],
  refused_posts: [$posts[] | select(.status != null and .status != 202) | {sequence, worker, target, status, at_ms}],
  taken: ([$frames[] | select(.outcome == "completed" or (.mode == "streamed" and $whole[connection])) | .sequence]
          + [$posts[] | select(.status == 202) | .sequence]),
  failed: [$frames[] | select(.outcome != null and .outcome != "completed") | {sequence, outcome, cause}],
  unanswered: [$unanswered[] | select($called_off[connection] | not) | {sequence, code}],
  called_off: [$unanswered[] | select($called_off[connection]) | .sequence],
  uncertain: [$frames[] | select(.mode == "streamed" and ($whole[connection] | not)) | .sequence],
  unanswered_posts: [$posts[] | select(.status == null) | .sequence],
  # The frames of each connection and the posts of each worker, in the order it sent them.
  sent: (($frames | group_by(connection)) + ($posts | group_by(.worker)) | map(map(.sequence))),
  statements_without_traffic: [$statements[] | . as $statement
      | select([$traffic[] | select(during($statement)) | .mode] | unique | length < ($modes | length)) | .statement],
  drops_without_connections: [range($statements | length) as $index | $statements[$index]
      | select(.exit_code == 0 and (.text | contains("DROP INGESTOR"))) | . as $statement
      | ($statements[$index + 1].requested_ms // infinite) as $until
      | select(met_a_held_connection($statement; $until) | not) | .statement],
  # The pauses that their limit ended while their node had no copy of the posting ingestor, with the
  # posts each had kept by then. The client reads its clock in whole milliseconds, rounded down.
  outlasted_holds: [$holds[] | select(.outlasted) | . as $hold
      | {statement, host, limit_ms,
         kept_posts: ([$posts[] | select(.status == 202 and (.target | startswith($hold.host + ":"))
                                         and .started_ms > $hold.entered_ms
                                         and .at_ms + 1 <= $hold.left_ms)] | length)}]
}
