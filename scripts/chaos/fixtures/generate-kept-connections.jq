# Kept-connections chaos input: one record per line, each one WebSocket frame or one HTTP post. Records
# are numbered from 1, and a record's sequence is its number. They alternate between the branches alpha
# and beta. The client gives worker w every workers-th record from record w on, and its workers are odd
# in number, so each connection sends records of both branches in turn.
range(1; $count + 1) as $sequence
| {
    event_id: ($run_id + "-kept-" + ($sequence | tostring)),
    branch_name: ["alpha", "beta"][$sequence % 2],
    sequence: $sequence,
    content: ("chaos-kept-payload-" + ($sequence | tostring))
  }
