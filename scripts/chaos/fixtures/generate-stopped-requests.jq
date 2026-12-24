# Stopped-requests chaos input: one record per line, each one HTTP request. Records are numbered from
# 1, and a record's sequence is its number. They alternate between the branches alpha and beta, so
# the requests reach two branches of the endpoint's relay.
range(1; $count + 1) as $sequence
| {
    event_id: ($run_id + "-requests-" + ($sequence | tostring)),
    branch_name: ["alpha", "beta"][$sequence % 2],
    sequence: $sequence,
    content: ("chaos-requests-payload-" + ($sequence | tostring))
  }
