# Kept-records chaos input: one record per line, each one MQTT message. Records are numbered from 1 in
# the order the load publishes them, and alternate between the branches alpha and beta.
range(1; $count + 1) as $sequence
| {
    event_id: ($run_id + "-kept-record-" + ($sequence | tostring)),
    branch_name: ["alpha", "beta"][$sequence % 2],
    sequence: $sequence,
    content: ("chaos-kept-record-payload-" + ($sequence | tostring))
  }
