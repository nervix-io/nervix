# Paused-subscriber chaos input: one record per line, each one Kafka message. Records are numbered
# from 1, and a record's sequence is its number.
range(1; $count + 1) as $sequence
| {
    event_id: ($run_id + "-subscribed-" + ($sequence | tostring)),
    branch_name: "subscribed",
    sequence: $sequence,
    content: ("chaos-subscribed-payload-" + ($sequence | tostring))
  }
