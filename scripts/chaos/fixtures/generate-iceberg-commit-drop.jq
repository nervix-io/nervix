# Iceberg-commit-drop chaos input: one record per line, each one HTTP post. Records are numbered
# from 1, and a record's sequence is its number. They alternate between the branches alpha and beta,
# so the posts reach two branches of the emitter's relay.
range(1; $count + 1) as $sequence
| {
    event_id: ($run_id + "-iceberg-" + ($sequence | tostring)),
    branch_name: ["alpha", "beta"][$sequence % 2],
    sequence: $sequence,
    content: ("chaos-iceberg-payload-" + ($sequence | tostring))
  }
