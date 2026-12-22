# One burst of the relay-holds scenario from SOURCE: records $first .. $first + $count - 1, each one
# Kafka payload, over the interleaved branches $branches, so neighbouring records never share a branch.
#
# Sequences run on from one burst to the next, so a record's sequence tells which step of the
# scenario it was in motion for. The content is unique as well as the event id, so the deduplicator's
# keys on both sides of the scenario's alteration let every record through.
range($first; $first + $count) as $sequence
| {
    event_id: "\($run_id)-holds-\($source)-\($sequence)",
    source: $source,
    branch_name: $branches[$sequence % ($branches | length)],
    sequence: $sequence,
    content: "chaos-holds-\($source)-payload-\($sequence)"
  }
