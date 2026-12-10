# Relocate-leader-loss chaos input of one source in one round: one record per line, each one Kafka
# payload. An even sequence goes to the branch alpha and an odd one to beta, so a burst of an even
# $count from an even $first gives each branch half of it, and both sources together give each branch
# an even number of records every round: every window of two records a round opens also closes in it.
#
# Sequences run on from $first for $count records, so the bursts of a source never share a sequence,
# and every record names its source in its event id, so the two sources never share one either. The
# content is unique as well as the event id.
range($first; $first + $count) as $sequence
| {
    event_id: ($run_id + "-" + $source + "-" + ($sequence | tostring)),
    source: $source,
    branch_name: ["alpha", "beta"][$sequence % 2],
    sequence: $sequence,
    content: ("chaos-move-" + $source + "-payload-" + ($sequence | tostring))
  }
