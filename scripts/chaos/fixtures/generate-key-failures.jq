# Key-failures chaos input of one source: one record per line, each one Kafka payload. Sequences run
# on from $first for $count records, and the sources use disjoint ranges, so no two records of a run
# share a deduplication key. Records alternate between the branches alpha and beta.
#
# The deduplicator's key is input.sequence / input.divisor. A record of the deliver lane has the
# divisor 1, so its key is its sequence. When $failing_every is positive, every record whose offset
# from $first leaves $failing_every - 1 as the remainder belongs to the failing lane instead: its
# divisor is 0, so its key cannot be computed. With an odd $failing_every the failing records
# alternate between the branches too. Every record names its source and lane, and its content and
# event id are unique.
def branch_name($sequence): ["alpha", "beta"][$sequence % 2];

range($first; $first + $count) as $sequence
| (if $failing_every > 0 and (($sequence - $first) % $failing_every) == ($failing_every - 1)
   then "failing" else "deliver" end) as $lane
| {
    event_id: ($run_id + "-" + $source + "-" + ($sequence | tostring)),
    source: $source,
    lane: $lane,
    branch_name: branch_name($sequence),
    sequence: $sequence,
    divisor: (if $lane == "failing" then 0 else 1 end),
    content: ("chaos-keys-" + $source + "-" + $lane + "-payload-" + ($sequence | tostring))
  }
