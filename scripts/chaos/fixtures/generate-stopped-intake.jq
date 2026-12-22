# Stopped-intake chaos input: one Kafka payload, a JSON array of $count records, which the ingestor's
# JAQ codec unfolds. Sequences run on from $first, so the payloads of a run never share a sequence, and
# records alternate between the branches alpha and beta.
#
# Every content has the same length and holds only lowercase letters, digits and hyphens. The route's
# filter matches the repeated content as a whole, so it takes the same long time for each record.
def branch_name($sequence): ["alpha", "beta"][$sequence % 2];
def padded: ("000000" + tostring)[-6:];

[range($first; $first + $count) as $sequence
    | {
        event_id: ($run_id + "-intake-" + ($sequence | tostring)),
        branch_name: branch_name($sequence),
        sequence: $sequence,
        content: ("chaos-intake-payload-" + ($sequence | padded) + "-a-quick-brown-fox-jumps-")
      }]
