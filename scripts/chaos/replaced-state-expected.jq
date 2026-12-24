# What the graph nodes beside the window owe for the accepted readings they are given as one slurped
# array, each branch's results in the order it must make them. Their state is replaced before the
# first of the $renewed readings, the step that follows the replacement, and is not replaced again,
# whatever happens to its server. In each of its two lives
#
#   the deduplicator  passes a reading whose key no reading of the branch had: the reading's own id
#                     at first, and its sequence modulo three once its key changed
#   the inferencer    adds the reading's value to the branch's sum, and gives the sum
#   the guest         counts the branch's readings, and gives the reading with its count
def kept: {event_id, branch_name, sequence, value, dedup_key: .event_id, content: .event_id};
def new_keys(key): foreach .[] as $reading ({}; ($reading | key | tostring) as $key
    | .is_new = (.keys[$key] | not) | .keys[$key] = true; select(.is_new) | $reading);
def sums: foreach .[] as $reading (0; . + $reading.value; {branch_name: $reading.branch_name, score: [.]});
def counts: foreach .[] as $reading (0; . + 1; . as $count | $reading | kept | .branch_count = $count);

([$renewed[].sequence] | min) as $first
| group_by(.branch_name)[]
| sort_by(.sequence)
| map(select(.sequence < $first)) as $before
| map(select(.sequence >= $first)) as $after
| ($before | new_keys(.event_id) | kept),
  ($after | new_keys(.sequence % 3) | kept),
  (($before, $after) | sums, counts)
