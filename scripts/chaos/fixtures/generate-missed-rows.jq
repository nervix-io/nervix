# The records the missed-rows scenario sends in step $step, in order, as {partition, record}: the
# Kafka partition their producer writes them to, and the record. A reading's value is its sequence.
# Once the topic has a fifth partition, partition 4, the producer writes every branch there: the early
# ones right after the change, and delta while the node with the rows does not hear from the owner of
# that partition's list.
{
  first: {alpha: 0, beta: 1, gamma: 2, delta: 3},
  early: {alpha: 4, beta: 4, gamma: 4},
  late: {delta: 4}
}[$step]
| (if $step == "first" then 1 else 2 end) as $sequence
| to_entries[]
| {partition: .value,
   record: {event_id: "\($run_id)-kept-\(.key)-\($sequence)", branch_name: .key,
            sequence: $sequence, value: $sequence}}
