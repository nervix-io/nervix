# The pairs the traded-keys window produces from the accepted readings it is given as one slurped
# array: each customer's readings in sequence order, two at a time, every complete pair once, named by
# its second reading and carrying the id of its first one as its content.
group_by(.branch_name)[]
| sort_by(.sequence) as $readings
| range(0; ($readings | length) / 2 | floor) as $pair
| $readings[($pair * 2):($pair * 2 + 2)]
| {event_id: .[1].event_id, branch_name: .[1].branch_name, sequence: .[1].sequence,
   content: .[0].event_id, samples: 2}
