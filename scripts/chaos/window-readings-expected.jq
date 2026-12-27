# The results a window of three readings produces from the accepted readings it is given as one
# slurped array: each branch's readings in sequence order, three at a time, every complete window
# once, named by its last reading, with its first reading's id as its content and the ids of all its
# readings. A record whose kind is touch gives the window no row.
map(select(.kind != "touch"))
| group_by(.branch_name)[]
| sort_by(.sequence)
| . as $readings
| range(0; ($readings | length) / 3 | floor) as $window
| $readings[($window * 3):($window * 3 + 3)]
| {event_id: .[2].event_id, branch_name: .[2].branch_name, sequence: .[2].sequence,
   content: .[0].event_id, samples: 3, total: (map(.value) | add), readings: map(.event_id)}
