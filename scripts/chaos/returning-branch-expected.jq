# The results the returning-branch window produces from the accepted records it is given as one
# slurped array: the readings of each lifetime of each branch in sequence order, three at a time,
# every complete window once, named by its last reading and carrying its first reading's id as its
# content. A touch gives the window no row, and a lifetime's incomplete window ends with its branch.
map(select(.kind == "reading"))
| group_by([.branch_name, .lifetime])[]
| sort_by(.sequence)
| . as $readings
| range(0; ($readings | length) / 3 | floor) as $window
| $readings[($window * 3):($window * 3 + 3)]
| {event_id: .[2].event_id, branch_name: .[2].branch_name, sequence: .[2].sequence,
   content: .[0].event_id, samples: 3, total: (map(.value) | add)}
