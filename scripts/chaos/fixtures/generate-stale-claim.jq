# The payments one step of the stale-claim scenario sends for branch `beta`: $count payments,
# numbered from $first. With $again they are the same payments sent a second time, each under an
# event id of its own. Under four partitions `beta` lies in partition 1, and under eight in
# partition 5.
range($count) as $index
| ($first + $index) as $number
| {event_id: ("\($run_id)-stale-claim-\($number)" + (if $again then "-again" else "" end)),
   branch_name: "beta", sequence: $number, content: "payment \($number)"}
