# The payments one step of the interrupted-copy scenario sends: $count payments, numbered from
# $first. With $again they are the same payments sent a second time, each under an event id of its
# own. The graph has no branches, so every payment carries the same branch name.
range($count) as $index
| ($first + $index) as $number
| {event_id: ("\($run_id)-interrupted-\($number)" + (if $again then "-again" else "" end)),
   branch_name: "payments", sequence: $number, content: "payment \($number)"}
