# The orders of ROUND of the grown-timers scenario, for $customers customers across $partitions
# initial Kafka partitions (which then grow to 2 * $partitions).
#
#   round 0  first     every customer sends order 0 to its former partition P, before the topic grows
#   round 1  repeated  the moving half of customers (even customer numbers) sends order 0 once more,
#                      now to its new partition P + $partitions, after the 40-second windows closed
#   round 2  follow    the same moving half sends a new order 2 to P + $partitions
#
# The quiet half (odd customer numbers) sends nothing after round 0, so its only post-growth
# activity is its closing window; its branches must still expire and let the transition end.
range($customers) as $customer
| ($customer % $partitions) as $former
| ($former + $partitions) as $new
| (if ($customer / $partitions | floor) % 2 == 0 then "moving" else "quiet" end) as $role
| select($round == 0 or $role == "moving")
| (if $round == 0 then $former else $new end) as $partition
| {partition: $partition,
   record: {
     event_id: "\($run_id)-gt-\($customer)-\($round)",
     branch_name: "customer-\($customer)",
     sequence: $round,
     order_name: "order \(if $round == 1 then 0 else $round end) of customer \($customer)",
     role: $role,
     read_from: $partition,
     content: "timer-order-\($round)"
   }}
