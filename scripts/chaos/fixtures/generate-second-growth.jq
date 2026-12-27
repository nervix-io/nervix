# The orders of ROUND of the second-growth scenario, one for each of $customers customers, each
# with the partition of the Kafka topic the producer writes it to. The topic starts with
# $partitions partitions (4), grows to 2 * $partitions (8), and grows again to 3 * $partitions (12).
#
#   round 0  first     in P_old ($former), before growth #1
#   round 1  split-1   after growth #1: "newer" customers send to P_mid (claiming from P_old),
#                      "older" customers send to P_old (retaining in place)
#   round 2  split-2   after growth #1: each customer sends to its other epoch-2 partition
#                      ("newer" -> P_old, fresh; "older" -> P_mid, fresh)
#   round 3  repeated  after growth #2, in P_third ($former + 2 * $partitions): repeats an order
#                      that P_mid remembers and P_old does not ("order 0" for newer, "order 2" for
#                      older)
#   round 4  probe     after growth #2, in P_third: a new order that reads P_mid's materialized row
#                      ("order 1" for newer, "order 2" for older)
#   round 5  settle    after growth #2, in P_third: writes a fresh row on P_third so second_rows
#                      claims from P_mid, forgets P_old and P_mid, and lets growth #2 retire
range($customers) as $customer
| ($customer % $partitions) as $former
| ($former + $partitions) as $mid
| ($former + (2 * $partitions)) as $third
| (if ($customer / $partitions | floor) % 2 == 0 then "newer" else "older" end) as $placed_first
| (if $round == 0 then $former
   elif $round == 1 then (if $placed_first == "newer" then $mid else $former end)
   elif $round == 2 then (if $placed_first == "newer" then $former else $mid end)
   else $third end) as $partition
| (if $round == 3 then (if $placed_first == "newer" then 0 else 2 end)
   else $round end) as $order_num
| {partition: $partition,
   record: {
     event_id: "\($run_id)-second-\($customer)-\($round)",
     branch_name: "customer-\($customer)",
     sequence: $round,
     order_name: "order \($order_num) of customer \($customer)",
     placed_first: $placed_first,
     read_from: $partition
   }}
