# The orders of ROUND of the grown-topic scenario, one for each of $customers customers, each with the
# partition of the Kafka topic the producer writes it to. The topic starts with $partitions partitions
# and grows to twice as many. A customer whose orders went to partition P goes to P + $partitions from
# then on, so an order in P is one of the customer's older ones, and one in P + $partitions a newer one.
#
#   round 0  first       the order Nervix remembers, before the topic grows
#   round 1  waiting     a short order, which waits in the junction. Half of the customers send a newer
#                        one and the other half an older one, so it decides which partition of the
#                        parametrizer the customer is placed in first
#   round 2  overtaking  a long order in the customer's other partition, which passes the waiting one
#   round 3  repeated    the first order once more, in the partition that keeps what is remembered
#   round 4  last        a new order behind the repeated one
#
# An order is told apart by its name, which is what the deduplicator remembers. The rounds from 2 on are
# long, so each fills the junction's batch and takes along whatever waited there before it.
range($customers) as $customer
| ($customer % $partitions) as $former
| ($former + $partitions) as $new
| (if ($customer / $partitions | floor) % 2 == 0 then "newer" else "older" end) as $placed_first
| (if $placed_first == "newer" then $new else $former end) as $home
| (if $round == 0 then $former elif $round == 2 then $former + $new - $home else $home end) as $partition
| {partition: $partition,
   record: {
     event_id: "\($run_id)-grown-\($customer)-\($round)",
     branch_name: "customer-\($customer)",
     sequence: $round,
     order_name: "order \(if $round == 3 then 0 else $round end) of customer \($customer)",
     placed_first: $placed_first,
     read_from: $partition,
     content: (if $round == 1 then "short" else ("long " * 120) end)
   }}
