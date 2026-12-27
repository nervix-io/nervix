# The orders of ROUND of the twice-grown-topic scenario, one for each of $customers customers, each
# with the partition of the Kafka topic the producer writes it to. The topic starts with $partitions
# partitions (4), grows to 8, and grows again to 16 before the customers' orders arrive in epoch 3.
#
#   p1 = c % 4       the first partition, where round 0 ran and where the customer's state still lies
#   p2 = p1 + 4      the second partition, which takes the customer's branch over in round 1
#   p3 = p1 + 8      the third partition, which begins a fresh branch in round 2 and overtakes round 1
#
#   round 0  first       the order Nervix remembers, in p1, before the topic grows
#   round 1  waiting     a short order in p2, which waits in the junction while p2 takes the customer
#                        over in the parametrizer
#   round 2  overtaking  a long order in p3, which passes round 1 and writes a row in p3
#   round 3  repeated    the first order once more, in p2; the deduplicator must drop it
#   round 4  last        a new order in p2, which flushes round 1 and must see round 0's row
#   round 5  retire      a row write (sequence 2) in p2 after round 4 settled, so p2 claims p1's
#                        held row and lets the partition transition retire cleanly
range($customers) as $customer
| ($customer % $partitions) as $first
| ($first + $partitions) as $second
| ($first + (2 * $partitions)) as $third
| (if $round == 0 then $first
   elif $round == 2 then $third
   else $second end) as $partition
| (if $round == 5 then 2 else $round end) as $sequence
| (if $round == 5 then "retire" else "second" end) as $placed_first
| {partition: $partition,
   record: {
     event_id: "\($run_id)-twice-grown-\($customer)-\($round)",
     branch_name: "customer-\($customer)",
     sequence: $sequence,
     order_name: "order \(if $round == 3 then 0 else $round end) of customer \($customer)",
     placed_first: $placed_first,
     read_from: $partition,
     content: (if $round == 1 then "short" else ("long " * 120) end)
   }}
