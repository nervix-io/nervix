# The orders of ROUND of the grown-topic-timers scenario, one for each of $customers customers, each
# with the partition of the Kafka topic the producer writes it to. The topic starts with $partitions
# partitions and grows to twice as many. A customer whose orders went to partition P moves to
# P + $partitions after growth for the half with placed_first == "newer", and stays in P for the
# other half with placed_first == "older".
#
#   round 0  opening   a long order in the former partition, which passes the 512B junction at once
#                      and opens a 30-second window for the customer
#   round 1  moving    a short order after the topic grew, which waits in the junction. For the
#                      "newer" half it goes to P + $partitions, so the new partition takes the
#                      customer over while its open window still sits in P. For the "older" half it
#                      goes to P, confirming the customer there. Nothing further is sent.
range($customers) as $customer
| ($customer % $partitions) as $former
| ($former + $partitions) as $new
| (if ($customer / $partitions | floor) % 2 == 0 then "newer" else "older" end) as $placed_first
| (if $placed_first == "newer" then $new else $former end) as $home
| (if $round == 0 then $former else $home end) as $partition
| {partition: $partition,
   record: {
     event_id: "\($run_id)-grown-timer-\($customer)-\($round)",
     branch_name: "customer-\($customer)",
     sequence: $round,
     placed_first: $placed_first,
     amount: (if $round == 0 then 100 + $customer else 1000 end),
     expected_partition: $home,
     content: (if $round == 1 then "short" else ("long " * 120) end)
   }}
