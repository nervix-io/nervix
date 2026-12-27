# The orders of ROUND of the restarted-partition scenario, one for each customer or anchor, with the
# Kafka partition the producer writes it to. The topic starts with $partitions partitions and grows
# to twice as many. Every customer moves from partition P to P + $partitions after growth.
#
#   round 0  first       all $customers customers plus $partitions quiet anchors (one per former
#                        partition) in their former partitions; writes each customer's initial row
#   round 1  newer       all $customers customers in their new partitions (P + $partitions). The
#                        anchors send nothing, so the partition transition stays open across the
#                        restart that follows
#   round 2  older       after the restart, an older order of every customer in its former partition
#   round 3  repeated    order 0 of every customer once more, in its new partition (must be dropped)
#   round 4  last        a new order behind the repeated one, in its new partition
#   round 5  retire      one order for each anchor in its new partition so the transition ends
#
# Every order is long (> 512 B) so grown_collect flushes immediately without holding batches back.
if $round == 0 then
    (range($customers) | . as $c | ($c % $partitions) as $former | {
        partition: $former,
        record: {
            event_id: "\($run_id)-rp-c\($c)-0",
            branch_name: "customer-\($c)",
            sequence: 0,
            order_name: "order 0 of customer \($c)",
            placed_first: "newer",
            read_from: $former,
            content: ("long " * 120)
        }
    }),
    (range($partitions) | . as $a | {
        partition: $a,
        record: {
            event_id: "\($run_id)-rp-a\($a)-0",
            branch_name: "anchor-\($a)",
            sequence: 0,
            order_name: "order 0 of anchor \($a)",
            placed_first: "anchor",
            read_from: $a,
            content: ("long " * 120)
        }
    })
elif $round == 5 then
    range($partitions) | . as $a | ($a + $partitions) as $new | {
        partition: $new,
        record: {
            event_id: "\($run_id)-rp-a\($a)-5",
            branch_name: "anchor-\($a)",
            sequence: 5,
            order_name: "order 5 of anchor \($a)",
            placed_first: "anchor",
            read_from: $new,
            content: ("long " * 120)
        }
    }
else
    range($customers) | . as $c | ($c % $partitions) as $former | ($former + $partitions) as $new
    | (if $round == 2 then $former else $new end) as $partition
    | {
        partition: $partition,
        record: {
            event_id: "\($run_id)-rp-c\($c)-\($round)",
            branch_name: "customer-\($c)",
            sequence: $round,
            order_name: "order \(if $round == 3 then 0 else $round end) of customer \($c)",
            placed_first: "newer",
            read_from: $partition,
            content: ("long " * 120)
        }
    }
end
