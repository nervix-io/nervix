# The records burst $burst of the observed-handoff scenario sends: one for each of the source topic's
# $partitions partitions, as {partition, record}. The records of one partition belong to one branch,
# and the n-th burst's has sequence n.
range($partitions) as $partition
| {partition: $partition,
   record: {event_id: "\($run_id)-observed-\($burst)-\($partition)",
            branch_name: "partition-\($partition)", sequence: $burst,
            content: "burst \($burst) of partition \($partition)"}}
