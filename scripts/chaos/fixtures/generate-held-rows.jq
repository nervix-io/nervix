# The burst the held-rows scenario sends from SOURCE: $count notifications for each of the branches
# alpha and beta, in turn, one record per line and one Kafka payload each. Every branch takes
# notifications of both sources: the source "ack" sends the even sequences of each branch and the
# source "no_ack" the odd ones, so the order of a branch runs through both.
#
# A branch's notifications arrive out of order. The one at arrival $arrival has the rank
# ($arrival * $stride) % $count among its source's, which visits every rank once because $stride
# shares no factor with $count.
range(0; $count) as $arrival
| ("alpha", "beta") as $branch
| ((($arrival * $stride) % $count) * 2 + (if $source == "ack" then 0 else 1 end)) as $sequence
| {event_id: "\($run_id)-held-\($source)-\($branch)-\($sequence)",
   source: $source,
   branch_name: $branch,
   sequence: $sequence,
   content: "held-\($source)-\($branch)-notification-\($sequence)"}
