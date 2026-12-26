# The burst the lost-relay-owner scenario sends: $count orders for each of $branches customers, in
# turn, one record per line and one Kafka payload each. Produced one-by-one right after the output
# relay's owner is killed, the first order of each branch blocks at the dead server and the later
# orders fill the upstream relay behind it before failover commits.
range(0; $count) as $sequence
| range(0; $branches) as $customer
| {event_id: "\($run_id)-lost-owner-\($customer)-\($sequence)",
   branch_name: "customer-\($customer)",
   sequence: $sequence,
   content: "lost-owner-order-\($customer)-\($sequence)"}
