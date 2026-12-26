# The burst the resumed-owner scenario sends: $count orders for each of $branches customers, in turn,
# one record per line and one Kafka payload each. An order with zero parts cannot be split, and every
# order of the run is one, so the junction collects all of them.
range(0; $count) as $sequence
| range(0; $branches) as $customer
| {event_id: "\($run_id)-resumed-\($customer)-\($sequence)",
   branch_name: "customer-\($customer)",
   sequence: $sequence,
   total: ($sequence + 100),
   parts: 0,
   content: "resumed-order-\($customer)-\($sequence)"}
