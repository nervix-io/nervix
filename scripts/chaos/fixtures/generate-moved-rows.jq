# The orders the $customers customers of fixtures/moved-rows.plexus place, one of each customer:
# their first ones when $sequence is 0, and their second ones when it is 1.
range($customers) as $customer
| {
    event_id: "\($run_id)-rows-\($customer)-\($sequence)",
    branch_name: "customer-\($customer)",
    sequence: $sequence,
    content: "order \($sequence) of customer \($customer)"
  }
