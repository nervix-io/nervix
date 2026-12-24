# The payments one burst of the moved-partition scenario sends from $source: the first payment of
# each of $count customers that no burst before round $round named. With $again they are the same
# payments sent a second time, each under an event id of its own.
range($count) as $index
| "\($source)-\($round)-\($index)" as $customer
| {event_id: ("\($run_id)-moved-\($customer)" + (if $again then "-again" else "" end)),
   branch_name: $customer, sequence: 1, content: "payment 1 of \($customer)"}
