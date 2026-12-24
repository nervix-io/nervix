# Emits what the customers of fixtures/backup-moving-keys.plexus order in ROUND, for $customers customers
# of whom every $watched_every-th is watched:
#
#   round 0  the first order of every customer
#   round 1  the first order of every watched customer once more, under an event_id of its own
#   round 2  another order of every customer
#
# An order is told apart by its content, which is what the deduplicator remembers.
range($customers) as $customer
| ($customer % $watched_every == 0) as $watched
| select($round != 1 or $watched)
| {
    event_id: "\($run_id)-moving-\($customer)-\($round)",
    branch_name: "customer-\($customer)",
    sequence: $round,
    content: "\(if $round == 2 then "second" else "first" end) order of customer \($customer)",
    watched: $watched
  }
