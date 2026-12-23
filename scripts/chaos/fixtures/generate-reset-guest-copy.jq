# The records the reset-guest-copy scenario sends: records $first to $last of every branch in
# $branches, which take turns. branch_index numbers the records of a branch from 1 through the whole
# run, whatever resets the guest that counts them. The guest passes every field on, and this
# scenario judges none by its deduplication key.
range($first; $last + 1) as $index
| range($branches | length) as $turn
| $branches[$turn] as $branch
| {event_id: "\($run_id)-guest-\($branch)-\($index)", branch_name: $branch,
   sequence: (($index - 1) * ($branches | length) + $turn + 1), branch_index: $index,
   dedup_key: "key-\($index)", content: "guest record \($index) of \($branch)"}
