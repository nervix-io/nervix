# The readings one burst of the relocated-chain scenario sends from SOURCE: COUNT readings for each
# of BRANCHES, in turn, with sequences $first .. $first + $count - 1. The n-th reading of a branch has
# sequence n, counted from zero, and the value n + 1.
range($first; $first + $count) as $sequence
| $branches[] as $branch
| {event_id: "\($run_id)-chain-\($source)-\($branch)-\($sequence)",
   branch_name: "\($source)-\($branch)", sequence: $sequence, value: ($sequence + 1)}
