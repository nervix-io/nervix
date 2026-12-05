# The readings one burst of the window-terminal scenario sends from SOURCE: COUNT readings for each
# of the branches a and b, in turn, with sequences $first .. $first + $count - 1. The n-th reading
# of a branch has sequence n. The first window of every acknowledged branch sums to zero, which the
# downstream junction cannot divide by; every other reading is positive.
range($first; $first + $count) as $sequence
| ("a", "b") as $branch
| {event_id: "\($run_id)-terminal-\($source)-\($branch)-\($sequence)",
   branch_name: "\($source)-\($branch)", sequence: $sequence,
   value: (if $source == "ack" and $sequence < 3 then [-5, 5, 0][$sequence] else $sequence + 1 end)}
