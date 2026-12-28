# The records of each step of fixtures/blocked-replica.plexus, for two branches (alpha and beta).
# Steps first, second, third and fourth write newer rows (sequence 1..4) into the materialized
# relay; step recall (sequence 0) asks the junction to recall the newest row of each branch.
def step_sequence:
    if $step == "first" then 1
    elif $step == "second" then 2
    elif $step == "third" then 3
    elif $step == "fourth" then 4
    elif $step == "recall" then 0
    else error("unknown blocked-replica step: \($step)") end;

(step_sequence) as $seq
| ["alpha", "beta"][] as $branch
| {
    event_id: "\($run_id)-blocked-\($branch)-\($seq)",
    branch_name: $branch,
    sequence: $seq,
    content: (if $seq == 0 then "recall \($branch)" else "order \($seq) of \($branch)" end)
  }
