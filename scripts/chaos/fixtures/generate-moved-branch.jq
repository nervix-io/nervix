# The records the moved-branch scenario sends in step $step, in order: each step's branches in
# turn, each with its next records. A reading is a row for the window, and its value is its sequence.
# A touch moves its branch to its new partition and gives the window no row. Eight partitions place
# beta, gamma, delta and alpha in other partitions than four did, gamma and delta in the same one,
# and acme where it was. Before the crash beta, gamma and delta send a reading each in the step move,
# or, in a claimant-loss run, a touch each in the steps primer and touch. alpha and acme send their
# next readings only after it. A branch that went on in its new partition ends with more readings
# than its first window needs, so a window that lost the readings of before the crash completes as
# well.
{
  first: {beta: [1], gamma: [1], delta: [1], alpha: [1], acme: [1]},
  move: {beta: [2], gamma: [2], delta: [2]},
  primer: {beta: [2], gamma: [2]},
  touch: {delta: [2]},
  completion: {beta: [3, 4, 5], gamma: [3, 4, 5], delta: [3, 4, 5], alpha: [2, 3], acme: [2, 3]}
}[$step]
| . as $sequences
| range(0; [$sequences[] | length] | max) as $turn
| $sequences
| to_entries[]
| select($turn < (.value | length))
| {event_id: "\($run_id)-moved-\(.key)-\(.value[$turn])", branch_name: .key,
   kind: (if $step == "primer" or $step == "touch" then "touch" else "reading" end),
   sequence: .value[$turn], value: .value[$turn]}
