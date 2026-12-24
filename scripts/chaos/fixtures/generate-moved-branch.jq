# The readings the moved-branch scenario sends in step $step, in order: each step's branches in
# turn, each with its next readings, whose value is their sequence. Eight partitions place beta,
# gamma, delta and alpha in other partitions than four did, and acme in the same one. beta, gamma
# and delta send a reading between the change and the crash, alpha and acme only after it. A branch
# that went on in its new partition ends with two readings more than its first window needs, so a
# window that lost the readings of before the crash completes as well.
{
  first: {beta: [1], gamma: [1], delta: [1], alpha: [1], acme: [1]},
  move: {beta: [2], gamma: [2], delta: [2]},
  completion: {beta: [3, 4, 5], gamma: [3, 4, 5], delta: [3, 4, 5], alpha: [2, 3], acme: [2, 3]}
}[$step]
| . as $sequences
| range(0; [$sequences[] | length] | max) as $turn
| $sequences
| to_entries[]
| select($turn < (.value | length))
| {event_id: "\($run_id)-moved-\(.key)-\(.value[$turn])", branch_name: .key,
   sequence: .value[$turn], value: .value[$turn]}
