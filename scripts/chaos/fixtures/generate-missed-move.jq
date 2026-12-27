# The readings the missed-move scenario sends in step $step, in order: each step's branches in turn,
# each with its next readings, whose value is their sequence. When four partitions become eight, two
# branches of each former partition move. The early one sends a reading right after the change, the
# late one only once the window node is back. The staying branch of each former partition is new then:
#
#   partition 0 to 4: beta early, mu late       omega stays in partition 0
#   partition 1 to 5: zeta early, pi late       acme stays in partition 1
#   partition 2 to 6: alpha early, lambda late  epsilon stays in partition 2
#   partition 3 to 7: gamma early, delta late   chi stays in partition 3
#
# Every branch that moves ends with two readings more than its first window needs, so a window that
# lost the reading of before the change completes as well.
{
  first: {beta: [1], zeta: [1], alpha: [1], gamma: [1], mu: [1], pi: [1], lambda: [1], delta: [1]},
  early: {beta: [2], zeta: [2], alpha: [2], gamma: [2]},
  staying: {omega: [1], acme: [1], epsilon: [1], chi: [1]},
  completion: {beta: [3, 4, 5], zeta: [3, 4, 5], alpha: [3, 4, 5], gamma: [3, 4, 5],
               mu: [2, 3, 4, 5], pi: [2, 3, 4, 5], lambda: [2, 3, 4, 5], delta: [2, 3, 4, 5],
               omega: [2, 3], acme: [2, 3], epsilon: [2, 3], chi: [2, 3]}
}[$step]
| . as $sequences
| range(0; [$sequences[] | length] | max) as $turn
| $sequences
| to_entries[]
| select($turn < (.value | length))
| {event_id: "\($run_id)-missed-\(.key)-\(.value[$turn])", branch_name: .key,
   sequence: .value[$turn], value: .value[$turn]}
