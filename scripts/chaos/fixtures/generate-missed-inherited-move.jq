# The records the missed-inherited-move scenario sends in step $step, in order, as {partition,
# record}: the Kafka partition their producer writes them to, and the record. A reading's value is
# its sequence. A note has sequence and value 0. When the topic grows from four partitions to eight,
# the producer writes two branches of each former partition to a new one from then on. The early one
# sends a reading there right after the change. The late one sends only a note, while the window
# node is cut off. The staying branch of each former partition is new then:
#
#   partition 0 to 4: beta early, mu late       omega stays in partition 0
#   partition 1 to 5: zeta early, pi late       acme stays in partition 1
#   partition 2 to 6: alpha early, lambda late  epsilon stays in partition 2
#   partition 3 to 7: gamma early, delta late   chi stays in partition 3
#
# Every branch that moves ends with two readings more than its first window needs, so a window that
# lost the reading of before the change completes as well.
{beta: 0, mu: 0, zeta: 1, pi: 1, alpha: 2, lambda: 2, gamma: 3, delta: 3} as $former
| {omega: 0, acme: 1, epsilon: 2, chi: 3} as $staying
| {
  first: {beta: [1], zeta: [1], alpha: [1], gamma: [1], mu: [1], pi: [1], lambda: [1], delta: [1]},
  early: {beta: [2], zeta: [2], alpha: [2], gamma: [2]},
  late: {mu: [0], pi: [0], lambda: [0], delta: [0]},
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
| .key as $branch
| .value[$turn] as $sequence
| {partition: (if $step == "first" then $former[$branch]
               else $staying[$branch] // ($former[$branch] + 4) end),
   record: ({branch_name: $branch, sequence: $sequence, value: $sequence}
            + (if $sequence == 0
               then {event_id: "\($run_id)-grown-\($branch)-note", content: "note"}
               else {event_id: "\($run_id)-grown-\($branch)-\($sequence)", content: "reading"} end))}
