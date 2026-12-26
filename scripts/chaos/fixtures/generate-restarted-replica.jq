# The readings the restarted-replica scenario sends in step $step, in order: each branch's next
# readings, whose value is their sequence. alpha's readings of the first two steps complete every
# window they enter, so the copy of its window that a replica took after either step continues with
# the next window. The step more leaves a window of alpha and the first window of beta, a new branch,
# with two readings each. The completion sends each branch enough that a window which lost those two
# completes as well.
{
  first: {alpha: [1, 3]},
  behind: {alpha: [4, 6]},
  more: {alpha: [7, 8], beta: [1, 2]},
  completion: {alpha: [9, 12], beta: [3, 6]}
}[$step]
| to_entries[]
| .key as $branch
| range(.value[0]; .value[1] + 1)
| {event_id: "\($run_id)-restarted-\($branch)-\(.)", branch_name: $branch, sequence: .,
   content: "reading \(.) of \($branch)", value: .}
