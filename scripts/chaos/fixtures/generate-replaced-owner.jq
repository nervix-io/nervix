# The readings the replaced-owner scenario sends in step $step, in order: each branch's next
# readings, whose value is their sequence. alpha's readings of the first two steps complete every
# window they enter, so the copy of its window that a replica took after either step continues with
# the next window. beta sends two readings to the node that replaced the window's owner and four
# after that node is lost, so a window that lost the first two completes as well.
{
  first: {alpha: [1, 3]},
  ahead: {alpha: [4, 33]},
  beta: {beta: [1, 2]},
  completion: {beta: [3, 6], alpha: [34, 36]}
}[$step]
| to_entries[]
| .key as $branch
| range(.value[0]; .value[1] + 1)
| {event_id: "\($run_id)-replaced-\($branch)-\(.)", branch_name: $branch, sequence: ., value: .}
