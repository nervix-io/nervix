# The readings the reverted-schema scenario sends in step $step, in order: alpha and beta in turn,
# each with its next readings, whose value is their sequence. A schema change ends what a window
# holds, so every step before the second change completes the windows it opens. The returned step
# leaves two readings in each window, and the completion step sends one that completes it and two
# more, so a window that lost the first two completes as well. The readings of the altered step carry
# the field the schema has only then.
{
  first: [1, 3],
  placed: [4, 6],
  altered: [7, 9],
  returned: [10, 11],
  completion: [12, 14]
}[$step] as [$from, $to]
| range($from; $to + 1) as $sequence
| ("alpha", "beta") as $branch
| {event_id: "\($run_id)-reverted-\($branch)-\($sequence)", branch_name: $branch,
   sequence: $sequence, value: $sequence}
| if $step == "altered" then .note = "sent while the schema has this field" else . end
