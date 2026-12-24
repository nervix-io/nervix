# The readings the replaced-state scenario sends in step $step, in order: alpha and beta in turn,
# each with its next readings, whose value is their sequence. A schema change ends what a window
# holds, so every step before the second change completes the windows it opens, and so does the
# returned step, which fills every other graph node's state as well. The renewed step is the first
# after each state was replaced and leaves two readings in each window. The completion step sends one
# that completes it and two more, so a window that lost the first two completes as well. The readings
# of the altered step carry the field their schema has only then.
{
  first: [1, 3],
  placed: [4, 6],
  altered: [7, 9],
  returned: [10, 12],
  renewed: [13, 14],
  completion: [15, 17]
}[$step] as [$from, $to]
| range($from; $to + 1) as $sequence
| ("alpha", "beta") as $branch
| {event_id: "\($run_id)-reading-\($branch)-\($sequence)", branch_name: $branch,
   sequence: $sequence, value: $sequence}
| if $step == "altered" then .note = "sent while the schema has this field" else . end
