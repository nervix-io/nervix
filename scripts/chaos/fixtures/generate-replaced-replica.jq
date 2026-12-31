# The readings the replaced-replica scenario sends in step $step, in order: the branches alpha and
# beta in turn, each with its next readings, whose value is their sequence. The first two readings of
# a branch arrive before the owner of its window restarts, the others after that owner is lost. Each
# branch ends with two readings more than its first window needs, so a window that lost the first two
# completes as well.
{first: [1, 2], completion: [3, 4, 5]}[$step][] as $sequence
| ("alpha", "beta")
| {event_id: "\($run_id)-replaced-\(.)-\($sequence)", branch_name: ., sequence: $sequence, value: $sequence}
