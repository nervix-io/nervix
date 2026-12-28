# The readings the bound-group-stop scenario sends in step $step, in order, whose value is their
# sequence. A round gives each of the eight branches its next reading. Some branches begin one or two
# rounds after the others, so at every later moment the windows of some branches are open. load holds
# more rounds than the scenario lets it send. The rounds of completion are numbered above all of them:
# they send every branch three readings, so a window that lost some completes as well and shows which
# ones it holds.
["a", "b", "c", "d", "e", "f", "g", "h"] as $branches
| {load: [1, 300], completion: [1001, 1003]}[$step] as [$first, $last]
| range($first; $last + 1) as $round
| range($branches | length) as $index
| ($round - $index % 3) as $sequence
| select($sequence > 0)
| {event_id: "\($run_id)-bound-\($branches[$index])-\($sequence)", branch_name: $branches[$index],
   sequence: $sequence, value: $sequence}
