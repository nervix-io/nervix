# What one output of fixtures/backup-moving-keys.plexus must hold, from every order the source took
# (a slurped ledger) and the first round $from that the judged domain read itself:
#
#   accepted  each order of a watched customer that its customer did not place before
#   recalled  each customer's order of round 2, named after the first order of that customer
#
# The memory of the orders before $from comes from the backup, so a copy restored from it answers the
# later rounds exactly like the domain it is a copy of.
. as $orders
| if $output == "accepted" then
    (reduce $orders[] as $order ({seen: {}, passed: []};
        [$order.branch_name, $order.content] as $name
        | ($name | tojson) as $key
        | if ($order.watched | not) or .seen[$key] then .
          else .seen[$key] = true | .passed += [$order] end)).passed[]
  elif $output == "recalled" then
    ($orders | map(select(.sequence == 0) | {(.branch_name): .event_id}) | add) as $first
    | $orders[]
    | select(.sequence == 2)
    | .content = $first[.branch_name]
  else error("unknown output \($output)") end
| select(.sequence >= $from)
