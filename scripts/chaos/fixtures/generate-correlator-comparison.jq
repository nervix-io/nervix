# Correlator-comparison chaos input of one side: one record per line, each one Kafka payload.
# $side selects the side:
#
#   "orders"    $orders orders on each of the branches alpha and beta, alternating between them.
#               They wait in the correlator for their payments.
#   "payments"  one payment for every order, in the orders' order, and, ahead of the payment of
#               every $every-th order of a branch, a payment of zero units. Dividing its amount by its
#               units fails, so its CORRELATE WHERE cannot be computed against any waiting order of
#               its branch.
#
# A side's sequences run on from 0. Event IDs name the run, the side and the sequence, so the two
# sides never share one.
def branches: ["alpha", "beta"];

def orders:
    [range(0; $orders) as $order | branches[] | {branch: ., order: $order}];

def payments:
    [range(0; $orders) as $order
     | branches[] as $branch
     | (if $order % $every == 0
        then {branch: $branch, order: $order, amount: 999, units: 0}
        else empty end),
       {branch: $branch, order: $order, amount: (10 * ($order + 1)), units: (1 + $order % 3)}];

(if $side == "orders" then orders
 elif $side == "payments" then payments
 else error("unknown side " + $side) end)
| to_entries[]
| .key as $sequence
| .value
| {
    event_id: ($run_id + "-" + $side + "-" + ($sequence | tostring)),
    source: $side,
    branch_name: .branch,
    sequence: $sequence,
    order_id: ("order-" + (.order | tostring))
  }
  + (if $side == "payments" then {amount, units} else {} end)
