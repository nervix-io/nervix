# Correlator-comparison chaos input of one source: one record per line, each one Kafka payload.
# $side selects the source:
#
#   "orders"          the orders of even order numbers among $orders orders on each of the branches
#                     alpha and beta, alternating between them: the source that acknowledges.
#   "unacked_orders"  the orders of odd order numbers: the source without acknowledgements.
#                     The orders of both sources wait in the correlator for their payments.
#   "payments"        one payment for every order, in the orders' order, and, ahead of the payment of
#                     every $every-th order of a branch, a payment of zero units. Dividing its amount
#                     by its units fails, so the right side of CORRELATE BY cannot compute its key,
#                     and the payment fails alone while every waiting order of its branch waits on.
#
# The orders of both order sources share one numbering of sequences from 0, and the payments have
# their own. Event IDs name the run, the source and the sequence, so no two records share one.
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

def records:
    to_entries[]
    | .key as $sequence
    | .value
    | {
        event_id: ($run_id + "-" + $side + "-" + ($sequence | tostring)),
        source: $side,
        branch_name: .branch,
        sequence: $sequence,
        order_id: ("order-" + (.order | tostring)),
        order
      };

if $side == "orders" then
    orders | records | select(.order % 2 == 0) | del(.order)
elif $side == "unacked_orders" then
    orders | records | select(.order % 2 == 1) | del(.order)
elif $side == "payments" then
    payments as $payments
    | $payments | records | del(.order)
    + ($payments[.sequence] | {amount, units})
else
    error("unknown side " + $side)
end
