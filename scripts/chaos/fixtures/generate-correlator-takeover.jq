# Correlator-takeover chaos input of one source: one record per line, each one Kafka payload.
# $side selects the source:
#
#   "orders"          the orders of even order numbers among $orders orders on each of the branches
#                     alpha and beta, alternating between them: the source that acknowledges.
#   "unacked_orders"  the orders of odd order numbers: a source without acknowledgements.
#                     The orders of both sources wait in one correlator for their payments.
#   "unpaid_orders"   $unpaid orders on each branch that no payment names, from a source without
#                     acknowledgements. They wait in the other correlator until its MAX TIME.
#   "payments"        two installments for every order, all the first ones in the orders' order and then
#                     all the second ones. The first pairs with the waiting order. The second finds an
#                     order only when the order was sent again.
#
# Both branches use the same order numbers, so a pair across branches would show. The orders of both
# order sources share one numbering of sequences from 0, and every other source has its own. Event IDs
# name the run, the source and the sequence, so no two records share one.
def branches: ["alpha", "beta"];

def numbered($count): [range(0; $count) as $order | branches[] | {branch: ., order: $order}];

def installments: [(1, 2) as $installment | numbered($orders)[] | . + {installment: $installment}];

def records($prefix):
    to_entries[]
    | .key as $sequence
    | .value
    | {
        event_id: ($run_id + "-" + $side + "-" + ($sequence | tostring)),
        source: $side,
        branch_name: .branch,
        sequence: $sequence,
        order_id: ($prefix + "-" + (.order | tostring))
      }
      + (if .installment then {installment} else {order} end);

def order_records:
    . as $record | $record | del(.order) + {content: ("order " + $record.event_id)};

if $side == "orders" then
    numbered($orders) | records("order") | select(.order % 2 == 0) | order_records
elif $side == "unacked_orders" then
    numbered($orders) | records("order") | select(.order % 2 == 1) | order_records
elif $side == "unpaid_orders" then
    numbered($unpaid) | records("unpaid") | order_records
elif $side == "payments" then
    installments | records("order")
else
    error("unknown side " + $side)
end
