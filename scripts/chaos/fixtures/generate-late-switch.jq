# First payments of $count new customers for the late-switch chaos scenario, each customer a
# branch of its own whose payment carries its unique 1-based sequence so endpoint-client.py's
# ledger maps accepted HTTP 202 answers back to exact records while the deduplicator drops a
# customer's repeated payment with the same branch_name and sequence.
range(1; $count + 1) as $index
| "late-\($index)" as $customer
| {
    event_id: "\($run_id)-late-\($customer)",
    branch_name: $customer,
    sequence: $index,
    content: "payment 1 of \($customer)"
  }
