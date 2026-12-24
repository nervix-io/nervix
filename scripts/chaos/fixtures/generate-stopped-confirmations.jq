# Stopped-confirmations chaos input: one record per line, each one Kafka payload. A burst of $count
# records runs on from sequence $first, so no two records of a run share a sequence or an event id.
# The graph has no branches: branch_name is the field every fixture the ledger verifiers judge carries.
range($first; $first + $count) as $sequence
| {
    event_id: ($run_id + "-confirm-" + ($sequence | tostring)),
    branch_name: ["alpha", "beta"][$sequence % 2],
    sequence: $sequence,
    content: ("chaos-confirm-payload-" + ($sequence | tostring))
  }
