# The readings of round $round of the stopped-timers scenario, one Kafka payload a line: each of
# the $payloads payloads is a JSON array of three readings of a branch of its own, which the
# ingestor's codec unfolds, so the window of that branch holds all three from the moment it opens.
# Every round uses the same branches. The n-th reading of a branch in the run has sequence n,
# counted from zero, and the value n + 1.
range($payloads) as $payload
| "timer-\($payload)" as $branch
| [range($round * 3; $round * 3 + 3) as $sequence
   | {event_id: "\($run_id)-\($branch)-\($sequence)", branch_name: $branch,
      sequence: $sequence, value: ($sequence + 1)}]
