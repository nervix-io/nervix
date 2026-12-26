# What fell due during each round's STOP of a stopped-timers run: for every round STOP in
# $statements (round != null), how many windows fell due between the request of that STOP and its
# answer. $arrivals holds the broker's time of each payload. A payload opens the window of its
# branch, which falls due $width_ms later.
($arrivals | map(. + $width_ms)) as $due
| [$statements[]
   | select(.kind == "STOP" and .round != null)
   | . as $stop
   | {round, statement, exit_code, finished, duration_ms: (.answered_ms - .requested_ms),
      due: ([$due[] | select(. >= $stop.requested_ms and . <= $stop.answered_ms)] | length)}]
