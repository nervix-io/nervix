# What fell due during each move of a moved-timers run: for every entry of $moves, how many windows
# fell due between the start of its RELOCATE and its answer. $arrivals holds the broker's time of each
# payload. A payload opens the window of its branch, which falls due $width_ms later.
($arrivals | map(. + $width_ms)) as $due
| [$moves[]
   | . as $move
   | {round, node, refused, duration_ms: (.ended_ms - .started_ms),
      due: ([$due[] | select(. >= $move.started_ms and . <= $move.ended_ms)] | length)}]
