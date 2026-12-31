# The kill plan of the relocate-leader-loss scenario: for each of $rounds rounds, the point of the
# move at which the runner kills the leader, drawn from $seed, so the same seed and round count always
# give the same plan.
#
#   switched  the runner polls the schedule until the move switched a unit to its destination, then
#             kills the leader at once: after the move's schedule commit, before its answer
#   delay     the runner kills the leader delay_ms, 0 through 400, after it requested the move
#
# Each round draws two numbers from the Park-Miller minimal standard generator, x' = 16807 x mod
# (2^31 - 1), started from $seed mod (2^31 - 2) + 1 so that no seed starts it at its fixed point 0;
# every product stays below 2^46, so it is exact. The first number of a round picks switched two
# times in three, and the second its delay. A plan that drew fewer switched rounds than half the
# rounds, rounded up, turns its earliest delay rounds into switched rounds until it has that many.
def next: (. * 16807) % 2147483647;
(($seed % 2147483646) + 1) as $start
| [limit(2 * $rounds; $start | next | recurse(next))] as $draws
| [range(0; $rounds) as $index
   | {round: ($index + 1),
      point: (if $draws[2 * $index] % 3 < 2 then "switched" else "delay" end),
      delay: ($draws[2 * $index + 1] % 401)}] as $drawn
| ((($rounds + 1) / 2) | floor) as $minimum
| ($minimum - ([$drawn[] | select(.point == "switched")] | length)) as $missing
| (reduce range(0; $rounds) as $index ({steps: $drawn, missing: $missing};
     if .missing > 0 and .steps[$index].point == "delay"
     then .steps[$index].point = "switched" | .missing -= 1
     else . end)
   | .steps) as $steps
| {seed: $seed, rounds: $rounds, minimum_switched: $minimum,
   steps: [$steps[] | {round, point, delay_ms: (if .point == "delay" then .delay else null end)}]}
