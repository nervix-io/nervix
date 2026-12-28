# The branch-lifetime verdict of a run whose branches hold work for longer than their TTL, over
# what the nodes' public metrics showed while it ran. A branch's TTL counts from the moment it has
# nothing left in motion, so a branch may expire no earlier than one TTL after its last record could
# have been answered, and must have expired one TTL after it was, plus the expiry scan.
#
# $plan holds the TTL, the scan interval and the slack an observation may add, in milliseconds, the
# records an outage must keep from the destination, and the steps of the run in order. Each step
# frees the work of its own branches: no record of them could be answered before after_ms, and every
# one was once the emitters had delivered as many records as the step names, which counts the records
# of every earlier step.
#
# $observations are the readings in order: the interval [from_ms, to_ms] in which the nodes were
# read, the live branches, the branches the TTL had ended, the records held on their way to the
# destination, and the records the emitters had delivered.
#
# Symptoms:
#
#   branches-expired-holding-work  more branches had expired than had been free for one TTL
#   drained-branches-not-expired   a step's branches had not all expired within its deadline
#
# outage_held_ms is how long the readings show every record of the outage on its way to the
# destination. It judges nothing here: a run whose outage held them for less than one TTL did not
# test what it is for, and its scenario refuses it.
def cumulative: reduce .[] as $step ([]; . + [$step + {total: ((.[-1].total // 0) + $step.branches)}]);

($plan.steps | cumulative
 | map(. as $step
     | ([$observations[] | select(.delivered >= $step.delivered)] | first | .to_ms) as $drained
     | . + {earliest_expiry_ms: (.after_ms + $plan.ttl_ms),
            drained_ms: $drained,
            deadline_ms: (if $drained == null then null
                          else $drained + $plan.ttl_ms + $plan.scan_ms + $plan.slack_ms end),
            expired_ms: ([$observations[] | select(.expired >= $step.total)] | first | .to_ms)})) as $steps
| [$observations[] | . as $reading
   | ([$steps[] | select(.earliest_expiry_ms <= $reading.to_ms) | .branches] | add // 0) as $free
   | select(.expired > $free) | {at_ms: .to_ms, expired, free: $free}] as $early
| [$steps[] | . as $step
   | select(.deadline_ms != null)
   | select(any($observations[]; .from_ms > $step.deadline_ms and .expired < $step.total))
   | {step: .name, deadline_ms, expired_ms}] as $late
| [$observations[] | select(.held >= $plan.outage_records)] as $held
| [if ($early | length) > 0
   then {name: "branches-expired-holding-work", count: ([$early[] | .expired - .free] | max), first: $early[0]}
   else empty end,
   if ($late | length) > 0 then {name: "drained-branches-not-expired", steps: $late} else empty end] as $symptoms
| {verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms,
   ttl_ms: $plan.ttl_ms, scan_ms: $plan.scan_ms, slack_ms: $plan.slack_ms,
   steps: $steps,
   outage_held_ms: (if ($held | length) == 0 then 0 else $held[-1].from_ms - $held[0].to_ms end),
   observations: ($observations | length)}
