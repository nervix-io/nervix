# Strict verdict for the failed-swap chaos scenario.
#
# Inputs:
#   --slurpfile delivered: JSON lines read from chaos_failed_swap_output
#   --slurpfile expected:  array of {tenant, count, total} expected exactly once
#   --slurpfile changes:   records of the partition-count change and retirement
#   --slurpfile negative:  optional negative-outcome diff symptoms
#
# Every expected customer must appear exactly once with the exact expected count and total.
# A missing customer, duplicate summary, or wrong count/total reports `window-results`.
($expected[0]) as $exp
| ($delivered | group_by(.tenant) | map({key: .[0].tenant, value: .}) | from_entries) as $by_tenant
| ($expected[0] | map({key: .tenant, value: .}) | from_entries) as $exp_map
| [
    $exp[] | . as $e
    | ($by_tenant[$e.tenant] // []) as $got
    | if ($got | length) == 0 then
        {tenant: $e.tenant, kind: "missing", expected_count: $e.count, expected_total: $e.total}
      elif ($got | length) > 1 then
        {tenant: $e.tenant, kind: "duplicate", deliveries: ($got | length),
         got: [$got[] | {count, total}]}
      elif ($got[0].count != $e.count or $got[0].total != $e.total) then
        {tenant: $e.tenant, kind: "mismatch", expected_count: $e.count, expected_total: $e.total,
         got_count: $got[0].count, got_total: $got[0].total}
      else empty end
  ] as $window_issues
| [
    $delivered[] | select($exp_map[.tenant] == null) | {tenant, count, total}
  ] as $unexpected
| [
    if ($window_issues | length) > 0 then
        {name: "window-results", count: ($window_issues | length), issues: $window_issues}
    else empty end,
    if ($unexpected | length) > 0 then
        {name: "unexpected-records", count: ($unexpected | length), records: $unexpected[:20]}
    else empty end,
    ($changes[] | select(.ended | not) | {name: "change-not-ended", round: .round, count: .partitions}),
    if ($negative[0].negative_acknowledgements // 0) > 0 then
        {name: "negative-acknowledgements", count: $negative[0].negative_acknowledgements}
    else empty end,
    if ($negative[0].emitter_failures // 0) > 0 then
        {name: "emitter-failures", count: $negative[0].emitter_failures}
    else empty end
  ] as $symptoms
| {
    scenario: "failed-swap",
    verdict_file: "failed-swap/verdict.json",
    verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
    expected_customers: ($exp | length),
    delivered_summaries: ($delivered | length),
    symptoms: $symptoms
  }
