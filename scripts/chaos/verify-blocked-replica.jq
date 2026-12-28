# Strict verdict of the blocked-replica scenario from the expected recalls ($expected), the
# delivered recalls ($delivered), the waits ($waits) and the strict delivery verdict ($delivery).
# Any branch whose recalled row is older than the newest row written before owner loss (or
# "forgotten") is reported as stale-rows.
($expected | map({(.branch_name): .content}) | add // {}) as $expected_by_branch
| [
    $delivered[]
    | select(.branch_name as $b | ($expected_by_branch[$b] // null) != null and .content != $expected_by_branch[$b])
    | {branch: .branch_name, expected: $expected_by_branch[.branch_name], observed: .content}
  ] as $stale
| [
    if ($stale | length) > 0 then
        {name: "stale-rows", count: ($stale | length), branches: $stale}
    else empty end,
    ($waits[] | select(.reached | not) | {name: "records-stalled", step: .step}),
    $delivery[0].symptoms[]
  ] as $symptoms
| {
    scenario: "blocked-replica",
    verdict_file: "blocked-replica/verdict.json",
    verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
    symptoms: $symptoms
  }
