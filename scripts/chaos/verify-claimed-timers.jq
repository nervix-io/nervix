# The claimed-timers verdict from the strict delivery verdict of the window's results ($delivery)
# and the partition move record ($move). A second, partial result sent by the old partition's new
# server appears as unexpected-records (different event_id / samples=1 instead of samples=2) or
# duplicate-records; a silent branch whose unclaimed window never wakes appears as missing-records.
[
    $delivery[0].symptoms[],
    if ($move[0].refused // false) then {name: "move-refused", count: 1} else empty end
] as $symptoms
| {
    scenario: "claimed-timers",
    verdict_file: "claimed-timers/verdict.json",
    verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
    symptoms: $symptoms
  }
