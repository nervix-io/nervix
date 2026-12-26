# The moved-relay-order verdict.
# $accepted is the list of accepted records [{event_id, branch_name, sequence}].
# $observed is the list of delivered records in exact arrival order at the HTTP target.
# $moves_held is true if every planned move completed while the target still held the first request.
#
# Every accepted record must arrive exactly once, with unchanged content, and for every branch its
# sequence numbers must arrive in strictly increasing order. Any branch with an inversion is named
# under order-broken with its inversion count and first inversion.
(reduce $accepted[] as $rec ({}; .[$rec.event_id] = $rec)) as $expected
| (reduce $observed[] as $rec ({}; .[$rec.event_id] = ((.[$rec.event_id] // 0) + 1))) as $counts
| ([$accepted[] | select(($counts[.event_id] // 0) == 0) | .event_id]) as $missing_ids
| ([$counts | to_entries[] | select(.value > 1) | {event_id: .key, count: .value}]) as $duplicates
| ([$observed[]
    | select($expected[.event_id] == null)
    | .event_id]) as $unexpected_ids
| ([$observed[]
    | select($expected[.event_id] != null)
    | select(.branch_name != $expected[.event_id].branch_name
             or .sequence != $expected[.event_id].sequence)
    | {event_id, expected: $expected[.event_id], observed: {branch_name, sequence}}]) as $changed
| ([$accepted[] | .branch_name] | unique) as $branches
| ([$branches[] as $branch
    | ([$observed[] | select(.branch_name == $branch)]) as $rows
    | [range(1; $rows | length) as $index
       | select($rows[$index].sequence <= $rows[$index - 1].sequence)
       | {after: $rows[$index - 1].sequence, sequence: $rows[$index].sequence}] as $inversions
    | {branch: $branch, delivered: ($rows | length), inversions: ($inversions | length),
       first_inversion: ($inversions[0] // null)}]) as $order
| ([$order[] | select(.inversions > 0)]) as $unordered
| [
    if ($missing_ids | length) > 0
    then {name: "missing-records", count: ($missing_ids | length), sample: ($missing_ids[0:10])}
    else empty end,
    if ($duplicates | length) > 0
    then {name: "duplicate-records", count: ($duplicates | length), sample: ($duplicates[0:10])}
    else empty end,
    if ($changed | length) > 0
    then {name: "changed-records", count: ($changed | length), sample: ($changed[0:10])}
    else empty end,
    if ($unexpected_ids | length) > 0
    then {name: "unexpected-records", count: ($unexpected_ids | length), sample: ($unexpected_ids[0:10])}
    else empty end,
    if ($unordered | length) > 0
    then {name: "order-broken", branches: $unordered}
    else empty end,
    if ($moves_held | not)
    then {name: "move-waited-for-reader"}
    else empty end
  ] as $symptoms
| {
    scenario: "moved-relay-order",
    verdict_file: "moved-relay-order/verdict.json",
    verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
    accepted: ($accepted | length),
    delivered: ($observed | length),
    moves_completed_while_reader_held: $moves_held,
    order: $order,
    symptoms: $symptoms
  }
