# Strict verdict for wasm-state-delete:
# - Every accepted record from both no_ack and ack sources reaches the output once (zero missing,
#   zero duplicates, zero changed/unexpected records) and zero negative acknowledgements occurred.
# - The untouched sibling branch's count increases by exactly 1 on every output row from 1 to its
#   total accepted count (never goes back, never skips).
# - The cleared target branch's count resets back to 1 at least once after the warmup burst,
#   proving the state clear actually took effect.
($accepted | group_by(.branch_name) | map({key: .[0].branch_name, value: length}) | from_entries) as $expected_counts
| ($counted | map(select(.branch_name == "sibling"))) as $sibling_rows
| ($counted | map(select(.branch_name == "target"))) as $target_rows
| [range(0; ($sibling_rows | length)) as $i
   | select($sibling_rows[$i].branch_count != ($i + 1))
   | {event_id: $sibling_rows[$i].event_id, expected: ($i + 1), counted: $sibling_rows[$i].branch_count}] as $sibling_wrong
| ($target_rows | [range(1; length) as $i
   | select($target_rows[$i].branch_count == 1 and $target_rows[$i - 1].branch_count >= 1)
   | $i] | length) as $target_resets
| [
    (if ($sibling_wrong | length) > 0
     then {name: "sibling-count-broken", branch: "sibling", records: $sibling_wrong[:20]}
     else empty end),
    (if $target_resets == 0
     then {name: "target-state-not-cleared", branch: "target", resets: $target_resets}
     else empty end),
    (if ($expected_counts["sibling"] // 0) != ($sibling_rows | length)
     then {name: "sibling-count-mismatch", branch: "sibling",
           expected: ($expected_counts["sibling"] // 0), actual: ($sibling_rows | length)}
     else empty end),
    $delivery[0].symptoms[]
  ] as $symptoms
| {scenario: "wasm-state-delete", verdict_file: "wasm-state-delete/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms,
   target_resets: $target_resets,
   branches: {
     target: {accepted: ($expected_counts["target"] // 0), delivered: ($target_rows | length)},
     sibling: {accepted: ($expected_counts["sibling"] // 0), delivered: ($sibling_rows | length)}
   }}
