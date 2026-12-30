# The restarted-partition verdict from the step record ($steps), the post-restart DESCRIBE
# PARAMETRIZER snapshot ($after_restart), the strict delivery verdict ($delivery), and every
# delivered order with the partition it left ($placed).
#
# After the restart, no new partition (partitions $first_count..($next_count - 1)) may list a
# settled customer as held outside its place, no repeated order 0 (sequence 3) may pass the
# deduplicator, and rounds 1 and 4 must see the row written in round 0.
def customers: map(.branch_name) | unique;
[$placed[].record] as $delivered
| ($delivered | map(select(.sequence == 0) | {(.branch_name): .order_name}) | add // {}) as $first
| ($delivered | map(select(.sequence == 3))) as $repeated
| ($delivered | map(select((.sequence == 1 or .sequence == 4) and .row_order != $first[.branch_name]))) as $bad_rows
| ([($after_restart[0].units // [])[]
    | select(.unit >= $first_count and (.held // 0) > 0)
    | {kind, name, unit, held}]) as $held_new
| [
    (if ($repeated | length) > 0 then
        {name: "forgotten-orders", customers: ($repeated | customers | length),
         examples: ($repeated | customers[:10])}
     else empty end),
    (if ($bad_rows | length) > 0 then
        {name: "forgotten-rows", customers: ($bad_rows | customers | length),
         without_row: ($bad_rows | map(select(.row_order == "forgotten")) | customers | length),
         examples: ($bad_rows | customers[:10])}
     else empty end),
    (if ($held_new | length) > 0 then
        {name: "held-after-restart", units: ($held_new | length),
         total_held: ($held_new | map(.held) | add), details: $held_new}
     else empty end),
    ($steps[] | select(.delivered == false) | {name: "records-stalled", step: .step}),
    ($steps[] | select(.ended == false) | {name: "change-not-ended", step: .step}),
    $delivery[0].symptoms[],
    ([$placed[] | select(.partition != .record.read_from) | .record.event_id]
     | if length > 0 then {name: "misplaced-records", event_ids: .} else empty end)
] as $symptoms
| {scenario: "restarted-partition", verdict_file: "restarted-partition/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
